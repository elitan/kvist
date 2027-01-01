//! What to join first, and which pairs of rows to try.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use super::levels::{for_each_column, for_each_name};
use super::ordered_join::ReadBudget;
use super::select::{column_of, for_each_child, for_each_child_mut};
use super::{
    CteMap, IsolationLevel, OuterReads, OuterRow, ScanMode, Session, contains_subquery,
    contains_volatile, is_lateral,
};
use crate::ast::{BinaryOp, Expr, Join, JoinType, OrderByExpr, Query, SelectStmt, TableFactor};
use crate::catalog::TableSchema;
use crate::compiled::{CompiledExpr, compile_expr, split_and_conjuncts};
use crate::error::SqlResult;
use crate::eval::RowEnv;
use crate::interrupt::Interrupt;
use crate::parser::may_be_named;
use crate::types::{DataType, Value};
use crate::vectorized::{HashableValue, JoinKeys};

type Bindings = [(Option<String>, String)];
type Row = Vec<Value>;
/// Two columns that have to be equal, and how to hash both.
pub(super) type JoinKey = (usize, usize, JoinKeys);

/// Rows of the right side by the values of their join columns.
pub(super) struct RowIndex {
    columns: Vec<JoinKey>,
    rows: HashMap<HashableValue, Vec<usize>>,
}

impl RowIndex {
    /// `None` without columns to look up.
    pub fn new(
        columns: Vec<JoinKey>,
        right: &[Row],
        interrupt: &Interrupt,
    ) -> SqlResult<Option<Self>> {
        if columns.is_empty() {
            return Ok(None);
        }
        let mut rows: HashMap<_, Vec<usize>> = HashMap::with_capacity(right.len());
        for (i, row) in right.iter().enumerate() {
            interrupt.tick()?;
            if let Some(key) = row_key(columns.iter().map(|(_, r, k)| (&row[*r], k))) {
                rows.entry(key).or_default().push(i);
            }
        }
        Ok(Some(Self { columns, rows }))
    }

    /// Positions of the right rows that [`Self::equal`] may be true for, in order.
    pub fn matches(&self, left: &[Value]) -> &[usize] {
        row_key(self.columns.iter().map(|(l, _, k)| (&left[*l], k)))
            .and_then(|key| self.rows.get(&key))
            .map_or(&[], Vec::as_slice)
    }

    /// Is a match equal to `left` in all columns?
    pub fn equal(&self, left: &[Value], right: &[Value]) -> bool {
        (self.columns.iter()).all(|(l, r, keys)| keys.equal(&left[*l], &right[*r]))
    }
}

/// May `table` be joined to `group` before the next table, which no column connects to `group`?
///
/// Yes if any two rows of `group` and the next table have at most one match in `table`, so that all
/// steps from then on have at most the rows that they would have without it. The step in between
/// must not have more than the product of `group` and the next table, which has `next_rows`. The
/// keys are (column in `table`, column in the other).
pub(super) fn may_go_first(
    table: &[Row],
    group: &[Row],
    group_keys: Vec<JoinKey>,
    next_rows: usize,
    next_keys: &[JoinKey],
    interrupt: &Interrupt,
) -> SqlResult<bool> {
    let Some(index) = RowIndex::new(group_keys, group, interrupt)? else {
        return Ok(false);
    };
    let limit = group.len().saturating_mul(next_rows);
    let mut found = 0;
    let mut seen = HashSet::new();
    for row in table {
        interrupt.tick()?;
        let matches = index.matches(row).len();
        found += matches;
        if found > limit {
            return Ok(false);
        }
        let keys = index.columns.iter().chain(next_keys);
        if matches > 0
            && let Some(key) = row_key(keys.map(|(t, _, k)| (&row[*t], k)))
            && !seen.insert(key)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The rows of some tables of `FROM a, b, c`, joined.
pub(super) struct Joined {
    pub rows: Vec<Row>,
    /// Each table, and where its columns start.
    pub at: Vec<(usize, usize)>,
    pub width: usize,
    /// Columns with the number of the row among those of one or more tables, after the first of
    /// these tables. Only there once a table was joined early.
    pub numbers: Vec<(usize, usize)>,
}

impl Joined {
    pub fn new(table: usize, width: usize, rows: Vec<Row>) -> Self {
        Self {
            rows,
            at: vec![(table, 0)],
            width,
            numbers: Vec::new(),
        }
    }

    pub fn number_rows(&mut self) {
        for (i, row) in self.rows.iter_mut().enumerate() {
            row.push(Value::Int64(i as i64));
        }
        self.numbers.push((self.at[0].0, self.width));
        self.width += 1;
    }

    /// The same with the columns of `right`, for `rows` that have them.
    pub fn with(mut self, right: &Self, rows: Vec<Row>) -> Self {
        let moved = |(table, column): &(usize, usize)| (*table, self.width + column);
        self.at.extend(right.at.iter().map(moved));
        self.numbers.extend(right.numbers.iter().map(moved));
        self.width += right.width;
        self.rows = rows;
        self
    }

    /// The rows as if joined from left to right. `widths` has the number of columns of each table.
    pub fn into_rows(mut self, widths: &[usize], interrupt: &Interrupt) -> SqlResult<Vec<Row>> {
        if self.numbers.is_empty() {
            return Ok(self.rows);
        }
        self.at.sort_unstable();
        self.numbers.sort_unstable();
        // Unlike a sort, this can be interrupted.
        let mut sorted = BTreeMap::new();
        for mut row in self.rows {
            interrupt.tick()?;
            let numbers: Vec<i64> = (self.numbers.iter())
                .filter_map(|(_, column)| row[*column].as_i64().ok().flatten())
                .collect();
            let mut out = Vec::with_capacity(self.width);
            for &(table, start) in &self.at {
                let columns = &mut row[start..start + widths[table]];
                out.extend(
                    columns
                        .iter_mut()
                        .map(|v| std::mem::replace(v, Value::Null)),
                );
            }
            sorted.insert(numbers, out);
        }
        Ok(sorted.into_values().collect())
    }
}

/// `None` if a value is NULL, which equals nothing.
///
/// The key of a single column is not in a list, which would take an allocation for each row. All
/// keys of an index have the same columns, so an array can't be mistaken for several of them.
pub(super) fn row_key<'v>(
    values: impl Iterator<Item = (&'v Value, &'v JoinKeys)>,
) -> Option<HashableValue> {
    let mut keys = values.map(|(v, keys)| (!v.is_null()).then(|| keys.key(v)));
    let first = keys.next()??;
    let Some(second) = keys.next() else {
        return Some(first);
    };
    let mut list = vec![first, second?];
    for key in keys {
        list.push(key?);
    }
    Some(HashableValue::List(list))
}

/// The `AND`ed conditions of a `WHERE`, to leave out rows before a join.
///
/// `WHERE` itself still runs on the joined rows and has the last word. So an error here just keeps
/// the row.
pub(super) struct EarlyWhere<'a> {
    pub sel: &'a SelectStmt,
    pub conjuncts: Vec<Cow<'a, Expr>>,
    /// See [`on_one_table`]. The join itself checks them as well.
    pub of_joins: Vec<Cow<'a, Expr>>,
    /// Rows of the enclosing queries
    pub outer: Arc<Vec<OuterRow>>,
    pub params: &'a [Value],
    /// Joined rows have to come in the order of the tables, from left to right.
    pub keeps_order: bool,
    /// What reading the other tables may cost, if this is only a try. See [`super::ordered_join::FirstRows`].
    pub budget: Option<&'a ReadBudget>,
}

/// The tables of a `FROM` list, with those of `(b JOIN c ON ..)` in place of the group.
pub(super) fn tables_with_groups<'a>(
    from: &'a [TableFactor],
    joins: &'a [Join],
) -> Vec<&'a TableFactor> {
    let factors = from.iter().chain(joins.iter().map(|j| &j.right));
    (factors.flat_map(|f| match f.as_joins() {
        Some((from, joins)) => tables_with_groups(from, joins),
        None => vec![f],
    }))
    .collect()
}

impl Session {
    /// `a, b JOIN c ON ..` for `a, (b JOIN c ON ..)`, which is faster. Only if no `ON` in the
    /// parentheses has a name that `a` has as well: there it means something else.
    pub(super) fn open_groups<'s>(
        &self,
        sel: &'s SelectStmt,
        ctes: &CteMap,
    ) -> Cow<'s, SelectStmt> {
        let mut sel = Cow::Borrowed(sel);
        let mut i = 0;
        while let Some(join) = sel.joins.get(i) {
            if let (JoinType::Cross, Some(([first], own))) = (join.join_type, join.right.as_joins())
                && self.can_open(&sel, i, (first, own), ctes)
            {
                let first = Join {
                    right: first.clone(),
                    ..join.clone()
                };
                let own: Vec<Join> = std::iter::once(first).chain(own.iter().cloned()).collect();
                sel.to_mut().joins.splice(i..=i, own);
            }
            i += 1;
        }
        sel
    }

    /// Do the joins `own` of a group in place of the join `i` mean the same without parentheses?
    fn can_open(
        &self,
        sel: &SelectStmt,
        i: usize,
        (first, own): (&TableFactor, &[Join]),
        ctes: &CteMap,
    ) -> bool {
        let is_plain = |j: &Join| {
            matches!(
                j.join_type,
                JoinType::Inner | JoinType::Left | JoinType::Cross
            ) && !j.has_using()
                && !is_lateral(&j.right)
        };
        if is_lateral(first) || !own.iter().all(is_plain) {
            return false;
        }
        let mut names = Vec::new();
        for on in own.iter().filter_map(|j| j.on.as_ref()) {
            for_each_column(on, &mut |table, name| {
                names.push((table.map(str::to_string), name.to_string()));
            });
            let mut subqueries = Vec::new();
            add_subqueries(on, &mut subqueries);
            for q in subqueries {
                let Some(outer) = self.outer_names(q, ctes) else {
                    return false;
                };
                names.extend(outer);
            }
        }
        let Some(before) = self.columns_of_tables(&sel.from, &sel.joins[..i], ctes) else {
            return false;
        };
        // Without an alias, a function has its own name in PostgreSQL. A subquery has none.
        let tables = tables_with_groups(&sel.from, &sel.joins[..i]);
        let functions = tables.iter().filter_map(|t| match t {
            TableFactor::GenerateSeries { alias: None, .. } => Some("generate_series"),
            TableFactor::Unnest { alias: None, .. } => Some("unnest"),
            _ => None,
        });
        let functions: Vec<&str> = functions.collect();
        !names.iter().any(|(table, name)| {
            // A name without a table can also be that of a table, for its row.
            let of = table.as_ref().unwrap_or(name);
            let is_plain = table.is_none();
            (is_plain && crate::ctid::is_system_column(name))
                || functions.iter().any(|f| f.eq_ignore_ascii_case(of))
                || before.iter().any(|(t, column)| {
                    t.as_ref().is_some_and(|t| t.eq_ignore_ascii_case(of))
                        || (is_plain && column.eq_ignore_ascii_case(name))
                })
        })
    }
}

/// The outermost subqueries in `expr`.
fn add_subqueries<'e>(expr: &'e Expr, found: &mut Vec<&'e Query>) {
    if let Expr::Subquery(q)
    | Expr::Exists { subquery: q, .. }
    | Expr::InSubquery { subquery: q, .. } = expr
    {
        found.push(q);
    }
    for_each_child(expr, &mut |e| add_subqueries(e, found));
}

/// Does the condition `on` of the join with the table at `place` name one that comes later? `ON` does not
/// see that one, so it means a table of an enclosing query.
pub(super) fn names_later_table(on: &Expr, sel: &SelectStmt, place: usize) -> bool {
    let mut found = false;
    for_each_column(on, &mut |table, _| {
        let mut later = sel.joins[place..].iter();
        found |= table.is_some_and(|t| later.any(|j| may_be_named(&j.right, t)));
    });
    found
}

/// The conditions in `ON` that need only one table, like `a.x = 1` in
/// `a JOIN b ON b.id = a.id AND a.x = 1`. They hold for every row of the result, like `WHERE`.
///
/// Not those with a column without a table, which can be of any.
pub(crate) fn on_one_table(sel: &SelectStmt) -> Vec<&Expr> {
    let mut found = Vec::new();
    // RIGHT and FULL joins make up rows that no condition before them holds for.
    let makes_rows = |j: &Join| matches!(j.join_type, JoinType::Right | JoinType::Full);
    if sel.from.len() != 1 || sel.joins.iter().any(makes_rows) {
        return found;
    }
    let place_of = |name: &str| {
        let tables = (sel.from.iter()).chain(sel.joins.iter().map(|j| &j.right));
        let mut named = (tables.enumerate()).filter(|(_, t)| may_be_named(t, name));
        (named.next().map(|(place, _)| place), named.next().is_some())
    };
    for (i, join) in sel.joins.iter().enumerate() {
        let Some(on) = join
            .on
            .as_ref()
            .filter(|_| join.join_type == JoinType::Inner)
        else {
            continue;
        };
        let mut conjuncts = Vec::new();
        split_and_conjuncts(on, &mut conjuncts);
        conjuncts.retain(|c| {
            let (mut place, mut is_clear) = (None, true);
            for_each_column(c, &mut |table, _| match table.map(place_of) {
                Some((Some(p), false)) if place.is_none_or(|other| other == p) => place = Some(p),
                // A column of an enclosing query.
                Some((None, _)) => {}
                _ => is_clear = false,
            });
            // A LEFT join may have no row of its table.
            let is_optional = |p: usize| p > 0 && sel.joins[p - 1].join_type == JoinType::Left;
            is_clear
                && place.is_some_and(|p| !is_optional(p))
                && !names_later_table(c, sel, i + 1)
                && !contains_volatile(c)
        });
        found.append(&mut conjuncts);
    }
    found
}

impl EarlyWhere<'_> {
    /// All conditions. Those of joins come last.
    pub fn all(&self) -> impl Iterator<Item = &Expr> {
        (self.conjuncts.iter().chain(&self.of_joins)).map(|c| &**c)
    }

    /// `used`, which is for the conditions of `WHERE`, for all of them.
    pub fn used_of_all(&self, used: &[bool]) -> Vec<bool> {
        let of_joins = std::iter::repeat_n(false, self.of_joins.len());
        used.iter().copied().chain(of_joins).collect()
    }

    /// How to read one of the tables if it is read through an index.
    pub fn scan_mode(&self) -> ScanMode {
        match self.keeps_order {
            true => ScanMode::TableOrder,
            false => ScanMode::Any,
        }
    }

    /// `expr` with the values of enclosing queries, if it needs no columns other than `names`.
    pub fn compile<'s>(
        &'s self,
        expr: &Expr,
        names: &Bindings,
        reads: &OuterReads<'s>,
    ) -> Option<CompiledExpr> {
        if self.outer.is_empty() {
            return compile_expr(expr, names, self.params);
        }
        let mut expr = expr.clone();
        self.bind_outer_columns(&mut expr, reads);
        compile_expr(&expr, names, self.params)
    }

    /// Like `compile`, for an expression that still has to be resolved.
    pub fn bind<'s>(
        &'s self,
        expr: &Expr,
        names: &Bindings,
        reads: &OuterReads<'s>,
    ) -> Option<Expr> {
        let mut expr = expr.clone();
        if !self.outer.is_empty() {
            self.bind_outer_columns(&mut expr, reads);
        }
        compile_expr(&expr, names, self.params)
            .is_some()
            .then_some(expr)
    }

    /// Replace columns of enclosing queries by their values. Only names like `posts.id`, where
    /// `posts` is no table of the query: any other name may be a column of one of those.
    fn bind_outer_columns<'s>(&'s self, expr: &mut Expr, reads: &OuterReads<'s>) {
        if let Expr::CompoundIdent(parts) = expr {
            let sel = self.sel;
            let mut tables = sel.from.iter().chain(sel.joins.iter().map(|j| &j.right));
            if let [qual, col] = parts.as_slice()
                && !tables.any(|t| may_be_named(t, qual))
                && let Some(value) = reads.value(&self.outer, Some(qual), col)
            {
                *expr = Expr::Literal(value);
            }
            return;
        }
        for_each_child_mut(expr, &mut |e| self.bind_outer_columns(e, reads));
    }

    /// The conditions, other than those in `used`, that only need the last `width` columns of
    /// `names`. `used` can leave out those of joins.
    pub fn on_last(
        &self,
        names: &Bindings,
        width: usize,
        used: &[bool],
    ) -> impl Iterator<Item = &Expr> {
        self.on_last_indexed(names, width, used).map(|(_, c)| c)
    }

    /// Like [`Self::on_last`], with each condition's index in [`Self::all`].
    pub fn on_last_indexed(
        &self,
        names: &Bindings,
        width: usize,
        used: &[bool],
    ) -> impl Iterator<Item = (usize, &Expr)> {
        let is_on_last = move |&(_, c): &(usize, &Expr)| {
            let reads = OuterReads::default();
            let compiled = self.compile(c, names, &reads);
            // This only looks at the names.
            reads.not_used();
            compiled.is_some_and(|c| {
                let mut used = vec![false; names.len()];
                c.mark_cols(&mut used);
                !used[..names.len() - width].contains(&true)
            })
        };
        (self.all().zip(used.iter().chain(std::iter::repeat(&false))))
            .enumerate()
            .filter(|(_, (_, used))| !**used)
            .map(|(i, (c, _))| (i, c))
            .filter(is_on_last)
    }
}

/// Conditions on one table.
#[derive(Default)]
pub(super) struct EarlyFilter<'a> {
    own: Vec<(CompiledExpr, Option<usize>)>,
    /// Those with outer values in them.
    by_outer: Vec<(CompiledExpr, Option<usize>)>,
    pub outer_reads: OuterReads<'a>,
}

impl<'a> EarlyFilter<'a> {
    /// Returns whether it can be checked early.
    pub fn add(&mut self, early: &'a EarlyWhere<'_>, condition: &Expr, names: &Bindings) -> bool {
        self.add_indexed(early, condition, names, None)
    }

    /// Like [`Self::add`], remembering `index` (in `EarlyWhere::conjuncts`) so callers can mark
    /// conditions that ran without error as already checked.
    pub fn add_indexed(
        &mut self,
        early: &'a EarlyWhere<'_>,
        condition: &Expr,
        names: &Bindings,
        index: Option<usize>,
    ) -> bool {
        let reads = OuterReads::default();
        match early.compile(condition, names, &reads) {
            None => {
                reads.not_used();
                return false;
            }
            Some(c) if reads.is_empty() => self.own.push((c, index)),
            Some(c) => {
                self.by_outer.push((c, index));
                self.outer_reads.add(reads);
            }
        }
        true
    }

    /// Drop the rows that fail without any outer value.
    pub fn keep_own(&self, rows: &mut Vec<Row>, interrupt: &Interrupt) -> SqlResult<()> {
        keep_rows_checked(rows, &self.own, interrupt, None)
    }

    /// Like [`Self::keep_own`], recording each indexed condition that succeeded on every kept row.
    pub fn keep_own_checked(
        &self,
        rows: &mut Vec<Row>,
        interrupt: &Interrupt,
        checked: &mut Vec<usize>,
    ) -> SqlResult<()> {
        keep_rows_checked(rows, &self.own, interrupt, Some(checked))
    }

    /// Of the rows that are left, drop those that fail because of outer values.
    pub fn keep_by_outer(self, rows: &mut Vec<Row>, interrupt: &Interrupt) -> SqlResult<()> {
        self.keep_by_outer_checked(rows, interrupt, None)
    }

    /// Like [`Self::keep_by_outer`], recording each indexed condition that succeeded on every kept
    /// row.
    pub fn keep_by_outer_checked(
        self,
        rows: &mut Vec<Row>,
        interrupt: &Interrupt,
        checked: Option<&mut Vec<usize>>,
    ) -> SqlResult<()> {
        if rows.is_empty() {
            self.outer_reads.not_used();
            return Ok(());
        }
        keep_rows_checked(rows, &self.by_outer, interrupt, checked)?;
        self.outer_reads.chose_rows();
        Ok(())
    }
}

/// Drop the rows that do not meet `preds`. When `checked` is `Some`, records each predicate's
/// conjunct index that evaluated without error on every row (so `WHERE` need not re-run it).
fn keep_rows_checked(
    rows: &mut Vec<Row>,
    preds: &[(CompiledExpr, Option<usize>)],
    interrupt: &Interrupt,
    checked: Option<&mut Vec<usize>>,
) -> SqlResult<()> {
    if preds.is_empty() {
        return Ok(());
    }
    let mut res = Ok(());
    let mut had_err = checked.as_ref().map(|_| vec![false; preds.len()]);
    rows.retain(|row| {
        if res.is_ok() {
            res = interrupt.tick();
        }
        if res.is_err() {
            return true;
        }
        for (i, (p, _)) in preds.iter().enumerate() {
            match p.eval_bool(row) {
                Ok(true) => {}
                Ok(false) => return false,
                Err(e) if e.is_needs_offload() => {
                    res = Err(e);
                    return true;
                }
                Err(_) => {
                    if let Some(errs) = &mut had_err {
                        errs[i] = true;
                    } else {
                        return true;
                    }
                }
            }
        }
        true
    });
    res?;
    if let (Some(checked), Some(had_err)) = (checked, had_err) {
        for ((_, index), err) in preds.iter().zip(had_err) {
            if !err && let Some(index) = *index {
                checked.push(index);
            }
        }
    }
    Ok(())
}

/// A cast of a constant, which has the same value for every row.
pub(super) fn is_constant_cast(expr: &Expr) -> bool {
    let constant = |e: &Expr| matches!(e, Expr::Literal(_) | Expr::Param(_)) || is_constant_cast(e);
    match expr {
        Expr::Cast { expr, .. } => constant(expr),
        Expr::ArrayLiteral(items) => items.iter().all(constant),
        Expr::Function { name, args, .. } => {
            matches!(
                name.as_str(),
                "__kvist_regclass"
                    | "__kvist_regclass_oid"
                    | "__kvist_regclass_array"
                    | "__kvist_regproc"
                    | "__kvist_regproc_oid"
                    | "__kvist_regproc_array"
                    | "__kvist_regprocedure"
                    | "__kvist_regprocedure_oid"
                    | "__kvist_regprocedure_array"
                    | "__kvist_regtype"
                    | "__kvist_regtype_array"
                    | "__kvist_regnamespace"
                    | "__kvist_regnamespace_array"
                    | "__kvist_regrole"
                    | "__kvist_regrole_array"
                    | "__kvist_regconfig"
                    | "__kvist_regconfig_array"
                    | "__kvist_regdictionary"
                    | "__kvist_regdictionary_array"
                    | "__kvist_regoper"
                    | "__kvist_regoper_array"
                    | "__kvist_regoperator"
                    | "__kvist_regoperator_array"
                    | "__kvist_regcollation"
                    | "__kvist_regcollation_array"
            ) && args.iter().all(constant)
        }
        _ => false,
    }
}

/// The pairs of columns that `WHERE` wants to be equal, after the number of the condition.
pub(super) fn equal_columns(
    early: &EarlyWhere<'_>,
    names: &Bindings,
) -> Vec<(usize, usize, usize)> {
    (early.conjuncts.iter().enumerate())
        .filter_map(|(i, c)| match c.as_ref() {
            Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } => Some((i, column_of(left, names)?, column_of(right, names)?)),
            _ => None,
        })
        .collect()
}

/// The tables of `left` that `edges` connect to one of `group`.
pub(super) fn connected(edges: &[(usize, usize)], group: &[usize], left: &[usize]) -> Vec<usize> {
    let is_connected = |t: &usize| {
        (edges.iter()).any(|(a, b)| (a == t && group.contains(b)) || (b == t && group.contains(a)))
    };
    left.iter().copied().filter(is_connected).collect()
}

/// Result of cost-based inner-join reordering on the leading contiguous `INNER JOIN` block.
pub(super) struct ReorderedJoins {
    pub sel: SelectStmt,
    /// Original index (in `0..order.len()`) placed at each position of the reordered prefix.
    pub order: Vec<usize>,
    /// Column count of each original table `0..order.len()`, for restoring `SELECT *` order.
    pub orig_widths: Vec<usize>,
}

/// Restore `(col_bindings, col_types, rows)` column order for the leading reordered inner-join
/// prefix back to original `FROM` order (used when `SELECT *` is present).
pub(super) fn restore_reordered_columns(
    meta: &ReorderedJoins,
    bindings: &mut [(Option<String>, String)],
    types: &mut [DataType],
    rows: &mut [Vec<Value>],
) {
    let n = meta.order.len();
    let mut new_offsets = vec![0usize; n];
    let mut off = 0usize;
    for &orig in &meta.order {
        new_offsets[orig] = off;
        off += meta.orig_widths[orig];
    }
    let prefix_width = off;
    if bindings.len() < prefix_width || types.len() < prefix_width {
        return;
    }
    let mut perm = Vec::with_capacity(prefix_width);
    for (orig, &w) in meta.orig_widths.iter().enumerate() {
        let start = new_offsets[orig];
        perm.extend(start..start + w);
    }
    let orig_bindings: Vec<_> = perm.iter().map(|&i| bindings[i].clone()).collect();
    let orig_types: Vec<_> = perm.iter().map(|&i| types[i].clone()).collect();
    bindings[..prefix_width].clone_from_slice(&orig_bindings);
    types[..prefix_width].clone_from_slice(&orig_types);
    for row in rows {
        if row.len() >= prefix_width {
            let reordered: Vec<Value> = perm.iter().map(|&i| row[i].clone()).collect();
            for (dst, val) in row[..prefix_width].iter_mut().zip(reordered) {
                *dst = val;
            }
        }
    }
}

/// Resolve a column expression (`a.col` or unambiguous `col`) to its table index in `0..tables.len()`.
fn resolve_inner_block_col(
    expr: &Expr,
    tables: &[(&str, Arc<TableSchema>)],
    allow_unqualified: bool,
) -> Option<usize> {
    match expr {
        Expr::CompoundIdent(parts) if parts.len() == 2 => {
            let (qual, col) = (&parts[0], &parts[1]);
            tables
                .iter()
                .position(|(q, t)| q.eq_ignore_ascii_case(qual) && t.col_index(col).is_some())
        }
        Expr::Identifier(col) if allow_unqualified => {
            let mut found = None;
            for (idx, (_, t)) in tables.iter().enumerate() {
                if t.col_index(col).is_some() {
                    if found.is_some() {
                        return None;
                    }
                    found = Some(idx);
                }
            }
            found
        }
        _ => None,
    }
}

/// Bitmask of tables in `0..tables.len()` referenced by `expr`. Returns `None` if any column
/// reference is ambiguous, schema-qualified (>2 parts), or refers to a table outside the block.
fn inner_block_table_mask(
    expr: &Expr,
    tables: &[(&str, Arc<TableSchema>)],
    allow_unqualified: bool,
) -> Option<u64> {
    let mut mask = 0u64;
    let mut ok = true;
    for_each_name(expr, &mut |parts| {
        if !ok {
            return;
        }
        match parts {
            [name] => {
                if !allow_unqualified {
                    ok = false;
                    return;
                }
                let mut found = None;
                for (idx, (q, t)) in tables.iter().enumerate() {
                    if t.col_index(name).is_some() || q.eq_ignore_ascii_case(name) {
                        if found.is_some() {
                            ok = false;
                            return;
                        }
                        found = Some(idx);
                    }
                }
                match found {
                    Some(idx) => mask |= 1u64 << idx,
                    None => ok = false,
                }
            }
            [qual, col] => {
                if let Some(idx) = tables.iter().position(|(q, t)| {
                    q.eq_ignore_ascii_case(qual) && (col == "*" || t.col_index(col).is_some())
                }) {
                    mask |= 1u64 << idx;
                } else {
                    ok = false;
                }
            }
            _ => ok = false,
        }
    });
    ok.then_some(mask)
}

/// True if `expr` only uses infallible operators (column comparisons, logical connectives,
/// literals/params, `BETWEEN`, `IN`, `IS [NOT] NULL`) so reordering `ON` clauses cannot introduce
/// runtime errors (such as division by zero or invalid casts) on rows eliminated by another join.
fn is_infallible_on_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdent(_) | Expr::Literal(_) | Expr::Param(_) => true,
        Expr::Binary { left, op, right } => {
            matches!(
                op,
                BinaryOp::And
                    | BinaryOp::Or
                    | BinaryOp::Eq
                    | BinaryOp::Neq
                    | BinaryOp::Lt
                    | BinaryOp::Lte
                    | BinaryOp::Gt
                    | BinaryOp::Gte
            ) && is_infallible_on_expr(left)
                && is_infallible_on_expr(right)
        }
        Expr::Unary {
            op: crate::ast::UnaryOp::Not,
            expr,
        }
        | Expr::IsNull { expr, .. } => is_infallible_on_expr(expr),
        Expr::Between {
            expr, low, high, ..
        } => {
            is_infallible_on_expr(expr) && is_infallible_on_expr(low) && is_infallible_on_expr(high)
        }
        Expr::InList { expr, list, .. } => {
            is_infallible_on_expr(expr) && list.iter().all(is_infallible_on_expr)
        }
        _ => false,
    }
}

impl Session {
    /// Reorder the leading contiguous `INNER JOIN` block of `sel` by estimated post-filter
    /// cardinality when at least one table in the block has persisted `TableStats`.
    ///
    /// Strictly preserves outer-join (`LEFT`/`RIGHT`/`FULL`) boundaries, `USING`/`NATURAL`,
    /// `LATERAL`, volatile/fallible functions, subqueries, and unanalyzed-table behavior (returns
    /// `None` immediately when no table in the block has `TableStats`).
    #[inline(never)]
    pub(super) fn reorder_inner_joins(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Box<ReorderedJoins>>> {
        if sel.from.len() != 1
            || sel.joins.is_empty()
            || sel.joins.iter().any(|j| j.has_using() || j.natural)
            || self.as_written.get()
            || self.keep_table_order.get()
            || self.needs_ctid.get()
            || self.is_tracking_reads()
            || !self.transitions.borrow().is_empty()
            || !self.outer().is_empty()
        {
            return Ok(None);
        }

        // Count the leading contiguous plain `INNER JOIN` prefix.
        let inner_joins = sel
            .joins
            .iter()
            .take_while(|j| {
                j.join_type == JoinType::Inner
                    && !j.natural
                    && !j.has_using()
                    && !is_lateral(&j.right)
                    && j.on.is_some()
            })
            .count();
        let n = 1 + inner_joins;
        if n < 2 || n > u64::BITS as usize {
            return Ok(None);
        }

        // Zero-allocation fast pre-check: check O(1) cached table stats first so unanalyzed joins
        // exit immediately with zero heap allocations and zero `is_view` / `rls_enforced` lookups!
        let factor_at = |i: usize| -> &TableFactor {
            if i == 0 {
                &sel.from[0]
            } else {
                &sel.joins[i - 1].right
            }
        };
        if n == 2 {
            let (
                TableFactor::Table {
                    schema: s0,
                    name: n0,
                    as_of: None,
                    alias: a0,
                },
                TableFactor::Table {
                    schema: s1,
                    name: n1,
                    as_of: None,
                    alias: a1,
                },
            ) = (factor_at(0), factor_at(1))
            else {
                return Ok(None);
            };
            let (s0, s1) = (s0.as_deref(), s1.as_deref());
            if super::is_system_name(s0, n0)
                || super::is_system_name(s1, n1)
                || (s0.is_none() && ctes.contains_key(&n0.to_ascii_lowercase()))
                || (s1.is_none() && ctes.contains_key(&n1.to_ascii_lowercase()))
            {
                return Ok(None);
            }
            if self.fast_two_table_join_stays_in_order(
                sel,
                (s0, n0, a0.as_deref()),
                (s1, n1, a1.as_deref()),
                params,
            ) {
                return Ok(None);
            }
            let Some(t0) = self.resolve_table_cached(s0, n0)? else {
                return Ok(None);
            };
            let Some(t1) = self.resolve_table_cached(s1, n1)? else {
                return Ok(None);
            };
            if t0.is_unpopulated_matview() || t1.is_unpopulated_matview() {
                return Ok(None);
            }
            let st0 = self
                .load_table_stats_cached(t0.id)?
                .filter(|s| s.row_count > 0);
            let st1 = self
                .load_table_stats_cached(t1.id)?
                .filter(|s| s.row_count > 0);
            if st0.is_none() && st1.is_none() {
                return Ok(None);
            }
        } else {
            let mut any_analyzed = false;
            for i in 0..n {
                let TableFactor::Table {
                    schema,
                    name,
                    as_of: None,
                    ..
                } = factor_at(i)
                else {
                    return Ok(None);
                };
                let schema_ref = schema.as_deref();
                if super::is_system_name(schema_ref, name)
                    || schema_ref.is_none() && ctes.contains_key(&name.to_ascii_lowercase())
                {
                    return Ok(None);
                }
                let Some(table) = self.resolve_table_cached(schema_ref, name)? else {
                    return Ok(None);
                };
                if table.is_unpopulated_matview() {
                    return Ok(None);
                }
                if !any_analyzed
                    && self
                        .load_table_stats_cached(table.id)?
                        .is_some_and(|s| s.row_count > 0)
                {
                    any_analyzed = true;
                }
            }
            if !any_analyzed {
                return Ok(None);
            }
        }

        let all_factors = || sel.from.iter().chain(sel.joins.iter().map(|j| &j.right));
        let factors: Vec<&TableFactor> = (0..n).map(factor_at).collect();
        let mut tables: Vec<(&str, Arc<TableSchema>)> = Vec::with_capacity(n);
        let mut all_stats = Vec::with_capacity(n);
        let mut raw_refs: Vec<(Option<&str>, &str)> = Vec::with_capacity(n);
        for &factor in &factors {
            let TableFactor::Table {
                schema,
                name,
                as_of: None,
                alias,
            } = factor
            else {
                return Ok(None);
            };
            let schema_ref = schema.as_deref();
            let Some(table) = self.resolve_table_cached(schema_ref, name)? else {
                return Ok(None);
            };
            let qual = alias.as_deref().unwrap_or(name);
            if all_factors().filter(|f| may_be_named(f, qual)).count() != 1 {
                return Ok(None);
            }
            let stats = self
                .load_table_stats_cached(table.id)?
                .filter(|s| s.row_count > 0);
            all_stats.push(stats);
            raw_refs.push((schema_ref, name));
            tables.push((qual, table));
        }

        // Never reorder across volatile/fallible expressions or subqueries in ON/WHERE.
        for j in &sel.joins[..inner_joins] {
            let Some(on) = &j.on else {
                return Ok(None);
            };
            if contains_volatile(on) || contains_subquery(on) || !is_infallible_on_expr(on) {
                return Ok(None);
            }
        }
        if let Some(wc) = &sel.where_clause
            && contains_volatile(wc)
        {
            return Ok(None);
        }

        let has_trailing = inner_joins < sel.joins.len();
        let has_later_right_or_full = sel.joins[inner_joins..]
            .iter()
            .any(|j| matches!(j.join_type, JoinType::Right | JoinType::Full));

        // Collect all ON conjuncts from the inner block and build the join connectivity graph.
        // Strictly scope each `joins[ji].on` to tables `0..=(ji + 1)` so invalid forward
        // references are never silently masked by reordering!
        let mut on_preds: Vec<(u64, &Expr)> = Vec::new();
        let mut edges: Vec<(usize, usize)> = Vec::new();
        let mut table_filters: Vec<Vec<&Expr>> = vec![Vec::new(); n];

        for (ji, j) in sel.joins[..inner_joins].iter().enumerate() {
            let visible = &tables[..=ji + 1];
            let mut conjuncts = Vec::new();
            if let Some(on) = &j.on {
                split_and_conjuncts(on, &mut conjuncts);
            }
            for c in conjuncts {
                let Some(mask) = inner_block_table_mask(c, visible, true) else {
                    return Ok(None);
                };
                on_preds.push((mask, c));
                if mask.count_ones() == 1 {
                    let t = mask.trailing_zeros() as usize;
                    table_filters[t].push(c);
                } else if let Expr::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } = c
                    && let (Some(a), Some(b)) = (
                        resolve_inner_block_col(left, visible, true),
                        resolve_inner_block_col(right, visible, true),
                    )
                    && a != b
                {
                    edges.push((a, b));
                }
            }
        }

        // Include WHERE single-table filters and equi-join edges only when no later RIGHT/FULL
        // join exists (a later RIGHT/FULL join can NULL-pad the inner block before WHERE runs).
        if !has_later_right_or_full && let Some(wc) = &sel.where_clause {
            let mut where_conjuncts = Vec::new();
            split_and_conjuncts(wc, &mut where_conjuncts);
            let allow_unqual = !has_trailing;
            for c in where_conjuncts {
                if let Some(mask) = inner_block_table_mask(c, &tables, allow_unqual) {
                    if mask.count_ones() == 1 {
                        let t = mask.trailing_zeros() as usize;
                        table_filters[t].push(c);
                    } else if let Expr::Binary {
                        left,
                        op: BinaryOp::Eq,
                        right,
                    } = c
                        && let (Some(a), Some(b)) = (
                            resolve_inner_block_col(left, &tables, allow_unqual),
                            resolve_inner_block_col(right, &tables, allow_unqual),
                        )
                        && a != b
                    {
                        edges.push((a, b));
                    }
                }
            }
        }

        // Estimate post-filter cardinality for each table in the leading inner-join block.
        let env = RowEnv::empty(params, &self.branch);
        let mut est_rows = Vec::with_capacity(n);
        for t in 0..n {
            let est = if let Some(stats) = &all_stats[t] {
                let (qual, ref table) = tables[t];
                let sel_frac = stats.estimate_conjuncts_selectivity(
                    table,
                    Some(qual),
                    &table_filters[t],
                    &env,
                );
                stats.estimate_rows(sel_frac)
            } else {
                (self.rough_rows(&tables[t].1)? as f64).max(1.0)
            };
            est_rows.push(est);
        }

        // Pick the driving table with the lowest estimated post-filter cardinality.
        // Require a clear margin (>10% smaller) before moving away from table 0 to avoid churn.
        let best_start = (0..n)
            .min_by(|&a, &b| est_rows[a].total_cmp(&est_rows[b]).then_with(|| a.cmp(&b)))
            .unwrap_or(0);
        let start = if best_start != 0 && est_rows[best_start] < est_rows[0] * 0.9 {
            best_start
        } else {
            0
        };

        // Greedy connected join order: always prefer tables connected by an equi-join edge to the
        // already-joined set so we never introduce an unnecessary Cartesian product.
        let mut order = Vec::with_capacity(n);
        order.push(start);
        let mut chosen_mask = 1u64 << start;
        while order.len() < n {
            let remaining: Vec<usize> = (0..n)
                .filter(|&t| (chosen_mask & (1u64 << t)) == 0)
                .collect();
            let connected_next: Vec<usize> = remaining
                .iter()
                .copied()
                .filter(|&t| {
                    edges.iter().any(|&(a, b)| {
                        (a == t && (chosen_mask & (1u64 << b)) != 0)
                            || (b == t && (chosen_mask & (1u64 << a)) != 0)
                    })
                })
                .collect();
            let pool = if connected_next.is_empty() {
                &remaining
            } else {
                &connected_next
            };
            let next = pool
                .iter()
                .copied()
                .min_by(|&a, &b| est_rows[a].total_cmp(&est_rows[b]).then_with(|| a.cmp(&b)))
                .unwrap();
            order.push(next);
            chosen_mask |= 1u64 << next;
        }

        if order.iter().enumerate().all(|(i, &orig)| i == orig) {
            return Ok(None);
        }

        // Only when reordering actually changes the join order, verify views/RLS cannot shadow or
        // filter any table in the inner-join block (avoids KV view lookups on non-reordered joins!).
        for ((schema_ref, name), (_, table)) in raw_refs.iter().zip(&tables) {
            if self.is_view(*schema_ref, name)? || self.rls_enforced(table)? {
                return Ok(None);
            }
        }

        // Reconstruct `SelectStmt` with reordered leading inner-join prefix, keeping every ON
        // predicate strictly inside the inner-join block (never leaking across trailing outer joins).
        let mut new_sel = sel.clone();
        new_sel.from[0] = factors[order[0]].clone();
        let mut placed_mask = 1u64 << order[0];
        let mut used_on = vec![false; on_preds.len()];
        for step in 1..n {
            let orig_t = order[step];
            placed_mask |= 1u64 << orig_t;
            let mut step_on: Option<Expr> = None;
            for (pi, &(mask, expr)) in on_preds.iter().enumerate() {
                if !used_on[pi] && (mask & !placed_mask) == 0 {
                    used_on[pi] = true;
                    step_on = match step_on {
                        None => Some(expr.clone()),
                        Some(prev) => Some(Expr::Binary {
                            left: Box::new(prev),
                            op: BinaryOp::And,
                            right: Box::new(expr.clone()),
                        }),
                    };
                }
            }
            new_sel.joins[step - 1] = Join {
                join_type: JoinType::Inner,
                right: factors[orig_t].clone(),
                on: Some(step_on.unwrap_or(Expr::Literal(Value::Bool(true)))),
                using: Vec::new(),
                natural: false,
            };
        }
        if used_on.iter().any(|&u| !u) {
            return Ok(None);
        }

        let orig_widths = tables.iter().map(|(_, t)| t.columns.len()).collect();
        Ok(Some(Box::new(ReorderedJoins {
            sel: new_sel,
            order,
            orig_widths,
        })))
    }

    /// Rotate the leading contiguous plain `INNER JOIN` block of `sel` so that the table owning
    /// `order_by[0]` becomes `from[0]`, enabling `ordered_join`'s early-stop indexed scan when
    /// `ORDER BY` sorts by a later joined table with `LIMIT`.
    ///
    /// Returns `None` when:
    /// - `order_by` is empty or `order_by[0]` already belongs to `from[0]` (or cannot be resolved
    ///   unambiguously to a single plain table `target > 0` in the leading inner-join block),
    /// - the target column is an `Enum` (whose sort order differs from index/text order) or has no
    ///   usable ordered index (`starts_lookup_key`),
    /// - any outer-join / `USING` / `NATURAL` / `LATERAL` / volatile / fallible / view / RLS /
    ///   read-tracking / `SERIALIZABLE` / `ctid` / `SELECT *`-without-restoration guard fails,
    /// - the rotated join graph is disconnected (would introduce a Cartesian product), or
    /// - `TableStats` show a very selective filter on another table in the block (e.g. old table 0)
    ///   whose estimated post-filter rows are small enough (`<= wanted * 16` or `< target / 100`)
    ///   that filtering first and sorting is cheaper than scanning in `ORDER BY` order.
    #[inline(never)]
    pub(super) fn rotate_join_for_order_by(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
    ) -> SqlResult<Option<Box<ReorderedJoins>>> {
        if order_by.is_empty()
            || sel.from.len() != 1
            || sel.joins.is_empty()
            || sel.joins.iter().any(|j| j.has_using() || j.natural)
            || self.as_written.get()
            || self.keep_table_order.get()
            || self.needs_ctid.get()
            || self.is_tracking_reads()
            || (self.tx.as_ref()).is_some_and(|tx| tx.isolation == IsolationLevel::Serializable)
            || !self.transitions.borrow().is_empty()
            || !self.outer().is_empty()
        {
            return Ok(None);
        }
        // Reject queries with trailing RIGHT/FULL joins (which can NULL-pad the inner block and
        // are already rejected by `plan_ordered_join`).
        if sel
            .joins
            .iter()
            .any(|j| matches!(j.join_type, JoinType::Right | JoinType::Full))
        {
            return Ok(None);
        }

        // Count the leading contiguous plain `INNER JOIN` prefix.
        let inner_joins = sel
            .joins
            .iter()
            .take_while(|j| {
                j.join_type == JoinType::Inner
                    && !j.natural
                    && !j.has_using()
                    && !is_lateral(&j.right)
                    && j.on.is_some()
            })
            .count();
        let n = 1 + inner_joins;
        if n < 2 || n > u64::BITS as usize {
            return Ok(None);
        }

        let factor_at = |i: usize| -> &TableFactor {
            if i == 0 {
                &sel.from[0]
            } else {
                &sel.joins[i - 1].right
            }
        };
        let all_factors = || sel.from.iter().chain(sel.joins.iter().map(|j| &j.right));
        let factors: Vec<&TableFactor> = (0..n).map(factor_at).collect();

        // Fast zero-KV check: `order_by[0]` must be a simple column or `qual.col` that could belong
        // to a later table (`1..n`), not an arbitrary expression.
        let key_expr = &order_by[0].expr;
        if !matches!(key_expr, Expr::Identifier(_) | Expr::CompoundIdent(_)) {
            return Ok(None);
        }
        // If qualified, check fast whether the qualifier matches any factor in `1..n` before
        // touching schemas or stats (zero cost when `ORDER BY` is already on table 0 or a trailing
        // LEFT-joined table).
        if let Expr::CompoundIdent(parts) = key_expr {
            if parts.len() != 2 {
                return Ok(None);
            }
            let qual = &parts[0];
            if !factors[1..].iter().any(|f| may_be_named(f, qual)) {
                return Ok(None);
            }
        }

        let mut tables: Vec<(&str, Arc<TableSchema>)> = Vec::with_capacity(n);
        let mut raw_refs: Vec<(Option<&str>, &str)> = Vec::with_capacity(n);
        for &factor in &factors {
            let TableFactor::Table {
                schema,
                name,
                as_of: None,
                alias,
            } = factor
            else {
                return Ok(None);
            };
            let schema_ref = schema.as_deref();
            if super::is_system_name(schema_ref, name)
                || (schema_ref.is_none() && ctes.contains_key(&name.to_ascii_lowercase()))
            {
                return Ok(None);
            }
            let Some(table) = self.resolve_table_cached(schema_ref, name)? else {
                return Ok(None);
            };
            if table.is_unpopulated_matview() {
                return Ok(None);
            }
            let qual = alias.as_deref().unwrap_or(name);
            if all_factors().filter(|f| may_be_named(f, qual)).count() != 1 {
                return Ok(None);
            }
            raw_refs.push((schema_ref, name));
            tables.push((qual, table));
        }

        // Resolve `order_by[0]` strictly inside `tables` (disallowing unqualified names if trailing
        // LEFT joins exist, so an unqualified column on a trailing table is never misattributed).
        let has_trailing = inner_joins < sel.joins.len();
        let Some(target) = resolve_inner_block_col(key_expr, &tables, !has_trailing) else {
            return Ok(None);
        };
        if target == 0 {
            return Ok(None);
        }

        // Verify the target column is sortable by an index/PK on `tables[target]` and is not an
        // Enum (whose logical order differs from stored text index order).
        let target_alias = match factors[target] {
            TableFactor::Table { alias, .. } => alias.as_deref(),
            _ => None,
        };
        let Some(col_name) =
            crate::planner::extract_col_for_scan(key_expr, &tables[target].1, target_alias)
        else {
            return Ok(None);
        };
        let Some(col_idx) = tables[target].1.col_index(col_name) else {
            return Ok(None);
        };
        let col_def = &tables[target].1.columns[col_idx];
        if !crate::key_lookup::starts_lookup_key(&tables[target].1, col_idx)
            || (col_def.type_display.is_some()
                && self
                    .enum_type(col_def.type_display.as_ref(), &col_def.data_type)?
                    .is_some())
        {
            return Ok(None);
        }

        // Never reorder across volatile/fallible expressions or subqueries in ON/WHERE.
        for j in &sel.joins[..inner_joins] {
            let Some(on) = &j.on else {
                return Ok(None);
            };
            if contains_volatile(on) || contains_subquery(on) || !is_infallible_on_expr(on) {
                return Ok(None);
            }
        }
        if let Some(wc) = &sel.where_clause
            && contains_volatile(wc)
        {
            return Ok(None);
        }

        // Collect all ON conjuncts from the inner block and build the join connectivity graph.
        // Check each ON conjunct against BOTH `visible` (no invalid forward references) AND all
        // `tables` in the block (so moving a later table earlier cannot make an unqualified column
        // reference in an ON clause ambiguous with 42702).
        let mut on_preds: Vec<(u64, &Expr)> = Vec::new();
        let mut edges: Vec<(usize, usize)> = Vec::new();
        let mut table_filters: Vec<Vec<&Expr>> = vec![Vec::new(); n];

        for (ji, j) in sel.joins[..inner_joins].iter().enumerate() {
            let visible = &tables[..=ji + 1];
            let mut conjuncts = Vec::new();
            if let Some(on) = &j.on {
                split_and_conjuncts(on, &mut conjuncts);
            }
            for c in conjuncts {
                let Some(mask) = inner_block_table_mask(c, visible, true) else {
                    return Ok(None);
                };
                if inner_block_table_mask(c, &tables, true) != Some(mask) {
                    return Ok(None);
                }
                on_preds.push((mask, c));
                if mask.count_ones() == 1 {
                    let t = mask.trailing_zeros() as usize;
                    table_filters[t].push(c);
                } else if let Expr::Binary {
                    left,
                    op: BinaryOp::Eq,
                    right,
                } = c
                    && let (Some(a), Some(b)) = (
                        resolve_inner_block_col(left, visible, true),
                        resolve_inner_block_col(right, visible, true),
                    )
                    && a != b
                {
                    edges.push((a, b));
                }
            }
        }

        if let Some(wc) = &sel.where_clause {
            let mut where_conjuncts = Vec::new();
            split_and_conjuncts(wc, &mut where_conjuncts);
            let allow_unqual = !has_trailing;
            for c in where_conjuncts {
                if let Some(mask) = inner_block_table_mask(c, &tables, allow_unqual) {
                    if mask.count_ones() == 1 {
                        let t = mask.trailing_zeros() as usize;
                        table_filters[t].push(c);
                    } else if let Expr::Binary {
                        left,
                        op: BinaryOp::Eq,
                        right,
                    } = c
                        && let (Some(a), Some(b)) = (
                            resolve_inner_block_col(left, &tables, allow_unqual),
                            resolve_inner_block_col(right, &tables, allow_unqual),
                        )
                        && a != b
                    {
                        edges.push((a, b));
                    }
                }
            }
        }

        // Estimate post-filter cardinalities using persisted `TableStats` (or `rough_rows`).
        // Always guard stale stats with `rough_rows`: if a table grew dramatically after its last
        // `ANALYZE`, `raw` takes `max(stats.row_count, rough_rows)` and scales the selectivity.
        let env = RowEnv::empty(params, &self.branch);
        let mut raw_rows = Vec::with_capacity(n);
        let mut est_rows = Vec::with_capacity(n);
        for t in 0..n {
            let rough = (self.rough_rows(&tables[t].1)? as f64).max(1.0);
            let stats = self
                .load_table_stats_cached(tables[t].1.id)?
                .filter(|s| s.row_count > 0);
            let (raw, est) = if let Some(stats) = &stats {
                let (qual, ref table) = tables[t];
                let sel_frac = stats.estimate_conjuncts_selectivity(
                    table,
                    Some(qual),
                    &table_filters[t],
                    &env,
                );
                let raw = (stats.row_count as f64).max(rough);
                let est = if rough > stats.row_count as f64 * 2.0 {
                    (raw * sel_frac).max(1.0)
                } else {
                    stats.estimate_rows(sel_frac)
                };
                (raw, est)
            } else {
                (rough, rough)
            };
            raw_rows.push(raw);
            est_rows.push(est);
        }
        let max_raw = raw_rows.iter().copied().fold(0.0f64, f64::max);
        if max_raw < 1_000.0 {
            return Ok(None);
        }
        // Skip rotation if any non-target table (filtered OR unfiltered) is already small relative
        // to the target table: scanning/joining that small table and sorting is faster than walking
        // `target` in index order and probing into a tiny table. Note: independent of `LIMIT` /
        // `OFFSET` so pagination pages stay consistent.
        let tiny_threshold = 256.0f64;
        for t in 0..n {
            if t != target && est_rows[t] <= tiny_threshold && est_rows[t] * 10.0 < est_rows[target]
            {
                return Ok(None);
            }
        }

        // Build a connected join order starting from `target` (never introduce a Cartesian product).
        let mut order = Vec::with_capacity(n);
        order.push(target);
        let mut chosen_mask = 1u64 << target;
        while order.len() < n {
            let remaining: Vec<usize> = (0..n)
                .filter(|&t| (chosen_mask & (1u64 << t)) == 0)
                .collect();
            let connected_next: Vec<usize> = remaining
                .iter()
                .copied()
                .filter(|&t| {
                    edges.iter().any(|&(a, b)| {
                        (a == t && (chosen_mask & (1u64 << b)) != 0)
                            || (b == t && (chosen_mask & (1u64 << a)) != 0)
                    })
                })
                .collect();
            if connected_next.is_empty() {
                return Ok(None);
            }
            let next = connected_next
                .iter()
                .copied()
                .min_by(|&a, &b| est_rows[a].total_cmp(&est_rows[b]).then_with(|| a.cmp(&b)))
                .unwrap();
            order.push(next);
            chosen_mask |= 1u64 << next;
        }

        // Verify views and RLS cannot shadow or filter any table in the rotated block.
        for ((schema_ref, name), (_, table)) in raw_refs.iter().zip(&tables) {
            if self.is_view(*schema_ref, name)? || self.rls_enforced(table)? {
                return Ok(None);
            }
        }

        // Reconstruct `SelectStmt` with `order` in the leading inner-join prefix.
        let mut new_sel = sel.clone();
        new_sel.from[0] = factors[order[0]].clone();
        let mut placed_mask = 1u64 << order[0];
        let mut used_on = vec![false; on_preds.len()];
        for step in 1..n {
            let orig_t = order[step];
            placed_mask |= 1u64 << orig_t;
            let mut step_on: Option<Expr> = None;
            for (pi, &(mask, expr)) in on_preds.iter().enumerate() {
                if !used_on[pi] && (mask & !placed_mask) == 0 {
                    used_on[pi] = true;
                    step_on = match step_on {
                        None => Some(expr.clone()),
                        Some(prev) => Some(Expr::Binary {
                            left: Box::new(prev),
                            op: BinaryOp::And,
                            right: Box::new(expr.clone()),
                        }),
                    };
                }
            }
            new_sel.joins[step - 1] = Join {
                join_type: JoinType::Inner,
                right: factors[orig_t].clone(),
                on: Some(step_on.unwrap_or(Expr::Literal(Value::Bool(true)))),
                using: Vec::new(),
                natural: false,
            };
        }
        if used_on.iter().any(|&u| !u) {
            return Ok(None);
        }

        let orig_widths = tables.iter().map(|(_, t)| t.columns.len()).collect();
        Ok(Some(Box::new(ReorderedJoins {
            sel: new_sel,
            order,
            orig_widths,
        })))
    }
}

#[cfg(test)]
thread_local! {
    /// The most rows that a step of a comma join has built, for tests.
    pub(super) static MOST_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many values were copied into joined rows.
    pub(super) static COPIED_VALUES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many rows the last scan with a filter kept.
    pub(super) static KEPT_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock, WriteBatch};

    use super::*;
    use crate::Session;
    use crate::ast::{JoinType, SetExpr, Statement};
    use crate::catalog::{encode_row_key, load_table};
    use crate::key_filter::{KeyColumn, KeyFilter};
    use crate::numeric::PgNumeric;
    use crate::parser::parse_one;
    use crate::types::{DataType, encode_row};
    use crate::typing::comparable;
    use crate::vectorized::{joined_row, vectorized_hash_join_multi};

    fn session() -> Session {
        let io = || Arc::new(SimIo::new());
        let store =
            KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default());
        let mut s = Session::new(store.unwrap(), "main");
        s.execute_sql("SET statement_timeout = '5s'").unwrap();
        s
    }

    /// The `count(*)` that `sql` returns, and the most rows that a step of its comma join built.
    /// With this, a query joins its tables before it groups them, see `join_groups`.
    const USUAL: &str = "count(DISTINCT 1)";

    fn count(s: &mut Session, sql: &str) -> (String, usize) {
        MOST_ROWS.set(0);
        let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        (res.last().unwrap().rows[0][0].to_string(), MOST_ROWS.get())
    }

    /// Only what an `ON` could take for something else stays a group, which reads whole tables.
    #[test]
    fn joins_after_a_comma_are_opened_if_that_is_the_same() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT, x INT); CREATE TABLE b (id INT, y INT);
             CREATE TABLE c (id INT, z INT); CREATE VIEW v AS SELECT id, x FROM a;
             CREATE FUNCTION two(n INT) RETURNS TABLE (p INT, q INT) LANGUAGE sql AS 'SELECT n, n'",
        )
        .unwrap();
        for (from, joins) in [
            ("a, b JOIN c ON y = z", 2),
            ("v, b LEFT JOIN c ON y = z AND nope = 1", 2),
            ("a, (b JOIN c ON b.id = c.id)", 2),
            ("a, b JOIN c ON y = z, b d JOIN c e ON y = d.id", 3),
            ("pg_class t, pg_index i JOIN pg_type ON indexrelid = 1", 2),
            ("pg_class t, pg_index i JOIN pg_type ON relname = 'a'", 1),
            ("a, b JOIN c ON y = x", 1),
            ("v, b JOIN c ON y = x", 1),
            ("a, b JOIN c ON y = id", 1),
            ("a, b JOIN c ON a IS NULL", 1),
            ("a, b JOIN c ON y = ctid", 1),
            ("a, b JOIN c USING (id)", 1),
            ("a, b NATURAL JOIN c", 1),
            ("a, b JOIN c ON y = z NATURAL JOIN c e", 1),
            ("a NATURAL JOIN c d, b JOIN c ON y = d.z", 2),
            ("(SELECT x FROM a), b JOIN c ON y = z", 2),
            ("(SELECT x FROM a), b JOIN c ON y = x", 1),
            ("(SELECT a.x FROM a), b JOIN c ON y = a.x", 2),
            ("a, (b JOIN c ON b.id = a.id)", 1),
            ("a JOIN c d USING (id), b JOIN c ON y = d.id", 2),
            ("a JOIN b d USING (id), b JOIN c ON b.y = z", 3),
            ("generate_series(1, 2), b JOIN c ON y = z", 2),
            ("generate_series(1, 2), b JOIN c ON y = generate_series", 1),
            (
                "generate_series(1, 2), b JOIN c ON y = generate_series.n",
                1,
            ),
            ("(VALUES (1)), b JOIN c ON y = z", 2),
            ("(VALUES (1)), b JOIN c ON y = column1", 1),
            ("unnest(ARRAY[1]), b JOIN c ON y = z", 2),
            ("unnest(ARRAY[1]), b JOIN c ON y = unnest", 1),
            (
                "unnest(ARRAY[1]) WITH ORDINALITY, b JOIN c ON y = unnest.z",
                1,
            ),
            ("json_each('{}'), b JOIN c ON y = z", 2),
            ("json_each('{}'), b JOIN c ON y = value", 1),
            ("json_each('{}'), b JOIN c ON y = json_each.z", 1),
            ("two(1), b JOIN c ON y = z", 2),
            ("two(1), b JOIN c ON y = q", 1),
            ("two(1), b JOIN c ON y = two.z", 1),
            ("generate_series(1, 2) g, b JOIN c ON y = z", 2),
            ("generate_series(1, 2) y, b JOIN c ON y = z", 1),
            (
                "unnest(ARRAY[1]) WITH ORDINALITY u (p, q), b JOIN c ON y = z",
                2,
            ),
            (
                "unnest(ARRAY[1]) WITH ORDINALITY u (p, y), b JOIN c ON y = z",
                1,
            ),
            ("(SELECT id + 1 AS n FROM a) s, b JOIN c ON y = z", 2),
            ("(SELECT id + 1 AS z FROM a) s, b JOIN c ON y = z", 1),
            // Names of a subquery's own tables are not those of others.
            ("a, b JOIN c ON y = z AND z < (SELECT max(x) FROM a)", 2),
            (
                "a, b JOIN c ON y = z AND EXISTS (SELECT 1 FROM a WHERE a.x = y)",
                2,
            ),
            ("a, b JOIN c ON y = z AND b.id IN (SELECT id FROM a)", 2),
            (
                "a, (b JOIN c ON b.id = c.id AND y < (SELECT max(id) FROM a))",
                2,
            ),
            (
                "a, b JOIN c ON y = z AND EXISTS (SELECT 1 FROM b WHERE y = x)",
                1,
            ),
            (
                "a, b JOIN c ON y = z AND EXISTS (SELECT 1 FROM b WHERE y = a.x)",
                1,
            ),
            ("a, (b JOIN c ON y = z AND (SELECT (SELECT x)) = 1)", 1),
        ] {
            let sql = format!("SELECT 1 FROM {from}");
            let Statement::Query(query) = parse_one(&sql).unwrap() else {
                panic!("{sql}");
            };
            let SetExpr::Select(sel) = &query.body else {
                panic!("{sql}");
            };
            let opened = s.open_groups(sel, &CteMap::new());
            assert_eq!(opened.joins.len(), joins, "{sql}");
        }
    }

    #[test]
    fn a_date_and_a_timestamp_are_looked_up() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (day DATE); CREATE TABLE b (ts TIMESTAMPTZ);
             INSERT INTO a SELECT '2024-01-01'::date + i FROM generate_series(1, 40) i;
             INSERT INTO b SELECT ('2024-01-01'::date + i)::timestamptz FROM generate_series(1, 40) i;",
        )
        .unwrap();
        let sql = "SELECT count(*) FROM a, b WHERE a.day = b.ts";
        assert_eq!(count(&mut s, sql), ("40".into(), 40));
    }

    /// All `o` and `u` have the same tenant.
    #[test]
    fn a_column_with_few_values_does_not_multiply_the_tables() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE u (id INT, tenant INT); CREATE TABLE o (id INT, tenant INT);
             CREATE TABLE i (order_id INT, picker INT);
             INSERT INTO u SELECT i, 1 FROM generate_series(1, 10) i;
             INSERT INTO o SELECT i, 1 FROM generate_series(1, 60) i;
             INSERT INTO i SELECT i, 1 + i % 10 FROM generate_series(1, 60) i;",
        )
        .unwrap();
        let cond = "i.order_id = o.id AND o.tenant = u.tenant AND i.picker = u.id";
        for from in ["o, i, u", "u, i, o", "i, o, u", "i, u, o"] {
            let sql = format!("SELECT count(*) FROM {from} WHERE {cond}");
            assert_eq!(count(&mut s, &sql), ("60".into(), 60), "{from}");
        }
    }

    #[test]
    fn a_product_waits_for_connected_tables() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE t (id INT, t INT); CREATE TABLE i (id INT, t INT);
             INSERT INTO t SELECT i, 1 FROM generate_series(1, 30) i;
             INSERT INTO i SELECT i, 1 + i % 30 FROM generate_series(1, 60) i;",
        )
        .unwrap();
        // As in psql's `\d`. Of the two rows that `i` has for `a`, one has no `b` and is not read.
        let sql = "SELECT count(*) FROM t a, t b, i WHERE a.id = 5 AND a.id = i.t AND i.id = b.id";
        assert_eq!(count(&mut s, sql), ("1".into(), 1));
        // `a` has the same `t` as every `b`, so `a, i` is smaller than `a, b`.
        let sql = "SELECT count(*) FROM t a, i, t b
                   WHERE a.id < 4 AND i.id < 3 AND a.t = b.t AND b.id = i.id";
        assert_eq!(count(&mut s, sql), ("6".into(), 6));
        // A table of links, without a condition on what it links
        let sql = "SELECT count(*) FROM t a, t b, i WHERE a.id = i.t AND i.id = b.id";
        let (rows, most) = count(&mut s, sql);
        // Reading `i` may leave out rows without a `b`.
        assert!(rows == "30" && most <= 60, "{rows}, {most}");
    }

    /// One tenant: `c` and `t` match every row, but the few rows that `b, c` have come first.
    #[test]
    fn a_connected_table_does_not_multiply_a_later_product() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT); CREATE TABLE b (k INT);
             CREATE TABLE c (tenant INT, k INT); CREATE TABLE t (tenant INT);
             INSERT INTO a VALUES (1);
             INSERT INTO b SELECT i FROM generate_series(1, 40) i;
             INSERT INTO c SELECT 1, 30 + i FROM generate_series(1, 200) i;
             INSERT INTO t SELECT 1 FROM generate_series(1, 20) i;",
        )
        .unwrap();
        let sql = "SELECT count(*) FROM a, b, c, t
                   WHERE a.id = c.tenant AND b.k = c.k AND t.tenant = a.id";
        assert_eq!(count(&mut s, sql), ("200".into(), 200));
        // `t2` has no more rows than `a2`, but all are for the row that also has the most in `c2`.
        // From left to right, `d2` removes it before `t2` multiplies it.
        s.execute_sql(
            "CREATE TABLE a2 (id INT); CREATE TABLE b2 (x INT); CREATE TABLE c2 (a INT, k INT);
             CREATE TABLE d2 (k INT); CREATE TABLE t2 (a INT);
             INSERT INTO a2 SELECT i FROM generate_series(1, 10) i;
             INSERT INTO b2 VALUES (1), (2);
             INSERT INTO c2 SELECT 1, 0 FROM generate_series(1, 10) i;
             INSERT INTO c2 SELECT i, i FROM generate_series(2, 10) i;
             INSERT INTO d2 SELECT i FROM generate_series(2, 10) i;
             INSERT INTO t2 SELECT 1 FROM generate_series(1, 10) i;",
        )
        .unwrap();
        let sql = "SELECT count(*) FROM a2, b2, c2, d2, t2
                   WHERE a2.id = c2.a AND c2.k = d2.k AND a2.id = t2.a";
        assert_eq!(count(&mut s, sql), ("0".into(), 38));
    }

    /// How many rows each step has that joins the next of `tables` to those before.
    fn left_to_right(tables: &[Vec<[usize; 3]>], equal: &[[(usize, usize); 2]]) -> Vec<usize> {
        let mut rows: Vec<Vec<[usize; 3]>> = vec![vec![]];
        let mut sizes = Vec::new();
        for (t, table) in tables.iter().enumerate() {
            let matches = |row: &Vec<[usize; 3]>| {
                (equal.iter())
                    .filter(|[a, b]| a.0.max(b.0) == t)
                    .all(|[a, b]| row[a.0][a.1] == row[b.0][b.1])
            };
            rows = (rows.iter())
                .flat_map(|row| table.iter().map(|new| [&row[..], &[*new]].concat()))
                .filter(matches)
                .collect();
            sizes.push(rows.len());
        }
        sizes
    }

    #[test]
    fn no_step_has_more_rows_than_from_left_to_right() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut below = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed >> 20) as usize % n
        };
        let mut fewer = 0;
        for _ in 0..400 {
            let mut s = session();
            let mut tables = Vec::new();
            for t in 0..3 + below(3) {
                // Many rows share a value in some columns, few in others.
                let values = [1 + below(3), 1 + below(6), 1 + below(12)];
                let rows: Vec<[usize; 3]> =
                    (0..1 + below(8)).map(|_| values.map(&mut below)).collect();
                let list: Vec<String> = (rows.iter())
                    .map(|[x, y, z]| format!("({x}, {y}, {z})"))
                    .collect();
                let list = list.join(", ");
                s.execute_sql(&format!(
                    "CREATE TABLE t{t} (c0 INT, c1 INT, c2 INT); INSERT INTO t{t} VALUES {list}"
                ))
                .unwrap();
                tables.push(rows);
            }
            let n = tables.len();
            let names: Vec<String> = (0..n).map(|t| format!("t{t}")).collect();
            for _ in 0..4 {
                let equal: Vec<[(usize, usize); 2]> = (0..n - 1 + below(2))
                    .map(|_| {
                        let a = below(n);
                        let b = (a + 1 + below(n - 1)) % n;
                        [(a, below(3)), (b, below(3))]
                    })
                    .collect();
                let cond: Vec<String> = (equal.iter())
                    .map(|[a, b]| format!("t{}.c{} = t{}.c{}", a.0, a.1, b.0, b.1))
                    .collect();
                let (from, cond) = (names.join(", "), cond.join(" AND "));
                let sql = format!("SELECT count(*) FROM {from} WHERE {cond}");
                let sizes = left_to_right(&tables, &equal);
                let most = *sizes[1..].iter().max().unwrap();
                let (rows, steps) = count(&mut s, &sql);
                assert_eq!(rows, sizes[n - 1].to_string(), "{sql}");
                assert!(steps <= most, "{steps} rows, not {most}: {sql} {tables:?}");
                fewer += usize::from(steps < most);
            }
        }
        assert!(fewer > 100, "only {fewer} queries had a better order");
    }

    /// The key has three values, so many pairs have equal keys.
    #[test]
    fn only_columns_of_pairs_that_meet_all_conditions_are_copied() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE l (id INT, x INT); CREATE TABLE r (id INT, y INT, z INT);
             INSERT INTO l SELECT i, i FROM generate_series(1, 300) i;
             INSERT INTO r SELECT i, i + 1, 1 FROM generate_series(1, 300) i;",
        )
        .unwrap();
        let columns = [
            "l JOIN r ON l.id % 3 = r.id % 3 AND l.x + r.z = r.y + l.x - l.id",
            "l JOIN r ON l.x + r.z = r.y + l.x - l.id WHERE l.id % 3 = r.id % 3",
            "l LEFT JOIN r ON l.id % 3 = r.id % 3 AND l.x + r.z = r.y + l.x - l.id",
            "(SELECT *, id % 3 AS k FROM l) l JOIN (SELECT *, id % 3 AS k FROM r) r
             ON l.k = r.k AND l.x + r.z = r.y + l.x - l.id",
            "l, r WHERE l.x + 1 = r.y + 0",
        ]
        .map(|from| {
            COPIED_VALUES.set(0);
            let sql = format!("SELECT count(*) FROM {from}");
            let rows: usize = count(&mut s, &sql).0.parse().unwrap();
            assert_eq!(rows, 300, "{sql}");
            COPIED_VALUES.get() as f64 / 300.0
        });
        // All columns of both tables. The subqueries have one more each.
        assert_eq!(columns, [5.0, 5.0, 5.0, 7.0, 5.0]);
    }

    /// Rows of the joined table that cannot match are dropped while they are read, in every part of
    /// the table, and also those that the transaction has not committed.
    #[test]
    fn rows_without_a_match_are_left_out_of_the_scan() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE l (id INT PRIMARY KEY, k INT, t TEXT);
             CREATE TABLE r (id INT PRIMARY KEY, k INT, t TEXT, k2 INT);
             CREATE SCHEMA x; CREATE TABLE x.r (k INT);
             INSERT INTO l SELECT i, i * 100, 't' || i * 100 FROM generate_series(1, 100) i;
             INSERT INTO l VALUES (101, NULL, NULL);
             INSERT INTO r SELECT i, i, 't' || i, i % 50 FROM generate_series(1, 20000) i;
             INSERT INTO r VALUES (20001, NULL, NULL, NULL);
             INSERT INTO x.r SELECT i FROM generate_series(1, 20000) i;",
        )
        .unwrap();
        // With 100 keys in 2048 bits, 1 in 100 other rows may pass.
        let few = 100..600;
        let all = 20001..20002;
        let staged =
            "BEGIN; UPDATE r SET k = 0, t = '' WHERE id = 100; DELETE FROM r WHERE id = 200;
                      INSERT INTO r VALUES (20002, 300, 't300', 0)";
        for begin in ["", staged] {
            s.execute_sql(begin).unwrap();
            for (from, kept) in [
                ("l JOIN r ON r.k = l.k", &few),
                ("l JOIN r ON r.t = l.t", &few),
                ("l JOIN r USING (k)", &few),
                ("l JOIN r ON r.k = l.k AND r.id < l.id", &few),
                ("l JOIN r ON r.k = l.k AND r.k2 = l.id - l.id", &few),
                ("l JOIN x.r ON r.k = l.k", &few),
                ("l LEFT JOIN r ON r.k = l.k", &few),
                ("l LEFT JOIN r ON l.t = r.t AND r.id > 0", &few),
                ("l LEFT JOIN r USING (t, k)", &few),
                ("l, r WHERE r.k = l.k", &few),
                ("l a, l b, r WHERE a.id = b.id AND r.k = b.k", &few),
                ("l RIGHT JOIN r ON r.k = l.k", &all),
                ("l FULL JOIN r ON r.k = l.k", &all),
            ] {
                KEPT_ROWS.set(0);
                let sql = format!("SELECT count(*), {USUAL} FROM {from}");
                let rows = count(&mut s, &sql).0;
                let n = KEPT_ROWS.get();
                assert!(kept.contains(&n), "{n} rows: {begin} {sql}");
                // With `ctid`, all rows are read before the join.
                let sql = format!("SELECT count(*), count(r.ctid) FROM {from}");
                assert_eq!(count(&mut s, &sql).0, rows, "{begin} {sql}");
            }
        }
    }

    /// Also for conditions that are not compiled, unless the join needs the other rows.
    #[test]
    fn conditions_on_one_table_are_checked_in_its_scan() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, t TEXT, j JSONB);
             INSERT INTO a SELECT i, 'T' || i, jsonb_build_object('v', i)
             FROM generate_series(1, 5000) i;
             CREATE TABLE b (id INT PRIMARY KEY, t TEXT, j JSONB); INSERT INTO b SELECT * FROM a",
        )
        .unwrap();
        for (from, rows, kept) in [
            ("a JOIN b ON b.id = a.id WHERE lower(b.t) = 't7'", 1, 1),
            ("a JOIN b ON b.id = a.id WHERE b.j->>'v' = '7'", 1, 1),
            ("a JOIN b ON b.id = a.id AND b.t ILIKE '%t499%'", 11, 11),
            ("a, b WHERE b.id = a.id AND lower(b.t) = 't7'", 1, 1),
            ("a JOIN b ON b.id = a.id WHERE lower(a.t) = 't7'", 1, 1),
            ("a LEFT JOIN b ON b.id = a.id WHERE lower(a.t) = 't7'", 1, 1),
            // Without a match, `b.t` is NULL.
            (
                "a LEFT JOIN b ON b.id = a.id + 1 WHERE coalesce(b.t, 'T7') = 'T7'",
                2,
                4999,
            ),
            // It fails for every row, so the join has to tell whether one has a match.
            (
                "a JOIN b ON b.id = a.id + 5000 WHERE abs(b.t::int) = 7",
                0,
                5000,
            ),
        ] {
            KEPT_ROWS.set(0);
            let sql = format!("SELECT count(*), {USUAL} FROM {from}");
            assert_eq!(count(&mut s, &sql).0, rows.to_string(), "{sql}");
            // The keys of the other table may let some more rows pass.
            let n = KEPT_ROWS.get();
            assert!(n >= kept && n <= kept + kept / 50 + 100, "{n} rows: {sql}");
        }
    }

    /// Not checked again after the join, a condition does not keep a `LIMIT` from ending it.
    #[test]
    fn a_limit_ends_a_join_with_a_filter() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, k INT);
             INSERT INTO a SELECT i, 1 FROM generate_series(1, 3000) i;
             CREATE TABLE b (id INT PRIMARY KEY, k INT, t TEXT);
             INSERT INTO b SELECT i, 1, 'T' || i FROM generate_series(1, 100) i",
        )
        .unwrap();
        for filter in ["b.t > 'T'", "lower(b.t) > 't'", "b.t ILIKE 't%'"] {
            MOST_ROWS.set(0);
            let sql = format!("SELECT a.id, b.t FROM a, b WHERE b.k = a.k AND {filter} LIMIT 3");
            assert_eq!(s.execute_sql(&sql).unwrap()[0].rows.len(), 3, "{sql}");
            assert_eq!(MOST_ROWS.get(), 3, "{sql}");
        }
        // Here the join needs all rows to find one that has it.
        let sql = "SELECT a.id FROM a, b WHERE b.k = a.k AND lower(b.t) = 't' || a.id % 50 LIMIT 3";
        assert_eq!(s.execute_sql(sql).unwrap()[0].rows.len(), 3);
    }

    /// Write rows as an older version did. The first column is the primary key.
    fn put_rows(s: &Session, table: &str, rows: &[Row]) {
        let view = s.store().read_branch("main").unwrap();
        let id = load_table(&view, table).unwrap().unwrap().id;
        let mut batch = WriteBatch::new("main");
        for row in rows {
            batch.put(encode_row_key(id, &row[..1]), encode_row(row));
        }
        s.store().commit(batch).unwrap();
    }

    /// Some versions made a `NUMERIC` of the first one a `FLOAT8`, but others stored numerics in it.
    #[test]
    fn a_column_of_floats_and_numerics_is_looked_up() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, n BIGINT);
             CREATE TABLE b (id INT PRIMARY KEY, f FLOAT8);
             INSERT INTO a SELECT i, i FROM generate_series(1, 40) i;
             INSERT INTO a VALUES (41, 9007199254740993);",
        )
        .unwrap();
        let number = |i: i64| match i % 2 {
            0 => Value::Float64(i as f64),
            _ => Value::Numeric(PgNumeric::from_i64(i)),
        };
        let mut rows: Vec<Row> = (1..=40).map(|i| vec![Value::Int64(i), number(i)]).collect();
        // Equal to the large number of `a` as a float, and only then.
        let large = 9_007_199_254_740_992;
        rows.push(vec![Value::Int64(41), Value::Float64(large as f64)]);
        let large = Value::Numeric(PgNumeric::from_i64(large));
        rows.push(vec![Value::Int64(42), large]);
        put_rows(&s, "b", &rows);

        let (found, most) = count(&mut s, "SELECT count(*) FROM a, b WHERE a.n = b.f");
        assert_eq!(found, "41");
        assert!(most <= 42, "{most} rows");
        for (join, rows) in [("JOIN", "41"), ("LEFT JOIN", "41"), ("FULL JOIN", "42")] {
            let sql = format!("SELECT count(*) FROM a {join} b ON a.n = b.f");
            assert_eq!(count(&mut s, &sql).0, rows, "{sql}");
            let sql = format!("{sql} AND a.id + b.id > 0");
            assert_eq!(count(&mut s, &sql).0, rows, "{sql}");
        }
    }

    /// Older versions kept -0 in vectors.
    #[test]
    fn vectors_with_a_negative_zero_are_looked_up() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE a (id INT PRIMARY KEY, v VECTOR(2));
             CREATE TABLE b (id INT PRIMARY KEY, v VECTOR(2));
             INSERT INTO b VALUES (1, '[0,1]'), (2, '[1,1]');",
        )
        .unwrap();
        put_rows(
            &s,
            "a",
            &[vec![Value::Int64(1), Value::Vector(vec![-0.0, 1.0])]],
        );
        for sql in [
            "SELECT count(b.id) FROM a, b WHERE a.v = b.v",
            "SELECT count(b.id) FROM a JOIN b ON a.v = b.v",
            "SELECT count(b.id) FROM a LEFT JOIN b ON a.v = b.v",
            "SELECT count(b.id) FROM a LEFT JOIN b ON a.v = b.v AND a.id <= b.id",
            "SELECT count(*) FROM (SELECT v FROM a UNION SELECT v FROM b WHERE id = 1) u",
        ] {
            assert_eq!(count(&mut s, sql).0, "1", "{sql}");
        }
    }

    /// Every pair of types that has a `=` has a lookup, which agrees with it.
    #[test]
    fn lookups_agree_with_equals_for_all_types() {
        use DataType::*;
        let array = |t: DataType| Array(Box::new(t));
        let uuid = "00000000-0000-0000-0000-000000000001";
        let columns: Vec<(DataType, Vec<Row>)> = [
            (Int4, &["1", "2", "0"][..]),
            (Int8, &["1", "2", "0", "9007199254740993"]),
            (Numeric, &["1.0", "1.5", "0", "NaN", "9007199254740993"]),
            (Float4, &["1", "1.5"]),
            (Float8, &["1", "1.5", "-0", "NaN", "9007199254740992"]),
            (Bool, &["t", "f"]),
            (
                Text,
                &["1", "1.0", "", "a", "[1,2]", "[1.0, 2]", "[-0, 2]", "{1,2}"],
            ),
            (Bytea, &["\\x31", "\\x00"]),
            (Uuid, &[uuid]),
            (Date, &["2024-01-01", "2024-01-02"]),
            (Timestamp, &["2024-01-01", "2024-01-02 12:00:00"]),
            (Timestamptz, &["2024-01-01", "2024-01-02 12:00:00+00"]),
            (Interval, &["1 day", "24:00:00", "1 mon", "30 days"]),
            (Jsonb, &["1", "1.0", "[1,2]", "true", "\"a\""]),
            (Vector(2), &["[1,2]", "[0,2]"]),
            (TsVector, &["'a'", "'a':1", "'a' 'b'"]),
            (TsQuery, &["'a'", "'a' & 'b'", "'a' | 'b'"]),
            (array(Int8), &["{1,2}", "{}", "{1,NULL}"]),
            (array(Numeric), &["{1.0,2}", "{1.5}", "{1,NULL}"]),
            (array(Float8), &["{1,2}", "{1.5}", "{NULL}"]),
            (array(Text), &["{1,2}", "{a}"]),
            (array(Date), &["{2024-01-01}"]),
            (Time, &["12:00", "13:30", "24:00"]),
            (Timetz, &["12:00+00", "14:00+02", "13:30", "24:00"]),
            (array(Timestamptz), &["{\"2024-01-01 00:00:00+00\"}"]),
        ]
        .into_iter()
        .flat_map(|(t, texts)| {
            let value = |s: &&str| super::Value::Text(s.to_string()).cast_to(&t);
            let mut rows: Vec<Row> = texts.iter().map(|s| vec![value(s).unwrap()]).collect();
            rows.push(vec![Value::Null]);
            match t {
                Vector(_) => rows.push(vec![Value::Vector(vec![-0.0, 2.0])]),
                Float8 => {
                    let mut mixed = rows.clone();
                    mixed.push(vec![Value::Numeric(PgNumeric::from_i64(
                        9_007_199_254_740_993,
                    ))]);
                    return vec![(t.clone(), rows), (t, mixed)];
                }
                _ => {}
            }
            vec![(t, rows)]
        })
        .collect();
        let sorted = |rows: Vec<Row>| {
            let mut rows: Vec<_> = rows.iter().map(|r| format!("{r:?}")).collect();
            rows.sort();
            rows
        };
        let (mut pairs, mut filtered) = (0, 0);
        for (lt, left) in &columns {
            for (rt, right) in columns.iter().filter(|(rt, _)| comparable(lt, rt)) {
                pairs += 1;
                let keys = JoinKeys::for_columns(left, 0, right, 0).unwrap();
                let mut want = Vec::new();
                for (l, r) in left.iter().flat_map(|l| right.iter().map(move |r| (l, r))) {
                    if l[0].cmp_sql(&r[0]) == Some(std::cmp::Ordering::Equal) {
                        want.push([&l[..], r].concat());
                    }
                }
                let int = Interrupt::default();
                let keys = [(0, 0, keys)];
                let joined = vectorized_hash_join_multi(
                    left,
                    right,
                    &keys,
                    1,
                    1,
                    JoinType::Inner,
                    &mut |l, r| Ok(Some(joined_row(l, r))),
                    &int,
                );
                assert_eq!(
                    sorted(joined.unwrap()),
                    sorted(want.clone()),
                    "{lt:?} {rt:?}"
                );
                // Reading the right side leaves out no row that has a match.
                if let Some(column) = KeyColumn::new((0, lt), (0, rt)) {
                    filtered += 1;
                    let filter = KeyFilter::new(vec![column], left, &int).unwrap();
                    for row in want {
                        assert!(filter.may_match(&row[1..]), "{lt:?} {rt:?} {row:?}");
                    }
                }
            }
        }
        assert!(pairs > columns.len() + 20, "only {pairs} pairs of types");
        assert!(
            filtered > columns.len(),
            "only {filtered} pairs with a filter"
        );
    }
}
