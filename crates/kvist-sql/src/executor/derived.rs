//! Views and subqueries in `FROM`: applying the conditions on them to the tables inside.
//!
//! There are two ways. If `FROM` is one view or subquery that only picks rows and columns of one
//! table, the `SELECT` reads that table itself ([`Session::merge_from`]). For all others, a copy of
//! the conditions goes into the `WHERE` inside ([`Session::push_conditions`]). The conditions still
//! apply outside, so a copy may leave out any condition, but no row that meets all of them.
//!
//! `ORDER BY` and `LIMIT` on a view with joins are a case of their own ([`Session::merge_joins`]): the
//! `SELECT` runs on the joined tables, and stops after their first rows if it can.
//!
//! A condition can now fail for a row that another one left out before. So if the changed query
//! fails, the original one runs and has the last word. For that, neither may do more than read.

use super::describe::{Describer, columns_of};
use super::enums::may_return_enum;
use super::first_table::{and, max_lookup_cost};
use super::joined_table::{conditions, equal_pairs, same_kind, uses_left};
use super::select::{Bindings, canonical, column_of, item_name, rows_limit};
use super::*;
use crate::key_lookup::is_in_lookup_key;

/// Names a table in `FROM` that has no name of its own.
const UNNAMED: &str = "__kvist_from";

/// How large a condition may get when columns in it are replaced by what is behind them.
const MAX_NODES: usize = 10_000;

type Types = Vec<DataType>;

/// Finds calls that may give another result the next time, or do more than that, also in views.
pub(super) struct Purity<'a> {
    session: &'a Session,
    seen: HashSet<(String, String)>,
}

/// Whether a query with this call can run again, or for fewer rows, without anyone noticing.
fn is_pure_call(call: &Expr, name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    // Only the catalog could tell about functions that are not built in.
    !is_volatile_call(call)
        && !name.contains("advisory_")
        && !name.starts_with("kvist_register_")
        && !name.starts_with("kvist_unregister_")
        && !matches!(name.as_str(), "set_config" | "currval" | "lastval")
}

impl<'a> Purity<'a> {
    pub(super) fn new(session: &'a Session) -> Self {
        Self {
            session,
            seen: HashSet::new(),
        }
    }

    pub(super) fn expr(&mut self, e: &Expr) -> SqlResult<bool> {
        let mut pure = match e {
            Expr::Function { name, .. } => is_pure_call(e, name),
            Expr::Subquery(q)
            | Expr::Exists { subquery: q, .. }
            | Expr::InSubquery { subquery: q, .. } => self.query(q)?,
            _ => true,
        };
        let mut res = Ok(());
        for_each_child(e, &mut |e| {
            if pure && res.is_ok() {
                match self.expr(e) {
                    Ok(p) => pure = p,
                    Err(e) => res = Err(e),
                }
            }
        });
        res.map(|()| pure)
    }

    fn exprs<'e>(&mut self, exprs: impl IntoIterator<Item = &'e Expr>) -> SqlResult<bool> {
        for e in exprs {
            if !self.expr(e)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn query(&mut self, q: &Query) -> SqlResult<bool> {
        self.session.interrupt.check()?;
        if q.locking.is_some() {
            return Ok(false);
        }
        for cte in &q.with {
            match &cte.body {
                CteBody::Query(q) if self.query(q)? => {}
                _ => return Ok(false),
            }
        }
        let sorts = q.order_by.iter().map(|ob| &ob.expr);
        Ok(self.exprs(sorts.chain(&q.limit).chain(&q.offset))? && self.body(&q.body)?)
    }

    fn body(&mut self, body: &SetExpr) -> SqlResult<bool> {
        if self.session.check_stack().is_err() {
            return Ok(false);
        }
        match body {
            SetExpr::Select(sel) => self.select(sel),
            SetExpr::Query(q) => self.query(q),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => Ok(self.body(left)? && self.body(right)?),
            SetExpr::Values(rows) => self.exprs(rows.iter().flatten()),
        }
    }

    pub(super) fn select(&mut self, sel: &SelectStmt) -> SqlResult<bool> {
        Ok(self.exprs(outputs(sel))? && self.rows(sel)?)
    }

    /// What decides which rows `sel` has.
    fn rows(&mut self, sel: &SelectStmt) -> SqlResult<bool> {
        let on = sel.joins.iter().filter_map(|j| j.on.as_ref());
        if !self.exprs(on.chain(&sel.where_clause))? {
            return Ok(false);
        }
        for tf in sel.from.iter().chain(sel.joins.iter().map(|j| &j.right)) {
            if !self.factor(tf)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn factor(&mut self, tf: &TableFactor) -> SqlResult<bool> {
        match tf {
            TableFactor::Subquery { query, .. } => self.query(query),
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => self.exprs([start, stop].into_iter().chain(step)),
            TableFactor::Unnest { exprs, .. } => self.exprs(exprs),
            TableFactor::Table { schema, name, .. } => {
                let (session, schema) = (self.session, schema.as_deref());
                if is_system_name(schema, name)
                    || session.resolve_table_cached(schema, name)?.is_some()
                {
                    return Ok(true);
                }
                match session.find_view(schema, name)? {
                    Some(view) => {
                        let is_new = self.seen.insert((view.schema, view.name));
                        Ok(!is_new || self.query(&view.query)?)
                    }
                    None => Ok(true),
                }
            }
        }
    }
}

/// The expressions of a `SELECT` outside of `FROM` and `WHERE`.
fn outputs(sel: &SelectStmt) -> impl Iterator<Item = &Expr> {
    let mut out: Vec<&Expr> = sel
        .projection
        .iter()
        .filter_map(|item| match item {
            SelectItem::Expr { expr, .. } => Some(expr),
            _ => None,
        })
        .chain(&sel.distinct_on)
        .chain(&sel.having)
        .collect();
    sel.for_each_group_expr(&mut |e| out.push(e));
    out.into_iter()
}

fn has_aggregates(sel: &SelectStmt) -> bool {
    !sel.group_by.is_empty()
        || sel.having.is_some()
        || outputs(sel).any(|e| contains_aggregate(e) || contains_grouping(e))
}

/// Has an output that is not computed from one row alone, or gives several?
fn has_other_calls(sel: &SelectStmt) -> bool {
    outputs(sel).any(|e| contains_window(e) || contains_srf(e))
        || sel.projection.iter().any(SelectItem::is_row_star)
}

/// Whether `names` has a name twice. Then it is not clear which column is meant.
fn has_twice<'n>(names: impl Iterator<Item = &'n str>) -> bool {
    let mut seen = HashSet::new();
    names
        .into_iter()
        .any(|n| !seen.insert(n.to_ascii_lowercase()))
}

/// In a condition on a query, its output columns are called by their position. This is the one that
/// `expr` stands for.
fn position_of(expr: &Expr) -> Option<usize> {
    let Expr::Identifier(name) = expr else {
        return None;
    };
    let prefix = placeholder("col", 0);
    name.strip_prefix(&prefix[..prefix.len() - 1])?.parse().ok()
}

fn positions_in(expr: &Expr, out: &mut Vec<usize>) {
    out.extend(position_of(expr));
    for_each_child(expr, &mut |e| positions_in(e, out));
}

/// Replace positions of columns by their expressions in `outputs`. A text that is compared by its
/// order here must not turn into an enum, which has another one. If the type is known to be an enum
/// here, its order is spelled out already.
fn replace_positions(expr: &mut Expr, outputs: &[Output], by_order: bool) {
    use BinaryOp::{Gt, Gte, Lt, Lte};
    if let Some(i) = position_of(expr) {
        let Output { expr: e, data_type } = &outputs[i];
        let is_text = matches!(data_type, DataType::Text | DataType::Array(_));
        *expr = match by_order && is_text {
            true => cast(e.clone(), data_type.clone()),
            false => e.clone(),
        };
        return;
    }
    let by_order = match &*expr {
        Expr::Binary { op, .. } => matches!(op, Lt | Lte | Gt | Gte),
        Expr::AnyAll { op, .. } => !matches!(op, BinaryOp::Eq | BinaryOp::Neq),
        Expr::Function { name, .. } => may_return_enum(name),
        Expr::Unary { .. } | Expr::IsNull { .. } | Expr::InList { .. } | Expr::Cast { .. } => false,
        _ => true,
    };
    for_each_child_mut(expr, &mut |e| replace_positions(e, outputs, by_order));
}

fn count_nodes(expr: &Expr) -> usize {
    let mut n = 1;
    for_each_child(expr, &mut |e| n += count_nodes(e));
    n
}

/// Whether it does not matter how often `expr` is computed, or written out.
fn is_cheap(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdent(_) => true,
        Expr::Literal(Value::Text(s)) => s.len() < 64,
        Expr::Literal(v) => matches!(
            v,
            Value::Null | Value::Bool(_) | Value::Int64(_) | Value::Float64(_) | Value::Numeric(_)
        ),
        Expr::Cast { expr, .. } => matches!(**expr, Expr::Literal(_)) && is_cheap(expr),
        _ => false,
    }
}

/// Whether each of `outputs` columns is cheap or at most once among those `used`. Otherwise, it
/// would be computed several times for each row. For queries inside each other, these multiply.
fn has_no_copies(outputs: usize, used: &[usize], is_cheap: impl Fn(usize) -> bool) -> bool {
    let mut times = vec![0; outputs];
    used.iter().all(|&i| {
        times[i] += 1;
        times[i] < 2 || is_cheap(i)
    })
}

/// The sides of a `UNION` and the like, also of those inside of it.
fn sides<'b>(body: &'b SetExpr, out: &mut Vec<&'b SetExpr>) {
    let mut open = vec![body];
    while let Some(body) = open.pop() {
        match body {
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => open.extend([&**right, &**left]),
            _ => out.push(body),
        }
    }
}

/// Does `condition` give the same result for all values that are equal? Not so for `x::text = '1.0'`
/// and a numeric column, of which `GROUP BY` and `DISTINCT` only keep one of `1.0` and `1.00`.
fn respects_equality(condition: &Expr, types: &Types) -> bool {
    use BinaryOp::{Eq, Gt, Gte, Lt, Lte, Neq};
    if let Some(i) = position_of(condition) {
        return matches!(
            types[i],
            DataType::Bool
                | DataType::Int2
                | DataType::Int4
                | DataType::Int8
                | DataType::Oid
                | DataType::Text
                | DataType::Bytea
                | DataType::Uuid
                | DataType::Date
                | DataType::Timestamp
                | DataType::Timestamptz
        );
    }
    let respects = |e: &Expr| respects_equality(e, types);
    let operand = |e: &Expr| position_of(e).is_some() || respects(e);
    match condition {
        Expr::Binary {
            left,
            op: Eq | Neq | Lt | Lte | Gt | Gte,
            right,
        } => operand(left) && operand(right),
        Expr::Between {
            expr, low, high, ..
        } => operand(expr) && operand(low) && operand(high),
        Expr::InList { expr, list, .. } => operand(expr) && list.iter().all(operand),
        Expr::IsNull { expr, .. } => operand(expr),
        _ => {
            let mut all = true;
            for_each_child(condition, &mut |e| all = all && respects(e));
            all
        }
    }
}

/// An output column of a `SELECT`.
struct Output {
    /// In terms of its tables.
    expr: Expr,
    data_type: DataType,
}

/// What `*` stands for, as expressions. `None` if a name does not tell which column is meant.
fn star_items(names: &Bindings, columns: Vec<usize>) -> Option<Vec<Expr>> {
    let item = |i: usize| {
        let (qualifier, name) = &names[i];
        let expr = match qualifier {
            Some(q) if !q.starts_with('\0') => Expr::CompoundIdent(vec![q.clone(), name.clone()]),
            _ => Expr::Identifier(name.clone()),
        };
        (column_of(&expr, names) == Some(i)).then_some(expr)
    };
    columns.into_iter().map(item).collect()
}

/// The output columns of `sel`, whose tables have the columns `from`, and their names. `None` if some
/// type is only known once there are rows.
fn outputs_of(
    describer: &Describer<'_>,
    sel: &SelectStmt,
    from: &(Vec<(Option<String>, String)>, Types),
) -> Option<(Vec<String>, Vec<Output>)> {
    let mut exprs = Vec::new();
    for item in &sel.projection {
        match item {
            SelectItem::Wildcard => exprs.extend(star_items(&from.0, star_columns(&from.0))?),
            SelectItem::QualifiedWildcard(q) => {
                exprs.extend(star_items(&from.0, columns_of(&from.0, q))?);
            }
            SelectItem::Expr { expr, .. } => exprs.push(expr.clone()),
        }
    }
    let columns = describer.outputs(&sel.projection, from);
    if columns.len() != exprs.len() {
        return None;
    }
    let (mut names, mut outputs) = (Vec::new(), Vec::new());
    for (expr, (name, data_type)) in exprs.into_iter().zip(columns) {
        names.push(name);
        outputs.push(match (expr, data_type) {
            // As a constant, it could mean the position of a column. A string would lose its type.
            (Expr::Literal(v), t) => {
                let t = match (t, &v) {
                    (Some(t), _) => t,
                    (None, Value::Text(_) | Value::Null) => DataType::Text,
                    (None, _) => return None,
                };
                Output {
                    expr: cast(Expr::Literal(v), t.clone()),
                    data_type: t,
                }
            }
            (Expr::Param(_), _) | (_, None) => return None,
            (expr, Some(data_type)) => Output { expr, data_type },
        });
    }
    Some((names, outputs))
}

fn cast(expr: Expr, data_type: DataType) -> Expr {
    Expr::Cast {
        expr: Box::new(expr),
        data_type,
        numeric_precision: None,
        numeric_scale: None,
        type_name: None,
        implicit: false,
        is_domain: false,
    }
}

/// The query of a view or subquery in `FROM`, and the names it goes by there.
#[derive(Clone, Copy)]
pub(super) struct Derived<'a> {
    pub query: &'a Query,
    pub qualifier: Option<&'a str>,
    /// New names of the first columns
    pub columns: &'a [String],
}

/// A `SELECT` that reads the table in a view or subquery itself.
pub(super) struct Merged {
    pub sel: SelectStmt,
    pub order_by: Vec<OrderByExpr>,
    /// How many views it no longer names.
    pub views: usize,
}

/// Changes the names in a `SELECT` whose `FROM` is replaced by what is in it.
struct Renamer<'a> {
    qualifier: Option<&'a str>,
    /// The output columns of the query in `FROM`
    names: &'a [String],
    exprs: &'a [Expr],
    /// Names that did not mean a column of the query, but would now. `None` if that can be any name.
    hidden: Option<&'a [String]>,
    /// The columns that were replaced
    used: RefCell<Vec<usize>>,
}

impl Renamer<'_> {
    fn column(&self, name: &str) -> Option<usize> {
        (self.names.iter()).position(|n| n.eq_ignore_ascii_case(name))
    }

    /// Whether what was renamed since the last time computes nothing twice.
    fn has_no_copies(&self) -> bool {
        let is_cheap = |i: usize| is_cheap(&self.exprs[i]);
        has_no_copies(self.exprs.len(), &self.used.take(), is_cheap)
    }

    /// Returns whether that worked. Does not look into subqueries.
    fn rename(&self, expr: &mut Expr) -> bool {
        let is_own = |q: &str| {
            self.qualifier
                .is_some_and(|own| own.eq_ignore_ascii_case(q))
        };
        let column = match &*expr {
            Expr::Identifier(name) => match self.column(name) {
                Some(column) => column,
                // The whole row, or a column of an outer query.
                None => {
                    let is_same = |h: &String| h.eq_ignore_ascii_case(name);
                    let is_free = |hidden: &[String]| !hidden.iter().any(is_same);
                    return !is_own(name) && self.hidden.is_some_and(is_free);
                }
            },
            Expr::CompoundIdent(parts) => match &parts[..] {
                [q, name] if is_own(q) => match self.column(name) {
                    Some(column) => column,
                    None => return false,
                },
                _ => return self.hidden.is_some(),
            },
            _ => {
                let mut done = true;
                for_each_child_mut(expr, &mut |e| done = done && self.rename(e));
                return done;
            }
        };
        self.used.borrow_mut().push(column);
        *expr = self.exprs[column].clone();
        true
    }

    /// `sel` and `order_by` with their columns replaced, but the old `FROM`. `None` if that does not
    /// work, or if something would be computed twice.
    fn rename_select(
        &self,
        sel: &SelectStmt,
        order_by: &[OrderByExpr],
    ) -> Option<(SelectStmt, Vec<OrderByExpr>)> {
        let mut projection = Vec::with_capacity(sel.projection.len());
        for item in &sel.projection {
            let is_all = match item {
                SelectItem::Wildcard => true,
                SelectItem::QualifiedWildcard(q) => {
                    if !self
                        .qualifier
                        .is_some_and(|own| own.eq_ignore_ascii_case(q))
                    {
                        return None;
                    }
                    true
                }
                SelectItem::Expr { .. } => false,
            };
            if is_all {
                self.used.borrow_mut().extend(0..self.names.len());
                let all = (self.names.iter().zip(self.exprs)).filter(|(name, _)| *name != "ctid");
                projection.extend(all.map(|(name, expr)| SelectItem::Expr {
                    expr: expr.clone(),
                    alias: Some(name.clone()),
                }));
                continue;
            }
            if item.is_row_star() {
                return None;
            }
            let name = item_name(item);
            if let SelectItem::Expr { expr, .. } = item {
                let mut expr = expr.clone();
                if !self.rename(&mut expr) {
                    return None;
                }
                projection.push(SelectItem::Expr { expr, alias: name });
            }
        }
        let rename_all = |exprs: &[Expr]| -> Option<Vec<Expr>> {
            (exprs.iter().cloned())
                .map(|mut e| self.rename(&mut e).then_some(e))
                .collect()
        };
        let distinct_on = rename_all(&sel.distinct_on)?;
        let mut group_by = sel.group_by.clone();
        let mut group_ok = true;
        for g in &mut group_by {
            g.for_each_expr_mut(&mut |e| {
                group_ok = group_ok && self.rename(e);
            });
        }
        if !group_ok {
            return None;
        }
        let (mut where_clause, mut having) = (sel.where_clause.clone(), sel.having.clone());
        for e in where_clause.iter_mut().chain(&mut having) {
            if !self.rename(e) {
                return None;
            }
        }
        if !self.has_no_copies() {
            return None;
        }
        // The names in there are those of the query in `FROM`, not of the output.
        let mut order_by = order_by.to_vec();
        for ob in &mut order_by {
            if !self.rename(&mut ob.expr) {
                return None;
            }
        }
        if !self.has_no_copies() {
            return None;
        }
        let sel = SelectStmt {
            distinct: sel.distinct,
            distinct_on,
            projection,
            from: sel.from.clone(),
            joins: sel.joins.clone(),
            where_clause,
            group_by,
            group_by_distinct: sel.group_by_distinct,
            having,
        };
        Some((sel, order_by))
    }
}

impl Session {
    /// Run the query of a view or subquery in `FROM`, without some of the rows that do not meet
    /// `condition`. When `limit_hint` is set for a `UNION [ALL]` query and every conjunct of
    /// `condition` (if any) was pushed into every branch, `order_by` and `limit_hint` are also
    /// pushed so each branch stays bounded.
    #[inline(never)]
    pub(super) fn exec_derived(
        &self,
        derived: Derived<'_>,
        condition: Option<&Expr>,
        order_by: &[OrderByExpr],
        limit_hint: Option<usize>,
        params: &[Value],
        // Those that the query sees
        ctes: &CteMap,
    ) -> SqlResult<QueryResult> {
        let in_order = self.keep_table_order.get();
        if let Some(condition) = condition
            && !self.as_written.get()
        {
            let outer = self.outer();
            let reads = OuterReads::default();
            let changed =
                self.push_conditions_tracked(derived, condition, (&outer, &reads), params, ctes)?;
            if let Some((mut query, all_pushed)) = changed {
                if all_pushed
                    && let Some(cap) = limit_hint
                    && !self.needs_ctid.get()
                    && !self.must_record_all_reads()
                    && matches!(query.body, SetExpr::Union { .. })
                {
                    let _ =
                        self.attach_union_order_limit(derived, &mut query, order_by, cap, ctes)?;
                }
                match self.exec_query_with_ctes(&query, params, ctes) {
                    Ok(result) => {
                        reads.chose_rows();
                        return Ok(result);
                    }
                    Err(e) => self.if_original_may_work(e)?,
                }
                let _keep = CellGuard::set(&self.keep_table_order, in_order);
                return self
                    .run_as_written(|| self.exec_query_with_ctes(derived.query, params, ctes));
            }
        } else if condition.is_none()
            && let Some(cap) = limit_hint
            && !self.as_written.get()
            && !self.needs_ctid.get()
            && !self.must_record_all_reads()
            && matches!(derived.query.body, SetExpr::Union { .. })
            && may_filter(derived.query)
        {
            let mut query = derived.query.clone();
            if self.attach_union_order_limit(derived, &mut query, order_by, cap, ctes)? {
                return self.exec_query_with_ctes(&query, params, ctes);
            }
        }
        self.exec_query_with_ctes(derived.query, params, ctes)
    }

    /// Attach outer `order_by` (mapped to 1-based output positions) and `LIMIT cap` onto a derived
    /// `UNION [ALL]` query. Returns `Ok(true)` when attached, `Ok(false)` to leave it unchanged.
    fn attach_union_order_limit(
        &self,
        derived: Derived<'_>,
        query: &mut Query,
        order_by: &[OrderByExpr],
        cap: usize,
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        let Ok(cap_i64) = i64::try_from(cap) else {
            return Ok(false);
        };
        if !order_by.is_empty() {
            if cap > super::topk::MAX_TOPK_CAP {
                return Ok(false);
            }
            let describer = Describer::new(self, Some(ctes));
            let columns = describer.query(derived.query, None);
            if kvist_store::offload_triggered() {
                return Err(SqlError::needs_offload());
            }
            if describer.is_unsure() || describer.has_problem() {
                return Ok(false);
            }
            let mut names: Vec<String> = columns.into_iter().map(|(n, _)| n).collect();
            for (name, alias) in names.iter_mut().zip(derived.columns) {
                name.clone_from(alias);
            }
            if has_twice(names.iter().map(String::as_str)) {
                return Ok(false);
            }
            let is_own = |q: &str| {
                derived
                    .qualifier
                    .is_some_and(|own| own.eq_ignore_ascii_case(q))
            };
            let mut mapped = Vec::with_capacity(order_by.len());
            for ob in order_by {
                let col_name = match &ob.expr {
                    Expr::Identifier(name) => name.as_str(),
                    Expr::CompoundIdent(parts) => match &parts[..] {
                        [q, name] if is_own(q) => name.as_str(),
                        _ => return Ok(false),
                    },
                    _ => return Ok(false),
                };
                let Some(idx) = names.iter().position(|n| n.eq_ignore_ascii_case(col_name)) else {
                    return Ok(false);
                };
                mapped.push(OrderByExpr {
                    expr: Expr::Literal(Value::Int64((idx + 1) as i64)),
                    asc: ob.asc,
                    nulls_first: ob.nulls_first,
                });
            }
            query.order_by = mapped;
        }
        query.limit = Some(Expr::Literal(Value::Int64(cap_i64)));
        Ok(true)
    }

    /// May a query work whose changed form failed with `e`? Not if the statement was stopped, has to
    /// run again as a whole, or ran out of something.
    pub(super) fn if_original_may_work(&self, e: SqlError) -> SqlResult<()> {
        if matches!(e.sqlstate().get(..2), Some("40" | "53" | "57" | "58")) {
            return Err(e);
        }
        self.if_retry_may_help(e)
    }

    /// Run a query again after a changed form of it has failed.
    pub(super) fn run_as_written<T>(&self, run: impl FnOnce() -> SqlResult<T>) -> SqlResult<T> {
        #[cfg(test)]
        ordered_join::count_as_written();
        let _guard = CellGuard::set(&self.as_written, true);
        run()
    }

    /// The query with a copy of those conditions in its `WHERE` that it can check. `None` if there
    /// are none. This notes in `reads` which outer values are in there.
    pub(super) fn push_conditions<'o>(
        &self,
        derived: Derived<'_>,
        condition: &Expr,
        outer_reads: (&'o [OuterRow], &OuterReads<'o>),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Query>> {
        Ok(self
            .push_conditions_tracked(derived, condition, outer_reads, params, ctes)?
            .map(|(q, _)| q))
    }

    /// Like [`Self::push_conditions`], also reporting whether every conjunct in `condition` was
    /// pushed into every branch of the query.
    fn push_conditions_tracked<'o>(
        &self,
        derived: Derived<'_>,
        condition: &Expr,
        (outer, reads): (&'o [OuterRow], &OuterReads<'o>),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<(Query, bool)>> {
        let query = derived.query;
        if !may_filter(query) {
            return Ok(None);
        }
        let describer = Describer::new(self, Some(ctes));
        let columns = describer.query(query, None).into_iter();
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        // Of an unknown type, `push_into_select` makes sure that it is a string.
        let (mut names, types): (Vec<String>, Types) =
            (columns.map(|(name, t)| (name, t.unwrap_or(DataType::Text)))).unzip();
        for (name, alias) in names.iter_mut().zip(derived.columns) {
            name.clone_from(alias);
        }
        if has_twice(names.iter().map(String::as_str)) {
            return Ok(None);
        }
        let mut conjuncts = Vec::new();
        split_and_conjuncts(condition, &mut conjuncts);
        let total_conjuncts = conjuncts.len();
        let qualifier = derived.qualifier;
        let bindings: Vec<(Option<String>, String)> = (names.iter())
            .map(|n| (qualifier.map(str::to_string), n.clone()))
            .collect();
        let mut pushed = Vec::new();
        let mut purity = Purity::new(self);
        // It would run for fewer rows.
        if !purity.expr(condition)? {
            return Ok(None);
        }
        for c in conjuncts {
            if has_real_subquery(c)
                || contains_aggregate(c)
                || contains_window(c)
                || contains_srf(c)
                // It fails outside then.
                || (self.resolve_condition(c, "WHERE", &bindings, &types, ctes)).is_err()
            {
                continue;
            }
            let mut c = c.clone();
            let own = OuterReads::default();
            if self.to_positions(&mut c, (qualifier, &names), outer, &own) {
                let mut used = Vec::new();
                positions_in(&c, &mut used);
                if !used.is_empty() {
                    reads.add(own);
                    pushed.push(c);
                    continue;
                }
            }
            own.not_used();
        }
        if pushed.is_empty() || !purity.query(query)? {
            return Ok(None);
        }
        let mut all_pushed = pushed.len() == total_conjuncts;
        let res = self.push_into(&describer, query, (&pushed, params), &mut all_pushed)?;
        Ok(res.map(|q| (q, all_pushed)))
    }

    /// Replace the columns of a query by their positions, and those of outer queries by their values.
    /// Returns whether that worked.
    fn to_positions<'o>(
        &self,
        expr: &mut Expr,
        (qualifier, names): (Option<&str>, &[String]),
        outer: &'o [OuterRow],
        reads: &OuterReads<'o>,
    ) -> bool {
        let is_own = |q: &str| qualifier.is_some_and(|own| own.eq_ignore_ascii_case(q));
        let position = |name: &str| names.iter().position(|n| n.eq_ignore_ascii_case(name));
        let (table, name) = match &*expr {
            Expr::Identifier(name) if is_own(name) && position(name).is_none() => return false,
            Expr::Identifier(name) => (None, name),
            Expr::CompoundIdent(parts) => match &parts[..] {
                [q, name] => (Some(q.as_str()), name),
                _ => return false,
            },
            Expr::Wildcard | Expr::Default => return false,
            _ => {
                let mut done = true;
                for_each_child_mut(expr, &mut |e| {
                    done = done && self.to_positions(e, (qualifier, names), outer, reads);
                });
                return done;
            }
        };
        if table.is_none_or(is_own) {
            if let Some(i) = position(name) {
                *expr = Expr::Identifier(placeholder("col", i));
                return true;
            }
            if table.is_some() {
                return false;
            }
        }
        if !self.may_use_outer(outer) {
            return false;
        }
        match reads.value(outer, table, name) {
            Some(value) => {
                *expr = Expr::Literal(value);
                true
            }
            None => false,
        }
    }

    /// For `EXPLAIN`: the query that runs for the first item in the `FROM` of `sel`, if that is a
    /// view or subquery.
    pub(super) fn query_inside(
        &self,
        sel: &SelectStmt,
        params: &[Value],
    ) -> SqlResult<Option<Query>> {
        let ctes = CteMap::new();
        let Some(first) = sel.from.first() else {
            return Ok(None);
        };
        let Some(query) = self.derived_table(first, &ctes)? else {
            return Ok(None);
        };
        let mut conjuncts = Vec::new();
        if let Some(condition) = &sel.where_clause {
            split_and_conjuncts(condition, &mut conjuncts);
        }
        let makes_rows = |j: &Join| matches!(j.join_type, JoinType::Right | JoinType::Full);
        let condition = if sel.joins.is_empty() {
            sel.where_clause.clone()
        } else if sel.joins.iter().any(makes_rows) {
            None
        } else {
            let early = self.early_where(sel, &conjuncts, &Arc::default(), params, &ctes);
            self.conditions_on_derived(first, &early, &vec![false; conjuncts.len()], &ctes)?
        };
        let (qualifier, columns): (_, &[String]) = match first {
            TableFactor::Table { name, alias, .. } => (alias.as_ref().or(Some(name)), &[]),
            TableFactor::Subquery {
                alias, col_aliases, ..
            } => (alias.as_ref(), col_aliases),
            _ => (None, &[]),
        };
        let derived = Derived {
            query: &query,
            qualifier: qualifier.map(String::as_str),
            columns,
        };
        let changed = match &condition {
            Some(c) => {
                let reads = OuterReads::default();
                self.push_conditions(derived, c, (&[], &reads), params, &ctes)?
            }
            None => None,
        };
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        Ok(Some(changed.unwrap_or_else(|| query.into_owned())))
    }

    fn push_into(
        &self,
        describer: &Describer<'_>,
        query: &Query,
        conditions: (&[Expr], &[Value]),
        all_pushed: &mut bool,
    ) -> SqlResult<Option<Query>> {
        if !may_filter(query) {
            *all_pushed = false;
            return Ok(None);
        }
        let mut inner = describer.nested();
        inner.add_ctes(&query.with, query.recursive, None);
        let body = self.push_into_body(&inner, &query.body, conditions, all_pushed)?;
        Ok(body.map(|body| Query {
            with: query.with.clone(),
            recursive: query.recursive,
            body,
            order_by: query.order_by.clone(),
            limit: None,
            offset: None,
            locking: None,
            id: query.id,
        }))
    }

    fn push_into_body(
        &self,
        describer: &Describer<'_>,
        body: &SetExpr,
        (conditions, params): (&[Expr], &[Value]),
        all_pushed: &mut bool,
    ) -> SqlResult<Option<SetExpr>> {
        Ok(match body {
            SetExpr::Select(sel) => self
                .push_into_select(describer, sel, conditions, params, all_pushed)?
                .map(|sel| SetExpr::Select(Box::new(sel))),
            SetExpr::Query(q) => self
                .push_into(describer, q, (conditions, params), all_pushed)?
                .map(|q| SetExpr::Query(Box::new(q))),
            SetExpr::Values(_) => {
                *all_pushed = false;
                None
            }
            SetExpr::Union { .. } | SetExpr::Intersect { .. } | SetExpr::Except { .. } => {
                let mut all = Vec::new();
                sides(body, &mut all);
                let mut columns = all.iter().map(|side| describer.body(side, None));
                // Those of an unknown type stay `None`.
                let mut types: Vec<_> =
                    (columns.next().into_iter().flatten().map(|(_, t)| t)).collect();
                for side in columns {
                    if side.len() != types.len() {
                        *all_pushed = false;
                        return Ok(None);
                    }
                    for (known, (_, t)) in types.iter_mut().zip(side) {
                        if *known != t {
                            *known = None;
                        }
                    }
                }
                let has_same_type = |c: &&Expr| {
                    let mut used = Vec::new();
                    positions_in(c, &mut used);
                    (used.iter()).all(|&i| types.get(i).is_some_and(Option::is_some))
                };
                let orig_len = conditions.len();
                let conditions: Vec<Expr> =
                    conditions.iter().filter(has_same_type).cloned().collect();
                if conditions.len() < orig_len {
                    *all_pushed = false;
                }
                let types: Types = (types.into_iter())
                    .map(|t| t.unwrap_or(DataType::Text))
                    .collect();
                self.push_into_sides(describer, body, &types, (&conditions, params), all_pushed)?
            }
        })
    }

    /// For a `UNION` and the like, all sides of which have columns of these types.
    fn push_into_sides(
        &self,
        describer: &Describer<'_>,
        body: &SetExpr,
        types: &Types,
        (conditions, params): (&[Expr], &[Value]),
        all_pushed: &mut bool,
    ) -> SqlResult<Option<SetExpr>> {
        let (SetExpr::Union { left, right, all }
        | SetExpr::Intersect { left, right, all }
        | SetExpr::Except { left, right, all }) = body
        else {
            return self.push_into_body(describer, body, (conditions, params), all_pushed);
        };
        // Which of several equal rows is left decides about a condition on it.
        let keeps_all = *all && matches!(body, SetExpr::Union { .. });
        let fits = |c: &&Expr| keeps_all || respects_equality(c, types);
        let orig_len = conditions.len();
        let conditions: Vec<Expr> = conditions.iter().filter(fits).cloned().collect();
        if conditions.len() < orig_len {
            *all_pushed = false;
        }
        if conditions.is_empty() || self.check_stack().is_err() {
            *all_pushed = false;
            return Ok(None);
        }
        let new_left =
            self.push_into_sides(describer, left, types, (&conditions, params), all_pushed)?;
        let new_right =
            self.push_into_sides(describer, right, types, (&conditions, params), all_pushed)?;
        if new_left.is_none() || new_right.is_none() {
            *all_pushed = false;
        }
        if new_left.is_none() && new_right.is_none() {
            return Ok(None);
        }
        let side =
            |new: Option<SetExpr>, old: &SetExpr| Box::new(new.unwrap_or_else(|| old.clone()));
        let (left, right, all) = (side(new_left, left), side(new_right, right), *all);
        Ok(Some(match body {
            SetExpr::Union { .. } => SetExpr::Union { left, right, all },
            SetExpr::Intersect { .. } => SetExpr::Intersect { left, right, all },
            _ => SetExpr::Except { left, right, all },
        }))
    }

    fn push_into_select(
        &self,
        describer: &Describer<'_>,
        sel: &SelectStmt,
        conditions: &[Expr],
        params: &[Value],
        all_pushed: &mut bool,
    ) -> SqlResult<Option<SelectStmt>> {
        if sel.from.is_empty()
            || !sel.distinct_on.is_empty()
            || !sel.is_plain_group_by()
            || has_other_calls(sel)
        {
            *all_pushed = false;
            return Ok(None);
        }
        let from = describer.from(&sel.from, &sel.joins, None);
        let Some((_, outputs)) = outputs_of(describer, sel, &from) else {
            *all_pushed = false;
            return Ok(None);
        };
        let has_aggregates = has_aggregates(sel);
        let groups: Vec<String> = match has_aggregates {
            true => match resolve_group_by(sel, &from.0) {
                Ok(groups) => groups.iter().map(|g| canonical(g, &from.0)).collect(),
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => {
                    *all_pushed = false;
                    return Ok(None);
                }
            },
            false => Vec::new(),
        };
        let types: Types = outputs.iter().map(|o| o.data_type.clone()).collect();
        let mut where_clause = sel.where_clause.clone();
        let mut found = false;
        for c in conditions {
            let mut used = Vec::new();
            positions_in(c, &mut used);
            let can_use = |&i: &usize| {
                outputs.get(i).is_some_and(|o| {
                    !has_real_subquery(&o.expr)
                        && !contains_aggregate(&o.expr)
                        && (!has_aggregates || groups.contains(&canonical(&o.expr, &from.0)))
                })
            };
            let size: usize = used
                .iter()
                .filter_map(|&i| Some(count_nodes(&outputs.get(i)?.expr)))
                .sum();
            if !used.iter().all(can_use)
                || size > MAX_NODES
                || !has_no_copies(outputs.len(), &used, |i| is_cheap(&outputs[i].expr))
                || (has_aggregates || sel.distinct) && !respects_equality(c, &types)
            {
                *all_pushed = false;
                continue;
            }
            let mut c = c.clone();
            replace_positions(&mut c, &outputs, true);
            // Others would keep the fast ways to aggregate or join from being used.
            let is_simple = !has_aggregates && sel.joins.is_empty();
            if is_simple || compile_expr(&c, &from.0, params).is_some() {
                where_clause = and(where_clause, c);
                found = true;
            } else {
                *all_pushed = false;
            }
        }
        Ok(found.then(|| SelectStmt {
            where_clause,
            ..sel.clone()
        }))
    }

    // ---- Joins ----

    /// The query of `tf`, if it is a subquery or a view as of now.
    pub(super) fn derived_table<'t>(
        &self,
        tf: &'t TableFactor,
        ctes: &CteMap,
    ) -> SqlResult<Option<Cow<'t, Query>>> {
        if tf.as_joins().is_some() {
            return Ok(None);
        }
        match tf {
            TableFactor::Subquery {
                query,
                lateral: false,
                ..
            } => Ok(Some(Cow::Borrowed(query))),
            TableFactor::Table {
                schema,
                name,
                as_of: None,
                ..
            } if !self.has_as_of_override() => {
                let schema = schema.as_deref();
                if is_system_name(schema, name)
                    || schema.is_none() && ctes.contains_key(&name.to_ascii_lowercase())
                    || self.resolve_table_cached(schema, name)?.is_some()
                {
                    return Ok(None);
                }
                let view = self.find_view(schema, name)?;
                let view = view.map(|v| self.with_offsets(v)).transpose()?;
                Ok(view.map(|v| Cow::Owned(v.query)))
            }
            _ => Ok(None),
        }
    }

    /// The conditions of `early` on the first table of `FROM` alone, if that is a view or subquery.
    pub(super) fn conditions_on_derived(
        &self,
        first: &TableFactor,
        early: &EarlyWhere<'_>,
        used: &[bool],
        ctes: &CteMap,
    ) -> SqlResult<Option<Expr>> {
        if self.as_written.get()
            || early.all().next().is_none()
            || self.derived_table(first, ctes)?.is_none()
            || !Purity::new(self).rows(early.sel)?
        {
            return Ok(None);
        }
        let names = Describer::new(self, Some(ctes))
            .factor(first, &Default::default(), None)
            .0;
        let conditions = early.on_last(&names, names.len(), used);
        Ok(conditions.fold(None, |all, c| and(all, c.clone())))
    }

    /// Read the right side of `join`, a view or subquery, without rows that can't match those in
    /// `left`. `None` if nothing tells which these are.
    pub(super) fn scan_joined_query(
        &self,
        left: &[Relation],
        join: &Join,
        early: &EarlyWhere<'_>,
        columns: Option<&UsedNames<'_>>,
        ctes: &CteMap,
    ) -> SqlResult<Option<Relation>> {
        if self.as_written.get() {
            return Ok(None);
        }
        let Some(query) = self.derived_table(&join.right, ctes)? else {
            return Ok(None);
        };
        let describer = Describer::new(self, Some(ctes));
        let (names, types) = describer.factor(&join.right, &Default::default(), None);
        let conjuncts = conditions(join, Some(early));
        let mut condition = None;
        for &c in &conjuncts {
            let reads = OuterReads::default();
            let is_early = !uses_left(c, left)
                && early.compile(c, &names, &reads).is_some()
                && (reads.is_empty() || self.may_use_outer(&early.outer));
            // This only looks at the names.
            reads.not_used();
            if is_early {
                condition = and(condition, c.clone());
            }
        }
        for (t, l, r) in equal_pairs(left, &join.using, &conjuncts, &names) {
            let (_, left_types, rows) = &left[t];
            if !same_kind(&left_types[l], &types[r]) {
                continue;
            }
            let Some((table, column, sel)) = self.source_of(&describer, &query, r, ctes)? else {
                continue;
            };
            if !is_in_lookup_key(&table, column) || table.columns[column].data_type != types[r] {
                continue;
            }
            let mut max = max_lookup_cost(self.rough_rows(&table)?);
            // Checking the keys costs about as much as finding the rows. So if the query finds few by
            // its own conditions, there have to be fewer keys than that.
            if let Some(own) = self.own_lookup_cost(&table, &sel, early.params, max)? {
                max = own / 2;
            }
            let values = rows.iter().map(|row| &row[l]);
            let list = self.value_list((&table, &table.name), column, values, max)?;
            let Some(mut list) = list else {
                continue;
            };
            let plan =
                self.plan_early_scan(&table, &table.name, Some(&list), early.params, max, &[]);
            if !matches!(plan, Ok((plan, true)) if self.has_one_key(&table, &plan, early.params)) {
                continue;
            }
            #[cfg(test)]
            if let Expr::InList { list, .. } = &list {
                PUSHED_KEYS.set(list.len());
            }
            if let Expr::InList { expr, .. } = &mut list {
                let (qualifier, name) = names[r].clone();
                **expr = match qualifier {
                    Some(q) => Expr::CompoundIdent(vec![q, name]),
                    None => Expr::Identifier(name),
                };
            }
            condition = and(condition, list);
        }
        if condition.is_none() || !Purity::new(self).rows(early.sel)? {
            return Ok(None);
        }
        let (condition, params) = (condition.as_ref(), early.params);
        let scan = self.scan_table_factor(
            &join.right,
            columns,
            condition,
            &[],
            None,
            params,
            ctes,
            None,
            &[],
        );
        scan.map(Some)
    }

    /// What it costs to find the rows of `table`, the first one of `sel`, by the conditions there. `None`
    /// if that is more than `max`.
    pub(super) fn own_lookup_cost(
        &self,
        table: &TableSchema,
        sel: &SelectStmt,
        params: &[Value],
        max: u64,
    ) -> SqlResult<Option<u64>> {
        let (Some(condition), [TableFactor::Table { name, alias, .. }, ..]) =
            (&sel.where_clause, &sel.from[..])
        else {
            return Ok(None);
        };
        let qual = alias.as_ref().unwrap_or(name);
        // If a key is not valid, reading the table tells. Known rows are only those of other tables: the
        // plan finds a list of pairs in the condition.
        match self.plan_early_scan(table, qual, Some(condition), params, max, &[]) {
            Ok((plan, true)) => self.lookup_cost(table, &plan, params).map(Some),
            _ => Ok(None),
        }
    }

    /// The table that a query reads first, its column that output column `i` shows, and the `SELECT`
    /// that reads it. Only if a condition on it gets there.
    fn source_of(
        &self,
        describer: &Describer<'_>,
        query: &Query,
        i: usize,
        ctes: &CteMap,
    ) -> SqlResult<Option<(Arc<TableSchema>, usize, SelectStmt)>> {
        self.check_stack()?;
        if !may_filter(query) || !query.with.is_empty() {
            return Ok(None);
        }
        let sel = match &query.body {
            SetExpr::Select(sel) => sel,
            SetExpr::Query(q) => return self.source_of(describer, q, i, ctes),
            _ => return Ok(None),
        };
        let makes_rows = |j: &Join| matches!(j.join_type, JoinType::Right | JoinType::Full);
        if sel.from.is_empty()
            || !sel.distinct_on.is_empty()
            || has_other_calls(sel)
            || sel.joins.iter().any(makes_rows)
        {
            return Ok(None);
        }
        let from = describer.from(&sel.from, &sel.joins, None);
        let Some((_, outputs)) = outputs_of(describer, sel, &from) else {
            return Ok(None);
        };
        let Some(column) = outputs.get(i).and_then(|o| column_of(&o.expr, &from.0)) else {
            return Ok(None);
        };
        // The first table with that name, as `column_of` finds it.
        let first = &sel.from[0];
        if let Some((_, table)) = self.plain_table(first, ctes)? {
            let is_column = column < table.columns.len()
                && from.0[column]
                    .1
                    .eq_ignore_ascii_case(&table.columns[column].name);
            return Ok(is_column.then(|| (table, column, sel.as_ref().clone())));
        }
        match self.derived_table(first, ctes)? {
            Some(query) if sel.joins.iter().all(|j| !j.has_using()) => {
                let _visit = match first {
                    TableFactor::Table { schema, name, .. } => {
                        let Some(view) = self.find_view(schema.as_deref(), name)? else {
                            return Ok(None);
                        };
                        let Some(visit) = self.visit_view(&view) else {
                            return Ok(None);
                        };
                        Some(visit)
                    }
                    _ => None,
                };
                self.source_of(describer, &query, column, ctes)
            }
            _ => Ok(None),
        }
    }

    // ---- Reading the table inside ----

    /// The result of `sel`, if it can read the table in the view or subquery in its `FROM` itself.
    #[allow(clippy::type_complexity)]
    #[inline(never)]
    pub(super) fn exec_merged(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        ctes: &CteMap,
        order_by: &[OrderByExpr],
        limit_hint: Option<usize>,
        mut in_order: bool,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        let merged = self.merge(sel, order_by, ctes)?;
        let last = match &merged {
            Some(m) => (&m.sel, &m.order_by[..], m.views),
            None => (sel, order_by, 0),
        };
        let depth = self.view_depth.get();
        let mut has_failed = false;
        if let Some(joined) = self.merge_joins(last, limit_hint, ctes)? {
            let _depth = CellGuard::set(&self.view_depth, depth + joined.views);
            let done = self.exec_joined(&joined, params, ctes, limit_hint);
            drop(_depth);
            match done {
                Ok(None) => {}
                Ok(found) => return Ok(found),
                Err(e) => {
                    self.if_original_may_work(e)?;
                    // Rows that tie have to be in the same order on all pages.
                    in_order = true;
                    has_failed = true;
                }
            }
        }
        // The joins may be further inside.
        if merged.is_none() && !(in_order && sel.joins.is_empty()) {
            return Ok(None);
        }
        let run = |sel, order_by| {
            let _keep = CellGuard::set(&self.keep_table_order, in_order);
            let first = FirstTable::default();
            self.exec_select(sel, params, ctes, order_by, limit_hint, None, first)
        };
        if has_failed {
            return self.run_as_written(|| run(sel, order_by)).map(Some);
        }
        let (last, last_order, views) = last;
        let _depth = CellGuard::set(&self.view_depth, depth + views);
        let res = run(last, last_order);
        drop(_depth);
        match res {
            Err(e) if merged.is_some() => {
                self.if_original_may_work(e)?;
                self.run_as_written(|| run(sel, order_by)).map(Some)
            }
            res => res.map(Some),
        }
    }

    /// The result of a query from [`Self::merge_joins`]: by the first rows of its first table, or else
    /// by all rows. `None` if `ORDER BY` does not start with a column of that table.
    #[allow(clippy::type_complexity)]
    #[inline(never)]
    fn exec_joined(
        &self,
        joined: &Merged,
        params: &[Value],
        ctes: &CteMap,
        limit: Option<usize>,
    ) -> SqlResult<Option<(Vec<ColumnInfo>, Vec<Vec<Value>>)>> {
        let none = CteMap::new();
        let ctes = if joined.views > 0 { &none } else { ctes };
        let (sel, order_by) = (&joined.sel, &joined.order_by);
        let (is_sorted, prefetched) =
            match self.first_rows_of_join(sel, params, ctes, order_by, limit)? {
                Tried::Done(columns, rows) => return Ok(Some((columns, rows))),
                Tried::Not {
                    is_sorted,
                    prefetched,
                } => (is_sorted, prefetched),
            };
        if !is_sorted {
            return Ok(None);
        }
        let first = FirstTable {
            is_sorted,
            rows: None,
            prefetched,
            rotated: None,
        };
        self.exec_select(sel, params, ctes, order_by, limit, None, first)
            .map(Some)
    }

    /// For `EXPLAIN`: the `SELECT` and the order that run in place of these.
    pub(super) fn explain_merged(
        &self,
        sel: &SelectStmt,
        params: &[Value],
        order_by: &[OrderByExpr],
        limit: Option<usize>,
    ) -> SqlResult<Option<(SelectStmt, Vec<OrderByExpr>)>> {
        let ctes = CteMap::new();
        let merged = self.merge(sel, order_by, &ctes)?;
        let last = match &merged {
            Some(m) => (&m.sel, &m.order_by[..], m.views),
            None => (sel, order_by, 0),
        };
        let joined = match self.merge_joins(last, limit, &ctes)? {
            Some(j) => match self.explain_ordered_join(&j.sel, params, &j.order_by, limit) {
                Ok(Some(_)) => Some(j),
                Ok(None) => None,
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => None,
            },
            None => None,
        };
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        Ok(joined.or(merged).map(|m| (m.sel, m.order_by)))
    }

    /// `sel` with what is in the view or subquery in its `FROM`, as far in as that works.
    #[inline(never)]
    pub(super) fn merge(
        &self,
        sel: &SelectStmt,
        order_by: &[OrderByExpr],
        ctes: &CteMap,
    ) -> SqlResult<Option<Merged>> {
        // With a primary key, `ctid` is the position in a full scan.
        if self.as_written.get() || self.needs_ctid.get() {
            return Ok(None);
        }
        let mut merged = self.merge_from(sel, order_by, 0, ctes)?;
        if merged.is_some() && !Purity::new(self).select(sel)? {
            return Ok(None);
        }
        while let Some(last) = &merged {
            match self.merge_from(&last.sel, &last.order_by, last.views, ctes)? {
                Some(next) => merged = Some(next),
                None => break,
            }
        }
        Ok(merged)
    }

    fn merge_from(
        &self,
        sel: &SelectStmt,
        order_by: &[OrderByExpr],
        views: usize,
        ctes: &CteMap,
    ) -> SqlResult<Option<Merged>> {
        let ([outer], []) = (&sel.from[..], &sel.joins[..]) else {
            return Ok(None);
        };
        let Some(query) = self.derived_table(outer, ctes)? else {
            return Ok(None);
        };
        let is_view = matches!(outer, TableFactor::Table { .. });
        if self.view_depth.get() + views >= MAX_VIEW_DEPTH {
            return Ok(None);
        }
        let Some(inner) = simple_select(&query) else {
            return Ok(None);
        };
        let from = &inner.from[0];
        let Some((qualifier, columns)) = names_of(outer) else {
            return Ok(None);
        };
        // What the view reads must not turn into a `WITH` query around it.
        let is_captured = match from {
            TableFactor::Table { schema, name, .. } => {
                schema.is_none() && ctes.contains_key(&name.to_ascii_lowercase())
            }
            _ => !ctes.is_empty(),
        };
        if is_view && is_captured {
            return Ok(None);
        }
        let describer = Describer::new(self, Some(ctes));
        let relation = describer.factor(from, &Default::default(), None);
        if describer.is_unsure() || has_twice(relation.0.iter().map(|(_, n)| n.as_str())) {
            return Ok(None);
        }
        let Some((mut names, outputs)) = outputs_of(&describer, inner, &relation) else {
            return Ok(None);
        };
        for (name, alias) in names.iter_mut().zip(columns) {
            name.clone_from(alias);
        }
        if has_twice(names.iter().map(String::as_str)) {
            return Ok(None);
        }

        // The other columns of a table may follow from its primary key, but not those of a view.
        if !sel.group_by.is_empty() {
            if !sel.is_plain_group_by() {
                return Ok(None);
            }
            let bindings: Vec<(Option<String>, String)> = names
                .iter()
                .map(|n| (qualifier.cloned(), n.clone()))
                .collect();
            let is_grouped = resolve_group_by(sel, &bindings).is_ok_and(|groups| {
                let grouping = Grouping::new(&groups, &bindings);
                grouping.check_output(&sel.projection).is_ok()
                    && sel
                        .having
                        .as_ref()
                        .is_none_or(|h| grouping.check(h).is_ok())
            });
            if !is_grouped {
                return Ok(None);
            }
        }

        // The table takes the name that the query had.
        let new = qualifier.map_or(UNNAMED, String::as_str);
        let inner_names: Vec<String> = relation.0.iter().map(|(_, n)| n.clone()).collect();
        let as_new = |name: &String| Expr::CompoundIdent(vec![new.into(), name.clone()]);
        let in_new: Vec<Expr> = inner_names.iter().map(as_new).collect();
        let own_name = relation.0.first().and_then(|(q, _)| q.as_deref());
        let of_table = Renamer {
            qualifier: own_name,
            names: &inner_names,
            exprs: &in_new,
            hidden: Some(&[]),
            used: RefCell::default(),
        };
        // A name that is not one of its columns belongs to a query further out.
        let is_own = |e: &Expr| {
            let mut own = true;
            for_each_column(e, &mut |q, name| {
                own = own
                    && q.is_none_or(|q| own_name.is_some_and(|o| o.eq_ignore_ascii_case(q)))
                    && !crate::ctid::is_system_column(name)
                    && of_table.column(name).is_some();
            });
            own
        };
        let mut exprs = Vec::with_capacity(outputs.len());
        for Output { mut expr, .. } in outputs {
            if !is_own(&expr) || !of_table.rename(&mut expr) {
                return Ok(None);
            }
            exprs.push(expr);
        }
        let mut inner_where = inner.where_clause.clone();
        if let Some(condition) = &mut inner_where
            && (!is_own(condition) || !of_table.rename(condition))
        {
            return Ok(None);
        }

        let mut hidden = inner_names.clone();
        hidden.extend(crate::ctid::SYSTEM_COLUMNS.map(|(name, _)| name.to_string()));
        let of_query = Renamer {
            qualifier: qualifier.map(String::as_str),
            names: &names,
            exprs: &exprs,
            hidden: Some(&hidden),
            used: RefCell::default(),
        };
        let sorts = order_by.iter().map(|ob| &ob.expr);
        let subqueries = (self::outputs(sel).chain(&sel.where_clause))
            .chain(sorts)
            .any(has_real_subquery);
        // The names in subqueries stay as they are, so they have to mean the same afterwards.
        if subqueries {
            let used = UsedNames::in_expressions(sel, order_by);
            let is_same = |i: usize| matches!(&exprs[i], Expr::CompoundIdent(parts) if parts[1].eq_ignore_ascii_case(&names[i]));
            let is_visible = |n: &String| names.iter().any(|name| name.eq_ignore_ascii_case(n));
            if qualifier.is_none()
                || used.uses(new, "\0")
                || (0..names.len()).any(|i| !is_same(i) && used.uses(new, &names[i]))
                || hidden.iter().any(|h| !is_visible(h) && used.uses(new, h))
            {
                return Ok(None);
            }
        }
        let Some((renamed, order_by)) = of_query.rename_select(sel, order_by) else {
            return Ok(None);
        };
        let mut from = from.clone();
        match &mut from {
            TableFactor::Table {
                schema,
                name,
                alias,
                ..
            } => {
                *alias = Some(new.to_string());
                // Some fast ways only know the names of tables without a schema.
                if schema.is_some()
                    && !ctes.contains_key(&name.to_ascii_lowercase())
                    && let Some(table) = self.resolve_table_cached(schema.as_deref(), name)?
                    && (self.resolve_table_cached(None, name)?).is_some_and(|t| t.id == table.id)
                {
                    *schema = None;
                }
            }
            TableFactor::Subquery { alias, .. } => *alias = Some(new.to_string()),
            _ => return Ok(None),
        }
        Ok(Some(Merged {
            sel: SelectStmt {
                from: vec![from],
                where_clause: both(inner_where, renamed.where_clause),
                ..renamed
            },
            order_by,
            views: views + usize::from(is_view),
        }))
    }

    /// `sel` with the joins of the view or subquery in its `FROM`, if `sel` only wants the first rows
    /// in some order. `views` were taken out of it before.
    ///
    /// The tables keep the names they have inside, so only the names in `sel` change.
    #[inline(never)]
    fn merge_joins(
        &self,
        (sel, order_by, views): (&SelectStmt, &[OrderByExpr], usize),
        limit: Option<usize>,
        ctes: &CteMap,
    ) -> SqlResult<Option<Merged>> {
        let ([outer], []) = (&sel.from[..], &sel.joins[..]) else {
            return Ok(None);
        };
        let sorts = order_by.iter().map(|ob| &ob.expr);
        if order_by.is_empty()
            || rows_limit(sel, limit).is_none()
            || !sel.distinct_on.is_empty()
            || self.as_written.get()
            || self.needs_ctid.get()
            || (outputs(sel).chain(&sel.where_clause))
                .chain(sorts)
                .any(has_real_subquery)
        {
            return Ok(None);
        }
        let Some(query) = self.derived_table(outer, ctes)? else {
            return Ok(None);
        };
        let Some(inner) = row_select(&query).filter(|sel| !sel.joins.is_empty()) else {
            return Ok(None);
        };
        let views = views + usize::from(matches!(outer, TableFactor::Table { .. }));
        let is_plain =
            |j: &Join| !j.has_using() && !matches!(j.join_type, JoinType::Right | JoinType::Full);
        if self.view_depth.get() + views > MAX_VIEW_DEPTH
            || !inner.joins.iter().all(is_plain)
            || query_uses_ctid(&query).anywhere
        {
            return Ok(None);
        }
        let Some((qualifier, columns)) = names_of(outer) else {
            return Ok(None);
        };
        // A view cannot see the `WITH` queries around it.
        let none = CteMap::new();
        let describer = Describer::new(self, Some(if views > 0 { &none } else { ctes }));
        let relation = describer.from(&inner.from, &inner.joins, None);
        // Two tables may have the same name in different schemas.
        let columns_of_all: HashSet<_> = (relation.0.iter())
            .map(|(q, n)| {
                (
                    q.as_ref().map(|q| q.to_ascii_lowercase()),
                    n.to_ascii_lowercase(),
                )
            })
            .collect();
        if describer.is_unsure() || columns_of_all.len() < relation.0.len() {
            return Ok(None);
        }
        let Some((mut names, outputs)) = outputs_of(&describer, inner, &relation) else {
            return Ok(None);
        };
        for (name, alias) in names.iter_mut().zip(columns) {
            name.clone_from(alias);
        }
        if has_twice(names.iter().map(String::as_str)) {
            return Ok(None);
        }
        let mut exprs = Vec::with_capacity(outputs.len());
        for Output { mut expr, .. } in outputs {
            // Otherwise `ORDER BY` could take it for a column of the result.
            if !add_qualifiers(&mut expr, &relation.0) {
                return Ok(None);
            }
            exprs.push(expr);
        }
        let of_query = Renamer {
            qualifier: qualifier.map(String::as_str),
            names: &names,
            exprs: &exprs,
            hidden: None,
            used: RefCell::default(),
        };
        let Some((renamed, order_by)) = of_query.rename_select(sel, order_by) else {
            return Ok(None);
        };
        if !Purity::new(self).select(sel)? {
            return Ok(None);
        }
        Ok(Some(Merged {
            sel: SelectStmt {
                from: inner.from.clone(),
                joins: inner.joins.clone(),
                where_clause: both(inner.where_clause.clone(), renamed.where_clause),
                ..renamed
            },
            order_by,
            views,
        }))
    }
}

/// Is a condition on the rows of `query` the same as one on what it reads?
fn may_filter(query: &Query) -> bool {
    query.limit.is_none() && query.offset.is_none() && query.locking.is_none()
}

/// The `SELECT` of a query that gives one row for each one of a table that it keeps.
fn simple_select(query: &Query) -> Option<&SelectStmt> {
    row_select(query).filter(|sel| sel.joins.is_empty())
}

/// The `SELECT` of a query that returns one row for each row of its tables that meets its conditions.
fn row_select(query: &Query) -> Option<&SelectStmt> {
    if !may_filter(query) || !query.with.is_empty() || !query.order_by.is_empty() {
        return None;
    }
    let sel = match &query.body {
        SetExpr::Select(sel) => sel,
        SetExpr::Query(q) => return row_select(q),
        _ => return None,
    };
    let is_table = match &sel.from[..] {
        [
            TableFactor::Table {
                schema,
                name,
                as_of: None,
                ..
            },
        ] => !is_system_name(schema.as_deref(), name),
        [tf @ TableFactor::Subquery { lateral: false, .. }] => tf.as_joins().is_none(),
        _ => false,
    };
    let is_simple = is_table
        && !sel.distinct
        && sel.distinct_on.is_empty()
        && !has_aggregates(sel)
        && !has_other_calls(sel)
        && !(outputs(sel).chain(&sel.where_clause)).any(has_real_subquery);
    is_simple.then_some(sel)
}

/// How the columns of a view or subquery in `FROM` are qualified, and new names of the first ones.
fn names_of(tf: &TableFactor) -> Option<(Option<&String>, &[String])> {
    match tf {
        TableFactor::Table { name, alias, .. } => Some((alias.as_ref().or(Some(name)), &[])),
        TableFactor::Subquery {
            alias, col_aliases, ..
        } => Some((alias.as_ref(), col_aliases)),
        _ => None,
    }
}

fn both(inner: Option<Expr>, own: Option<Expr>) -> Option<Expr> {
    match own {
        Some(own) => and(inner, own),
        None => inner,
    }
}

/// Write every column in `expr` with the name of its table. Returns whether that worked.
fn add_qualifiers(expr: &mut Expr, names: &Bindings) -> bool {
    if !matches!(expr, Expr::Identifier(_) | Expr::CompoundIdent(_)) {
        let mut done = true;
        for_each_child_mut(expr, &mut |e| done = done && add_qualifiers(e, names));
        return done;
    }
    let column = column_of(expr, names);
    let Some((Some(table), name)) = column.map(|i| &names[i]) else {
        return false;
    };
    // The query it comes from has no name.
    if table.starts_with('\0') {
        return false;
    }
    *expr = Expr::CompoundIdent(vec![table.clone(), name.clone()]);
    column_of(expr, names) == column
}

#[cfg(test)]
thread_local! {
    /// How many keys of the other tables a query in a join has got last.
    static PUSHED_KEYS: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    /// Checking keys for a query that finds few rows without them would take longer than it saves.
    #[test]
    fn a_query_that_finds_few_rows_gets_no_more_keys_than_that() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        );
        let mut s = Session::new(store.unwrap(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, k INT);
             INSERT INTO t SELECT i, i / 10 FROM generate_series(1, 20000) i;
             CREATE INDEX ON t (k)",
        )
        .unwrap();
        // The query in the join reads all of `t`, or 100 rows. Each key finds 10 rows.
        let (all, few) = ("", "WHERE k BETWEEN 1000 AND 1009");
        for (condition, last, keys) in [(all, 1020, 20), (few, 1001, 1), (few, 1020, 0)] {
            let q = format!("(SELECT k, count(*) AS n FROM t {condition} GROUP BY k)");
            let ids = format!("o.id BETWEEN 1001 AND {last}");
            for sql in [
                format!("SELECT sum(g.n) FROM t o JOIN {q} g ON g.k = o.id WHERE {ids}"),
                format!("SELECT sum(g.n) FROM t o LEFT JOIN {q} g ON g.k = o.id WHERE {ids}"),
                format!(
                    "WITH g AS {q} SELECT sum(g.n) FROM t o LEFT JOIN g ON g.k = o.id WHERE {ids}"
                ),
            ] {
                PUSHED_KEYS.set(0);
                let res = s.execute_sql(&sql).unwrap();
                let want = match (condition, last) {
                    ("", _) => "200",
                    (_, 1001) => "10",
                    _ => "90",
                };
                assert_eq!(res[0].rows[0][0].to_pg_text(), want, "{sql}");
                assert_eq!(PUSHED_KEYS.get(), keys, "{sql}");
            }
        }
    }
}
