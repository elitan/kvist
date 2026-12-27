//! Reading the rows of a large join in parts.
//!
//! One table is read in parts by a [`RowStream`]. The rows of the others are looked up in hash tables,
//! which are made before the first row and stay until the last one. So this is only for joins with one
//! large table. The usual way takes over whenever something is uncertain, as long as no row was sent.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};

use super::first_table::{and, max_lookup_cost};
use super::joins::row_key;
use super::stream::{
    Check, FirstPart, Output, PART_BYTES, RowStream, Source, all_hold, only_needs_row,
};
use super::*;
use crate::key_lookup::is_in_lookup_key;
use crate::vectorized::kinds;

/// What the hash tables of joins may take.
#[doc(hidden)]
pub struct JoinMemory {
    pub per_query: AtomicUsize,
    pub per_server: AtomicUsize,
    /// What they take now.
    pub used: AtomicUsize,
}

/// Only tests change the limits.
#[doc(hidden)]
pub static JOIN_MEMORY: JoinMemory = JoinMemory {
    per_query: AtomicUsize::new(64 << 20),
    per_server: AtomicUsize::new(256 << 20),
    used: AtomicUsize::new(0),
};

/// A table is only read in parts if it has at least this many rows for each row of another one. The
/// number of rows is an estimate, and which table is larger can decide the order of the result.
const TIMES_LARGER: u64 = 2;

/// If fewer rows than one in this many are left, reading the table on all cores is faster, and the
/// result is not that large.
pub(super) const ROWS_PER_RESULT: usize = 10;

/// After how many rows of a table to look at [`ROWS_PER_RESULT`].
pub(super) const FIRST_ROWS: usize = 2_000;

/// After how many rows to look whether the rest can fit at all.
const SAMPLED_ROWS: usize = 500;

/// How many bytes to count at once.
const COUNTED_BYTES: usize = 16 * 1024;

/// About what the allocator adds to a value.
const PER_ALLOCATION: usize = 16;

/// The memory that the hash tables of one query hold. It counts until this is dropped.
#[derive(Default)]
struct Held(AtomicUsize);

impl Held {
    /// Returns whether that is still within the limits.
    fn add(&self, bytes: usize) -> bool {
        let own = self.0.fetch_add(bytes, Relaxed) + bytes;
        let all = JOIN_MEMORY.used.fetch_add(bytes, Relaxed) + bytes;
        own <= JOIN_MEMORY.per_query.load(Relaxed) && all <= JOIN_MEMORY.per_server.load(Relaxed)
    }

    fn free(&self, bytes: usize) {
        self.0.fetch_sub(bytes, Relaxed);
        JOIN_MEMORY.used.fetch_sub(bytes, Relaxed);
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        JOIN_MEMORY.used.fetch_sub(*self.0.get_mut(), Relaxed);
    }
}

/// What a value has allocated. `None` for types whose size is not known here.
pub(super) fn allocated(value: &Value) -> Option<usize> {
    fn json(value: &serde_json::Value) -> usize {
        use serde_json::Value::*;
        const ITEM: usize = size_of::<serde_json::Value>();
        match value {
            Null | Bool(_) | Number(_) => 0,
            String(s) => s.capacity() + PER_ALLOCATION,
            Array(items) => {
                items.capacity() * ITEM + PER_ALLOCATION + items.iter().map(json).sum::<usize>()
            }
            Object(map) => (map.iter())
                .map(|(k, v)| k.capacity() + size_of::<std::string::String>() + ITEM + json(v))
                .map(|bytes| bytes + 2 * PER_ALLOCATION)
                .sum(),
        }
    }
    Some(match value {
        Value::Text(s) => s.capacity() + PER_ALLOCATION,
        Value::Bytea(b) => b.capacity() + PER_ALLOCATION,
        Value::Numeric(n) => 2 * n.digits.capacity() + PER_ALLOCATION,
        Value::Vector(v) => 4 * v.capacity() + PER_ALLOCATION,
        Value::Jsonb(v) => json(v),
        Value::Array(items) => {
            let own = items.capacity() * size_of::<Value>() + PER_ALLOCATION;
            (items.iter()).try_fold(own, |sum, v| Some(sum + allocated(v)?))?
        }
        Value::Row(_) | Value::TsVector(_) | Value::TsQuery(_) | Value::Spatial(_) => return None,
        _ => 0,
    })
}

const NONE: u32 = u32::MAX;

/// The rows of a table by their key, without those that have NULL there.
struct HashedRows {
    /// How many values a row has.
    width: usize,
    /// All rows, one after the other.
    values: Vec<Value>,
    /// The first row with each key.
    first: HashMap<HashableValue, u32>,
    /// For each row, the next one with the same key, or `NONE`.
    next: Vec<u32>,
}

impl HashedRows {
    fn row(&self, row: u32) -> &[Value] {
        let start = row as usize * self.width;
        &self.values[start..start + self.width]
    }
}

/// A table that is joined to those before it.
struct Step {
    /// A `LEFT JOIN`
    keeps_all: bool,
    /// Columns of the joined row that have the key.
    keys: Vec<(usize, JoinKeys)>,
    rows: HashedRows,
    /// Which value of a hashed row goes where in the joined one, for expressions and other keys.
    fill: Vec<(usize, usize)>,
    /// What is left of `ON`, if it has to be known here whether there is a match.
    on: Vec<Check>,
    /// Conditions that need this table and those before it.
    filter: Vec<Check>,
}

/// Where a step is, for the row that was read last.
#[derive(Clone, Copy)]
struct Place {
    /// The row in use. `NONE` stands for the NULLs of a `LEFT JOIN`.
    row: u32,
    /// The one to try next.
    next: u32,
    has_match: bool,
}

/// The tables that are joined to the one that a [`RowStream`] reads.
pub(super) struct Joined {
    /// Where the columns of that table start in a joined row.
    pub(super) start: usize,
    steps: Vec<Step>,
    /// The conditions that were checked before all tables were joined, for when one of them failed. If
    /// the row has no match in a later table, that is no error.
    again: Vec<Check>,
    /// The same for those on one joined table alone. Empty if its rows have met all of them.
    on_hashed: Vec<Check>,
    has_failed: bool,
    /// The joined row, only with the values that expressions and keys need.
    pub(super) row: Vec<Value>,
    places: Vec<Place>,
    /// May the row that was read last have more matches?
    pub(super) is_open: bool,
    /// How many rows were read, and how many joined ones they gave.
    pub(super) seen: (usize, usize),
    _held: Held,
}

impl Joined {
    /// Begin with the matches of the row that is in `row` now. `failed` if a condition on it did.
    pub(super) fn begin(&mut self, failed: bool) {
        self.is_open = true;
        self.places.clear();
        self.has_failed = failed;
    }

    /// Go on to the next match. `false` after the last one.
    pub(super) fn next_match(
        &mut self,
        row: &mut [Value],
        env: &RowEnv<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<bool> {
        loop {
            if !self.next_pair(row, env, interrupt)? {
                self.is_open = false;
                return Ok(false);
            }
            let again = self.has_failed.then_some(&self.again);
            let conditions = again.into_iter().flatten().chain(&self.on_hashed);
            if all_hold(conditions, row, env)? {
                self.seen.1 += 1;
                return Ok(true);
            }
        }
    }

    /// The same without the conditions that have to be checked at the end.
    fn next_pair(
        &mut self,
        row: &mut [Value],
        env: &RowEnv<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<bool> {
        if self.places.is_empty() {
            self.places.push(self.steps[0].find(row)?);
        }
        while let Some(last) = self.places.len().checked_sub(1) {
            interrupt.tick()?;
            let (place, step) = (&mut self.places[last], &self.steps[last]);
            if place.next != NONE {
                place.row = place.next;
                place.next = step.rows.next[place.row as usize];
                let found = step.rows.row(place.row);
                for &(from, to) in &step.fill {
                    row[to].clone_from(&found[from]);
                }
                if !all_hold(&step.on, row, env)? {
                    continue;
                }
            } else if step.keeps_all && !place.has_match {
                place.row = NONE;
                step.fill.iter().for_each(|&(_, to)| row[to] = Value::Null);
            } else {
                self.places.pop();
                continue;
            }
            place.has_match = true;
            match all_hold(&step.filter, row, env) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(_) => {
                    interrupt.check()?;
                    self.has_failed = true;
                }
            }
            match self.steps.get(last + 1) {
                Some(next) => self.places.push(next.find(row)?),
                None => return Ok(true),
            }
        }
        Ok(false)
    }

    /// Is this certainly the last match of the row that was read?
    pub(super) fn is_last(&self) -> bool {
        self.places.iter().all(|p| p.next == NONE)
    }

    /// The value that a joined table has in the current match.
    pub(super) fn value(&self, step: usize, column: usize) -> &Value {
        match self.places[step].row {
            NONE => &Value::Null,
            row => &self.steps[step].rows.row(row)[column],
        }
    }
}

impl Step {
    fn find(&self, row: &[Value]) -> SqlResult<Place> {
        for (column, _) in &self.keys {
            row[*column].loaded()?;
        }
        let is_interval = |(column, _): &(usize, _)| matches!(row[*column], Value::Interval(_));
        let key = match self.keys.iter().any(is_interval) {
            false => row_key(self.keys.iter().map(|(column, keys)| (&row[*column], keys))),
            // A merge in an early version could leave these in a `TEXT` column.
            true => {
                let texts = (self.keys.iter())
                    .map(|(column, _)| row[*column].cast_to(&DataType::Text))
                    .collect::<SqlResult<Vec<_>>>()?;
                row_key(texts.iter().zip(self.keys.iter().map(|(_, keys)| keys)))
            }
        };
        let first = key.and_then(|key| self.rows.first.get(&key));
        Ok(Place {
            row: NONE,
            next: first.copied().unwrap_or(NONE),
            has_match: false,
        })
    }
}

/// A table of the join.
struct JoinTable<'q> {
    qual: &'q str,
    table: Arc<TableSchema>,
    /// Roughly how many it has.
    rows: u64,
    /// Where its columns are in a joined row.
    columns: std::ops::Range<usize>,
    /// A `LEFT JOIN`
    keeps_all: bool,
    /// Conditions of `WHERE` on this table alone.
    own: Vec<Expr>,
}

/// Two columns of a joined row that have to be equal, and the conjunct that says so.
struct Equal {
    columns: (usize, usize),
    keys: JoinKeys,
    from: usize,
}

/// Can `query` be a join that is read in parts, from what it looks like?
pub(super) fn may_stream_join(from: &[TableFactor], joins: &[Join]) -> bool {
    let is_table = |t: &TableFactor| matches!(t, TableFactor::Table { as_of: None, .. });
    let is_plain = |j: &Join| {
        matches!(
            j.join_type,
            JoinType::Inner | JoinType::Left | JoinType::Cross
        ) && !j.has_using()
            // Most groups after a comma can be opened, see `open_groups`.
            && (is_table(&j.right)
                || j.join_type == JoinType::Cross
                    && (j.right.as_joins()).is_some_and(|(from, joins)| may_stream_join(from, joins)))
            && j.on.as_ref().is_none_or(only_needs_row)
    };
    from.len() == 1 && is_table(&from[0]) && joins.iter().all(is_plain)
}

/// Are all columns of `expr` in `names`? An `ON` cannot use those of a later table.
fn has_columns(expr: &Expr, names: &select::Bindings) -> bool {
    let mut found = true;
    super::levels::for_each_column(expr, &mut |table, name| {
        let is_it = |(t, n): &(Option<String>, String)| {
            let of_table = |q| (t.as_deref()).is_some_and(|t| t.eq_ignore_ascii_case(q));
            n.eq_ignore_ascii_case(name) && table.is_none_or(of_table)
        };
        found &= names.iter().any(is_it);
    });
    found
}

/// Values of these types are equal if and only if their keys are.
fn join_keys(a: &DataType, b: &DataType) -> Option<(JoinKeys, u32)> {
    let kind = |t: &DataType| match t {
        DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid => {
            Some(kinds(&Value::Int64(0)))
        }
        DataType::Text => Some(kinds(&Value::Text(String::new()))),
        DataType::Uuid => Some(kinds(&Value::Uuid(uuid::Uuid::nil()))),
        _ => None,
    };
    let (a, b) = (kind(a)?, kind(b)?);
    (a == b).then(|| (JoinKeys::for_kinds(a, b), a))
}

impl Session {
    /// The first part of `query` if it is a large join, and the rest. `None` if it has to run as usual.
    pub(super) fn start_join_stream(
        &self,
        query: &Query,
        params: &[Value],
    ) -> SqlResult<Option<(QueryResult, Option<RowStream>)>> {
        match &query.body {
            SetExpr::Select(sel) if !sel.joins.is_empty() => {}
            _ => return Ok(None),
        }
        match self.try_join_stream(query, params) {
            // The usual way tells what is wrong, if anything is.
            Err(e) => self.if_retry_may_help(e).map(|()| None),
            started => started,
        }
    }

    fn try_join_stream(
        &self,
        query: &Query,
        params: &[Value],
    ) -> SqlResult<Option<(QueryResult, Option<RowStream>)>> {
        let SetExpr::Select(sel) = &query.body else {
            return Ok(None);
        };
        if self.needs_ctid.get() || !may_stream_join(&sel.from, &sel.joins) {
            return Ok(None);
        }
        let ctes = CteMap::new();
        let opened = self.open_groups(sel, &ctes);
        // This is before all other work, which a join of a few rows would notice.
        if self.finds_one_row(&opened)? {
            return Ok(None);
        }
        let (limit, skip) = self.limit_and_offset(query, params, &ctes)?;
        if limit.is_some_and(|l| l.saturating_add(skip) < stream::FEW_ROWS) {
            return Ok(None);
        }
        // The usual way runs these joins as well. With an inner join, it may start with another table.
        let changed = (self.reduce_outer_joins(&opened, &ctes)).or(match opened {
            Cow::Owned(sel) => Some(Box::new(sel)),
            Cow::Borrowed(_) => None,
        });
        let changed = changed.map(|sel| Query {
            body: SetExpr::Select(sel),
            ..query.clone()
        });
        let query = changed.as_ref().unwrap_or(query);
        let SetExpr::Select(sel) = &query.body else {
            return Ok(None);
        };
        let Some(mut tables) = self.tables_of_join(sel, &ctes)? else {
            return Ok(None);
        };
        let Some(driving) = driving_table(&tables) else {
            return Ok(None);
        };
        // For fewer rows than the hash tables would have, the usual way looks them up.
        let others = (tables.iter().enumerate()).filter(|(i, _)| *i != driving);
        let others: u64 = others.map(|(_, t)| t.rows).sum();
        if limit.is_some_and(|l| (l.saturating_add(skip) as u64) < others) {
            return Ok(None);
        }
        let has_left = tables.iter().any(|t| t.keeps_all);
        let names: Vec<_> = (tables.iter())
            .flat_map(|t| column_bindings(&t.table, t.qual))
            .collect();
        let types: Vec<_> = tables.iter().flat_map(|t| column_types(&t.table)).collect();
        let sel = self.with_enum_order(sel, params, &ctes)?;

        // The conjuncts of each `ON`, and those of `WHERE` with the number of tables.
        let mut conjuncts: Vec<(usize, Expr)> = Vec::new();
        let ons = (sel.joins.iter().enumerate()).map(|(i, j)| (i + 1, "JOIN/ON", j.on.as_ref()));
        for (i, what, condition) in ons.chain([(tables.len(), "WHERE", sel.where_clause.as_ref())])
        {
            let Some(condition) = condition else {
                continue;
            };
            // `ON` only knows the tables before it.
            let end = tables.get(i).map_or(names.len(), |t| t.columns.end);
            let (names, types) = (&names[..end], &types[..end]);
            if !has_columns(condition, names) {
                return Ok(None);
            }
            select::check_unambiguous(condition, names)?;
            let condition = self.resolve_condition(condition, what, names, types, &ctes)?;
            // An enum has become a function that looks up its labels.
            if !only_needs_row(&condition) {
                return Ok(None);
            }
            let mut parts = Vec::new();
            split_and_conjuncts(&condition, &mut parts);
            conjuncts.extend(parts.into_iter().map(|c| (i, c.clone())));
        }
        // In the order of `compile_conditions`: the others must not fail for rows without these.
        conjuncts.sort_by_cached_key(|(_, c)| !self.is_comparison(c, params));
        let ranges: Vec<_> = tables.iter().map(|t| t.columns.clone()).collect();
        let table_of = |column: usize| ranges.iter().position(|r| r.contains(&column));
        let mut equal = Vec::new();
        for (from, (_, c)) in conjuncts.iter().enumerate() {
            if let Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = c
                && let Some(a) = select::column_of(left, &names)
                && let Some(b) = select::column_of(right, &names)
                && table_of(a) != table_of(b)
                && let Some((keys, _)) = join_keys(&types[a], &types[b])
            {
                equal.push(Equal {
                    columns: (a, b),
                    keys,
                    from,
                });
            }
        }

        // Which conditions are on one table alone.
        let where_at = tables.len();
        let mut own_of: Vec<Option<usize>> = vec![None; conjuncts.len()];
        for (own_of, (at, c)) in own_of.iter_mut().zip(&conjuncts) {
            // Without `LEFT JOIN`, `ON` is the same as `WHERE`.
            if *at != where_at && has_left {
                continue;
            }
            let mut used = vec![false; names.len()];
            stream::mark_columns(c, &names, &mut used);
            let uses = |t: &usize| used[ranges[*t].clone()].contains(&true);
            let mut of = (0..ranges.len()).filter(uses);
            let table = match (of.next(), of.next()) {
                (None, _) => driving,
                (Some(t), None) => t,
                _ => continue,
            };
            if !tables[table].keeps_all {
                tables[table].own.push(c.clone());
                *own_of = Some(table);
            }
        }

        // The usual way looks up a few rows of a table by their key.
        let Some(base) = self.few_rows(&tables[driving], None, params)? else {
            return Ok(None);
        };
        for (i, t) in tables.iter().enumerate() {
            if i != driving && !t.own.is_empty() && self.few_rows(t, None, params)?.is_none() {
                return Ok(None);
            }
        }
        let Some(order_by) = self.order_of_table(query, &tables[driving], &names, &ctes)? else {
            return Ok(None);
        };
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                select::check_unambiguous(expr, &names)?;
            }
        }
        let Some((source, snapshot, condition)) =
            self.source_of_join(&tables[driving], base, &order_by, params)?
        else {
            return Ok(None);
        };

        // Join the tables in the order of `FROM`, as far as there is a key for them.
        let mut plan: Vec<(usize, Vec<&Equal>)> = Vec::new();
        let mut joined = vec![driving];
        let mut left: Vec<usize> = (0..tables.len()).filter(|t| *t != driving).collect();
        while !left.is_empty() {
            let keys_of = |t: usize| -> Vec<&Equal> {
                let usable = |e: &&Equal| {
                    let at = conjuncts[e.from].0;
                    let (a, b) = (table_of(e.columns.0), table_of(e.columns.1));
                    let other = if a == Some(t) { b } else { a };
                    (a == Some(t) || b == Some(t))
                        && other.is_some_and(|o| joined.contains(&o))
                        && (!has_left || at == t || at == where_at && !tables[t].keeps_all)
                };
                equal.iter().filter(usable).collect()
            };
            let next = match has_left {
                true => Some((left[0], keys_of(left[0]))).filter(|(_, keys)| !keys.is_empty()),
                false => (left.iter().map(|&t| (t, keys_of(t)))).find(|(_, keys)| !keys.is_empty()),
            };
            let Some((t, keys)) = next else {
                return Ok(None);
            };
            left.retain(|l| *l != t);
            joined.push(t);
            plan.push((t, keys));
        }
        // Without `ORDER BY`, the usual way only starts from a later table for one key that is a
        // whole number.
        let is_int = |e: &Equal| {
            types[e.columns.0] != DataType::Text && types[e.columns.0] != DataType::Uuid
        };
        if driving > 0
            && order_by.is_empty()
            && !plan
                .iter()
                .all(|(_, keys)| matches!(keys[..], [key] if is_int(key)))
        {
            return Ok(None);
        }

        // Another page may be made in the usual way, so rows that tie have to come in the same order.
        // That is the order of the first table, or not known.
        if !order_by.is_empty() && (limit.is_some() || skip > 0) {
            let in_order = driving == 0 && plan.iter().is_sorted_by_key(|(t, _)| *t);
            let table = &tables[driving].table;
            let is_sorted_by = |c: &usize| {
                (order_by.iter()).any(|ob| {
                    select::column_of(&ob.expr, &names[ranges[driving].clone()]) == Some(*c)
                })
            };
            let no_ties = !table.primary_key.is_empty()
                && table.primary_key.iter().all(is_sorted_by)
                && tables.len() == 2;
            if !in_order && !no_ties {
                return Ok(None);
            }
        }

        // What is left to check, and where.
        let mut is_key = vec![false; conjuncts.len()];
        for key in plan.iter().flat_map(|(_, keys)| keys) {
            is_key[key.from] = true;
        }
        // The usual way can also look up rows by keys of other types and by expressions. Without them,
        // there may be many rows to try for each one.
        let bindings: Vec<&select::Bindings> = ranges.iter().map(|r| &names[r.clone()]).collect();
        let is_other_key = |(is_key, (at, c)): (&bool, &(usize, Expr))| {
            let known = &bindings[..bindings.len().min(at + 1)];
            !is_key && super::computed_keys::equal_sides(c, known).is_some()
        };
        if is_key.iter().zip(&conjuncts).any(is_other_key) {
            return Ok(None);
        }
        let compile = |c: &Expr| (compile_expr(c, &names, params), c.clone());
        let (mut again, mut on_hashed) = (Vec::new(), Vec::new());
        let mut filters: Vec<Vec<Check>> = plan.iter().map(|_| Vec::new()).collect();
        let mut ons: Vec<Vec<Check>> = tables.iter().map(|_| Vec::new()).collect();
        for (i, (at, c)) in conjuncts.iter().enumerate() {
            match (is_key[i], own_of[i]) {
                (true, _) => {}
                (_, Some(t)) if t == driving => again.push(compile(c)),
                (_, Some(_)) => on_hashed.push(compile(c)),
                _ if *at != where_at && has_left => ons[*at].push(compile(c)),
                _ => {
                    let mut used = vec![false; names.len()];
                    stream::mark_columns(c, &names, &mut used);
                    let uses =
                        |(t, _): &(usize, Vec<&Equal>)| used[ranges[*t].clone()].contains(&true);
                    let step = plan.iter().rposition(uses).unwrap_or(plan.len() - 1);
                    filters[step].push(compile(c));
                    again.push(compile(c));
                }
            }
        }

        let driving_table = &tables[driving].table;
        let mut stream = self.new_stream(driving_table, (source, snapshot), condition, params);
        (stream.limit, stream.skip) = (limit, skip);
        (stream.names, stream.types) = (names, types);
        let (names, types) = (&stream.names, &stream.types);
        let own_names = &names[tables[driving].columns.clone()];
        stream.conditions = (tables[driving].own.iter())
            .map(|c| (compile_expr(c, own_names, params), c.clone()))
            .collect();
        let sel = self.resolve_select(&sel, names, types, &ctes)?;
        let found = self.outputs_of(&sel.projection, (names, types), params, &ctes)?;
        let Some((outputs, columns)) = found else {
            return Ok(None);
        };
        (stream.outputs, stream.columns) = (outputs, columns);

        // Which columns a joined row has to have, and which others to read.
        let mark = |checks: &[Check], used: &mut [bool]| {
            (checks.iter()).for_each(|(_, c)| stream::mark_columns(c, &stream.names, used));
        };
        let mut needed = vec![false; stream.names.len()];
        for key in plan.iter().flat_map(|(_, keys)| keys) {
            needed[key.columns.0] = true;
            needed[key.columns.1] = true;
        }
        ons.iter()
            .chain(&filters)
            .for_each(|on| mark(on, &mut needed));
        for output in &stream.outputs {
            if let Output::Expr(output) = output {
                stream::mark_columns(&output.1, &stream.names, &mut needed);
            }
        }
        let mut wanted = needed.clone();
        mark(&again, &mut wanted);
        mark(&on_hashed, &mut wanted);
        let of_outputs = stream::take_unused(&mut stream.outputs, &stream.names);
        (wanted.iter_mut().zip(of_outputs)).for_each(|(w, used)| *w |= used);
        if self.read_all_columns.get() {
            wanted.fill(true);
        }
        stream.wanted = wanted[tables[driving].columns.clone()].to_vec();
        if !stream.keeps_many(tables[driving].columns.clone(), &self.interrupt)? {
            return Ok(None);
        }

        let held = Held::default();
        let failed = AtomicBool::new(false);
        let plan: Vec<_> = (plan.into_iter())
            .map(|(t, keys)| {
                let own = tables[t].columns.clone();
                let keys: Vec<(usize, usize, JoinKeys)> = (keys.into_iter())
                    .map(|e| match own.contains(&e.columns.0) {
                        true => (e.columns.1, e.columns.0, e.keys),
                        false => (e.columns.0, e.columns.1, e.keys),
                    })
                    .collect();
                let wanted: Vec<usize> = own.filter(|c| wanted[*c]).collect();
                (t, keys, wanted)
            })
            .collect();
        // Those with a condition come first. If it leaves only a few rows, the usual way starts with
        // them as well, see `filtered_first`, and may not need all of the others.
        let mut order: Vec<usize> = (0..plan.len()).collect();
        order.sort_by_key(|&i| tables[plan[i].0].own.is_empty());
        let mut hashed: Vec<Option<HashedRows>> = plan.iter().map(|_| None).collect();
        for i in order {
            let (t, keys, wanted) = &plan[i];
            let table = &tables[*t];
            #[cfg(test)]
            tests::HASHED.with_borrow_mut(|names| names.push(table.table.name.clone()));
            let rows = self.hash_table(table, wanted, keys, params, &held, &failed)?;
            let Some(rows) = rows else {
                return Ok(None);
            };
            // By a few keys, the rows of the large table are looked up.
            for &(l, r, _) in keys {
                let Some(at) = l.checked_sub(tables[driving].columns.start) else {
                    continue;
                };
                let driving = &tables[driving];
                let column = wanted.iter().position(|w| *w == r).unwrap_or(0);
                if !table.keeps_all
                    && at < driving.table.columns.len()
                    && is_in_lookup_key(&driving.table, at)
                    && rows.first.len() as u64 <= max_lookup_cost(driving.rows)
                {
                    let values = rows.values.iter().skip(column).step_by(rows.width);
                    let max = max_lookup_cost(driving.rows);
                    let of = (&*driving.table, driving.qual);
                    let list = self.value_list(of, at, values, max)?;
                    if self.few_rows(driving, list, params)?.is_none() {
                        return Ok(None);
                    }
                }
            }
            hashed[i] = Some(rows);
        }
        let mut steps = Vec::new();
        for ((t, keys, wanted), rows) in plan.into_iter().zip(hashed.into_iter().flatten()) {
            for output in &mut stream.outputs {
                if let Output::Take(c) | Output::Copy(c) = output
                    && let Some(place) = wanted.iter().position(|w| w == c)
                {
                    *output = Output::Joined(steps.len(), place);
                }
            }
            steps.push(Step {
                keeps_all: tables[t].keeps_all,
                keys: keys.iter().map(|&(l, _, k)| (l, k)).collect(),
                rows,
                fill: wanted.into_iter().enumerate().collect(),
                on: std::mem::take(&mut ons[t]),
                filter: std::mem::take(&mut filters[steps.len()]),
            });
        }
        match failed.into_inner() {
            true => mark(&on_hashed, &mut needed),
            false => on_hashed.clear(),
        }
        for step in &mut steps {
            step.fill.retain(|(_, column)| needed[*column]);
        }
        stream.joined = Some(Box::new(Joined {
            start: tables[driving].columns.start,
            places: Vec::with_capacity(steps.len()),
            steps,
            again,
            on_hashed,
            has_failed: false,
            row: vec![Value::Null; stream.names.len()],
            is_open: false,
            seen: (0, 0),
            _held: held,
        }));

        let first = stream.next_part(&self.interrupt)?;
        let (read, found) = stream.joined.as_ref().map_or((0, 0), |j| j.seen);
        if !stream.is_done() && found < read / ROWS_PER_RESULT {
            return Ok(None);
        }
        let first = QueryResult::rows(stream.columns.clone(), first);
        Ok(Some((first, (!stream.is_done()).then_some(stream))))
    }

    /// Does `WHERE` give the primary key of a table?
    fn finds_one_row(&self, sel: &SelectStmt) -> SqlResult<bool> {
        let mut conjuncts = Vec::new();
        if let Some(condition) = &sel.where_clause {
            split_and_conjuncts(condition, &mut conjuncts);
        }
        let is_constant = |e: &Expr| matches!(e, Expr::Literal(_) | Expr::Param(_));
        for c in conjuncts {
            let Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = c
            else {
                continue;
            };
            let (table, column) = match (&**left, &**right) {
                (column, value) | (value, column) if is_constant(value) => match column {
                    Expr::Identifier(name) => (None, name),
                    Expr::CompoundIdent(parts) if parts.len() == 2 => (Some(&parts[0]), &parts[1]),
                    _ => continue,
                },
                _ => continue,
            };
            for factor in sel.from.iter().chain(sel.joins.iter().map(|j| &j.right)) {
                let TableFactor::Table {
                    schema,
                    name,
                    alias,
                    ..
                } = factor
                else {
                    continue;
                };
                let qual = alias.as_ref().unwrap_or(name);
                if table.is_some_and(|t| !t.eq_ignore_ascii_case(qual)) {
                    continue;
                }
                let found = self.resolve_table_cached(schema.as_deref(), name)?;
                if found.is_some_and(|t| {
                    matches!(t.primary_key[..], [c] if t.columns[c].name.eq_ignore_ascii_case(column))
                }) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// The tables of a join. `None` if one of them is no plain table, or if two have the same name.
    fn tables_of_join<'q>(
        &self,
        sel: &'q SelectStmt,
        ctes: &CteMap,
    ) -> SqlResult<Option<Vec<JoinTable<'q>>>> {
        let mut tables: Vec<JoinTable<'q>> = Vec::with_capacity(sel.joins.len() + 1);
        let joined = (sel.joins.iter()).map(|j| (&j.right, j.join_type == JoinType::Left));
        for (factor, keeps_all) in [(&sel.from[0], false)].into_iter().chain(joined) {
            let Some((qual, table)) = self.plain_table(factor, ctes)? else {
                return Ok(None);
            };
            if tables.iter().any(|t| t.qual.eq_ignore_ascii_case(qual)) {
                return Ok(None);
            }
            let start = tables.last().map_or(0, |t| t.columns.end);
            tables.push(JoinTable {
                qual,
                rows: self.rough_rows(&table)?,
                columns: start..start + table.columns.len(),
                table,
                keeps_all,
                own: Vec::new(),
            });
        }
        Ok(Some(tables))
    }

    /// `ORDER BY`, if it only has columns of `table`.
    fn order_of_table(
        &self,
        query: &Query,
        table: &JoinTable<'_>,
        names: &select::Bindings,
        ctes: &CteMap,
    ) -> SqlResult<Option<Vec<OrderByExpr>>> {
        if query.order_by.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let plan = OutputPlan::new(&query.body, &query.order_by)?;
        let has_enum = (self.enum_sort_keys(query, &plan, ctes)?.iter()).any(Option::is_some);
        let Some(order_by) = plan.scan_order(&query.body, &query.order_by) else {
            return Ok(None);
        };
        let mut found = Vec::with_capacity(order_by.len());
        for ob in order_by {
            select::check_unambiguous(&ob.expr, names)?;
            let column = select::column_of(&ob.expr, names);
            let Some(column) = column.filter(|c| table.columns.contains(c)) else {
                return Ok(None);
            };
            let column = &table.table.columns[column - table.columns.start];
            let name = vec![table.qual.to_string(), column.name.clone()];
            found.push(OrderByExpr {
                expr: Expr::CompoundIdent(name),
                ..ob
            });
        }
        Ok((!has_enum).then_some(found))
    }

    /// How to read the rows of `table` that meet its own conditions and `more`. `None` if that is by a
    /// few keys.
    fn few_rows(
        &self,
        table: &JoinTable<'_>,
        more: Option<Expr>,
        params: &[Value],
    ) -> SqlResult<Option<(ScanPlan, Option<Expr>)>> {
        let condition = table.own.iter().cloned().fold(more, and);
        let max = max_lookup_cost(table.rows);
        let plan = self.plan_early_scan(
            &table.table,
            table.qual,
            condition.as_ref(),
            params,
            max,
            &[],
        )?;
        Ok(match plan {
            (_, true) => None,
            (plan, false) => Some((plan, condition)),
        })
    }

    /// Where to read the rows of the large table from, in the order of `order_by`, and its condition.
    #[allow(clippy::type_complexity)]
    fn source_of_join(
        &self,
        table: &JoinTable<'_>,
        (base, condition): (ScanPlan, Option<Expr>),
        order_by: &[OrderByExpr],
        params: &[Value],
    ) -> SqlResult<Option<(Source, Arc<ReadSnapshot>, Option<Expr>)>> {
        let (names, types) = (
            column_bindings(&table.table, table.qual),
            column_types(&table.table),
        );
        let condition = (condition.as_ref())
            .map(|c| self.condition_for_indexes((&table.table, table.qual), c, params));
        let snapshot = self.current_view_snapshot()?;
        let found = self.with_scan_view(|view| {
            let scan = FirstPart {
                view,
                table: &table.table,
                alias: Some(table.qual),
                names: &names,
                types: &types,
                where_clause: condition.as_deref(),
                order_by,
                limit: None,
                params,
                columns: None,
                snapshot: snapshot.as_ref(),
            };
            let env = &RowEnv::empty(params, &self.branch);
            let planning = Planning {
                view,
                env,
                interrupt: &self.interrupt,
                max_lookup_cost: 0,
                known_rows: &[],
            };
            // `base` was chosen without the order. An index that has it is worth reading more rows.
            let in_order = match scan.order_by {
                [] => None,
                by => {
                    let condition = scan.where_clause;
                    Some(plan_table_scan(
                        &planning, scan.table, scan.alias, condition, by, None,
                    )?)
                }
            };
            for plan in in_order.iter().chain([&base]) {
                if let Some(found) = self.stream_source(plan, &scan)? {
                    return Ok(Some(found));
                }
            }
            let all = plan_table_scan(&planning, scan.table, scan.alias, None, &[], None)?;
            self.stream_source(&all, &scan)
        })?;
        Ok(found.map(|(source, snapshot)| (source, snapshot, condition.map(Cow::into_owned))))
    }

    /// Put the `wanted` columns of a table in memory, by its keys. `None` if that takes too much, or if
    /// few rows meet its conditions.
    fn hash_table(
        &self,
        table: &JoinTable<'_>,
        wanted: &[usize],
        keys: &[(usize, usize, JoinKeys)],
        params: &[Value],
        held: &Held,
        failed: &AtomicBool,
    ) -> SqlResult<Option<HashedRows>> {
        const INDEXED: usize = size_of::<(HashableValue, u32)>() + 1 + size_of::<u32>();
        let width = wanted.len();
        let least = (width * size_of::<Value>() + INDEXED) as u64;
        let most = JOIN_MEMORY.per_query.load(Relaxed) as u64;
        if table.own.is_empty() && table.rows.saturating_mul(least) > most {
            return Ok(None);
        }
        let start = table.columns.start;
        let own: Vec<usize> = wanted.iter().map(|c| c - start).collect();
        let place = |c: usize| own.iter().position(|o| *o == c - start).unwrap_or(0);
        let keys: Vec<(usize, JoinKeys)> = keys.iter().map(|&(_, r, k)| (place(r), k)).collect();
        let names = column_bindings(&table.table, table.qual);
        // The others may need more of the session than other threads have, see `thread_state`.
        let conditions: Vec<CompiledExpr> = (table.own.iter())
            .filter_map(|c| compile_expr(c, &names, params))
            .collect();
        if conditions.len() < table.own.len() {
            failed.store(true, Relaxed);
        }
        let types = column_types(&table.table);
        let interrupt = &*self.interrupt;
        let mut mask = vec![false; names.len()];
        own.iter().for_each(|c| mask[*c] = true);
        let condition = table.own.iter().cloned().fold(None, and);
        let range =
            self.primary_key_range((table.qual, &table.table), condition.as_ref(), params)?;
        let mut columns = Columns::new(table.table.id, mask);
        if let Some(where_clause) = &condition {
            columns = columns.with_filter(LazyFilter {
                where_clause,
                table: &table.table,
                names: &names,
                params,
                made: OnceLock::new(),
            });
        }
        let decoder = RowDecoder::new(&table.table);
        let has_kind: Vec<u32> = (keys.iter())
            .filter_map(|(k, _)| join_keys(&types[own[*k]], &types[own[*k]]).map(|(_, kind)| kind))
            .collect();

        #[derive(Default)]
        struct Part {
            row: Vec<Value>,
            values: Vec<Value>,
            /// What was not added to `held` yet, and what was.
            bytes: usize,
            held: usize,
            read: usize,
        }
        let gives_up = AtomicBool::new(false);
        let give_up = || -> SqlResult<()> {
            gives_up.store(true, Relaxed);
            Err(SqlError::internal("this table is not put in memory"))
        };
        let new_part = || Part {
            row: vec![Value::Null; names.len()],
            ..Part::default()
        };
        let parts = self.fold_key_range(range, Some(&columns), new_part, |part, raw| {
            decoder.decode_into_mask(raw, &columns.wanted, columns.end, &mut part.row)?;
            part.read += 1;
            if part.read == SAMPLED_ROWS {
                let row = (part.held + part.bytes) / SAMPLED_ROWS;
                // The number of rows is an estimate, so this has to be clear.
                if table.rows.saturating_mul(row as u64) / 2 > most {
                    return give_up();
                }
            }
            if part.read == FIRST_ROWS
                && !conditions.is_empty()
                && part.values.len() / width < FIRST_ROWS / ROWS_PER_RESULT
            {
                return give_up();
            }
            match matches_all(&conditions, &part.row) {
                Ok(true) => {}
                Ok(false) => return Ok(()),
                // Maybe for a row without a match.
                Err(e @ (SqlError::ColumnNotRead { .. } | SqlError::Store(_))) => return Err(e),
                Err(_) => {
                    interrupt.check()?;
                    failed.store(true, Relaxed);
                }
            }
            for ((k, _), kind) in keys.iter().zip(&has_kind) {
                match kinds(part.row[own[*k]].loaded()?) {
                    0 => return Ok(()),
                    found if found != *kind => return give_up(),
                    _ => {}
                }
            }
            let places = part.values.capacity();
            part.values.reserve(width);
            part.bytes += (part.values.capacity() - places) * size_of::<Value>();
            for &c in &own {
                let value = std::mem::replace(&mut part.row[c], Value::Null);
                let Some(bytes) = allocated(value.loaded()?) else {
                    return give_up();
                };
                part.bytes += bytes;
                part.values.push(value);
            }
            if part.bytes >= COUNTED_BYTES {
                part.held += part.bytes;
                if !held.add(std::mem::take(&mut part.bytes)) {
                    return give_up();
                }
            }
            Ok(())
        });
        let parts = match parts {
            Err(_) if gives_up.into_inner() => {
                self.interrupt.check()?;
                return Ok(None);
            }
            parts => parts?,
        };
        let count = parts.iter().map(|p| p.values.len()).sum::<usize>() / width;
        let read: usize = parts.iter().map(|p| p.read).sum();
        let is_few = !conditions.is_empty() && count < read / ROWS_PER_RESULT;
        let bytes = parts.iter().map(|p| p.bytes).sum::<usize>();
        // The table for the keys has at least 1/8 more places than keys, and a power of two.
        let places = (count + count / 7 + 1).next_power_of_two();
        // For a moment, the values are there twice, but not what they have allocated.
        let all = count * width * size_of::<Value>();
        if is_few || !held.add(bytes + all + places * INDEXED) || count >= NONE as usize {
            return Ok(None);
        }
        let copied: usize = parts.iter().map(|p| p.values.capacity()).sum();
        let mut values = Vec::with_capacity(count * width);
        parts.into_iter().for_each(|p| values.extend(p.values));
        held.free(copied * size_of::<Value>());
        let mut rows = HashedRows {
            width,
            values,
            first: HashMap::with_capacity(count),
            next: vec![NONE; count],
        };
        let mut key_bytes = 0;
        // From the last one, so that those with the same key come in the order of the table.
        for i in (0..count).rev() {
            self.interrupt.tick()?;
            let row = &rows.values[i * width..(i + 1) * width];
            let Some(key) = row_key(keys.iter().map(|(k, keys)| (&row[*k], keys))) else {
                continue;
            };
            key_bytes += key_size(&key);
            if key_bytes >= COUNTED_BYTES && !held.add(std::mem::take(&mut key_bytes)) {
                return Ok(None);
            }
            if let Some(next) = rows.first.insert(key, i as u32) {
                rows.next[i] = next;
            }
        }
        Ok(held.add(key_bytes).then_some(rows))
    }
}

/// What a key has allocated.
fn key_size(key: &HashableValue) -> usize {
    match key {
        HashableValue::Text(s) => s.capacity() + PER_ALLOCATION,
        HashableValue::Bytes(b) => b.capacity() + PER_ALLOCATION,
        HashableValue::List(items) => {
            let own = items.capacity() * size_of::<HashableValue>() + PER_ALLOCATION;
            own + items.iter().map(key_size).sum::<usize>()
        }
        _ => 0,
    }
}

/// The table to read in parts: the largest one, or with a `LEFT JOIN` the first one. `None` if it is not
/// clearly larger than the others, or too small to be worth it.
fn driving_table(tables: &[JoinTable<'_>]) -> Option<usize> {
    let largest = match tables.iter().any(|t| t.keeps_all) {
        true => 0,
        false => (0..tables.len()).max_by_key(|&t| (tables[t].rows, std::cmp::Reverse(t)))?,
    };
    let rows = tables[largest].rows;
    let is_larger = |(i, t): (usize, &JoinTable<'_>)| i == largest || t.rows <= rows / TIMES_LARGER;
    // Four parts, or the first rows would not come much earlier.
    let least = (4 * PART_BYTES.load(Relaxed) / stream::BYTES_PER_ROW) as u64;
    (rows >= least && tables.iter().enumerate().all(is_larger)).then_some(largest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

    thread_local! {
        /// The tables that joins began to put in memory.
        pub(super) static HASHED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    /// With such a filter, the usual way only reads the rows that it finds, see `filtered_first`.
    #[test]
    fn a_filter_that_finds_few_rows_comes_first() {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "SET statement_timeout = '20s';
             CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE, name TEXT);
             CREATE TABLE shops (id INT PRIMARY KEY, name TEXT);
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, shop_id INT);
             INSERT INTO users SELECT i, 'u' || i, 'name ' || i FROM generate_series(1, 5000) i;
             INSERT INTO shops SELECT i, 'shop ' || i FROM generate_series(1, 50) i;
             INSERT INTO orders SELECT i, 1 + i % 5000, 1 + i % 50 FROM generate_series(1, 50000) i;
             CREATE INDEX ON orders (user_id)",
        )
        .unwrap();
        let joins = "orders o JOIN shops s ON s.id = o.shop_id JOIN users u ON u.id = o.user_id";
        // The filters on `u` make this one an inner join as well.
        let outer = joins.replace("JOIN", "LEFT JOIN");
        for (condition, count, is_parted, hashed) in [
            ("u.email = 'u5'", 10, false, &[][..]),
            ("u.id = 5", 10, false, &[]),
            // Without an index, it has to look at some of the users.
            ("u.name = 'name 5'", 10, false, &["users"]),
            ("u.name <> 'name 5'", 49_990, true, &["users", "shops"]),
            ("o.id > 0", 50_000, true, &["shops", "users"]),
        ] {
            for joins in [joins, &outer] {
                let sql = format!("SELECT o.id, u.name, s.name FROM {joins} WHERE {condition}");
                let stmt = crate::parser::parse_one(&sql).unwrap();
                HASHED.take();
                subquery::READS.take();
                let res = s.execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()));
                let (first, rest) = res.unwrap();
                let mut rows = first.rows.len();
                assert_eq!(rest.is_some(), is_parted, "{sql}");
                if let Some((mut rest, running)) = rest {
                    drop(running);
                    while !rest.is_done() {
                        rows += s.next_rows(&mut rest).unwrap().len();
                    }
                }
                assert_eq!(rows, count, "{sql}");
                assert_eq!(HASHED.take(), hashed, "{sql}");
                if !is_parted {
                    let (found, scanned) = subquery::READS.take();
                    assert!(found <= 50, "found {found} rows: {sql}");
                    let orders = s.resolve_table_cached(None, "orders").unwrap().unwrap();
                    assert!(!scanned.contains(&orders.id), "{sql}");
                }
            }
        }
    }
}
