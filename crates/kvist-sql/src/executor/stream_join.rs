//! Reading the rows of a large join in parts.
//!
//! One table is read in parts by a [`RowStream`]. The rows of the others are looked up in hash tables,
//! which are made before the first row and stay until the last one. So this is only for joins with one
//! large table. The usual way takes over whenever something is uncertain, as long as no row was sent.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use super::first_table::{and, max_lookup_cost};
use super::hashed_rows::{
    COUNTED_BYTES, ColKind, HashedCol, HashedIndex, HashedKeyKind, HashedRows, Held, NONE,
    key_size, new_fast_map, text_key_size,
};
use super::joins::row_key;
use super::stream::{
    Check, FirstPart, Output, PART_BYTES, RowStream, Source, all_hold, only_needs_row,
};
use super::*;
use crate::key_lookup::{is_in_lookup_key, starts_lookup_key};
use crate::vectorized::kinds;

/// A table is only read in parts if it has at least this many rows for each row of another one. The
/// number of rows is an estimate, and which table is larger can decide the order of the result.
const TIMES_LARGER: u64 = 2;

/// If fewer rows than one in this many are left, reading the table on all cores is faster, and the
/// result is not that large.
pub(super) const ROWS_PER_RESULT: usize = 10;

/// After how many pairs of rows to look whether they become rows of the result.
const MOST_PAIRS: usize = 50_000;

/// After how many rows of a table to look at [`ROWS_PER_RESULT`].
pub(super) const FIRST_ROWS: usize = 2_000;

/// After how many rows to look whether the rest can fit at all.
const SAMPLED_ROWS: usize = 500;

/// A table that is joined to those before it.
pub(super) struct Step {
    /// A `LEFT JOIN`
    pub(super) keeps_all: bool,
    /// Columns of the joined row that have the key.
    keys: Vec<(usize, JoinKeys)>,
    pub(super) rows: HashedRows,
    /// The columns of the joined row that a hashed one has.
    pub(super) columns: Vec<usize>,
    /// Which value of a hashed row goes where in the joined one, for expressions and other keys.
    pub(super) fill: Vec<(usize, usize)>,
    /// What is left of `ON`, if it has to be known here whether there is a match.
    on: Vec<Check>,
    /// Conditions that need this table and those before it.
    filter: Vec<Check>,
}

impl Steps {
    /// Is it known without reading the large table that nothing matches?
    pub(super) fn have_no_match(&self) -> bool {
        (self.steps.iter()).any(|s| !s.keeps_all && s.rows.len() == 0)
    }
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

/// The tables that are joined to the one that is read, for all threads that read it.
pub(super) struct Steps {
    pub(super) steps: Vec<Step>,
    /// The conditions that were checked before all tables were joined, for when one of them failed. If
    /// the row has no match in a later table, that is no error.
    again: Vec<Check>,
    /// The same for those on one joined table alone. Empty if its rows have met all of them.
    on_hashed: Vec<Check>,
    /// Can the usual way still run if this one is slower?
    pub(super) may_give_up: bool,
}

/// Where a thread is in the matches of the row that it read last.
#[derive(Default)]
pub(super) struct Matches {
    has_failed: bool,
    places: Vec<Place>,
    /// Pairs that needed another table to be a match, for [`Self::is_wasteful`].
    tried: usize,
    found: usize,
}

impl Matches {
    /// Begin with the matches of another row. `failed` if a condition on it did.
    pub(super) fn begin(&mut self, failed: bool) {
        self.places.clear();
        self.has_failed = failed;
    }

    /// Go on to the next match of the row that is in `row`. `false` after the last one.
    pub(super) fn next(
        &mut self,
        joined: &Steps,
        row: &mut [Value],
        env: &RowEnv<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<bool> {
        loop {
            if !self.next_pair(joined, row, env, interrupt)? {
                return Ok(false);
            }
            let again = self.has_failed.then_some(&joined.again);
            let conditions = again.into_iter().flatten().chain(&joined.on_hashed);
            if all_hold(conditions, row, env)? {
                self.found += 1;
                return Ok(true);
            }
        }
    }

    /// Have nearly all pairs of rows no match in a later table? The usual way knows that before it makes
    /// them, see `next_table`.
    fn is_wasteful(&self) -> bool {
        self.tried > MOST_PAIRS && self.found < self.tried / ROWS_PER_RESULT
    }

    /// The same without the conditions that have to be checked at the end.
    fn next_pair(
        &mut self,
        joined: &Steps,
        row: &mut [Value],
        env: &RowEnv<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<bool> {
        let steps = &joined.steps;
        if self.places.is_empty() {
            self.places.push(steps[0].find(row)?);
        }
        while let Some(last) = self.places.len().checked_sub(1) {
            interrupt.tick()?;
            let (place, step) = (&mut self.places[last], &steps[last]);
            if place.next != NONE {
                place.row = place.next;
                place.next = step.rows.next_of(place.row);
                for &(from, to) in &step.fill {
                    step.rows.copy_value(place.row, from, &mut row[to]);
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
                Err(e @ (SqlError::ColumnNotRead { .. } | SqlError::Store(_))) => return Err(e),
                Err(_) => {
                    interrupt.check()?;
                    self.has_failed = true;
                }
            }
            let Some(next) = steps.get(last + 1) else {
                return Ok(true);
            };
            self.tried += 1;
            if joined.may_give_up && self.is_wasteful() {
                return Err(SqlError::internal("this join makes too many pairs"));
            }
            self.places.push(next.find(row)?);
        }
        Ok(false)
    }

    /// Which row of a joined table the current match has. `NONE` for the NULLs of a `LEFT JOIN`.
    pub(super) fn row_of(&self, step: usize) -> u32 {
        self.places[step].row
    }
}

/// What a [`RowStream`] needs for a join.
pub(super) struct Joined {
    /// Where the columns of the table that it reads start in a joined row.
    pub(super) start: usize,
    steps: Steps,
    matches: Matches,
    /// The joined row, only with the values that expressions and keys need.
    pub(super) row: Vec<Value>,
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
        self.matches.begin(failed);
    }

    /// Go on to the next match. `false` after the last one.
    pub(super) fn next_match(
        &mut self,
        row: &mut [Value],
        env: &RowEnv<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<bool> {
        self.is_open = self.matches.next(&self.steps, row, env, interrupt)?;
        self.seen.1 += usize::from(self.is_open);
        Ok(self.is_open)
    }

    /// Is this certainly the last match of the row that was read?
    pub(super) fn is_last(&self) -> bool {
        self.matches.places.iter().all(|p| p.next == NONE)
    }

    /// The value that a joined table has in the current match.
    pub(super) fn value(&self, step: usize, column: usize) -> Value {
        match self.matches.row_of(step) {
            NONE => Value::Null,
            row => self.steps.steps[step].rows.get_value(row, column),
        }
    }
}

impl Step {
    fn find(&self, row: &[Value]) -> SqlResult<Place> {
        let next = match &self.rows.first {
            HashedIndex::Int32s(map) => {
                let (column, keys) = self.keys[0];
                match row[column].loaded()? {
                    Value::Int64(k) => i32::try_from(*k)
                        .ok()
                        .and_then(|k32| map.get(&k32).copied())
                        .unwrap_or(NONE),
                    Value::Null => NONE,
                    other => match keys.key(other) {
                        HashableValue::Int64(k) => i32::try_from(k)
                            .ok()
                            .and_then(|k32| map.get(&k32).copied())
                            .unwrap_or(NONE),
                        _ => NONE,
                    },
                }
            }
            HashedIndex::Ints(map) => {
                let (column, keys) = self.keys[0];
                match row[column].loaded()? {
                    Value::Int64(k) => map.get(k).copied().unwrap_or(NONE),
                    Value::Null => NONE,
                    other => match keys.key(other) {
                        HashableValue::Int64(k) => map.get(&k).copied().unwrap_or(NONE),
                        _ => NONE,
                    },
                }
            }
            HashedIndex::Texts(map) => {
                let (column, keys) = self.keys[0];
                match row[column].loaded()? {
                    Value::Text(s) => map.get(s.as_str()).copied().unwrap_or(NONE),
                    Value::Null => NONE,
                    // A merge in an early version could leave intervals in a `TEXT` column.
                    other @ Value::Interval(_) => match other.cast_to(&DataType::Text)? {
                        Value::Text(s) => map.get(s.as_str()).copied().unwrap_or(NONE),
                        _ => NONE,
                    },
                    other => match keys.key(other) {
                        HashableValue::Text(s) => map.get(s.as_str()).copied().unwrap_or(NONE),
                        _ => NONE,
                    },
                }
            }
            HashedIndex::Uuids(map) => {
                let (column, keys) = self.keys[0];
                match row[column].loaded()? {
                    Value::Uuid(u) => map.get(u.as_bytes()).copied().unwrap_or(NONE),
                    Value::Null => NONE,
                    other => match keys.key(other) {
                        HashableValue::Uuid(b) => map.get(&b).copied().unwrap_or(NONE),
                        _ => NONE,
                    },
                }
            }
            HashedIndex::Any(map) => {
                for (column, _) in &self.keys {
                    row[*column].loaded()?;
                }
                let is_interval =
                    |(column, _): &(usize, _)| matches!(row[*column], Value::Interval(_));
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
                key.and_then(|key| map.get(&key).copied()).unwrap_or(NONE)
            }
        };
        Ok(Place {
            row: NONE,
            next,
            has_match: false,
        })
    }
}

/// A table of the join.
pub(super) struct JoinTable<'q> {
    pub(super) qual: &'q str,
    pub(super) table: Arc<TableSchema>,
    /// Roughly how many it has.
    pub(super) rows: u64,
    /// Where its columns are in a joined row.
    pub(super) columns: std::ops::Range<usize>,
    /// A `LEFT JOIN`
    pub(super) keeps_all: bool,
    /// Conditions of `WHERE` on this table alone.
    pub(super) own: Vec<Expr>,
}

/// How to join tables by reading the largest one and looking up the rows of the others by a key.
pub(super) struct JoinPlan<'q> {
    pub(super) tables: Vec<JoinTable<'q>>,
    /// The one to read.
    pub(super) driving: usize,
    /// How the usual way would read that, and the conditions on it.
    base: (ScanPlan, Option<Expr>),
    /// The columns of a joined row.
    pub(super) names: Vec<(Option<String>, String)>,
    pub(super) types: Vec<DataType>,
    /// The other tables in the order in which they are joined.
    steps: Vec<PlannedStep>,
    again: Vec<Check>,
    on_hashed: Vec<Check>,
    /// Are the joined rows only put in groups, see `join_groups`?
    pub(super) is_grouped: bool,
}

/// What becomes a [`Step`].
struct PlannedStep {
    table: usize,
    /// Columns of the joined row that have to be equal: one of the tables before, and one of this table.
    keys: Vec<(usize, usize, JoinKeys)>,
    on: Vec<Check>,
    filter: Vec<Check>,
}

impl JoinPlan<'_> {
    pub(super) fn mark(&self, checks: &[Check], used: &mut [bool]) {
        (checks.iter()).for_each(|(_, c)| stream::mark_columns(c, &self.names, used));
    }

    /// The columns that a joined row has to have for the join itself.
    pub(super) fn needed(&self) -> Vec<bool> {
        let mut needed = vec![false; self.names.len()];
        for step in &self.steps {
            for &(l, _, _) in &step.keys {
                needed[l] = true;
            }
            self.mark(&step.on, &mut needed);
            self.mark(&step.filter, &mut needed);
        }
        needed
    }

    /// Those to read if a joined row has to have the `needed` ones.
    pub(super) fn wanted(&self, needed: &[bool]) -> Vec<bool> {
        let mut wanted = needed.to_vec();
        for step in &self.steps {
            for &(_, r, _) in &step.keys {
                wanted[r] = true;
            }
        }
        self.mark(&self.again, &mut wanted);
        self.mark(&self.on_hashed, &mut wanted);
        wanted
    }

    /// Where the columns of each step are in a joined row.
    pub(super) fn columns_of_steps(&self) -> impl Iterator<Item = std::ops::Range<usize>> {
        (self.steps.iter()).map(|s| self.tables[s.table].columns.clone())
    }

    /// Can rows of a table be looked up by the values of another one?
    pub(super) fn has_lookup_key(&self) -> bool {
        let has_key = |c: usize| {
            (self.tables.iter())
                .find(|t| t.columns.contains(&c))
                .is_some_and(|t| is_in_lookup_key(&t.table, c - t.columns.start))
        };
        (self.steps.iter().flat_map(|s| &s.keys)).any(|&(l, r, _)| has_key(l) || has_key(r))
    }

    /// The tables with a filter by whose rows those of a table before them could be looked up, and how
    /// many rows that one has.
    pub(super) fn filtered_first(&self) -> impl Iterator<Item = (&JoinTable<'_>, u64)> {
        (self.steps.iter()).filter_map(|s| {
            let table = &self.tables[s.table];
            let has_filter = !table.keeps_all && !table.own.is_empty();
            let rows = s.keys.iter().filter_map(|&(l, _, _)| self.rows_by_key(l));
            has_filter.then(|| rows.max()).flatten().map(|r| (table, r))
        })
    }

    /// How many rows the table of a column has, if they can be looked up by it.
    fn rows_by_key(&self, column: usize) -> Option<u64> {
        let t = self.tables.iter().find(|t| t.columns.contains(&column))?;
        is_in_lookup_key(&t.table, column - t.columns.start).then_some(t.rows)
    }

    /// The conditions of `ON` that decide alone which rows of a table are needed, if they are not among
    /// its own because of a `LEFT JOIN`.
    pub(super) fn left_of_on(&self) -> Vec<(usize, Expr)> {
        let mut found = Vec::new();
        for step in &self.steps {
            for (_, c) in &step.on {
                let mut used = vec![false; self.names.len()];
                stream::mark_columns(c, &self.names, &mut used);
                let uses = |t: &usize| used[self.tables[*t].columns.clone()].contains(&true);
                let mut of = (0..self.tables.len()).filter(uses);
                if let (Some(t), None) = (of.next(), of.next())
                    && (t == step.table || !self.tables[step.table].keeps_all)
                {
                    found.push((t, c.clone()));
                }
            }
        }
        found
    }

    /// The columns of tables before a step that always have the same value as one of its own.
    pub(super) fn twins(&self, step: usize) -> Vec<(usize, usize)> {
        use DataType::{Int2, Int4, Int8, Text, Uuid};
        let step = &self.steps[step];
        let is_same = |&&(l, r, _): &&(usize, usize, JoinKeys)| {
            self.types[l] == self.types[r]
                && matches!(self.types[l], Int2 | Int4 | Int8 | Text | Uuid)
        };
        match self.tables[step.table].keeps_all {
            true => Vec::new(),
            false => (step.keys.iter().filter(is_same))
                .map(|&(l, r, _)| (l, r))
                .collect(),
        }
    }

    /// All conditions that are left.
    pub(super) fn checks(&self) -> impl Iterator<Item = &Check> {
        let of_steps = self.steps.iter().flat_map(|s| s.on.iter().chain(&s.filter));
        of_steps.chain(&self.again).chain(&self.on_hashed)
    }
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
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        // This is before all other work, which a join of a few rows would notice.
        if self.finds_few_rows(&opened, params)? {
            return Ok(None);
        }
        let (limit, skip) = self.limit_and_offset(query, params, &ctes)?;
        if limit.is_some_and(|l| l.saturating_add(skip) < stream::FEW_ROWS) {
            return Ok(None);
        }
        // The usual way runs these joins as well. With an inner join, it may start with another table.
        let reduced = self.reduce_outer_joins(&opened, &ctes);
        if kvist_store::offload_triggered() {
            return Err(SqlError::needs_offload());
        }
        let changed = reduced.or(match opened {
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
        let Some(tables) = self.tables_of_join(sel, &ctes)? else {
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
        let sel = self.with_enum_order(sel, params, &ctes)?;
        let Some(plan) = self.plan_join(&sel, tables, driving, params, &ctes)? else {
            return Ok(None);
        };
        let table = &plan.tables[driving];
        let own = table.columns.clone();
        let Some(order_by) = self.order_of_table(query, table, &plan.names, &ctes)? else {
            return Ok(None);
        };
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                select::check_unambiguous(expr, &plan.names)?;
            }
        }
        let Some((source, snapshot, condition)) =
            self.source_of_join(table, plan.base.clone(), &order_by, params)?
        else {
            return Ok(None);
        };

        // Without `ORDER BY`, the usual way only starts from a later table for one key that is a
        // whole number.
        let is_int = |c: usize| !matches!(plan.types[c], DataType::Text | DataType::Uuid);
        let has_int_key = |s: &PlannedStep| matches!(s.keys[..], [(l, _, _)] if is_int(l));
        if driving > 0 && order_by.is_empty() && !plan.steps.iter().all(has_int_key) {
            return Ok(None);
        }

        // Another page may be made in the usual way, so rows that tie have to come in the same order.
        // That is the order of the first table, or not known.
        if !order_by.is_empty() && (limit.is_some() || skip > 0) {
            let in_order = driving == 0 && plan.steps.iter().is_sorted_by_key(|s| s.table);
            let is_sorted_by = |c: &usize| {
                (order_by.iter())
                    .any(|ob| select::column_of(&ob.expr, &plan.names[own.clone()]) == Some(*c))
            };
            let no_ties = !table.table.primary_key.is_empty()
                && table.table.primary_key.iter().all(is_sorted_by)
                && plan.tables.len() == 2;
            if !in_order && !no_ties {
                return Ok(None);
            }
        }

        let mut stream = self.new_stream(&table.table, (source, snapshot), condition, params);
        (stream.limit, stream.skip) = (limit, skip);
        (stream.names, stream.types) = (plan.names.clone(), plan.types.clone());
        let (names, types) = (&stream.names, &stream.types);
        stream.conditions = (table.own.iter())
            .map(|c| (compile_expr(c, &names[own.clone()], params), c.clone()))
            .collect();
        let sel = self.resolve_select(&sel, names, types, &ctes)?;
        let found = self.outputs_of(&sel.projection, (names, types), params, &ctes)?;
        let Some((outputs, columns)) = found else {
            return Ok(None);
        };
        (stream.outputs, stream.columns) = (outputs, columns);

        // Which columns a joined row has to have, and which others to read.
        let mut needed = plan.needed();
        for output in &stream.outputs {
            if let Output::Expr(output) = output {
                stream::mark_columns(&output.1, &stream.names, &mut needed);
            }
        }
        let mut wanted = plan.wanted(&needed);
        let mut keep = needed.clone();
        let of_outputs = stream::take_unused(&mut stream.outputs, &stream.names);
        (wanted.iter_mut().zip(&of_outputs)).for_each(|(w, used)| *w |= used);
        (keep.iter_mut().zip(&of_outputs)).for_each(|(k, used)| *k |= used);
        if self.read_all_columns.get() {
            wanted.fill(true);
            keep.fill(true);
        }
        stream.wanted = wanted[own.clone()].to_vec();
        if !stream.keeps_many(own.clone(), &self.interrupt)? {
            return Ok(None);
        }

        // The places of the columns in the hashed rows.
        let of_steps =
            (plan.steps.iter().enumerate()).map(|(i, s)| (i, plan.tables[s.table].columns.clone()));
        for (step, columns) in of_steps {
            for output in &mut stream.outputs {
                if let Output::Take(c) | Output::Copy(c) = output
                    && columns.contains(c)
                {
                    let place = wanted[columns.start..*c].iter().filter(|w| **w).count();
                    *output = Output::Joined(step, place);
                }
            }
        }
        let held = Held::default();
        let Some(steps) = self.hash_tables(plan, (&mut needed, &wanted, &keep), params, &held)?
        else {
            return Ok(None);
        };
        stream.joined = Some(Box::new(Joined {
            start: own.start,
            steps,
            matches: Matches::default(),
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

    /// How to join `tables` by their keys when `driving` is read. `None` if the usual way may be faster, or
    /// if this cannot be done.
    pub(super) fn plan_join<'q>(
        &self,
        sel: &SelectStmt,
        mut tables: Vec<JoinTable<'q>>,
        driving: usize,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<JoinPlan<'q>>> {
        let has_left = tables.iter().any(|t| t.keeps_all);
        let names: Vec<_> = (tables.iter())
            .flat_map(|t| column_bindings(&t.table, t.qual))
            .collect();
        let types: Vec<_> = tables.iter().flat_map(|t| column_types(&t.table)).collect();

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
            let condition = self.resolve_condition(condition, what, names, types, ctes)?;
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

        let steps = (plan.into_iter().zip(filters))
            .map(|((table, keys), filter)| {
                let own = &ranges[table];
                let keys = (keys.into_iter())
                    .map(|e| match own.contains(&e.columns.0) {
                        true => (e.columns.1, e.columns.0, e.keys),
                        false => (e.columns.0, e.columns.1, e.keys),
                    })
                    .collect();
                PlannedStep {
                    table,
                    keys,
                    on: std::mem::take(&mut ons[table]),
                    filter,
                }
            })
            .collect();
        Ok(Some(JoinPlan {
            tables,
            driving,
            base,
            names,
            types,
            steps,
            again,
            on_hashed,
            is_grouped: false,
        }))
    }

    /// Put the other tables of `plan` in memory. `None` if that takes too much, or if the usual way may
    /// be faster. Of a joined row, only `needed` columns are filled in, `wanted` ones are read, and
    /// `keep` ones are retained after the hash index is built.
    pub(super) fn hash_tables(
        &self,
        plan: JoinPlan<'_>,
        (needed, wanted, keep): (&mut [bool], &[bool], &[bool]),
        params: &[Value],
        held: &Held,
    ) -> SqlResult<Option<Steps>> {
        let failed = AtomicBool::new(false);
        let driving = &plan.tables[plan.driving];
        let mut keep = keep.to_vec();
        plan.mark(&plan.on_hashed, &mut keep);
        let columns: Vec<Vec<usize>> = (plan.steps.iter())
            .map(|s| plan.tables[s.table].columns.clone())
            .map(|own| own.filter(|c| wanted[*c]).collect())
            .collect();
        // Those with a condition come first. If it leaves only a few rows, the usual way starts with
        // them as well, see `filtered_first`, and may not need all of the others.
        let mut order: Vec<usize> = (0..plan.steps.len()).collect();
        order.sort_by_key(|&i| plan.tables[plan.steps[i].table].own.is_empty());
        let mut hashed: Vec<Option<HashedRows>> = order.iter().map(|_| None).collect();
        for i in order {
            let (step, wanted) = (&plan.steps[i], &columns[i]);
            let keep_cols: Vec<bool> = wanted.iter().map(|c| keep[*c]).collect();
            let (table, keys) = (&plan.tables[step.table], &step.keys);
            #[cfg(test)]
            tests::HASHED.with_borrow_mut(|names| names.push(table.table.name.clone()));
            let how = (plan.is_grouped, &failed);
            let rows = self.hash_table(table, wanted, &keep_cols, keys, params, held, how)?;
            let Some(rows) = rows else {
                return Ok(None);
            };
            // By a few keys, the usual way looks up the rows of a table in between.
            let is_few = |rows_of: u64| {
                let found = rows.first.len() as u64;
                found < table.rows / ROWS_PER_RESULT as u64 && found <= max_lookup_cost(rows_of)
            };
            let mut others = keys.iter().filter(|(l, _, _)| !driving.columns.contains(l));
            if plan.is_grouped
                && !table.keeps_all
                && !table.own.is_empty()
                && others.any(|&(l, _, _)| plan.rows_by_key(l).is_some_and(is_few))
            {
                return Ok(None);
            }
            // By a few keys, the rows of the large table are looked up.
            for &(l, r, _) in keys {
                let Some(at) = l.checked_sub(driving.columns.start) else {
                    continue;
                };
                let column = wanted.iter().position(|w| *w == r).unwrap_or(0);
                if !table.keeps_all
                    && at < driving.table.columns.len()
                    && is_in_lookup_key(&driving.table, at)
                    && rows.first.len() as u64 <= max_lookup_cost(driving.rows)
                {
                    let values = rows.key_values(column);
                    let max = max_lookup_cost(driving.rows);
                    let of = (&*driving.table, driving.qual);
                    let list = self.value_list(of, at, values.iter(), max)?;
                    if self.few_rows(driving, list, params)?.is_none() {
                        return Ok(None);
                    }
                }
            }
            hashed[i] = Some(rows);
        }
        let hashed = hashed.into_iter().flatten().zip(columns);
        let failed = failed.into_inner();
        if failed {
            plan.mark(&plan.on_hashed, needed);
        }
        let steps = (plan.steps.into_iter().zip(hashed)).map(|(step, (rows, columns))| Step {
            keeps_all: plan.tables[step.table].keeps_all,
            keys: step.keys.iter().map(|&(l, _, k)| (l, k)).collect(),
            rows,
            fill: (columns.iter().copied().enumerate())
                .filter(|(_, column)| needed[*column])
                .collect(),
            columns,
            on: step.on,
            filter: step.filter,
        });
        Ok(Some(Steps {
            steps: steps.collect(),
            again: plan.again,
            on_hashed: if failed { plan.on_hashed } else { Vec::new() },
            may_give_up: plan.is_grouped,
        }))
    }

    /// Does `WHERE` give the primary key of a table, or a value by which an index finds a few rows?
    pub(super) fn finds_few_rows(&self, sel: &SelectStmt, params: &[Value]) -> SqlResult<bool> {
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
                let Some(found) = self.resolve_table_cached(schema.as_deref(), name)? else {
                    continue;
                };
                let is_it = |c: &ColumnDef| c.name.eq_ignore_ascii_case(column);
                let Some(at) = found.columns.iter().position(is_it) else {
                    continue;
                };
                if found.primary_key[..] == [at] {
                    return Ok(true);
                }
                if starts_lookup_key(&found, at) {
                    let max = max_lookup_cost(self.rough_rows(&found)?);
                    let plan = self.plan_early_scan(&found, qual, Some(c), params, max, &[]);
                    // The usual way tells what is wrong, if anything is.
                    if plan.is_ok_and(|(_, finds_few)| finds_few) {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    /// The tables of a join. `None` if one of them is no plain table, or if two have the same name.
    pub(super) fn tables_of_join<'q>(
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
    pub(super) fn few_rows(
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
                is_as_of: self.has_as_of_override(),
            };
            let env = &RowEnv::empty(params, &self.branch);
            let stats_lookup = self.stats_lookup();
            let planning = Planning {
                view,
                env,
                interrupt: &self.interrupt,
                max_lookup_cost: 0,
                known_rows: &[],
                stats: Some(&stats_lookup),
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
    /// few rows meet its conditions and they are not for groups.
    #[allow(clippy::too_many_arguments)]
    fn hash_table(
        &self,
        table: &JoinTable<'_>,
        wanted: &[usize],
        keep_cols: &[bool],
        keys: &[(usize, usize, JoinKeys)],
        params: &[Value],
        held: &Held,
        (is_grouped, failed): (bool, &AtomicBool),
    ) -> SqlResult<Option<HashedRows>> {
        let start = table.columns.start;
        let own: Vec<usize> = wanted.iter().map(|c| c - start).collect();
        let types = column_types(&table.table);
        let own_types: Vec<DataType> = own.iter().map(|&c| types[c].clone()).collect();
        let place = |c: usize| {
            let not_read = || SqlError::ColumnNotRead {
                table_id: table.table.id,
                column: (c - start) as u16,
            };
            (own.iter().position(|o| *o == c - start)).ok_or_else(not_read)
        };
        let keys: Vec<(usize, JoinKeys)> = (keys.iter())
            .map(|&(_, r, k)| Ok((place(r)?, k)))
            .collect::<SqlResult<_>>()?;
        let key_kind = HashedKeyKind::of(&keys, &own_types);
        let drop_key_col = key_kind.key_col().is_some_and(|col| !keep_cols[col]);
        let condition = table.own.iter().cloned().fold(None, and);
        let range =
            self.primary_key_range((table.qual, &table.table), condition.as_ref(), params)?;
        // Uncommitted deletes add pending writes to `rough_size`, so skip estimate-only bailouts
        // when the table has pending writes in the active transaction overlay.
        let has_pending_writes = self.with_view(|v| {
            Ok(v.kv_pending_writes(range.0.as_deref(), range.1.as_deref(), 1) > 0)
        })?;
        // Before scanning, give up only when the estimate is clearly too large (`est / 2 > avail`).
        if !has_pending_writes && table.own.is_empty() && table.rows > 0 {
            let all_col_bytes: usize = own_types.iter().map(HashedCol::row_bytes).sum();
            let est_peak = table
                .rows
                .saturating_mul(all_col_bytes as u64)
                .saturating_add(key_kind.est_index_bytes(table.rows));
            if est_peak / 2 > held.available() as u64 {
                return Ok(None);
            }
        }
        let names = column_bindings(&table.table, table.qual);
        // The others may need more of the session than other threads have, see `thread_state`. For
        // groups, they were checked.
        let conditions: Vec<Check> = (table.own.iter())
            .map(|c| (compile_expr(c, &names, params), c.clone()))
            .filter(|(compiled, _)| compiled.is_some() || is_grouped)
            .collect();
        if conditions.len() < table.own.len() {
            failed.store(true, Relaxed);
        }
        let env = RowEnv {
            col_names: &names,
            types: &types,
            ..RowEnv::empty(params, &self.branch)
        };
        let interrupt = &*self.interrupt;
        let mut mask = vec![false; names.len()];
        own.iter().for_each(|c| mask[*c] = true);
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

        struct Part {
            row: Vec<Value>,
            cols: Vec<HashedCol>,
            /// Heap bytes of `Value`s stored in `cols`.
            allocated: usize,
            /// Bytes currently accounted for in `held`.
            counted: usize,
            rows: usize,
            read: usize,
        }
        let gives_up = AtomicBool::new(false);
        let give_up = || -> SqlResult<()> {
            gives_up.store(true, Relaxed);
            Err(SqlError::internal("this table is not put in memory"))
        };
        let new_part = || Part {
            row: row_not_loaded(table.table.id, names.len()),
            cols: own_types.iter().map(|dt| HashedCol::new(dt, 0)).collect(),
            allocated: 0,
            counted: 0,
            rows: 0,
            read: 0,
        };
        let parts = self.fold_key_range(range, Some(&columns), new_part, |part, raw| {
            decoder.decode_into_mask(raw, &columns.wanted, columns.end, &mut part.row)?;
            part.read += 1;
            if !has_pending_writes && part.read == SAMPLED_ROWS && part.rows > 0 {
                let cur: usize =
                    part.cols.iter().map(HashedCol::mem_bytes).sum::<usize>() + part.allocated;
                let est_rows = table.rows.saturating_mul(part.rows as u64) / SAMPLED_ROWS as u64;
                let est_cols = est_rows.saturating_mul((cur / part.rows) as u64);
                let est_total = est_cols.saturating_add(key_kind.est_index_bytes(est_rows));
                let budget = held.available().saturating_add(part.counted) as u64;
                // The number of rows is an estimate, so this has to be clear.
                if est_total / 2 > budget {
                    return give_up();
                }
            }
            if part.read == FIRST_ROWS
                && !is_grouped
                && !conditions.is_empty()
                && part.rows < FIRST_ROWS / ROWS_PER_RESULT
            {
                return give_up();
            }
            match all_hold(&conditions, &part.row, &env) {
                Ok(true) => {}
                Ok(false) => return Ok(()),
                // Maybe for a row without a match.
                Err(
                    e @ (SqlError::ColumnNotRead { .. }
                    | SqlError::Store(_)
                    | SqlError::OutOfMemory(_)),
                ) => return Err(e),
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
            for (col, &c) in part.cols.iter_mut().zip(&own) {
                let value = std::mem::replace(&mut part.row[c], Value::Null);
                value.loaded()?;
                let Some(bytes) = col.push(value) else {
                    return give_up();
                };
                part.allocated += bytes;
            }
            part.rows += 1;
            let size = part.cols.iter().map(HashedCol::mem_bytes).sum::<usize>() + part.allocated;
            if size > part.counted + COUNTED_BYTES {
                if !held.add(size - part.counted) {
                    return give_up();
                }
                part.counted = size;
            }
            Ok(())
        });
        let parts = match parts {
            Err(e @ SqlError::OutOfMemory(_)) => return Err(e),
            Err(e) if e.is_needs_offload() => return Err(e),
            Err(_) if gives_up.into_inner() => {
                self.interrupt.check()?;
                return Ok(None);
            }
            parts => parts?,
        };
        let count: usize = parts.iter().map(|p| p.rows).sum();
        let read: usize = parts.iter().map(|p| p.read).sum();
        let is_few = !is_grouped && !conditions.is_empty() && count < read / ROWS_PER_RESULT;
        if is_few || count >= NONE as usize {
            return Ok(None);
        }
        let mut running_counted: usize = parts.iter().map(|p| p.counted).sum();
        let mut allocated: usize = parts.iter().map(|p| p.allocated).sum();

        // Take the widest representation of each column across all parts BEFORE reserving and
        // allocating `cols`, so a promoted part never reallocates past the reservation.
        let mut merged_kinds: Vec<ColKind> = own_types.iter().map(ColKind::of_type).collect();
        let mut merged_has_nulls = vec![false; own_types.len()];
        for part in &parts {
            for ((col, dt), (kind, has_nulls)) in part
                .cols
                .iter()
                .zip(&own_types)
                .zip(merged_kinds.iter_mut().zip(&mut merged_has_nulls))
            {
                if col.len() > 0 {
                    *kind = kind.widen(col.col_kind(dt));
                    *has_nulls |= col.has_nulls();
                }
            }
        }
        let null_words_bytes = count.div_ceil(64) * size_of::<u64>();
        let merged_cols_est: usize = merged_kinds
            .iter()
            .zip(&merged_has_nulls)
            .map(|(kind, &has_nulls)| {
                count * kind.row_bytes() + if has_nulls { null_words_bytes } else { 0 }
            })
            .sum();
        let places = (count + count / 7 + 1).next_power_of_two();
        let actual_slot_bytes = match key_kind {
            HashedKeyKind::Int32(k_col) if merged_kinds[k_col] != ColKind::Int32 => {
                HashedKeyKind::Int(k_col).slot_bytes()
            }
            _ => key_kind.slot_bytes(),
        };
        let index_est = places * actual_slot_bytes;

        // Phase 1: reserve the merged columns on top of live `parts`, then drop `parts` before
        // reserving `index_est`.
        if !held.add(merged_cols_est) {
            return Ok(None);
        }
        running_counted += merged_cols_est;

        let mut cols: Vec<HashedCol> = merged_kinds
            .iter()
            .map(|&kind| HashedCol::with_kind(kind, count))
            .collect();
        for part in parts {
            for (dst, src) in cols.iter_mut().zip(part.cols) {
                dst.extend_from(src);
            }
        }
        // Phase 2: `parts` is now dropped; reconcile to `cols_now + index_est` before allocating `first`.
        let cols_now: usize = cols.iter().map(HashedCol::mem_bytes).sum::<usize>() + allocated;
        let target = cols_now + index_est;
        if target > running_counted {
            if !held.add(target - running_counted) {
                return Ok(None);
            }
        } else {
            held.free(running_counted - target);
        }
        running_counted = target;

        let mut next: Vec<u32> = Vec::new();
        let push_dup =
            |next: &mut Vec<u32>, i: usize, prev: u32, running_counted: &mut usize| -> bool {
                if next.is_empty() {
                    let bytes = count * size_of::<u32>();
                    if !held.add(bytes) {
                        return false;
                    }
                    *running_counted += bytes;
                    *next = vec![NONE; count];
                }
                next[i] = prev;
                true
            };

        // Insert from the last row to the first so matches for each key stay in table order.
        let first = match key_kind {
            HashedKeyKind::Int32(k_col) => match &cols[k_col] {
                HashedCol::Int32s { data, .. } => {
                    let mut map = new_fast_map(count);
                    for i in (0..count).rev() {
                        self.interrupt.tick()?;
                        if let Some(prev) = map.insert(data[i], i as u32)
                            && !push_dup(&mut next, i, prev, &mut running_counted)
                        {
                            return Ok(None);
                        }
                    }
                    if drop_key_col {
                        cols[k_col] = HashedCol::Empty;
                    }
                    HashedIndex::Int32s(map)
                }
                _ => {
                    let mut map = new_fast_map(count);
                    for i in (0..count).rev() {
                        self.interrupt.tick()?;
                        if let Value::Int64(k) = cols[k_col].get(i as u32)
                            && let Some(prev) = map.insert(k, i as u32)
                            && !push_dup(&mut next, i, prev, &mut running_counted)
                        {
                            return Ok(None);
                        }
                    }
                    if drop_key_col {
                        cols[k_col] = HashedCol::Empty;
                    }
                    HashedIndex::Ints(map)
                }
            },
            HashedKeyKind::Int(k_col) => {
                let mut map = new_fast_map(count);
                match &cols[k_col] {
                    HashedCol::Ints { data, .. } => {
                        for i in (0..count).rev() {
                            self.interrupt.tick()?;
                            if let Some(prev) = map.insert(data[i], i as u32)
                                && !push_dup(&mut next, i, prev, &mut running_counted)
                            {
                                return Ok(None);
                            }
                        }
                    }
                    _ => {
                        for i in (0..count).rev() {
                            self.interrupt.tick()?;
                            if let Value::Int64(k) = cols[k_col].get(i as u32)
                                && let Some(prev) = map.insert(k, i as u32)
                                && !push_dup(&mut next, i, prev, &mut running_counted)
                            {
                                return Ok(None);
                            }
                        }
                    }
                }
                if drop_key_col {
                    cols[k_col] = HashedCol::Empty;
                }
                HashedIndex::Ints(map)
            }
            HashedKeyKind::Text(k_col) => {
                let mut map = new_fast_map(count);
                let mut key_bytes = 0usize;
                if drop_key_col {
                    if let HashedCol::Values(ref mut vals) = cols[k_col] {
                        for i in (0..count).rev() {
                            self.interrupt.tick()?;
                            if let Value::Text(s) = std::mem::replace(&mut vals[i], Value::Null) {
                                let sb = text_key_size(&s);
                                match map.entry(s) {
                                    Entry::Occupied(mut e) => {
                                        // Duplicate string moved out of `cols` is dropped immediately.
                                        allocated = allocated.saturating_sub(sb);
                                        let prev = e.insert(i as u32);
                                        if !push_dup(&mut next, i, prev, &mut running_counted) {
                                            return Ok(None);
                                        }
                                    }
                                    Entry::Vacant(e) => {
                                        e.insert(i as u32);
                                    }
                                }
                            }
                        }
                    }
                    cols[k_col] = HashedCol::Empty;
                } else {
                    for i in (0..count).rev() {
                        self.interrupt.tick()?;
                        if let HashedCol::Values(ref vals) = cols[k_col]
                            && let Value::Text(ref s) = vals[i]
                        {
                            if let Some(slot) = map.get_mut(s.as_str()) {
                                let prev = *slot;
                                *slot = i as u32;
                                if !push_dup(&mut next, i, prev, &mut running_counted) {
                                    return Ok(None);
                                }
                            } else {
                                let owned = s.clone();
                                let sb = text_key_size(&owned);
                                allocated += sb;
                                key_bytes += sb;
                                map.insert(owned, i as u32);
                                if key_bytes >= COUNTED_BYTES {
                                    let add = std::mem::take(&mut key_bytes);
                                    if !held.add(add) {
                                        return Ok(None);
                                    }
                                    running_counted += add;
                                }
                            }
                        }
                    }
                }
                HashedIndex::Texts(map)
            }
            HashedKeyKind::Uuid(k_col) => {
                let mut map = new_fast_map(count);
                for i in (0..count).rev() {
                    self.interrupt.tick()?;
                    if let Value::Uuid(u) = cols[k_col].get(i as u32)
                        && let Some(prev) = map.insert(*u.as_bytes(), i as u32)
                        && !push_dup(&mut next, i, prev, &mut running_counted)
                    {
                        return Ok(None);
                    }
                }
                if drop_key_col {
                    cols[k_col] = HashedCol::Empty;
                }
                HashedIndex::Uuids(map)
            }
            HashedKeyKind::Any => {
                let mut map = new_fast_map(count);
                let mut key_bytes = 0usize;
                let mut scratch_vals: Vec<Value> = Vec::with_capacity(keys.len());
                for i in (0..count).rev() {
                    self.interrupt.tick()?;
                    scratch_vals.clear();
                    for &(col, _) in &keys {
                        scratch_vals.push(cols[col].get(i as u32));
                    }
                    let Some(key) = row_key(scratch_vals.iter().zip(keys.iter().map(|(_, k)| k)))
                    else {
                        continue;
                    };
                    match map.entry(key) {
                        Entry::Occupied(mut e) => {
                            let prev = e.insert(i as u32);
                            if !push_dup(&mut next, i, prev, &mut running_counted) {
                                return Ok(None);
                            }
                        }
                        Entry::Vacant(e) => {
                            let kb = key_size(e.key());
                            allocated += kb;
                            key_bytes += kb;
                            e.insert(i as u32);
                            if key_bytes >= COUNTED_BYTES {
                                let add = std::mem::take(&mut key_bytes);
                                if !held.add(add) {
                                    return Ok(None);
                                }
                                running_counted += add;
                            }
                        }
                    }
                }
                HashedIndex::Any(map)
            }
        };

        let rows = HashedRows {
            len: count,
            cols,
            first,
            next,
            allocated,
        };
        let actual = rows.size();
        if actual > running_counted {
            if !held.add(actual - running_counted) {
                return Ok(None);
            }
        } else {
            held.free(running_counted - actual);
        }
        Ok(Some(rows))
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
