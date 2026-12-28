//! `EXISTS` with a subquery that needs the outer row.
//!
//! The first runs look for one row and stop there. Once they have read as much as all rows of the
//! tables, a subquery whose conditions tie it to the outer row by `=` alone runs a last time: without
//! these conditions, for the values that they compare. From then on, every outer row is a lookup.
//! If it is known how many rows follow, and their runs would read that much, this does not wait for
//! them.
//!
//! If that last run is cheap, it goes first. The few values that it finds are keys of the outer rows.

use super::select::{contains_srf, for_each_child};
use super::*;
use crate::eval::volatile_calls;
use crate::interrupt::with_budget;
use crate::vectorized::kinds;
use std::sync::Mutex;

/// What is known about the subquery of an `EXISTS`.
#[derive(Default, Clone)]
pub(super) enum Exists {
    /// It has to run for every row.
    #[default]
    PerRow,
    /// It does so for now.
    Runs {
        count: u64,
        /// What they have read, and how much a scan of all tables of the last one reads.
        work: u64,
        table_rows: u64,
    },
    Hashed(Arc<HashedExists>),
}

/// Runs that say little about what the next ones cost.
const FIRST_RUNS: u64 = 2;

/// The runs tell how much the others will read once they have read this part of the tables.
pub(super) const PART_TO_GUESS: u64 = 64;

/// Without the outer row, a join in the subquery may find far more rows. So the last run may only go
/// through this many for each row of the tables, and some more for functions.
const STEPS_PER_ROW: u64 = 8;
const MORE_STEPS: u64 = 100_000;

impl Exists {
    pub(super) fn first() -> Self {
        Self::Runs {
            count: 0,
            work: 0,
            table_rows: 0,
        }
    }

    pub(super) fn add_run(&mut self, is_pure: bool, read: u64, tables: u64) {
        if let Self::Runs {
            count,
            work,
            table_rows,
        } = self
        {
            *count += 1;
            *work += read;
            *table_rows = tables;
            if !is_pure {
                *self = Self::PerRow;
            }
        }
    }
}

/// A scan on several cores is much faster than other steps, so it may go through this many rows for each
/// of them. That is still much less work than checking the outer rows.
const SCANNED_ROWS_PER_STEP: u64 = 20;

/// How often a row of a table counts as a step until it is in the result: when it is read, checked,
/// and selected.
const STEPS_PER_FOUND_ROW: u64 = 3;

/// What running a subquery without the outer row may cost before a row needs it.
#[derive(Clone, Copy)]
pub(super) struct EarlyCost {
    /// If that is known: rows found by their key.
    pub known: u64,
    /// If not: rows to go through.
    pub unknown: u64,
}

impl EarlyCost {
    /// How many steps the subquery may take, and how many rows its scans on several cores may go
    /// through, if it has this `rough_cost`. `None` if it should not run.
    fn steps(self, cost: Option<u64>) -> Option<(u64, u64)> {
        match cost {
            Some(cost) if cost <= self.known => {
                let rows = self.known * SCANNED_ROWS_PER_LOOKUP;
                Some((rows * STEPS_PER_FOUND_ROW, u64::MAX))
            }
            Some(_) => None,
            None if self.unknown == 0 => None,
            None => Some((self.unknown, self.unknown * SCANNED_ROWS_PER_STEP)),
        }
    }
}

/// The rows that a subquery found, but for those with a NULL.
pub(super) enum KeySet {
    /// Of a single column.
    Values(HashSet<HashableValue>, crate::memory::MemoryReservation),
    Rows(
        HashSet<Vec<HashableValue>>,
        crate::memory::MemoryReservation,
    ),
}

impl KeySet {
    fn new(found: &[Vec<Value>], keys: &[JoinKeys], interrupt: &Interrupt) -> SqlResult<Self> {
        let mut set = match keys {
            [_] => Self::Values(
                HashSet::with_capacity(found.len()),
                crate::memory::MemoryReservation::new(),
            ),
            _ => Self::Rows(
                HashSet::with_capacity(found.len()),
                crate::memory::MemoryReservation::new(),
            ),
        };
        let tracking = crate::memory::is_tracking_active();
        for row in found {
            interrupt.tick()?;
            if row.iter().any(Value::is_null) {
                continue;
            }
            match &mut set {
                Self::Values(set, mem) => {
                    let k = keys[0].key(&row[0]);
                    let bytes = if tracking {
                        crate::memory::estimate_hashable_bytes(&k) + 8
                    } else {
                        0
                    };
                    if set.insert(k) && tracking {
                        mem.try_grow(bytes)?;
                    }
                }
                Self::Rows(set, mem) => {
                    let k: Vec<HashableValue> =
                        keys.iter().zip(row).map(|(k, v)| k.key(v)).collect();
                    let bytes = if tracking {
                        crate::memory::estimate_group_key_bytes(&k) + 8
                    } else {
                        0
                    };
                    if set.insert(k) && tracking {
                        mem.try_grow(bytes)?;
                    }
                }
            };
        }
        Ok(set)
    }

    pub fn contains(&self, mut key: impl Iterator<Item = HashableValue>) -> bool {
        match self {
            Self::Values(set, _) => key.next().is_some_and(|key| set.contains(&key)),
            Self::Rows(set, _) => set.contains(&key.collect::<Vec<_>>()),
        }
    }
}

/// An `EXISTS` that is a lookup.
pub(super) struct HashedExists {
    /// Conditions that only need the outer row.
    pub conditions: Vec<Expr>,
    /// What the outer row has on its side of each `=`.
    pub keys: Vec<Expr>,
    /// The other sides, for each row of the subquery.
    pub found: Arc<QueryResult>,
    /// The `kinds` of all values in each column of `found`.
    pub kinds: Vec<u32>,
    /// With whether the keys of each column are floats.
    sets: Mutex<Vec<(Vec<bool>, Arc<KeySet>)>>,
}

/// A subquery taken apart.
struct Parts {
    conditions: Vec<Expr>,
    keys: Vec<Expr>,
    /// Selects the inner side of each `=`.
    query: Query,
}

impl HashedExists {
    /// `None` if only running the subquery can tell.
    fn find(&self, session: &Session, env: &RowEnv<'_>, ctes: &CteMap) -> SqlResult<Option<bool>> {
        for condition in &self.conditions {
            let holds = session.eval_expr_full(condition, env, ctes)?.as_bool()?;
            if holds != Some(true) {
                return Ok(Some(false));
            }
        }
        let mut wanted = Vec::with_capacity(self.keys.len());
        for key in &self.keys {
            let value = session.eval_expr_full(key, env, ctes)?;
            if value.is_null() {
                // Nothing equals NULL.
                return Ok(Some(false));
            }
            wanted.push(value);
        }
        if self.found.rows.is_empty() {
            return Ok(Some(false));
        }
        let mut floats = Vec::with_capacity(wanted.len());
        let mut key = Vec::with_capacity(wanted.len());
        for (value, all) in wanted.iter().zip(&self.kinds) {
            let keys = JoinKeys::for_kinds(kinds(value), *all);
            let Some(as_float) = keys.are_enough() else {
                return Ok(None);
            };
            floats.push(as_float);
            key.push(keys.key(value));
        }
        let set = self.set(floats, &session.interrupt)?;
        Ok(Some(set.contains(key.into_iter())))
    }

    pub fn set(&self, floats: Vec<bool>, interrupt: &Interrupt) -> SqlResult<Arc<KeySet>> {
        let mut sets = self.sets.lock().unwrap();
        if let Some((_, set)) = sets.iter().find(|(known, _)| *known == floats) {
            return Ok(Arc::clone(set));
        }
        let keys: Vec<JoinKeys> = floats.iter().map(|f| JoinKeys::for_hashes(*f)).collect();
        let set = Arc::new(KeySet::new(&self.found.rows, &keys, interrupt)?);
        sets.push((floats, Arc::clone(&set)));
        Ok(set)
    }
}

impl Session {
    /// `EXISTS (sq)`
    #[inline(never)]
    pub(super) fn eval_exists(
        &self,
        sq: &Query,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<bool> {
        if let Some(hashed) = self.hashed_exists(sq, env, ctes)? {
            match hashed.find(self, env, ctes) {
                Ok(Some(found)) => return Ok(found),
                Ok(None) => {}
                // The subquery may not get to what failed here.
                Err(e) => self.if_retry_may_help(e)?,
            }
        }
        let first_row = self.first_row_of(sq);
        let query = first_row.as_deref().unwrap_or(sq);
        Ok(!self.exec_subquery(query, env, ctes)?.rows.is_empty())
    }

    /// The lookup that answers an `EXISTS`, if there is one and it pays off by now.
    fn hashed_exists(
        &self,
        sq: &Query,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Option<Arc<HashedExists>>> {
        let table_rows = match self.exists_state(sq, ctes)? {
            Some(Exists::Hashed(hashed)) => return Ok(Some(hashed)),
            Some(Exists::Runs {
                count,
                work,
                table_rows,
            }) if count >= FIRST_RUNS && self.will_read(count, work, table_rows) >= table_rows => {
                table_rows
            }
            _ => return Ok(None),
        };
        let hashed = match self.exists_parts(sq, env, ctes)? {
            Some(parts) => {
                let in_ctes: usize = ctes.values().map(|cte| cte.rows.len()).sum();
                let steps = (table_rows + in_ctes as u64) * STEPS_PER_ROW + MORE_STEPS;
                (self.hash_exists(parts, (steps, u64::MAX), env, ctes)?).map(Arc::new)
            }
            None => None,
        };
        let state = hashed.clone().map_or(Exists::PerRow, Exists::Hashed);
        self.set_exists_state(sq, state);
        Ok(hashed)
    }

    /// What the runs of a subquery read in all: `work` until now, in `count` runs.
    fn will_read(&self, count: u64, work: u64, table_rows: u64) -> u64 {
        if work < table_rows / PART_TO_GUESS {
            return work;
        }
        let to_come = self.rows_to_come().saturating_mul(work / count);
        work.saturating_add(to_come)
    }

    /// The lookup that answers `EXISTS (sq)` for the rows of a table with the columns `names`, before
    /// any of them is read. `None` if there is none, if it `helps` nobody, or if `max` says so.
    pub(super) fn exists_early(
        &self,
        sq: &Query,
        (names, types): (&select::Bindings, &[DataType]),
        max: EarlyCost,
        helps: impl Fn(&[Expr]) -> bool,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Arc<HashedExists>>> {
        match self.exists_state(sq, ctes)? {
            Some(Exists::Hashed(hashed)) => return Ok(Some(hashed).filter(|h| helps(&h.keys))),
            Some(Exists::Runs { .. }) if max.known > 0 => {}
            _ => return Ok(None),
        }
        let env = RowEnv {
            col_names: names,
            types,
            ..RowEnv::empty(params, &self.branch)
        };
        let run = || {
            if self.reads_too_much(sq, max.known, ctes)? {
                return Ok(None);
            }
            let Some(parts) = self.exists_parts(sq, &env, ctes)? else {
                return Ok(None);
            };
            if !helps(&parts.keys) || !self.subquery_is_read_only(sq)? {
                return Ok(None);
            }
            let Some(steps) = max.steps(self.rough_cost(&parts.query, params, ctes)?) else {
                return Ok(None);
            };
            self.hash_exists(parts, steps, &env, ctes)
        };
        let hashed = match run() {
            Ok(hashed) => hashed.map(Arc::new),
            // If a row needs it, that one reports this.
            Err(e) => return self.if_retry_may_help(e).map(|()| None),
        };
        if let Some(hashed) = &hashed {
            self.set_exists_state(sq, Exists::Hashed(Arc::clone(hashed)));
        }
        Ok(hashed)
    }

    /// [`Self::run_subquery_early`], but `None` if that costs more than `max`.
    pub(super) fn run_subquery_within(
        &self,
        sq: &Query,
        max: EarlyCost,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<Arc<QueryResult>>> {
        if let Some(known) = self.known_result(sq) {
            return Ok(Some(known));
        }
        let (steps, scanned) = match self.rough_cost(sq, params, ctes) {
            Ok(cost) => match max.steps(cost) {
                Some(limits) => limits,
                None => return Ok(None),
            },
            // If a row needs it, that one reports this.
            Err(e) => return self.if_retry_may_help(e).map(|()| None),
        };
        let result = with_budget(steps, scanned, || self.run_subquery_early(sq, params, ctes))?;
        if result.is_none() {
            // It may only have been too long for this.
            self.forget_early_error(sq);
        }
        Ok(result)
    }

    /// Is it plain to see that `sq` without the outer row reads all of its only table, and that this
    /// costs more than `max`? Taking the subquery apart to find out takes longer than some queries do.
    fn reads_too_much(&self, sq: &Query, max: u64, ctes: &CteMap) -> SqlResult<bool> {
        let SetExpr::Select(sel) = &sq.body else {
            return Ok(false);
        };
        let (Some(condition), [from], []) = (&sel.where_clause, &sel.from[..], &sel.joins[..])
        else {
            return Ok(false);
        };
        let Some((qual, table)) = self.plain_table(from, ctes)? else {
            return Ok(false);
        };
        if self.rough_rows(&table)? / SCANNED_ROWS_PER_LOOKUP <= max {
            return Ok(false);
        }
        let names = column_bindings(&table, qual);
        let has_index = |column: &Expr| {
            let column = select::column_of(column, &names);
            column.is_some_and(|column| {
                table.primary_key.contains(&column)
                    || (table.indexes.iter()).any(|index| {
                        index.columns.contains(&column)
                            || !index.expressions.is_empty()
                            || index.where_clause.is_some()
                    })
            })
        };
        let may_use_index = |condition: &Expr| {
            if let Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = condition
                && [left, right].iter().all(|side| is_column(side))
            {
                return false;
            }
            let mut columns = Vec::new();
            columns_in(condition, &mut columns);
            // Without any, it may be false for all rows.
            columns.is_empty() || columns.into_iter().any(has_index)
        };
        let mut conjuncts = Vec::new();
        split_and_conjuncts(condition, &mut conjuncts);
        Ok(!conjuncts.into_iter().any(may_use_index))
    }

    /// What it costs to read the only table of `query`, as a number of rows found by their key. `None`
    /// if that does not tell.
    pub(super) fn rough_cost(
        &self,
        query: &Query,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Option<u64>> {
        let SetExpr::Select(sel) = &query.body else {
            return Ok(None);
        };
        if sel.from.len() != 1 || !sel.joins.is_empty() {
            return Ok(None);
        }
        let Some((qual, table)) = self.plain_table(&sel.from[0], ctes)? else {
            return Ok(None);
        };
        let scan = self.rough_rows(&table)? / SCANNED_ROWS_PER_LOOKUP;
        let Some(condition) = &sel.where_clause else {
            return Ok(Some(scan));
        };
        let (names, types) = (column_bindings(&table, qual), column_types(&table));
        let condition = self.resolve_condition(condition, "WHERE", &names, &types, ctes)?;
        let (plan, is_faster) = self.plan_early_scan(
            &table,
            qual,
            Some(&condition),
            params,
            scan.max(FEW_LOOKUPS),
            &[],
        )?;
        match is_faster {
            true => self.lookup_cost(&table, &plan, params).map(Some),
            false => Ok(Some(scan)),
        }
    }

    /// Run the part of the subquery that is the same for every outer row, unless that takes more than
    /// `steps`.
    fn hash_exists(
        &self,
        parts: Parts,
        (steps, scanned): (u64, u64),
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Option<HashedExists>> {
        let calls = volatile_calls();
        let outer = self.outer_scope.take();
        let index_use = self.index_use.take();
        let found = with_budget(steps, scanned, || {
            self.for_a_set(|| self.exec_query_with_ctes(&parts.query, env.params, ctes))
        });
        self.index_use.set(index_use);
        self.outer_scope.replace(outer);
        let found = match found {
            Ok(found) => found,
            // With the outer row, the subquery may not get to the row that failed.
            Err(e) => return self.if_retry_may_help(e).map(|()| None),
        };
        if calls != volatile_calls() {
            return Ok(None);
        }
        let mut all_kinds = vec![0; parts.keys.len()];
        for row in &found.rows {
            self.interrupt.tick()?;
            for (all, value) in all_kinds.iter_mut().zip(row) {
                *all |= kinds(value.loaded()?);
            }
        }
        Ok(Some(HashedExists {
            conditions: parts.conditions,
            keys: parts.keys,
            found: Arc::new(found),
            kinds: all_kinds,
            sets: Mutex::default(),
        }))
    }

    /// Take a subquery apart. `None` if it needs the outer row for more than `=`.
    fn exists_parts(
        &self,
        sq: &Query,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Option<Parts>> {
        let SetExpr::Select(sel) = &sq.body else {
            return Ok(None);
        };
        let keeps_any_row = match &sq.limit {
            None => true,
            Some(Expr::Literal(Value::Int64(n))) => *n > 0,
            Some(_) => false,
        };
        let gives_each_row = |item: &SelectItem| match item {
            SelectItem::Expr { expr, .. } => {
                !contains_aggregate(expr) && !contains_window(expr) && !contains_srf(expr)
            }
            _ => true,
        };
        let is_plain = sq.with.is_empty()
            && sq.offset.is_none()
            && sq.locking.is_none()
            && keeps_any_row
            && !sel.from.is_empty()
            && sel.group_by.is_empty()
            && sel.having.is_none()
            && sel.projection.iter().all(gives_each_row);
        if !is_plain || query_may_write(sq) {
            return Ok(None);
        }
        let Some(where_clause) = &sel.where_clause else {
            return Ok(None);
        };
        let select = |items: Vec<Expr>, conditions: Vec<Expr>| Query {
            with: Vec::new(),
            recursive: false,
            body: SetExpr::Select(Box::new(SelectStmt {
                distinct: false,
                distinct_on: Vec::new(),
                projection: (items.into_iter())
                    .map(|expr| SelectItem::Expr { expr, alias: None })
                    .collect(),
                from: sel.from.clone(),
                joins: sel.joins.clone(),
                where_clause: conditions.into_iter().reduce(|left, right| Expr::Binary {
                    left: Box::new(left),
                    op: BinaryOp::And,
                    right: Box::new(right),
                }),
                group_by: Vec::new(),
                group_by_distinct: false,
                having: None,
            })),
            order_by: Vec::new(),
            limit: None,
            offset: None,
            locking: None,
            id: QueryId::default(),
        };
        // `None` if the names do not tell.
        let is_inner = |query: &Query| -> SqlResult<Option<bool>> {
            Ok(self.query_needs(query, ctes)?.map(|n| !n.outer_row))
        };
        // Where an expression has its columns from: all from inside, all from outside, or neither.
        let side = |expr: &Expr| -> SqlResult<Option<bool>> {
            if has_real_subquery(expr) || contains_aggregate(expr) || is_volatile(expr) {
                return Ok(None);
            }
            let mut columns = Vec::new();
            columns_in(expr, &mut columns);
            let mut inside = None;
            for column in columns {
                match is_inner(&select(vec![column.clone()], Vec::new()))? {
                    Some(is) if inside.is_none_or(|known| known == is) => inside = Some(is),
                    _ => return Ok(None),
                }
            }
            Ok(inside)
        };
        let mut conjuncts = Vec::new();
        split_and_conjuncts(where_clause, &mut conjuncts);
        let (mut inner, mut found, mut keys, mut conditions) = (vec![], vec![], vec![], vec![]);
        for conjunct in conjuncts {
            if is_volatile(conjunct) || contains_aggregate(conjunct) {
                return Ok(None);
            }
            if is_inner(&select(Vec::new(), vec![conjunct.clone()]))? == Some(true) {
                inner.push(conjunct.clone());
                continue;
            }
            if side(conjunct)? == Some(false) {
                let condition =
                    self.resolve_condition(conjunct, "WHERE", env.col_names, env.types, ctes)?;
                conditions.push(condition.into_owned());
                continue;
            }
            let Expr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = conjunct
            else {
                return Ok(None);
            };
            let (own, other) = match (side(left)?, side(right)?) {
                (Some(true), Some(false)) => (left, right),
                (Some(false), Some(true)) => (right, left),
                _ => return Ok(None),
            };
            let own_type = self.query_types(&select(vec![(**own).clone()], Vec::new()), ctes);
            let other_type = self.with_types(env.col_names, env.types, ctes, |types| {
                static_type(other, types)
            });
            let (Some(Some(own_type)), Some(other_type)) = (own_type.first(), other_type) else {
                return Ok(None);
            };
            if !has_equal_keys(own_type, &other_type) {
                return Ok(None);
            }
            found.push((**own).clone());
            let other = self.resolve_expr(other, env.col_names, env.types, ctes)?;
            keys.push(other.into_owned());
        }
        if keys.is_empty() {
            return Ok(None);
        }
        let query = select(found, inner);
        // Also the queries in `FROM` must not need the outer row.
        if is_inner(&query)? != Some(true) {
            return Ok(None);
        }
        Ok(Some(Parts {
            conditions,
            keys,
            query,
        }))
    }
}

/// Is `=` between values of these types decided by their hash keys?
pub(super) fn has_equal_keys(a: &DataType, b: &DataType) -> bool {
    use DataType as T;
    let is_number = |t: &T| {
        matches!(
            t,
            T::Int2 | T::Int4 | T::Int8 | T::Float4 | T::Float8 | T::Numeric
        )
    };
    let has_key = |t: &T| {
        matches!(
            t,
            T::Bool
                | T::Text
                | T::Bytea
                | T::Uuid
                | T::Date
                | T::Time
                | T::Timetz
                | T::Timestamp
                | T::Timestamptz
                | T::Interval
                | T::Jsonb
                | T::Inet
                | T::Cidr
        )
    };
    is_number(a) && is_number(b) || a == b && has_key(a)
}

fn columns_in<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    match is_column(expr) {
        true => out.push(expr),
        false => for_each_child(expr, &mut |e| columns_in(e, out)),
    }
}

fn is_column(expr: &Expr) -> bool {
    matches!(expr, Expr::Identifier(_) | Expr::CompoundIdent(_))
}

/// Like `contains_volatile`, but looks into every expression. Subqueries count while they run.
pub(super) fn is_volatile(expr: &Expr) -> bool {
    let mut found = matches!(expr, Expr::Function { .. }) && is_volatile_call(expr);
    for_each_child(expr, &mut |e| found = found || is_volatile(e));
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    #[test]
    fn it_is_plain_to_see_that_all_rows_are_read() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE m (org INT, person INT, active BOOL, name TEXT, PRIMARY KEY (org, person));
             INSERT INTO m SELECT i, i, true, 'n' || i FROM generate_series(1, 1000) i;
             CREATE INDEX ON m (person);
             CREATE TABLE few (org INT);
             INSERT INTO few VALUES (1);
             CREATE TABLE e (org INT, name TEXT);
             INSERT INTO e SELECT i, 'n' || i FROM generate_series(1, 1000) i;
             CREATE INDEX ON e (lower(name));
             CREATE VIEW v AS SELECT * FROM m WHERE person = 7",
        )
        .unwrap();
        for (sql, want) in [
            ("FROM m WHERE m.org = o.org", true),
            ("FROM m WHERE m.org = o.org AND m.person = o.person", true),
            ("FROM m WHERE m.org = o.org AND active", true),
            ("FROM m WHERE m.org = o.org AND m.name = 'n7' LIMIT 1", true),
            // An index may tell the rows.
            ("FROM m WHERE m.org = o.org AND m.person = 7", false),
            ("FROM m WHERE m.org = o.org AND person IN (7, 8)", false),
            ("FROM m x WHERE x.org = o.org AND 7 = x.person", false),
            ("FROM e WHERE e.org = o.org AND lower(e.name) = 'n7'", false),
            // There may be none.
            ("FROM m WHERE m.org = o.org AND 1 = 2", false),
            ("FROM few WHERE few.org = o.org", false),
            // Others may have the condition.
            (
                "FROM m JOIN few ON few.org = m.org WHERE m.org = o.org",
                false,
            ),
            ("FROM m, few WHERE few.org = m.org AND m.org = o.org", false),
            ("FROM v WHERE v.org = o.org", false),
            (
                "FROM (SELECT * FROM m LIMIT 1) d WHERE d.org = o.org",
                false,
            ),
        ] {
            let statements = parse_sql(&format!("SELECT 1 {sql}")).unwrap();
            let [Statement::Query(query)] = &statements[..] else {
                panic!("{sql}");
            };
            let got = s.reads_too_much(query, 16, &CteMap::new()).unwrap();
            assert_eq!(got, want, "{sql}");
        }
    }

    /// Where it is known how many rows follow, the subquery only runs for a few of them, if that is
    /// what it would come to anyway.
    #[test]
    fn many_more_runs_are_not_waited_for() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE o (id INT PRIMARY KEY, n INT, x INT);
             INSERT INTO o SELECT i, i, 0 FROM generate_series(1, 4000) i;
             CREATE TABLE m (id INT PRIMARY KEY, o_id INT, kind TEXT);
             INSERT INTO m SELECT i, i, CASE WHEN i % 3 = 0 THEN 'a' ELSE 'b' END
             FROM generate_series(1, 20000) i;
             CREATE INDEX ON m (o_id);
             CREATE TABLE k (kind TEXT PRIMARY KEY, name TEXT);
             INSERT INTO k VALUES ('a', 'x'), ('b', 'y')",
        )
        .unwrap();
        let m = s.load_table_cached("m").unwrap().unwrap().id;
        let has = "EXISTS (SELECT 1 FROM m WHERE m.o_id = o.id AND m.kind = 'a')";
        let by_key = "EXISTS (SELECT 1 FROM m WHERE m.id = o.id AND m.kind < 'c')";
        let joined = "EXISTS (SELECT 1 FROM m JOIN k ON k.kind = m.kind WHERE m.o_id = o.id AND k.name = 'x')";
        // These rows are read by an index, too.
        let outer = |sql: &str| {
            if sql.contains("id <") || sql.contains("BETWEEN") {
                3999
            } else {
                0
            }
        };
        let counted = |rest: &str| format!("SELECT count(*) FROM o WHERE abs(n) > 0 AND {rest}");
        // One run reads as much as 20 rows of a scan, so 1,000 of them are as much as all of `m`.
        for (sql, want, is_early) in [
            (counted(has), "1333", true),
            (counted(&format!("NOT {has}")), "2667", true),
            (counted(joined), "1333", true),
            (
                counted(&format!("id BETWEEN 1 AND 3999 AND {has} AND abs(n) > 3")),
                "1332",
                true,
            ),
            // The comparison goes first, and then each `EXISTS` still knows its rows.
            (
                counted(&format!("{has} AND n < 4000 AND {by_key}")),
                "1333",
                true,
            ),
            (
                counted(&format!("n <> 7 AND n + 0 > 0 AND {joined} AND {has}")),
                "1333",
                true,
            ),
            (
                format!("SELECT count(*) FROM (SELECT {has} AS h FROM o) t WHERE h"),
                "1333",
                true,
            ),
            // Too few rows, or too few that get there.
            (counted(&format!("n <= 900 AND {has}")), "300", false),
            (counted(&format!("abs(n) % 5 = 0 AND {has}")), "266", false),
            // What is no comparison stays before `EXISTS`, whatever goes to the front.
            (
                counted(&format!(
                    "abs(n) % 5 = 0 AND {has} AND n < 4000 AND {by_key}"
                )),
                "266",
                false,
            ),
            // Only the first ones do.
            (
                counted(&format!(
                    "id BETWEEN 1 AND 3999 AND abs(n) <= 900 AND {has}"
                )),
                "300",
                false,
            ),
            // The first ones do, but nobody knows about the others.
            (counted(&format!("(n > 900 OR {has})")), "3400", false),
            (
                format!("SELECT sum(CASE WHEN n > 900 OR {has} THEN 1 END) FROM o"),
                "3400",
                false,
            ),
            (
                format!(
                    "SELECT count(*) FROM (SELECT CASE WHEN n <= 900 THEN {has} END AS h FROM o) t WHERE h"
                ),
                "300",
                false,
            ),
            // Nobody knows how many rows this checks.
            (
                format!("SELECT count(*) FROM (SELECT id FROM o WHERE {has} LIMIT 200) t"),
                "200",
                false,
            ),
            (
                format!(
                    "SELECT count(*) FROM (SELECT id FROM o ORDER BY id LIMIT 20) o WHERE {has}"
                ),
                "6",
                false,
            ),
        ] {
            subquery::READS.take();
            let rows = s.execute_sql(&sql).unwrap().pop().unwrap().rows;
            let (found, scanned) = subquery::READS.take();
            assert_eq!(
                format!("{:?}", rows[0][0]),
                format!("Int64({want})"),
                "{sql}"
            );
            assert_eq!(scanned.contains(&m), is_early, "{sql}: {scanned:?}");
            assert!(
                !is_early || found < outer(&sql) + 200,
                "{sql}: {found} rows"
            );
        }
        // A comparison after it goes first, so it only runs for three rows.
        for sql in [
            counted(&format!("{has} AND n <= 3")),
            format!(
                "SELECT count(*) FROM o WHERE id < 3999 AND NOT {has} AND n <= 3 AND abs(n) > 0"
            ),
            format!("UPDATE o SET x = 0 WHERE {has} AND n <= 3"),
        ] {
            subquery::READS.take();
            s.execute_sql(&sql).unwrap();
            let (found, scanned) = subquery::READS.take();
            let found = found - outer(&sql).min(found);
            assert!(!scanned.contains(&m) && found < 20, "{sql}: {found} rows");
        }
        // The same for the rows that a statement changes.
        for (sql, is_early) in [
            (
                format!("UPDATE o SET x = 1 WHERE id < 3999 AND abs(n) <= 900 AND {has}"),
                false,
            ),
            (
                format!("UPDATE o SET x = 1 WHERE id < 3999 AND (n > 900 OR {has})"),
                false,
            ),
            (
                format!("UPDATE o SET x = 1 WHERE id < 3999 AND {has} AND abs(n) > 3"),
                true,
            ),
            // It only runs for one of the rows.
            (
                format!("UPDATE o SET x = 1 FROM (SELECT 7 AS i) l WHERE o.id = l.i AND {has}"),
                false,
            ),
            (format!("UPDATE o SET x = 1 WHERE {has}"), true),
            (format!("DELETE FROM o WHERE NOT {has}"), true),
        ] {
            subquery::READS.take();
            s.execute_sql(&sql).unwrap();
            let (found, scanned) = subquery::READS.take();
            assert_eq!(
                scanned.contains(&m),
                is_early,
                "{sql}: {found} rows, {scanned:?}"
            );
            if !is_early {
                s.execute_sql("UPDATE o SET x = 0").unwrap();
                continue;
            }
            assert!(
                scanned.contains(&m) && found < outer(&sql) + 200,
                "{sql}: {found} rows, {scanned:?}"
            );
        }
        let left = s.execute_sql("SELECT count(*), sum(x) FROM o").unwrap();
        assert_eq!(
            format!("{:?}", left[0].rows[0]),
            "[Int64(1333), Int64(1333)]"
        );
    }
}
