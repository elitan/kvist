//! `EXISTS` with a subquery that needs the outer row.
//!
//! The first runs look for one row and stop there. Once they have read as much as all rows of the
//! tables, a subquery whose conditions tie it to the outer row by `=` alone runs a last time: without
//! these conditions, for the values that they compare. From then on, every outer row is a lookup.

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

/// The rows that a subquery found, but for those with a NULL. For each column, whether its keys are
/// floats.
type KeySet = (Vec<bool>, Arc<HashSet<GroupKey>>);

/// An `EXISTS` that is a lookup.
pub(super) struct HashedExists {
    /// Conditions that only need the outer row.
    conditions: Vec<Expr>,
    /// What the outer row has on its side of each `=`.
    keys: Vec<Expr>,
    /// The other sides, for each row of the subquery.
    found: Arc<QueryResult>,
    /// The `kinds` of all values in each column of `found`.
    kinds: Vec<u32>,
    sets: Mutex<Vec<KeySet>>,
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
        Ok(Some(set.contains(&GroupKey(key))))
    }

    fn set(&self, floats: Vec<bool>, interrupt: &Interrupt) -> SqlResult<Arc<HashSet<GroupKey>>> {
        let mut sets = self.sets.lock().unwrap();
        if let Some((_, set)) = sets.iter().find(|(known, _)| *known == floats) {
            return Ok(Arc::clone(set));
        }
        let keys: Vec<JoinKeys> = floats.iter().map(|f| JoinKeys::for_hashes(*f)).collect();
        let mut set = HashSet::new();
        for row in &self.found.rows {
            interrupt.tick()?;
            if !row.iter().any(Value::is_null) {
                let key = keys.iter().zip(row).map(|(k, v)| k.key(v));
                set.insert(GroupKey(key.collect()));
            }
        }
        let set = Arc::new(set);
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
            }) if count >= FIRST_RUNS && work >= table_rows => table_rows,
            _ => return Ok(None),
        };
        let hashed = match self.exists_parts(sq, env, ctes)? {
            Some(parts) => {
                let in_ctes: usize = ctes.values().map(|cte| cte.rows.len()).sum();
                let steps = (table_rows + in_ctes as u64) * STEPS_PER_ROW + MORE_STEPS;
                (self.hash_exists(parts, steps, env, ctes)?).map(Arc::new)
            }
            None => None,
        };
        let state = hashed.clone().map_or(Exists::PerRow, Exists::Hashed);
        self.set_exists_state(sq, state);
        Ok(hashed)
    }

    /// Run the part of the subquery that is the same for every outer row, unless that takes more than
    /// `steps`.
    fn hash_exists(
        &self,
        parts: Parts,
        steps: u64,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Option<HashedExists>> {
        let calls = volatile_calls();
        let outer = self.outer_scope.take();
        let index_use = self.index_use.take();
        let found = with_budget(steps, || {
            self.exec_query_with_ctes(&parts.query, env.params, ctes)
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
fn has_equal_keys(a: &DataType, b: &DataType) -> bool {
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
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdent(_) => out.push(expr),
        _ => for_each_child(expr, &mut |e| columns_in(e, out)),
    }
}

/// Like `contains_volatile`, but looks into every expression. Subqueries count while they run.
pub(super) fn is_volatile(expr: &Expr) -> bool {
    let mut found = matches!(expr, Expr::Function { .. }) && is_volatile_call(expr);
    for_each_child(expr, &mut |e| found = found || is_volatile(e));
    found
}
