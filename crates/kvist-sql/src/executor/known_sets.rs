//! `IN` and `EXISTS` in the conditions that the threads of a parallel scan check.
//!
//! A thread can't run a subquery, but it can look up a row in what one has found. So the session runs
//! the subquery before the scan, if one of the first or the last rows needs it. It makes the same sets
//! as for checking the rows one after the other.
//!
//! Anything else is up to the usual way: a subquery that is not the same for all rows or does more than
//! read, one that fails, and values that have to be compared one by one.

use std::sync::OnceLock;

use super::exists::{Exists, KeySet, PART_TO_GUESS};
use super::in_lookup::lookup_is_clearly_cheaper;
use super::parallel_filter::{MAX_DEPTH, MIN_ROWS, is_row_condition, is_row_expr};
use super::stream::{holds, mark_columns};
use super::subquery::{InList, RowList};
use super::*;
use crate::eval::eval_expr;
use crate::typing::row_items;
use crate::vectorized::kinds;

/// How many of the first and of the last rows may tell if a subquery is needed.
const LOOKED_AT: usize = 100;
/// How many rows from each end to sample when estimating how many survive conditions before `IN`.
const SAMPLE_FOR_IN: usize = 250;
/// `EXISTS` runs for the first rows to find out if a lookup pays off. If it does for all rows, that is
/// known after one part of so many, see [`PART_TO_GUESS`]. If not, this was for nothing.
const PART_FOR_EXISTS: u64 = PART_TO_GUESS;
/// How many rows to read at once for that.
const ROWS_AT_ONCE: usize = 1_000;

/// A condition that is checked for one row at a time.
pub(super) enum Check<'a> {
    /// Needs only the row.
    Row(Condition<'a>),
    And(Box<Check<'a>>, Box<Check<'a>>),
    Or(Box<Check<'a>>, Box<Check<'a>>),
    Set(SetCheck<'a>),
}

/// `IN`, `NOT IN`, `EXISTS` or `NOT EXISTS`.
pub(super) struct SetCheck<'a> {
    subquery: &'a Query,
    /// What `IN` looks for. `None` for `EXISTS`.
    wanted: Option<&'a [Expr]>,
    negated: bool,
    known: OnceLock<KnownSet>,
}

/// An expression, compiled if that is possible.
type Key = (Option<CompiledExpr>, Expr);

/// What a subquery has found.
pub(super) struct KnownSet {
    /// Without these, `EXISTS` is false.
    pub conditions: Vec<Key>,
    /// What the row has to look up.
    pub keys: Vec<Key>,
    /// One for each key.
    pub columns: Vec<FoundKinds>,
    /// `None` if there are no rows.
    pub found: Option<Found>,
}

/// The `kinds` of the values that a subquery has in a column, and whether their hash keys are floats.
pub(super) type FoundKinds = (u32, bool);

/// These never change.
pub(super) enum Found {
    List(Arc<InList>),
    Rows(Arc<RowList>),
    Exists(Arc<KeySet>),
}

/// Whether a condition is true, or the subquery that has to run first.
enum Answer<'c, 'a> {
    Is(bool),
    Needs(&'c SetCheck<'a>),
}

enum Resolved {
    Known,
    /// This row does not tell, but another one may.
    NotYet,
    Never,
}

impl<'a> Check<'a> {
    /// `None` if the usual way has to check it.
    pub(super) fn new(
        condition: &'a Expr,
        names: &[(Option<String>, String)],
        params: &[Value],
        may_have_sets: bool,
    ) -> Option<Self> {
        Self::at_depth(condition, names, params, may_have_sets, MAX_DEPTH)
    }

    /// `depth` is how many levels may follow, as for the stack of the threads.
    fn at_depth(
        condition: &'a Expr,
        names: &[(Option<String>, String)],
        params: &[Value],
        may_have_sets: bool,
        depth: usize,
    ) -> Option<Self> {
        if is_row_expr(condition, names, depth) {
            return Some(Self::Row((
                compile_expr(condition, names, params),
                condition,
            )));
        }
        if !may_have_sets {
            return None;
        }
        let depth = depth.checked_sub(1)?;
        let part = |e: &'a Expr| Self::at_depth(e, names, params, true, depth).map(Box::new);
        match condition {
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => Some(Self::And(part(left)?, part(right)?)),
            Expr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => Some(Self::Or(part(left)?, part(right)?)),
            Expr::Unary {
                op: UnaryOp::Not,
                expr,
            } => match *part(expr)? {
                Self::Set(set) => Some(Self::Set(SetCheck {
                    negated: !set.negated,
                    ..set
                })),
                _ => None,
            },
            Expr::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                let wanted = row_items(expr);
                let are_plain = wanted.iter().all(|e| is_row_expr(e, names, depth));
                are_plain.then(|| Self::Set(SetCheck::new(subquery, Some(wanted), *negated)))
            }
            Expr::AnyAll {
                expr,
                op: BinaryOp::Eq,
                all: false,
                right,
            } => match &**right {
                Expr::Subquery(subquery) => {
                    let wanted = row_items(expr);
                    let are_plain = wanted.iter().all(|e| is_row_expr(e, names, depth));
                    are_plain.then(|| Self::Set(SetCheck::new(subquery, Some(wanted), false)))
                }
                _ => None,
            },
            Expr::AnyAll {
                expr,
                op: BinaryOp::Neq,
                all: true,
                right,
            } => match &**right {
                Expr::Subquery(subquery) => {
                    let wanted = row_items(expr);
                    let are_plain = wanted.iter().all(|e| is_row_expr(e, names, depth));
                    are_plain.then(|| Self::Set(SetCheck::new(subquery, Some(wanted), true)))
                }
                _ => None,
            },
            Expr::Exists { subquery, negated } => {
                Some(Self::Set(SetCheck::new(subquery, None, *negated)))
            }
            _ => None,
        }
    }

    pub(super) fn has_exists(&self) -> bool {
        match self {
            Self::Row(_) => false,
            Self::And(a, b) | Self::Or(a, b) => a.has_exists() || b.has_exists(),
            Self::Set(set) => set.wanted.is_none(),
        }
    }

    fn is_known(&self) -> bool {
        match self {
            Self::Row(_) => true,
            Self::And(a, b) | Self::Or(a, b) => a.is_known() && b.is_known(),
            Self::Set(set) => set.known.get().is_some(),
        }
    }

    /// Mark the columns that it needs, once all of its sets are known.
    pub(super) fn mark_columns(&self, names: &[(Option<String>, String)], used: &mut [bool]) {
        match self {
            Self::Row((_, e)) => mark_columns(e, names, used),
            Self::And(a, b) | Self::Or(a, b) => {
                a.mark_columns(names, used);
                b.mark_columns(names, used);
            }
            Self::Set(set) => {
                let known = set.known.get().into_iter();
                for (_, e) in known.flat_map(|k| k.conditions.iter().chain(&k.keys)) {
                    mark_columns(e, names, used);
                }
            }
        }
    }

    /// Is it true for `row`? Fails if only the usual way can tell.
    pub(super) fn holds(
        &self,
        row: &[Value],
        env: &RowEnv<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<bool> {
        match self.answer(row, env, interrupt)? {
            Answer::Is(holds) => Ok(holds),
            Answer::Needs(_) => Err(SqlError::internal("a subquery has not run")),
        }
    }

    fn answer(
        &self,
        row: &[Value],
        env: &RowEnv<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<Answer<'_, 'a>> {
        // What is not true here is not told apart from NULL, which `AND` and `OR` do not need.
        match self {
            Self::Row((compiled, e)) => holds(compiled.as_ref(), e, row, env).map(Answer::Is),
            Self::And(a, b) => match a.answer(row, env, interrupt)? {
                Answer::Is(true) => b.answer(row, env, interrupt),
                other => Ok(other),
            },
            Self::Or(a, b) => match a.answer(row, env, interrupt)? {
                Answer::Is(false) => b.answer(row, env, interrupt),
                other => Ok(other),
            },
            Self::Set(set) => match set.known.get() {
                Some(known) => {
                    let found = known.find(row, env, interrupt)?;
                    Ok(Answer::Is(found == Some(!set.negated)))
                }
                None => Ok(Answer::Needs(set)),
            },
        }
    }
}

impl<'a> SetCheck<'a> {
    fn new(subquery: &'a Query, wanted: Option<&'a [Expr]>, negated: bool) -> Self {
        Self {
            subquery,
            wanted,
            negated,
            known: OnceLock::new(),
        }
    }
}

impl KnownSet {
    /// Is the row in the set? `None` is SQL's NULL. Fails if only comparing its values with each one
    /// can tell.
    #[inline]
    fn find(
        &self,
        row: &[Value],
        env: &RowEnv<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<Option<bool>> {
        for (compiled, e) in &self.conditions {
            if !holds(compiled.as_ref(), e, row, env)? {
                return Ok(Some(false));
            }
        }
        // Single-column fast path: avoid allocating a `Vec<Cow<Value>>` on every row.
        if let [only] = &self.keys[..] {
            let v = value_of(only, row, env)?;
            let Some(found) = &self.found else {
                return Ok(Some(false));
            };
            if v.is_null() {
                return Ok(match found {
                    Found::Exists(_) => Some(false),
                    Found::List(_) => None,
                    Found::Rows(_) => None,
                });
            }
            let (kinds_found, as_float) = self.columns[0];
            let keys = JoinKeys::for_kinds(kinds(&v), kinds_found);
            if keys.are_enough() != Some(as_float) {
                return Err(SqlError::internal("a value of another kind"));
            }
            return match found {
                Found::List(list) => Ok(list.find(&v)),
                Found::Exists(set) => Ok(Some(set.contains_value(&v))),
                Found::Rows(list) => list.find(&[v.into_owned()], interrupt),
            };
        }
        let wanted = (self.keys.iter())
            .map(|key| value_of(key, row, env))
            .collect::<SqlResult<Vec<_>>>()?;
        let Some(found) = &self.found else {
            return Ok(Some(false));
        };
        for (v, (kinds_found, as_float)) in wanted.iter().zip(&self.columns) {
            let keys = JoinKeys::for_kinds(kinds(v), *kinds_found);
            if !v.is_null() && keys.are_enough() != Some(*as_float) {
                return Err(SqlError::internal("a value of another kind"));
            }
        }
        let has_null = wanted.iter().any(|v| v.is_null());
        match found {
            Found::Exists(_) if has_null => Ok(Some(false)),
            Found::Exists(set) => {
                let key = (wanted.iter().zip(&self.columns))
                    .map(|(v, (_, as_float))| JoinKeys::for_hashes(*as_float).key(v));
                Ok(Some(set.contains(key)))
            }
            Found::List(_) if has_null => Ok(None),
            Found::List(list) => Ok(list.find(&wanted[0])),
            Found::Rows(list) => {
                let wanted: Vec<Value> = wanted.into_iter().map(Cow::into_owned).collect();
                list.find(&wanted, interrupt)
            }
        }
    }
}

/// Owned, resolved form of [`Check`] for streaming aggregation where every set is already known.
pub(super) enum ResolvedCheck {
    Row(super::stream::Check),
    And(Box<ResolvedCheck>, Box<ResolvedCheck>),
    Or(Box<ResolvedCheck>, Box<ResolvedCheck>),
    Set { negated: bool, known: KnownSet },
}

impl ResolvedCheck {
    pub(super) fn from_check(check: Check<'_>) -> Option<Self> {
        match check {
            Check::Row((compiled, e)) => Some(Self::Row((compiled, e.clone()))),
            Check::And(a, b) => Some(Self::And(
                Box::new(Self::from_check(*a)?),
                Box::new(Self::from_check(*b)?),
            )),
            Check::Or(a, b) => Some(Self::Or(
                Box::new(Self::from_check(*a)?),
                Box::new(Self::from_check(*b)?),
            )),
            Check::Set(set) => Some(Self::Set {
                negated: set.negated,
                known: set.known.into_inner()?,
            }),
        }
    }

    pub(super) fn mark_columns(&self, names: &[(Option<String>, String)], used: &mut [bool]) {
        match self {
            Self::Row((_, e)) => mark_columns(e, names, used),
            Self::And(a, b) | Self::Or(a, b) => {
                a.mark_columns(names, used);
                b.mark_columns(names, used);
            }
            Self::Set { known, .. } => {
                for (_, e) in known.conditions.iter().chain(&known.keys) {
                    mark_columns(e, names, used);
                }
            }
        }
    }

    #[inline]
    pub(super) fn holds(
        &self,
        row: &[Value],
        env: &RowEnv<'_>,
        interrupt: &Interrupt,
    ) -> SqlResult<bool> {
        match self {
            Self::Row((compiled, e)) => holds(compiled.as_ref(), e, row, env),
            Self::And(a, b) => Ok(a.holds(row, env, interrupt)? && b.holds(row, env, interrupt)?),
            Self::Or(a, b) => Ok(a.holds(row, env, interrupt)? || b.holds(row, env, interrupt)?),
            Self::Set { negated, known } => {
                let found = known.find(row, env, interrupt)?;
                Ok(found == Some(!*negated))
            }
        }
    }
}

fn value_of<'r>(
    (compiled, e): &Key,
    row: &'r [Value],
    env: &RowEnv<'_>,
) -> SqlResult<Cow<'r, Value>> {
    match compiled {
        Some(CompiledExpr::Col(i)) if *i < row.len() => row[*i].loaded().map(Cow::Borrowed),
        Some(compiled) => compiled.eval_val(row).map(Cow::Owned),
        None => eval_expr(
            e,
            &RowEnv {
                values: row,
                ..*env
            },
        )
        .map(Cow::Owned),
    }
}

impl Session {
    /// The first of `checks` that threads can do, after running the subqueries that they need for a
    /// row of `table`.
    pub(super) fn with_known_sets<'a>(
        &self,
        table: &TableSchema,
        mut checks: Vec<Check<'a>>,
        (names, types): (&[(Option<String>, String)], &[DataType]),
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<Vec<Check<'a>>> {
        // Only the first condition is checked for all rows, so that it is known how often it runs.
        // Below `OR` it is not.
        let is_first = |i: usize, c: &Check| i == 0 && matches!(c, Check::Set(_));
        let mut end = (checks.iter().enumerate())
            .position(|(i, c)| c.has_exists() && !is_first(i, c))
            .unwrap_or(checks.len());
        let all_known = |checks: &[Check]| checks.iter().all(Check::is_known);
        if all_known(&checks[..end]) {
            checks.truncate(end);
            return Ok(checks);
        }
        let rows = self.rough_rows(table)?;
        if rows >= MIN_ROWS {
            let env = RowEnv {
                col_names: names,
                types,
                ..RowEnv::empty(params, &self.branch)
            };
            if let Some(Check::Set(set)) = checks.first()
                && set.wanted.is_none()
            {
                self.resolve_first(set, table, rows, &env, ctes)?;
                if !checks[0].is_known() {
                    end = 0;
                }
            }
            end = self.resolve_for_some_rows(&checks[..end], table, rows, &env, ctes)?;
        }
        let known = checks[..end].iter().take_while(|c| c.is_known()).count();
        checks.truncate(known);
        Ok(checks)
    }

    /// Run the subqueries that one of the first or the last rows needs. Returns how many of `checks`
    /// can stay.
    fn resolve_for_some_rows(
        &self,
        checks: &[Check<'_>],
        table: &TableSchema,
        rows: u64,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<usize> {
        let decoder = RowDecoder::new(table);
        let mut end = checks.len();
        for backwards in [false, true] {
            if checks[..end].iter().all(Check::is_known) {
                break;
            }
            let start = row_prefix(table.id);
            let after = next_prefix(&start);
            let (start, after) = (Some(&start[..]), after.as_deref());
            let raw_rows = self.with_scan_view(|view| match backwards {
                false => view.kv_range_limit(start, after, Some(LOOKED_AT)),
                true => view.kv_range_rev_limit(start, after, LOOKED_AT),
            })?;
            for (_, raw) in raw_rows {
                if checks[..end].iter().all(Check::is_known) {
                    break;
                }
                self.interrupt.tick()?;
                let row = decoder.decode(&raw)?;
                let mut at = 0;
                while at < end {
                    let set = match checks[at].answer(&row, env, &self.interrupt) {
                        Ok(Answer::Is(true)) => {
                            at += 1;
                            continue;
                        }
                        Ok(Answer::Is(false)) => break,
                        Ok(Answer::Needs(set)) => set,
                        // The scan or the usual way reports it, if it is one.
                        Err(e) => {
                            self.if_retry_may_help(e)?;
                            break;
                        }
                    };
                    let env = RowEnv {
                        values: &row,
                        ..*env
                    };
                    let is_top_positive_in =
                        matches!(&checks[at], Check::Set(s) if !s.negated && s.wanted.is_some());
                    let before = is_top_positive_in.then_some(&checks[..at]);
                    match self.or_never(self.resolve_in(set, table, rows, before, &env, ctes))? {
                        Resolved::Known => {}
                        Resolved::NotYet => break,
                        Resolved::Never => end = at,
                    }
                }
            }
        }
        Ok(end)
    }

    /// Run `EXISTS`, which all of about `rows` rows need, for the first ones until it is a lookup.
    fn resolve_first(
        &self,
        set: &SetCheck<'_>,
        table: &TableSchema,
        rows: u64,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<()> {
        let decoder = RowDecoder::new(table);
        let mut start = row_prefix(table.id);
        let end = next_prefix(&start);
        // The first runs alone do not tell.
        let mut left = (rows / PART_FOR_EXISTS) as usize + 4;
        let mut at_once = LOOKED_AT;
        while left > 0 {
            let limit = left.min(at_once);
            let raw_rows = self.with_scan_view(|view| {
                view.kv_range_limit(Some(&start), end.as_deref(), Some(limit))
            })?;
            for (_, raw) in &raw_rows {
                self.interrupt.tick()?;
                let row = decoder.decode(raw)?;
                let env = RowEnv {
                    values: &row,
                    ..*env
                };
                self.set_current_row(0, rows);
                let resolved = self.resolve_exists(set, &env, ctes);
                self.set_current_row(0, 0);
                match self.or_never(resolved)? {
                    Resolved::NotYet => {}
                    Resolved::Known | Resolved::Never => return Ok(()),
                }
            }
            match raw_rows.last() {
                Some((key, _)) if raw_rows.len() == limit => {
                    start.clone_from(key);
                    start.push(0);
                }
                _ => break,
            }
            left -= limit;
            at_once = ROWS_AT_ONCE;
        }
        Ok(())
    }

    /// If a subquery fails, the usual way decides if that matters.
    fn or_never(&self, resolved: SqlResult<Resolved>) -> SqlResult<Resolved> {
        resolved.or_else(|e| self.if_retry_may_help(e).map(|()| Resolved::Never))
    }

    /// Run the subquery of `IN` for a row that needs it.
    fn resolve_in(
        &self,
        set: &SetCheck<'_>,
        table: &TableSchema,
        rows: u64,
        before: Option<&[Check<'_>]>,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Resolved> {
        let Some(wanted) = set.wanted else {
            return Ok(Resolved::Never);
        };
        if let (Some(before), [left]) = (before, wanted) {
            if self
                .prefers_in_lookup(
                    left,
                    set.subquery,
                    (env.col_names, env.types),
                    rows,
                    env.params,
                    ctes,
                )?
                .is_some()
            {
                return Ok(Resolved::Never);
            }
            if !before.is_empty()
                && let Some((plan, _)) = self.in_lookup_plan_for(
                    left,
                    set.subquery,
                    (env.col_names, env.types),
                    env.params,
                    ctes,
                )?
                && let Some(est_outer) = self.estimate_rows_after(table, rows, before, env)?
                && lookup_is_clearly_cheaper(est_outer, plan.inner_scan_rows)
            {
                return Ok(Resolved::Never);
            }
        }
        let Some(result) = self.run_subquery_early(set.subquery, env.params, ctes)? else {
            return Ok(Resolved::Never);
        };
        // The usual way reports it.
        if result.columns.len() != wanted.len() {
            return Ok(Resolved::Never);
        }
        let keys: Vec<Key> = (wanted.iter())
            .map(|e| (compile_expr(e, env.col_names, env.params), e.clone()))
            .collect();
        let (mut columns, mut found) = (Vec::new(), None);
        if !result.rows.is_empty() {
            let values = (keys.iter())
                .map(|key| Ok(value_of(key, env.values, env)?.into_owned()))
                .collect::<SqlResult<Vec<Value>>>()?;
            // Their kinds tell which set is needed.
            if values.iter().any(Value::is_null) {
                return Ok(Resolved::NotYet);
            }
            let Some(list) = self.list_for(set.subquery, &values)? else {
                return Ok(Resolved::Never);
            };
            columns = list.0;
            found = Some(list.1);
        }
        let _ = set.known.set(KnownSet {
            conditions: Vec::new(),
            keys,
            columns,
            found,
        });
        Ok(Resolved::Known)
    }

    /// Rough count of rows in `table` that pass `before`: uses cached `TableStats` in O(1)
    /// when all `before` checks are estimable column predicates, falling back to sampling from
    /// both ends otherwise.
    fn estimate_rows_after(
        &self,
        table: &TableSchema,
        rows: u64,
        before: &[Check<'_>],
        env: &RowEnv<'_>,
    ) -> SqlResult<Option<u64>> {
        if let Some(est) = self.estimate_rows_after_with_stats(table, rows, before, env)? {
            return Ok(Some(est));
        }
        let decoder = RowDecoder::new(table);
        let start = row_prefix(table.id);
        let after = next_prefix(&start);
        let (start, after) = (Some(&start[..]), after.as_deref());
        let (mut sampled, mut passed) = (0u64, 0u64);
        for backwards in [false, true] {
            let raw_rows = self.with_scan_view(|view| match backwards {
                false => view.kv_range_limit(start, after, Some(SAMPLE_FOR_IN)),
                true => view.kv_range_rev_limit(start, after, SAMPLE_FOR_IN),
            })?;
            for (_, raw) in raw_rows {
                self.interrupt.tick()?;
                sampled += 1;
                let row = decoder.decode(&raw)?;
                let mut ok = true;
                for check in before {
                    match check.holds(&row, env, &self.interrupt) {
                        Ok(true) => {}
                        Ok(false) => {
                            ok = false;
                            break;
                        }
                        Err(e) => {
                            self.if_retry_may_help(e)?;
                            return Ok(None);
                        }
                    }
                }
                if ok {
                    passed += 1;
                }
            }
        }
        if sampled == 0 {
            return Ok(None);
        }
        Ok(Some(
            (rows as u128 * passed.max(1) as u128 / sampled as u128) as u64,
        ))
    }

    /// O(1) selectivity estimate for `before` using cached `\x01cat/stat/` statistics.
    /// Returns `None` if the table has not been analyzed or any check cannot be estimated.
    fn estimate_rows_after_with_stats(
        &self,
        table: &TableSchema,
        rows: u64,
        before: &[Check<'_>],
        env: &RowEnv<'_>,
    ) -> SqlResult<Option<u64>> {
        if rows == 0 || before.is_empty() {
            return Ok(None);
        }
        let Some(stats) = self.load_table_stats_cached(table.id)? else {
            return Ok(None);
        };
        if stats.row_count == 0 {
            return Ok(None);
        }
        let mut sel = 1.0f64;
        for check in before {
            let Some(part) = estimate_check_selectivity(&stats, table, check, env) else {
                return Ok(None);
            };
            sel *= part;
        }
        let est = ((rows as f64) * sel.clamp(0.0, 1.0)).round().max(1.0) as u64;
        Ok(Some(est.min(rows)))
    }

    /// Run `EXISTS` for one of the rows, which makes the set once that pays off.
    fn resolve_exists(
        &self,
        set: &SetCheck<'_>,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Resolved> {
        // It runs again for this row if this comes to nothing.
        let state = self.exists_state(set.subquery, ctes)?;
        if !matches!(state, Some(Exists::Runs { .. } | Exists::Hashed(_)))
            || !self.subquery_is_read_only(set.subquery)?
        {
            return Ok(Resolved::Never);
        }
        self.eval_exists(set.subquery, env, ctes)?;
        let hashed = match self.exists_state(set.subquery, ctes)? {
            Some(Exists::Hashed(hashed)) => hashed,
            Some(Exists::Runs { .. }) => return Ok(Resolved::NotYet),
            _ => return Ok(Resolved::Never),
        };
        let conditions: Vec<Expr> = hashed
            .conditions
            .iter()
            .map(|e| self.fold_stable_session(e, env.params).into_owned())
            .collect();
        let key_exprs: Vec<Expr> = hashed
            .keys
            .iter()
            .map(|e| self.fold_stable_session(e, env.params).into_owned())
            .collect();
        if !conditions
            .iter()
            .chain(&key_exprs)
            .all(|e| is_row_condition(e, env.col_names))
        {
            return Ok(Resolved::Never);
        }
        let compiled = |exprs: &[Expr]| -> Vec<Key> {
            (exprs.iter())
                .map(|e| (compile_expr(e, env.col_names, env.params), e.clone()))
                .collect()
        };
        let keys = compiled(&key_exprs);
        let (mut columns, mut found) = (Vec::new(), None);
        if !hashed.found.rows.is_empty() {
            for (key, all) in keys.iter().zip(&hashed.kinds) {
                let value = value_of(key, env.values, env)?;
                if value.is_null() {
                    return Ok(Resolved::NotYet);
                }
                match JoinKeys::for_kinds(kinds(&value), *all).are_enough() {
                    Some(as_float) => columns.push((*all, as_float)),
                    None => return Ok(Resolved::Never),
                }
            }
            let floats = columns.iter().map(|(_, as_float)| *as_float).collect();
            found = Some(Found::Exists(hashed.set(floats, &self.interrupt)?));
        }
        let _ = set.known.set(KnownSet {
            conditions: compiled(&conditions),
            keys,
            columns,
            found,
        });
        Ok(Resolved::Known)
    }
}

fn estimate_check_selectivity(
    stats: &crate::stats::TableStats,
    table: &TableSchema,
    check: &Check<'_>,
    env: &RowEnv<'_>,
) -> Option<f64> {
    match check {
        Check::Row((_, expr)) => stats.estimate_schema_expr_selectivity(table, None, expr, env),
        Check::And(a, b) => {
            let sa = estimate_check_selectivity(stats, table, a, env)?;
            let sb = estimate_check_selectivity(stats, table, b, env)?;
            Some((sa * sb).clamp(0.0, 1.0))
        }
        Check::Or(a, b) => {
            let sa = estimate_check_selectivity(stats, table, a, env)?;
            let sb = estimate_check_selectivity(stats, table, b, env)?;
            Some((sa + sb - sa * sb).clamp(0.0, 1.0))
        }
        Check::Set(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::super::parallel_filter::FOUND;
    use super::*;

    fn with_tables() -> Session {
        let io = || Arc::new(kvist_store::SimIo::new());
        let clock = Arc::new(kvist_store::SystemClock);
        let config = kvist_store::StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), clock, config).unwrap();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, n INT, x TEXT);
             INSERT INTO t SELECT g, g % 100, 'x' || g % 10 FROM generate_series(1, 2000) g;
             CREATE TABLE s (id INT PRIMARY KEY, n INT, x TEXT, f FLOAT8);
             INSERT INTO s SELECT g, g, 'x' || g, g FROM generate_series(1, 50) g;
             CREATE INDEX ON s (n);
             CREATE TABLE few (id INT PRIMARY KEY, n INT); INSERT INTO few SELECT g, g FROM generate_series(1, 90) g",
        )
        .unwrap();
        s
    }

    /// How many rows the threads found, and whether they checked all conditions. Nothing if they did
    /// not help.
    #[test]
    fn threads_check_what_a_row_needs() {
        let mut s = with_tables();
        let exists = "EXISTS (SELECT 1 FROM s WHERE s.n = t.n AND s.id > 10)";
        let in_s = "n IN (SELECT n FROM s)";
        for (condition, want) in [
            (in_s.into(), Some((1000, true))),
            ("n NOT IN (SELECT n FROM s)".into(), Some((1000, true))),
            (format!("NOT ({in_s})"), Some((1000, true))),
            (
                "n NOT IN (SELECT nullif(n, 7) FROM s)".into(),
                Some((0, true)),
            ),
            (
                "n NOT IN (SELECT n FROM s WHERE id < 0)".into(),
                Some((2000, true)),
            ),
            ("(n, x) IN (SELECT n, x FROM s)".into(), Some((180, true))),
            ("n + 0.0 IN (SELECT f FROM s)".into(), Some((1000, true))),
            (exists.into(), Some((800, true))),
            (format!("NOT {exists}"), Some((1200, true))),
            (
                format!("{exists} AND {in_s} AND abs(n) < 20"),
                Some((180, true)),
            ),
            (format!("abs(n) = 70 OR {in_s}"), Some((1020, true))),
            (
                format!("abs(n) = 70 OR ({in_s} AND abs(n) < 20)"),
                Some((400, true)),
            ),
            // It is not known how often this runs.
            (format!("abs(n) < 40 AND {exists}"), Some((800, false))),
            (format!("abs(n) = 70 OR {exists}"), None),
            // The rows that need it are in the middle.
            (
                format!("id + 0 BETWEEN 900 AND 1099 AND {in_s}"),
                Some((200, false)),
            ),
            (format!("CASE WHEN {in_s} THEN true END"), None),
            (format!("({in_s}) IS NULL"), None),
            ("random() >= 0 AND n IN (SELECT n FROM s)".into(), None),
            // This runs once for all rows.
            (
                "n IN (SELECT s.n + random() FROM s)".into(),
                Some((0, true)),
            ),
            ("n IN (SELECT s.n + t.n FROM s)".into(), None),
        ] {
            for sql in [
                format!("SELECT * FROM t WHERE {condition}"),
                format!("UPDATE t SET x = x WHERE {condition}"),
            ] {
                FOUND.take();
                s.execute_sql(&sql).unwrap();
                assert_eq!(FOUND.take(), Vec::from_iter(want), "{sql}");
            }
        }
        for sql in [
            // A few rows may be enough.
            format!("SELECT * FROM t WHERE {in_s} LIMIT 5"),
            // Too few rows to look at some of them first.
            "SELECT * FROM few WHERE n IN (SELECT n FROM s)".into(),
            // It would look for each row outside.
            format!("SELECT (SELECT count(*) FROM t WHERE {in_s} AND t.id > l.id) FROM few l"),
        ] {
            FOUND.take();
            s.execute_sql(&sql).unwrap();
            assert_eq!(FOUND.take(), [], "{sql}");
        }
    }

    /// The threads read the inner table if it has enough rows, and only for a set.
    #[test]
    fn threads_read_what_becomes_a_set() {
        let mut s = with_tables();
        s.execute_sql("CREATE TABLE l (id INT PRIMARY KEY, n INT); INSERT INTO l SELECT g, g FROM generate_series(1, 1000) g; CREATE INDEX ON l (n)")
            .unwrap();
        for (list, want) in [
            ("SELECT n FROM l", Some(1000)),
            ("SELECT l.n FROM l WHERE abs(n) <= 400", Some(400)),
            ("SELECT DISTINCT n FROM l", Some(1000)),
            // The usual way.
            ("SELECT n FROM few", None),
            ("SELECT n FROM s", None),
            ("SELECT n + 1 FROM l", None),
            ("SELECT n FROM l LIMIT 900", None),
            ("SELECT n FROM l ORDER BY id", None),
            ("SELECT max(n) FROM l", None),
            ("SELECT n FROM l WHERE n = 5", None),
            ("SELECT n FROM (SELECT n FROM l OFFSET 0) l", None),
        ] {
            FOUND.take();
            s.execute_sql(&format!("SELECT count(*) FROM few WHERE n IN ({list})"))
                .unwrap();
            assert_eq!(
                FOUND.take(),
                Vec::from_iter(want.map(|n| (n, true))),
                "{list}"
            );
        }
        FOUND.take();
        s.execute_sql("SELECT n FROM l").unwrap();
        assert_eq!(FOUND.take(), []);
    }

    /// The first attempt to make the set of an `EXISTS` must not stop close to its end, or else the
    /// table is read again.
    #[test]
    fn exists_reads_its_table_once() {
        let mut s = with_tables();
        s.execute_sql(
            "CREATE TABLE o (id INT PRIMARY KEY, n INT); INSERT INTO o SELECT g, g % 1000 FROM generate_series(1, 40000) g",
        )
        .unwrap();
        for rows in [24000, 32000] {
            s.execute_sql(&format!(
                "DROP TABLE IF EXISTS k; CREATE TABLE k (id INT PRIMARY KEY, n INT);
                 INSERT INTO k SELECT g, g FROM generate_series(1, {rows}) g; CREATE INDEX ON k (n)"
            ))
            .unwrap();
            let k = s.load_table_cached("k").unwrap().unwrap().id;
            // The threads only select the first one.
            for key in ["k.n", "k.n + 0"] {
                for condition in ["", "n < 50 AND "] {
                    let sql = format!(
                        "SELECT count(*) FROM o WHERE {condition}EXISTS (SELECT 1 FROM k WHERE {key} = o.id)"
                    );
                    subquery::READS.take();
                    s.execute_sql(&sql).unwrap();
                    let (found, scanned) = subquery::READS.take();
                    let times = scanned.iter().filter(|table| **table == k).count();
                    assert_eq!((found, times), (0, 1), "{rows} {sql}");
                }
            }
        }
        // Too many to start with, even if none of them is wanted. So it runs for rows first, and what
        // the first attempt may read does not matter.
        s.execute_sql("INSERT INTO k SELECT g, g FROM generate_series(32001, 60000) g")
            .unwrap();
        let k = s.load_table_cached("k").unwrap().unwrap().id;
        for (key, tables) in [("k.n", 1), ("k.n + 0", 3)] {
            let sql = format!(
                "SELECT count(*) FROM o WHERE EXISTS (SELECT 1 FROM k WHERE {key} = o.id AND abs(k.id) < 0)"
            );
            subquery::READS.take();
            s.execute_sql(&sql).unwrap();
            let (found, scanned) = subquery::READS.take();
            let times = scanned.iter().filter(|table| **table == k).count();
            let read = found + times * 60000;
            assert!(read < tables * 60000 + 100, "{sql}: {read}");
        }
    }

    /// A run reads as much as 20 rows of a scan. So 10,000 of them read all of `m`, but for the first
    /// 100 that is not known yet.
    #[test]
    fn exists_runs_for_the_first_rows_until_a_lookup_is_better() {
        let mut s = with_tables();
        s.execute_sql(
            "CREATE TABLE l (id INT PRIMARY KEY, n INT); INSERT INTO l SELECT g, g FROM generate_series(1, 10000) g;
             CREATE TABLE m (id INT PRIMARY KEY, n INT); INSERT INTO m SELECT g, 2 * g FROM generate_series(1, 100000) g;
             CREATE INDEX ON m (n)",
        )
        .unwrap();
        let m = s.load_table_cached("m").unwrap().unwrap().id;
        for (sql, want, found, most_runs) in [
            (
                "SELECT count(*) FROM l WHERE EXISTS (SELECT 1 FROM m WHERE m.n = l.n)",
                5000,
                Some((5000, true)),
                160,
            ),
            // Too few rows, which is known after a few of them.
            (
                "SELECT count(*) FROM t WHERE NOT EXISTS (SELECT 1 FROM m WHERE m.n = t.id)",
                1000,
                None,
                2040,
            ),
        ] {
            FOUND.take();
            subquery::READS.take();
            let res = s.execute_sql(sql).unwrap();
            assert_eq!(res[0].rows[0][0], Value::Int64(want), "{sql}");
            // The threads read `m` for the set, too.
            let of_l: Vec<_> = (FOUND.take().into_iter())
                .filter(|f| *f != (100_000, true))
                .collect();
            assert_eq!(of_l, Vec::from_iter(found), "{sql}");
            let (rows, scanned) = subquery::READS.take();
            assert_eq!(scanned.contains(&m), found.is_some(), "{sql}");
            // Each run finds one row or none.
            assert!(rows <= most_runs, "{sql}: {rows}");
        }
    }

    /// `current_setting` in `EXISTS` hashes once and checks on threads, and `WHERE` with
    /// `current_setting` (`=`, `<>`, `LIKE`) runs on threads when settings cannot change.
    #[test]
    fn stable_session_conditions_run_on_threads_and_hash_once() {
        let mut s = with_tables();
        s.execute_sql(
            "SET app.x = 'x3';
             SET app.pat = 'x%';
             CREATE TABLE outer_t (id INT PRIMARY KEY, n INT, body TEXT);
             INSERT INTO outer_t SELECT g, g, 'x' || (g % 10) FROM generate_series(1, 2500) g;
             CREATE TABLE notes (id INT PRIMARY KEY, order_id INT, body TEXT);
             INSERT INTO notes SELECT g, (g % 2500) + 1, CASE WHEN g % 50 = 0 THEN 'x3' ELSE 'other' END
             FROM generate_series(1, 5000) g",
        )
        .unwrap();
        let notes_id = s.load_table_cached("notes").unwrap().unwrap().id;

        FOUND.take();
        subquery::READS.take();
        let sql = "SELECT count(*) FROM outer_t t WHERE EXISTS (
            SELECT 1 FROM notes n WHERE n.order_id = t.id AND n.body = current_setting('app.x')
        )";
        let res = s.execute_sql(sql).unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(50));
        let found = FOUND.take();
        assert_eq!(found.last().copied(), Some((50, true)));
        let (_, scanned) = subquery::READS.take();
        // `notes` is scanned only a few times (initial probes + once to build the hash set), never
        // once per outer row (2,500).
        let notes_scans = scanned.iter().filter(|&&id| id == notes_id).count();
        assert!(
            notes_scans <= 6,
            "expected hash set, got {notes_scans} scans of notes"
        );

        for (sql, want) in [
            (
                "SELECT id FROM outer_t WHERE body = current_setting('app.x')",
                250,
            ),
            (
                "SELECT id FROM outer_t WHERE body <> current_setting('app.x')",
                2250,
            ),
            (
                "SELECT id FROM outer_t WHERE body LIKE current_setting('app.pat')",
                2500,
            ),
        ] {
            FOUND.take();
            let res = s.execute_sql(sql).unwrap();
            assert_eq!(res[0].rows.len(), want, "{sql}");
            assert_eq!(FOUND.take(), vec![(want, true)], "{sql}");
        }
    }
}
