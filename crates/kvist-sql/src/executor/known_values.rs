//! Running the subqueries that a table's key is compared with before the plan is made, so that an
//! index can be used: `id >= (SELECT ..)` becomes `id >= 5`.
//!
//! Nobody may notice if no row needs such a value: the subquery has no effects, and an error is left
//! to the first row that gets there. The result is kept, so `WHERE` does not run it again.

use serde_json::Value as Json;

use super::constants::{fixed_value, is_clock, is_constant, uses_clock};
use super::joined_table::same_kind;
use super::ordered::alternatives;
use super::stream::{holds, mark_columns};
use super::*;
use crate::eval::eval_binary;
use crate::key_lookup::is_in_lookup_key;
use crate::planner::Predicates;

/// Finding a row through an index costs about as much as this many rows of a scan with a compiled
/// condition on one core.
const SCANNED_ROWS_PER_VALUE_LOOKUP: u64 = 16;
/// Up to this many, compiling a condition again takes longer than checking them. This is also how many
/// of the first and the last rows tell whether a subquery is needed.
pub(super) const FEW_ROWS: usize = 100;

/// The table that a condition is for.
#[derive(Clone, Copy)]
pub(super) struct Target<'a> {
    pub table: &'a TableSchema,
    pub alias: Option<&'a str>,
    pub names: &'a select::Bindings,
    pub types: &'a [DataType],
}

impl Session {
    /// Run the subqueries with `FOR UPDATE` that a key is compared with in `condition`, so that their
    /// results are known when the plan is made: `UPDATE .. WHERE id = (SELECT .. FOR UPDATE SKIP
    /// LOCKED)`. A second run would take other rows, so each result is kept.
    ///
    /// Such a statement runs them anyway for its first row, if there is one. As in PostgreSQL, the
    /// other conditions do not matter for that, unless they are the same for all rows.
    #[inline(never)]
    pub(super) fn run_locking_subqueries(
        &self,
        planning: &Planning<'_>,
        target: Target<'_>,
        condition: &Expr,
        ctes: &CteMap,
    ) -> SqlResult<()> {
        if !contains_subquery(condition) {
            return Ok(());
        }
        let mut conjuncts = Vec::new();
        split_and_conjuncts(condition, &mut conjuncts);
        let of_key = |c: &&Expr| -> Option<Box<Query>> {
            let (column, query) = match c {
                Expr::Binary { left, op, right } if is_compared(*op) => match (&**left, &**right) {
                    (column, Expr::Subquery(q)) | (Expr::Subquery(q), column) => (column, q),
                    _ => return None,
                },
                Expr::InSubquery {
                    expr,
                    subquery,
                    negated: false,
                } => (&**expr, subquery),
                Expr::AnyAll {
                    expr,
                    op: BinaryOp::Eq,
                    all: false,
                    right,
                } => match &**right {
                    Expr::Subquery(q) => (&**expr, q),
                    _ => return None,
                },
                _ => return None,
            };
            let is_key = key_column(column, target).is_some();
            (is_key && query.only_locks_rows()).then(|| query.clone())
        };
        let queries: Vec<_> = conjuncts.iter().filter_map(of_key).collect();
        if queries.is_empty() || may_have_no_rows(&conjuncts, planning.env) {
            return Ok(());
        }
        let Target { table, alias, .. } = target;
        let qual = alias.unwrap_or(&table.name);
        let own = self.condition_for_indexes((table, qual), condition, planning.env.params);
        let rows = row_prefix(table.id);
        let end = next_prefix(&rows);
        match plan_table_scan(planning, table, alias, Some(&own), &[], None) {
            Ok(ScanPlan::SeqScan { .. }) => {}
            // Maybe there is none, and the few that an index finds take no time.
            Ok(plan) => match cost_of(planning, table, &plan) {
                Ok(cost) if cost > FEW_LOOKUPS => {}
                Ok(_) => return Ok(()),
                Err(e) => return self.if_retry_may_help(e),
            },
            // The scan reports it.
            Err(e) => return self.if_retry_may_help(e),
        }
        if (planning
            .view
            .kv_range_limit(Some(&rows), end.as_deref(), Some(1))?)
        .is_empty()
        {
            return Ok(());
        }
        for query in queries {
            if self
                .query_needs(&query, ctes)?
                .is_some_and(|n| !n.outer_row)
            {
                self.exec_subquery(&query, planning.env, ctes)?;
            }
        }
        Ok(())
    }

    /// `condition`, whose types are resolved, with the values of the subqueries that columns of a key
    /// are compared with, and also of others if the whole table is read. `None` if there are none, or
    /// if running them could be for nothing. For `EXPLAIN`, `run` is false, and each value of a key is
    /// an unknown constant.
    #[inline(never)]
    pub(super) fn with_known_values(
        &self,
        planning: &Planning<'_>,
        target: Target<'_>,
        condition: &Expr,
        ctes: &CteMap,
        run: bool,
    ) -> SqlResult<Option<Expr>> {
        if !contains_subquery(condition) {
            return Ok(None);
        }
        let Target { table, alias, .. } = target;
        let qual = alias.unwrap_or(&table.name);
        // This leaves out filters that are off: `$1 IS NULL OR id = (SELECT ..)`.
        let condition = &*self.fold_constants((table, qual), condition, planning.env.params);
        let mut conjuncts = Vec::new();
        split_and_conjuncts(condition, &mut conjuncts);
        let mut values = Vec::new();
        // Not for each row of an enclosing query again.
        if run && self.outer().is_empty() {
            (conjuncts.iter()).for_each(|c| collect_values(c, false, &mut values));
        }
        if values.is_empty() && !has_operand(condition, target) {
            return Ok(None);
        }
        // One of these may leave out all rows before a subquery has to run.
        if may_have_no_rows(&conjuncts, planning.env) {
            return Ok(None);
        }
        let size = rough_table_size(planning, target.table)?;
        if size <= FEW_ROWS as u64 {
            values.clear();
        }
        if size == 0 || values.is_empty() && !has_operand(condition, target) {
            return Ok(None);
        }
        let own = self.condition_for_indexes((table, qual), condition, planning.env.params);
        let own = match plan_table_scan(planning, table, alias, Some(&own), &[], None) {
            Ok(plan) => plan,
            // The scan reports it.
            Err(e) => return self.if_retry_may_help(e).map(|()| None),
        };
        let is_scan = matches!(own, ScanPlan::SeqScan { .. });
        if !is_scan {
            match cost_of(planning, table, &own) {
                Ok(cost) if cost <= FEW_LOOKUPS => return Ok(None),
                Ok(_) => {}
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => {}
            }
        }
        let mut is_known = Vec::with_capacity(conjuncts.len());
        let mut filled = Vec::with_capacity(conjuncts.len());
        for conjunct in conjuncts {
            let (mut conjunct, mut found) = (conjunct.clone(), false);
            self.fill_in(&mut conjunct, target, planning.env, ctes, run, &mut found)?;
            filled.push(conjunct);
            is_known.push(found);
        }
        let known = match is_known.contains(&true) {
            true => narrowest_last(filled, &is_known, target, planning.env),
            false => None,
        };
        if is_scan && !values.is_empty() {
            let (now, has_values) = (known.as_ref().unwrap_or(condition), known.is_some());
            let filled =
                self.with_values_for_scan(planning, target, now, has_values, &own, ctes)?;
            if filled.is_some() {
                return Ok(filled);
            }
        }
        if known.is_none() {
            return Ok(None);
        }
        // Without the value, only this is certain to be better than the index that is used anyway.
        if !run && !is_scan {
            let plan = plan_table_scan(planning, table, alias, known.as_ref(), &[], None);
            if !matches!(plan, Ok(ScanPlan::PkLookup { .. })) {
                return Ok(None);
            }
        }
        Ok(known)
    }

    /// `condition` with the values of subqueries that rows are compared with, if the whole table is
    /// read. The scan can then check it by itself. `own` is the plan without any values, and also that
    /// for `condition` unless it `has_values`.
    fn with_values_for_scan(
        &self,
        planning: &Planning<'_>,
        target: Target<'_>,
        condition: &Expr,
        has_values: bool,
        own: &ScanPlan,
        ctes: &CteMap,
    ) -> SqlResult<Option<Expr>> {
        // A live query notes what it reads row by row anyway.
        if self.is_tracking_reads() {
            return Ok(None);
        }
        let plan = |condition: &Expr| {
            let (table, params) = (target.table, planning.env.params);
            let name = target.alias.unwrap_or(&table.name);
            let condition = self.condition_for_indexes((table, name), condition, params);
            plan_table_scan(planning, table, target.alias, Some(&condition), &[], None)
        };
        let is_scan = |plan: &ScanPlan| matches!(plan, ScanPlan::SeqScan { .. });
        let by_key = match has_values {
            true => match plan(condition) {
                Ok(plan) => Some(plan).filter(|plan| !is_scan(plan)),
                Err(e) if e.is_needs_offload() => return Err(e),
                Err(_) => return Ok(None),
            },
            false => None,
        };
        if let Some(by_key) = &by_key
            && self.is_worth_values(planning, target.table, by_key, own)?
        {
            return Ok(None);
        }
        self.run_needed_subqueries(planning, target, condition, ctes)?;
        let Cow::Owned(filled) = self.with_known_results(condition) else {
            return Ok(None);
        };
        // An index on an expression can have another type than the value, so no other index than before.
        // The planner compares an index with a scan only if no condition has a subquery.
        let is_safe = plan(&filled).is_ok_and(|plan| {
            is_scan(&plan)
                || (by_key.as_ref())
                    .is_some_and(|by_key| format!("{plan:?}") == format!("{by_key:?}"))
        });
        Ok(is_safe.then_some(filled))
    }

    /// Run the subqueries that rows are compared with, up to one that maybe no row needs.
    fn run_needed_subqueries(
        &self,
        planning: &Planning<'_>,
        target: Target<'_>,
        condition: &Expr,
        ctes: &CteMap,
    ) -> SqlResult<()> {
        let mut conjuncts = Vec::new();
        split_and_conjuncts(condition, &mut conjuncts);
        let (open, mut known): (Vec<_>, Vec<_>) = (conjuncts.into_iter().map(Cow::Borrowed))
            .partition(|c: &Cow<'_, Expr>| has_real_subquery(c));
        for conjunct in open {
            let Cow::Borrowed(conjunct) = conjunct else {
                continue;
            };
            let mut values = Vec::new();
            collect_values(conjunct, false, &mut values);
            if values.is_empty() || !self.is_true_for_a_row(planning, target, &known)? {
                return Ok(());
            }
            for q in values {
                self.run_subquery_early(q, planning.env.params, ctes)?;
            }
            let conjunct = self.with_known_results(conjunct);
            if has_real_subquery(&conjunct) {
                return Ok(());
            }
            known.push(conjunct);
        }
        Ok(())
    }

    /// Is there a row for which `conditions` are true? This looks at a few of the first and the last
    /// ones, so there may be one if it says no. The table is not empty.
    fn is_true_for_a_row(
        &self,
        planning: &Planning<'_>,
        target: Target<'_>,
        conditions: &[Cow<'_, Expr>],
    ) -> SqlResult<bool> {
        if conditions.is_empty() {
            return Ok(true);
        }
        if (conditions.iter()).any(|c| contains_subquery(c) || contains_volatile(c)) {
            return Ok(false);
        }
        let Target {
            table,
            names,
            types,
            ..
        } = target;
        let mut used = vec![false; table.columns.len()];
        let conditions: Vec<Condition<'_>> = (conditions.iter())
            .map(|c| {
                mark_columns(c, &names[..used.len()], &mut used);
                (compile_expr(c, names, planning.env.params), &**c)
            })
            .collect();
        let view = RowColumnsView::new(planning.view, table, Columns::new(table.id, used));
        let decoder = RowDecoder::new(table);
        let start = row_prefix(table.id);
        let end = next_prefix(&start);
        let (start, end) = (Some(&start[..]), end.as_deref());
        for backwards in [false, true] {
            let rows = match backwards {
                false => view.kv_range_limit(start, end, Some(FEW_ROWS))?,
                true => view.kv_range_rev_limit(start, end, FEW_ROWS)?,
            };
            for (_, raw) in &rows {
                planning.interrupt.tick()?;
                let row = decoder.decode_columns(raw, &view.columns)?;
                let env = RowEnv {
                    types,
                    col_names: names,
                    ..*planning.env
                };
                let holds = (conditions.iter()).try_fold(true, |all, (compiled, c)| {
                    Ok::<_, SqlError>(all && holds(compiled.as_ref(), c, &row, &env)?)
                });
                match holds {
                    Ok(true) => return Ok(true),
                    Ok(false) => {}
                    // The scan reports it.
                    Err(e) => return self.if_retry_may_help(e).map(|()| false),
                }
            }
            if rows.len() < FEW_ROWS {
                break;
            }
        }
        Ok(false)
    }

    /// `condition` with the values of subqueries that have run and give the same for every row, so
    /// that it can be compiled.
    pub(super) fn with_known_results<'e>(&self, condition: &'e Expr) -> Cow<'e, Expr> {
        let mut values = Vec::new();
        collect_values(condition, true, &mut values);
        if !values.iter().any(|q| self.known_value(q).is_some()) {
            return Cow::Borrowed(condition);
        }
        let mut condition = condition.clone();
        for_each_value(&mut condition, &mut |e| {
            if let Expr::Subquery(q) = e
                && let Some(value) = self.known_value(q)
            {
                *e = Expr::Literal(value);
            }
        });
        Cow::Owned(condition)
    }

    /// The value of a subquery that has run, if it is the same for every row. `None` if it has several
    /// rows or columns: whoever needs it reports that.
    pub(super) fn known_value(&self, q: &Query) -> Option<Value> {
        #[cfg(test)]
        ASKED.set(ASKED.get() + 1);
        let result = self.known_result(q)?;
        (result.columns.len() == 1 && result.rows.len() <= 1)
            .then(|| result.rows.first().map_or(Value::Null, |r| r[0].clone()))
    }

    /// Is `plan`, which uses values of [`Self::with_known_values`], better than `own`, the plan
    /// without them?
    pub(super) fn is_worth_values(
        &self,
        planning: &Planning<'_>,
        table: &TableSchema,
        plan: &ScanPlan,
        own: &ScanPlan,
    ) -> SqlResult<bool> {
        let is_better = || match (own, plan) {
            // No more than the table.
            (
                ScanPlan::SeqScan { .. },
                ScanPlan::PkLookup { .. } | ScanPlan::IndexRangeScan { index: None, .. },
            ) => Ok(true),
            (
                ScanPlan::SeqScan { .. },
                ScanPlan::KeyLookup(_)
                | ScanPlan::IndexScan { .. }
                | ScanPlan::IndexRangeScan { .. },
            ) => {
                let max = rough_table_size(planning, table)? / SCANNED_ROWS_PER_VALUE_LOOKUP;
                Ok(cost_of(planning, table, plan)? <= max.max(FEW_LOOKUPS))
            }
            // These use other conditions.
            (ScanPlan::SeqScan { .. }, _) => Ok(true),
            // These are estimates, so not for a small difference.
            _ => {
                let cost = cost_of(planning, table, plan)?;
                Ok(cost.saturating_mul(2) <= cost_of(planning, table, own)?)
            }
        };
        is_better().or_else(|e| self.if_retry_may_help(e).map(|()| false))
    }

    /// Put the values of subqueries into `condition`. `found` tells if there is one.
    pub(super) fn fill_in(
        &self,
        condition: &mut Expr,
        target: Target<'_>,
        env: &RowEnv<'_>,
        ctes: &CteMap,
        run: bool,
        found: &mut bool,
    ) -> SqlResult<()> {
        let mut value = |e: &Expr, column: usize| -> SqlResult<Option<Value>> {
            let value = match is_operand(e) {
                true => self.value_of(e, column, target, env, ctes, run)?,
                false => None,
            };
            *found |= value.is_some();
            Ok(value)
        };
        let equals_null = |column: Expr| Expr::Binary {
            left: Box::new(column),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(Value::Null)),
        };
        // `EXPLAIN` gets a constant that cannot be computed.
        let constant = |v: Value| match run {
            true => Expr::Literal(v),
            false => Expr::Param(usize::MAX),
        };
        match condition {
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => {
                self.fill_in(left, target, env, ctes, run, found)?;
                self.fill_in(right, target, env, ctes, run, found)?;
            }
            Expr::Binary {
                op: BinaryOp::Or, ..
            } => {
                if !bounded_columns(condition, target).is_empty() {
                    for e in alternatives_mut(condition) {
                        self.fill_in(e, target, env, ctes, run, found)?;
                    }
                }
            }
            Expr::Binary { left, op, right } if is_compared(*op) => {
                for is_left in [true, false] {
                    let (column, other) = match is_left {
                        true => (&mut *left, &mut *right),
                        false => (&mut *right, &mut *left),
                    };
                    let Some(i) = key_column(column, target) else {
                        continue;
                    };
                    let Some(v) = value(other, i)? else {
                        continue;
                    };
                    if run && v.is_null() {
                        // True for no row either, and nothing has to be read to know that.
                        *condition = equals_null((**column).clone());
                    } else {
                        **other = constant(v);
                    }
                    return Ok(());
                }
            }
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                if let Some(i) = key_column(expr, target) {
                    let mut is_null = false;
                    for bound in [low, high] {
                        if let Some(v) = value(bound, i)? {
                            is_null |= run && v.is_null();
                            **bound = constant(v);
                        }
                    }
                    if is_null {
                        *condition = equals_null((**expr).clone());
                    }
                }
            }
            // The same as `IN`, which `plan_known_keys` looks for.
            Expr::AnyAll {
                expr,
                op: BinaryOp::Eq,
                all: false,
                right,
            } if key_column(expr, target).is_some() => {
                if let Expr::Subquery(subquery) = &**right {
                    *condition = Expr::InSubquery {
                        expr: expr.clone(),
                        subquery: subquery.clone(),
                        negated: false,
                    };
                    *found = true;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// The value of an operand that `column` is compared with, if it is the same for all rows and has
    /// a type that fits.
    fn value_of(
        &self,
        e: &Expr,
        column: usize,
        target: Target<'_>,
        env: &RowEnv<'_>,
        ctes: &CteMap,
        run: bool,
    ) -> SqlResult<Option<Value>> {
        let mut subqueries = Vec::new();
        collect_subqueries(e, &mut subqueries);
        // Nobody runs a live query again just because time goes on, see `fold_constants`.
        if self.is_tracking_reads()
            && (uses_clock(e) || subqueries.iter().any(|q| may_use_clock(self, q)))
        {
            return Ok(None);
        }
        let mut result = None;
        for q in subqueries {
            if !run {
                let needs = self.query_needs(q, ctes)?;
                if needs.is_none_or(|n| n.outer_row) || !self.is_read_only_with_views(q)? {
                    return Ok(None);
                }
                continue;
            }
            // Not for each row of an enclosing query again.
            result = match self.outer().is_empty() {
                true => self.run_subquery_early(q, env.params, ctes)?,
                false => self.known_result(q),
            };
            if result.is_none() {
                return Ok(None);
            }
        }
        let data_type = match (e, &result) {
            (Expr::Subquery(_), Some(result)) => match &result.columns[..] {
                [only] => Some(only.data_type.clone()),
                _ => None,
            },
            _ => self.with_types(target.names, target.types, ctes, |tenv| {
                static_type(e, tenv)
            }),
        };
        if !data_type.is_some_and(|t| same_kind(&t, &target.table.columns[column].data_type)) {
            return Ok(None);
        }
        if !run {
            return Ok(Some(Value::Null));
        }
        match self.eval_expr_full(e, env, ctes) {
            Ok(value) => Ok(Some(value)),
            // For example because there are several rows. The first row that needs it reports this.
            Err(e) => self.if_retry_may_help(e).map(|()| None),
        }
    }
}

/// Is one of `conjuncts` the same for all rows and not true, or can that not be told?
fn may_have_no_rows(conjuncts: &[&Expr], env: &RowEnv<'_>) -> bool {
    let holds = |c: &Expr| matches!(fixed_value(c, env), Some(Value::Bool(true)));
    conjuncts.iter().any(|c| is_constant(c, false) && !holds(c))
}

fn cost_of(planning: &Planning<'_>, table: &TableSchema, plan: &ScanPlan) -> SqlResult<u64> {
    match plan {
        ScanPlan::KeyLookup(lookup) => Ok(lookup.cost),
        _ => estimate_cost(planning, table, plan, false),
    }
}

/// `conjuncts` joined by `AND`. The planner uses the last lower and the last upper bound of a
/// column. So if there are several and one has a known value, the wider ones go first. These compare
/// a column with a value, which does not fail where the others would not.
fn narrowest_last(
    conjuncts: Vec<Expr>,
    is_known: &[bool],
    target: Target<'_>,
    env: &RowEnv<'_>,
) -> Option<Expr> {
    let bounds = |e| Predicates::of_without_prefixes(e, target.table, target.alias).range;
    let all: Vec<_> = conjuncts.iter().map(bounds).collect();
    let mut is_wider = vec![false; conjuncts.len()];
    for (i, known) in all.iter().enumerate().filter(|(i, _)| is_known[*i]) {
        for &(name, op, value) in known {
            let is_lower = |op| matches!(op, BinaryOp::Gt | BinaryOp::Gte);
            let narrower = match is_lower(op) {
                true => BinaryOp::Gt,
                false => BinaryOp::Lt,
            };
            for (j, others) in all.iter().enumerate().filter(|(j, _)| *j != i) {
                let mut others = others.iter().filter(|(n, other, _)| {
                    n.eq_ignore_ascii_case(name) && is_lower(*other) == is_lower(op)
                });
                if let Some((.., other)) = others.next() {
                    let values = fixed_value(value, env).zip(fixed_value(other, env));
                    let is_narrower = values.is_some_and(|(value, other)| {
                        matches!(eval_binary(narrower, value, other), Ok(Value::Bool(true)))
                    });
                    is_wider[if is_narrower { j } else { i }] = true;
                }
            }
        }
    }
    let (first, last): (Vec<_>, Vec<_>) =
        (conjuncts.into_iter().zip(is_wider)).partition(|(_, is_wider)| *is_wider);
    let all = first.into_iter().chain(last).map(|(e, _)| e);
    all.reduce(|left, right| Expr::Binary {
        left: Box::new(left),
        op: BinaryOp::And,
        right: Box::new(right),
    })
}

fn rough_table_size(planning: &Planning<'_>, table: &TableSchema) -> SqlResult<u64> {
    let start = row_prefix(table.id);
    let end = next_prefix(&start);
    let few = FEW_PENDING_WRITES;
    rough_size(planning.view, Some(&start), end.as_deref(), few)
}

fn is_compared(op: BinaryOp) -> bool {
    use BinaryOp::*;
    matches!(op, Eq | Lt | Lte | Gt | Gte)
}

fn key_column(e: &Expr, target: Target<'_>) -> Option<usize> {
    let name = extract_col_for_scan(e, target.table, target.alias)?;
    let column = target.table.col_index(name)?;
    is_in_lookup_key(target.table, column).then_some(column)
}

/// Is this made of at least one subquery and otherwise constants?
fn is_operand(e: &Expr) -> bool {
    fn remove_subqueries(e: &mut Expr) {
        match e {
            Expr::Subquery(_) => *e = Expr::Literal(Value::Null),
            _ => for_each_child_mut(e, &mut remove_subqueries),
        }
    }
    if matches!(e, Expr::Subquery(_)) {
        return true;
    }
    if !has_real_subquery(e) || !is_constant(e, true) {
        return false;
    }
    let mut rest = e.clone();
    remove_subqueries(&mut rest);
    !contains_volatile(&rest)
}

/// The subqueries of `condition` that stand for one value, see [`for_each_value`]. Without `any`, only
/// those that each row needs which gets there: with `OR`, the other side may be enough.
pub(super) fn collect_values<'e>(condition: &'e Expr, any: bool, out: &mut Vec<&'e Query>) {
    match condition {
        Expr::Subquery(q) => out.push(q),
        Expr::Binary {
            op: BinaryOp::Or, ..
        } if !any => {}
        Expr::Binary { .. }
        | Expr::Unary { .. }
        | Expr::Cast { .. }
        | Expr::IsNull { .. }
        | Expr::Between { .. } => {
            for_each_child(condition, &mut |e| collect_values(e, any, out));
        }
        _ => {}
    }
}

/// Call `f` for each subquery of `condition` that stands for one value. In other expressions, like
/// `= ANY (SELECT ..)`, it can be a list.
fn for_each_value(condition: &mut Expr, f: &mut dyn FnMut(&mut Expr)) {
    match condition {
        Expr::Subquery(_) => f(condition),
        Expr::Binary { .. }
        | Expr::Unary { .. }
        | Expr::Cast { .. }
        | Expr::IsNull { .. }
        | Expr::Between { .. } => for_each_child_mut(condition, &mut |e| for_each_value(e, f)),
        _ => {}
    }
}

/// Does `condition` only need the row once the values of its subqueries are known?
pub(super) fn only_needs_row_and_values(condition: &Expr) -> bool {
    match condition {
        Expr::Subquery(_) => true,
        Expr::Binary { .. }
        | Expr::Unary { .. }
        | Expr::Cast { .. }
        | Expr::IsNull { .. }
        | Expr::Between { .. } => {
            let mut all = true;
            for_each_child(condition, &mut |e| {
                all = all && only_needs_row_and_values(e)
            });
            all
        }
        _ => only_needs_row(condition),
    }
}

/// Does [`Session::fill_in`] have something to do?
pub(super) fn has_operand(condition: &Expr, target: Target<'_>) -> bool {
    let is_key = |e: &Expr| key_column(e, target).is_some();
    match condition {
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => has_operand(left, target) || has_operand(right, target),
        Expr::Binary {
            op: BinaryOp::Or, ..
        } => {
            (alternatives(condition).into_iter()).any(|e| has_operand(e, target))
                && !bounded_columns(condition, target).is_empty()
        }
        Expr::Binary { left, op, right } if is_compared(*op) => {
            is_operand(right) && is_key(left) || is_operand(left) && is_key(right)
        }
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
        } => (is_operand(low) || is_operand(high)) && is_key(expr),
        Expr::AnyAll {
            expr,
            op: BinaryOp::Eq,
            all: false,
            right,
        } => matches!(**right, Expr::Subquery(_)) && is_key(expr),
        _ => false,
    }
}

/// The key columns that `condition` compares with something that is the same for all rows. With
/// `OR`, an index can only help if each side compares the same column.
fn bounded_columns(condition: &Expr, target: Target<'_>) -> Vec<usize> {
    let of = |e: &Expr| bounded_columns(e, target);
    let is_fixed = |e: &Expr| is_constant(e, true);
    let column = |e: &Expr| key_column(e, target).into_iter().collect();
    match condition {
        Expr::Binary {
            op: BinaryOp::Or, ..
        } => {
            let columns = alternatives(condition).into_iter().map(of);
            (columns.reduce(|a, b| a.into_iter().filter(|c| b.contains(c)).collect()))
                .unwrap_or_default()
        }
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => [of(left), of(right)].concat(),
        Expr::Binary { left, op, right } if is_compared(*op) => match is_fixed(right) {
            true => column(left),
            false if is_fixed(left) => column(right),
            false => Vec::new(),
        },
        Expr::Between {
            expr,
            low,
            high,
            negated: false,
        } if is_fixed(low) && is_fixed(high) => column(expr),
        Expr::InList {
            expr,
            list,
            negated: false,
        } if list.iter().all(is_fixed) => column(expr),
        Expr::AnyAll {
            expr,
            op: BinaryOp::Eq,
            all: false,
            ..
        } => column(expr),
        _ => Vec::new(),
    }
}

fn alternatives_mut(e: &mut Expr) -> Vec<&mut Expr> {
    let (mut open, mut found) = (vec![e], Vec::new());
    while let Some(e) = open.pop() {
        match e {
            Expr::Binary {
                left,
                op: BinaryOp::Or,
                right,
            } => open.extend([&mut **left, &mut **right]),
            _ => found.push(e),
        }
    }
    found
}

fn collect_subqueries<'e>(e: &'e Expr, out: &mut Vec<&'e Query>) {
    if let Expr::Subquery(q) = e {
        out.push(q);
    }
    for_each_child(e, &mut |e| collect_subqueries(e, out));
}

/// Can the result of `query` change just because time goes on? If unsure, yes.
fn may_use_clock(session: &Session, query: &Query) -> bool {
    fn calls_clock(node: &Json) -> bool {
        match node {
            Json::Array(items) => items.iter().any(calls_clock),
            Json::Object(fields) => fields.iter().any(|(key, value)| {
                key == "Function"
                    && (value["name"].as_str())
                        .is_none_or(|n| is_clock(n) || n.eq_ignore_ascii_case("timezone"))
                    || calls_clock(value)
            }),
            _ => false,
        }
    }
    let is_view = |(schema, name, _): &(Option<String>, String, bool)| {
        !matches!(session.find_view(schema.as_deref(), name), Ok(None))
    };
    query.table_names().iter().any(is_view)
        || serde_json::to_value(query).map_or(true, |q| calls_clock(&q))
}

#[cfg(test)]
thread_local! {
    /// How often a condition was checked for a row without being compiled.
    pub(super) static INTERPRETED: Cell<usize> = const { Cell::new(0) };
    /// How often [`Session::known_value`] looked for a value.
    static ASKED: Cell<usize> = const { Cell::new(0) };
}

#[cfg(test)]
mod tests {
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    use super::super::subquery::FOLDED;
    use super::*;
    use crate::interrupt::ticks;

    fn session() -> Session {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        Session::new(store, "main")
    }

    /// Aggregates outside of a transaction do not tell what they read, but they count rows. Those
    /// that several threads go through count as well.
    #[test]
    fn a_better_index_stays() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, org INT);
             CREATE INDEX t_a ON t (a); CREATE INDEX t_org ON t (org);
             INSERT INTO t SELECT g, g, g % 2 FROM generate_series(1, 20000) g",
        )
        .unwrap();
        for (condition, want) in [
            ("a > 19900 AND org = (SELECT 1)", 50),
            ("org = (SELECT 1) AND a > 19900", 50),
            ("a > 19900 AND id > (SELECT 5)", 100),
            ("a > 19900 AND a > (SELECT 5)", 100),
            ("id > 19900 AND id > (SELECT 5)", 100),
            ("id > (SELECT 5) AND id > 19900", 100),
            ("a > 5 AND a > (SELECT 19900)", 100),
        ] {
            for sql in [
                format!("SELECT count(*) FROM t WHERE {condition}"),
                format!("SELECT count(*) FROM (SELECT * FROM t WHERE {condition}) x"),
                format!(
                    "SELECT count(*) FROM (SELECT * FROM t WHERE {condition} ORDER BY id LIMIT 200) x"
                ),
            ] {
                let before = ticks();
                FOLDED.take();
                let res = s.execute_sql(&sql).unwrap();
                assert_eq!(res[0].rows[0][0], Value::Int64(want), "{sql}");
                let rows = u64::from(ticks().wrapping_sub(before)) + FOLDED.take();
                // TODO: this one still reads all rows, on several cores.
                let reads_all = condition.starts_with("a > 5 ") && !sql.contains(") x");
                let max = if reads_all { 21_000 } else { 2_000 };
                assert!(rows < max, "{sql}: {rows} rows");
            }
        }
    }

    /// The queue is another table, so that only the scan of `jobs` counts.
    #[test]
    fn a_locked_row_finds_the_job() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE jobs (id INT PRIMARY KEY, status TEXT);
             INSERT INTO jobs SELECT g, 'new' FROM generate_series(1, 20000) g;
             CREATE TABLE queue (job INT PRIMARY KEY);
             INSERT INTO queue SELECT g * 100 FROM generate_series(1, 20) g",
        )
        .unwrap();
        let next = "(SELECT job FROM queue ORDER BY job LIMIT 1 FOR UPDATE SKIP LOCKED)";
        for condition in [
            format!("id = {next}"),
            format!("{next} = id"),
            format!("id IN {next}"),
            format!("id = ANY {next}"),
            format!("status = 'new' AND id = {next}"),
        ] {
            for sql in [
                format!("UPDATE jobs SET status = 'new' WHERE {condition}"),
                format!("DELETE FROM jobs WHERE {condition}"),
            ] {
                let before = ticks();
                let res = s.execute_sql(&format!("BEGIN; {sql}")).unwrap();
                let rows = ticks().wrapping_sub(before);
                assert_eq!(res[1].rows_affected, 1, "{sql}");
                assert!(rows < 2_000, "{sql}: {rows} rows");
                s.execute_sql("ROLLBACK").unwrap();
            }
        }
        // An index that finds all of them does not help.
        s.execute_sql("CREATE INDEX jobs_status ON jobs (status)")
            .unwrap();
        for sql in [
            format!("UPDATE jobs SET status = 'x' WHERE status = 'new' AND id = {next}"),
            format!("DELETE FROM jobs WHERE id = {next} AND status = 'new'"),
        ] {
            let before = ticks();
            let res = s.execute_sql(&format!("BEGIN; {sql}")).unwrap();
            let rows = ticks().wrapping_sub(before);
            assert_eq!(res[1].rows_affected, 1, "{sql}");
            assert!(rows < 2_000, "{sql}: {rows} rows");
            s.execute_sql("ROLLBACK").unwrap();
        }
    }

    #[test]
    fn conditions_with_a_value_are_compiled() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, org INT, v INT);
             CREATE INDEX t_org ON t (org);
             INSERT INTO t SELECT g, g % 2, g % 100 FROM generate_series(1, 2000) g",
        )
        .unwrap();
        for (condition, want) in [
            // The index would not help.
            ("org = (SELECT 1)", 1000),
            ("org < (SELECT 1) AND v >= 50", 500),
            // There is none.
            ("v > (SELECT avg(v) FROM t)", 1000),
            (
                "v + 1 BETWEEN (SELECT 1) AND (SELECT max(id) / 200 FROM t)",
                200,
            ),
            ("org = (SELECT 1) AND v > (SELECT avg(v) FROM t)", 500),
        ] {
            for sql in [
                format!("SELECT * FROM t WHERE {condition}"),
                format!("SELECT * FROM t WHERE {condition} ORDER BY v DESC, id"),
                format!("SELECT id FROM t WHERE {condition} FOR UPDATE"),
                format!("UPDATE t SET v = v WHERE {condition} RETURNING id"),
            ] {
                INTERPRETED.set(0);
                let res = s.execute_sql(&sql).unwrap();
                assert_eq!(res[0].rows.len(), want, "{sql}");
                assert_eq!(INTERPRETED.get(), 0, "{sql}");
            }
            INTERPRETED.set(0);
            let sql = format!("SELECT count(*) FROM t WHERE {condition}");
            let res = s.execute_sql(&sql).unwrap();
            assert_eq!(res[0].rows[0][0], Value::Int64(want as i64), "{sql}");
            assert_eq!(INTERPRETED.get(), 0, "{sql}");
        }
        // None of the first and the last rows needs the subquery. The value is there after one has.
        for what in ["count(*)", "sum(1)"] {
            INTERPRETED.set(0);
            let sql = format!(
                "SELECT {what} FROM t WHERE id + 0 BETWEEN 501 AND 1500 AND v > (SELECT avg(v) FROM t)"
            );
            let res = s.execute_sql(&sql).unwrap();
            assert_eq!(res[0].rows[0][0], Value::Int64(500), "{sql}");
            // Both conditions in one go for the rows up to there.
            assert!(INTERPRETED.get() <= 501, "{}: {sql}", INTERPRETED.get());
        }
    }

    /// Rows that an earlier condition rejects cost nothing more, and never run the subquery.
    #[test]
    fn rejected_rows_do_not_ask_for_a_value() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             INSERT INTO t SELECT g, g FROM generate_series(1, 3000) g",
        )
        .unwrap();
        for (condition, want) in [
            ("v < 0 AND v + 1 > (SELECT 1 / 0)", 0),
            ("v < 0 AND v + 1 > (SELECT max(id) FROM t)", 0),
            // The first row in the middle runs it, and then it is a constant.
            (
                "v BETWEEN 1000 AND 1009 AND v + 1 > (SELECT min(id) FROM t)",
                10,
            ),
        ] {
            ASKED.set(0);
            let sql = format!("SELECT * FROM t WHERE {condition}");
            let res = s.execute_sql(&sql).unwrap();
            assert_eq!(res[0].rows.len(), want, "{sql}");
            assert!(ASKED.get() < 50, "{}: {sql}", ASKED.get());
        }
    }

    /// In any order, the comparison is first, the value is a constant once it is known, and `EXISTS`
    /// still knows how many rows it runs for.
    #[test]
    fn a_comparison_a_value_and_exists_in_any_order() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, n INT, v INT);
             INSERT INTO t SELECT g, g, g % 100 FROM generate_series(1, 4000) g;
             CREATE TABLE m (id INT PRIMARY KEY, t_id INT, kind TEXT);
             INSERT INTO m SELECT g, g, CASE WHEN g % 3 = 0 THEN 'a' ELSE 'b' END
             FROM generate_series(1, 20000) g;
             CREATE INDEX ON m (t_id);
             CREATE TABLE u (x INT);
             INSERT INTO u SELECT g FROM generate_series(1, 99) g",
        )
        .unwrap();
        let id = |name: &str| s.load_table_cached(name).unwrap().unwrap().id;
        let (m, u) = (id("m"), id("u"));
        let exists = "EXISTS (SELECT 1 FROM m WHERE m.t_id = t.id AND m.kind = 'a')";
        let value = "v > (SELECT x FROM u WHERE x = 50)";
        // For how many rows the comparison holds, the value as well, and all three.
        for (comparison, first, both, want) in [
            ("n < 5", 4, 0, 0),
            ("n < 0", 0, 0, 0),
            // None of the first and the last rows needs the value.
            ("n BETWEEN 1001 AND 1800", 800, 392, 130),
            ("n < 4000", 3999, 1960, 654),
        ] {
            for [a, b, c] in [
                [comparison, value, exists],
                [comparison, exists, value],
                [value, comparison, exists],
                [value, exists, comparison],
                [exists, comparison, value],
                [exists, value, comparison],
            ] {
                for sql in [
                    format!("SELECT id FROM t WHERE {a} AND {b} AND {c}"),
                    // No scan checks the comparison before.
                    format!(
                        "SELECT id FROM (SELECT * FROM t OFFSET 0) t WHERE {a} AND {b} AND {c}"
                    ),
                    format!("UPDATE t SET v = v WHERE {a} AND {b} AND {c} RETURNING id"),
                ] {
                    let runs = match sql.find("v >") < sql.find("EXISTS") {
                        true => both,
                        false => first,
                    };
                    INTERPRETED.set(0);
                    subquery::READS.take();
                    let res = s.execute_sql(&sql).unwrap();
                    assert_eq!(res[0].rows.len(), want, "{sql}");
                    let (found, scanned) = subquery::READS.take();
                    // Once at most, and only if a row needs it.
                    let reads = scanned.iter().filter(|t| **t == u).count();
                    assert_eq!(reads, usize::from(first > 0), "{sql}");
                    // One run reads as much as 20 rows of a scan, and `m` has 20,000.
                    let is_lookup = runs > 1000;
                    assert_eq!(scanned.contains(&m), is_lookup, "{sql}");
                    // `UPDATE` checks all conditions of a row together.
                    if sql.starts_with("SELECT") {
                        assert!(!is_lookup || found < 200, "{sql}: {found} rows");
                        let most = runs + 1;
                        assert!(INTERPRETED.get() <= most, "{}: {sql}", INTERPRETED.get());
                    }
                }
            }
        }
    }

    /// Asking for the last rows must not read all of the table.
    #[test]
    fn the_last_rows_are_read_alone() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             INSERT INTO t SELECT g, g FROM generate_series(1, 3000) g;
             BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT 1 FROM t WHERE id = 1",
        )
        .unwrap();
        let table = s.require_table(None, "t").unwrap();
        s.tx.as_ref().unwrap().read_ranges.take();
        let start = row_prefix(table.id);
        let end = next_prefix(&start);
        let (start, end) = (Some(&start[..]), end.as_deref());
        let view = s.base_view().unwrap();
        let columns = Columns::new(table.id, vec![true, false]);
        let last = view.kv_range_rev_limit(start, end, 2).unwrap();
        let with_columns = (view.kv_range_rev_columns(start, end, 2, &columns)).unwrap();
        let keys = |rows: Vec<(Vec<u8>, _)>| rows.into_iter().map(|(k, _)| k).collect::<Vec<_>>();
        let want: Vec<_> = [3000, 2999]
            .map(|id| encode_row_key(table.id, &[Value::Int64(id)]))
            .into();
        assert_eq!(keys(last), want);
        assert_eq!(keys(with_columns), want);
        let ranges = s.tx.as_ref().unwrap().read_ranges.take();
        assert_eq!(ranges.len(), 2);
        for (from, _) in ranges {
            assert!(from.unwrap().ends_with(&want[1]));
        }
    }

    /// Not once for the plan and once for `WHERE`, and not for each row of an outer query.
    #[test]
    fn a_subquery_runs_once() {
        let mut s = session();
        s.execute_sql(
            "CREATE TABLE few (id INT PRIMARY KEY);
             INSERT INTO few SELECT g FROM generate_series(1, 100) g;
             CREATE TABLE t (id INT PRIMARY KEY, a INT, v INT);
             CREATE INDEX t_a ON t (a);
             INSERT INTO t SELECT g, g, 0 FROM generate_series(1, 1000) g;
             CREATE TABLE slow (id INT PRIMARY KEY, v INT);
             INSERT INTO slow SELECT g, g FROM generate_series(1, 20000) g",
        )
        .unwrap();
        let slow = "(SELECT count(*)::int / 4000 FROM (SELECT id, v FROM slow ORDER BY v) x
                     WHERE x.v > 0)";
        let mut count = |sql: &str| {
            let before = ticks();
            s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            ticks().wrapping_sub(before)
        };
        let once = count(&format!("SELECT {slow}"));
        assert!(once >= 20_000, "{once}");
        for sql in [
            format!("SELECT * FROM t WHERE id = {slow}"),
            format!("SELECT * FROM t WHERE a > {slow}"),
            format!("SELECT count(*) FROM t WHERE a = {slow}"),
            format!("SELECT count(*) FROM t WHERE a > {slow} AND v = 0"),
            format!("SELECT * FROM t WHERE a >= {slow} ORDER BY a LIMIT 3"),
            format!("UPDATE t SET v = 0 WHERE a = {slow}"),
            format!("DELETE FROM t WHERE a = {slow} + 5000"),
        ] {
            let n = count(&sql);
            assert!(n < once + 5_000, "{n} instead of {once}: {sql}");
        }
        for sql in [
            format!(
                "SELECT count(*) FROM few WHERE EXISTS
                   (SELECT 1 FROM t WHERE t.id = {slow} AND t.v < few.id)"
            ),
            format!(
                "SELECT count(*) FROM few, LATERAL
                   (SELECT * FROM t WHERE t.a > {slow} AND t.id > few.id ORDER BY t.a LIMIT 1) x"
            ),
        ] {
            // The rows of `t` may be read each time.
            let n = count(&sql);
            assert!(n < once + 500_000, "{n} instead of {once}: {sql}");
        }
        // No row needs it, or only some in the middle.
        for (condition, may_run) in [
            ("v = 5 AND a + 1 >", false),
            ("v = 5 AND v = (SELECT min(id) FROM few) AND a + 1 >", false),
            ("v = (SELECT 5) AND a + 1 >", false),
            ("a + 1 > (SELECT 9000) AND v <", false),
            ("a + 0 = 500 AND a + 1 >", true),
            ("v = 0 AND a + 1 >", true),
        ] {
            for what in ["*", "count(*)"] {
                let n = count(&format!("SELECT {what} FROM t WHERE {condition} {slow}"));
                let max = 5_000 + if may_run { once } else { 0 };
                assert!(n < max, "{n} instead of {once}: {what}, {condition}");
            }
        }
        // The error is kept too.
        let fails = "(SELECT 1 / (count(*) - 20000)::int FROM (SELECT id, v FROM slow ORDER BY v) x
                      WHERE x.v > 0)";
        for sql in [
            format!("SELECT count(*) FROM t WHERE id = {fails}"),
            format!("SELECT * FROM t WHERE a > {fails}"),
            format!("DELETE FROM t WHERE a = {fails}"),
        ] {
            let before = ticks();
            assert_eq!(
                s.execute_sql(&sql).unwrap_err().sqlstate(),
                "22012",
                "{sql}"
            );
            let n = ticks().wrapping_sub(before);
            assert!(n < once + 5_000, "{n} instead of {once}: {sql}");
        }
    }
}
