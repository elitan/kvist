//! Running the subqueries that a table's key is compared with before the plan is made, so that an
//! index can be used: `id >= (SELECT ..)` becomes `id >= 5`.
//!
//! Nobody may notice if no row needs such a value: the subquery has no effects, and an error is left
//! to the first row that gets there. The result is kept, so `WHERE` does not run it again.

use serde_json::Value as Json;

use super::constants::{fixed_value, is_clock, is_constant, uses_clock};
use super::joined_table::same_kind;
use super::ordered::alternatives;
use super::*;
use crate::eval::eval_binary;
use crate::key_lookup::is_in_lookup_key;
use crate::planner::collect_predicates;

/// Finding a row through an index costs about as much as this many rows of a scan with a compiled
/// condition on one core.
const SCANNED_ROWS_PER_VALUE_LOOKUP: u64 = 16;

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
        if run {
            (conjuncts.iter()).for_each(|c| collect_values(c, &mut values));
        }
        if values.is_empty() && !has_operand(condition, target) {
            return Ok(None);
        }
        // One of these may leave out all rows before a subquery has to run.
        if may_have_no_rows(&conjuncts, planning.env) {
            return Ok(None);
        }
        if rough_table_size(planning, target.table)? == 0 {
            return Ok(None);
        }
        let own = self.condition_for_indexes((table, qual), condition, planning.env.params);
        let own = match plan_table_scan(planning, table, alias, Some(&own), &[], None) {
            Ok(plan) => plan,
            // The scan reports it.
            Err(e) => return self.if_retry_may_help(e).map(|()| None),
        };
        let is_scan = matches!(own, ScanPlan::SeqScan { .. });
        if !is_scan && cost_of(planning, table, &own).is_ok_and(|cost| cost <= FEW_LOOKUPS) {
            return Ok(None);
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
            let known = known.as_ref().unwrap_or(condition);
            if let Some(filled) = self.with_values_for_scan(planning, target, known, &own, ctes)? {
                return Ok(Some(filled));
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

    /// `condition` with the values of all subqueries that each row is compared with, if the whole table
    /// is read. The scan can then check it by itself. `own` is the plan without any values.
    fn with_values_for_scan(
        &self,
        planning: &Planning<'_>,
        target: Target<'_>,
        condition: &Expr,
        own: &ScanPlan,
        ctes: &CteMap,
    ) -> SqlResult<Option<Expr>> {
        let mut values = Vec::new();
        collect_values(condition, &mut values);
        // A live query notes what it reads row by row anyway.
        if values.is_empty() || self.is_tracking_reads() {
            return Ok(None);
        }
        let plan = |condition: &Expr| {
            let (table, params) = (target.table, planning.env.params);
            let name = target.alias.unwrap_or(&table.name);
            let condition = self.condition_for_indexes((table, name), condition, params);
            plan_table_scan(planning, table, target.alias, Some(&condition), &[], None)
        };
        let Ok(before) = plan(condition) else {
            return Ok(None);
        };
        let is_scan = |plan: &ScanPlan| matches!(plan, ScanPlan::SeqScan { .. });
        if !is_scan(&before) && self.is_worth_values(planning, target.table, &before, own)? {
            return Ok(None);
        }
        // Not for each row of an enclosing query again.
        if self.outer().is_empty() {
            for q in values {
                self.run_subquery_early(q, planning.env.params, ctes)?;
            }
        }
        let filled = self.with_known_results(condition);
        // An index on an expression can have another type than the value.
        let is_same =
            plan(&filled).is_ok_and(|after| format!("{after:?}") == format!("{before:?}"));
        Ok((is_same && matches!(filled, Cow::Owned(_))).then(|| filled.into_owned()))
    }

    /// `condition` with the values of subqueries that have run and give the same for every row, so
    /// that it can be compiled.
    pub(super) fn with_known_results<'e>(&self, condition: &'e Expr) -> Cow<'e, Expr> {
        let mut condition = Cow::Borrowed(condition);
        if has_real_subquery(&condition) {
            for_each_value(condition.to_mut(), &mut |e| {
                if let Expr::Subquery(q) = e
                    && let Some(result) = self.known_result(q)
                    && result.columns.len() == 1
                    && result.rows.len() <= 1
                {
                    let value = result.rows.first().map_or(Value::Null, |r| r[0].clone());
                    *e = Expr::Literal(value);
                }
            });
        }
        condition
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
    let bounds = |e| {
        let mut bounds = Vec::new();
        let (eq, gin) = (&mut Vec::new(), &mut Vec::new());
        collect_predicates(e, target.table, target.alias, eq, &mut bounds, gin);
        bounds
    };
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

/// The subqueries that give a value which `condition` needs for each row that gets there. With `OR`,
/// the other side may be enough.
fn collect_values<'e>(condition: &'e Expr, out: &mut Vec<&'e Query>) {
    match condition {
        Expr::Subquery(q) => out.push(q),
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            collect_values(left, out);
            collect_values(right, out);
        }
        Expr::Binary {
            op: BinaryOp::Or, ..
        } => {}
        Expr::Binary { .. }
        | Expr::Unary { .. }
        | Expr::Cast { .. }
        | Expr::IsNull { .. }
        | Expr::Between { .. } => for_each_child(condition, &mut |e| collect_values(e, out)),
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

/// `condition` as it looks when the values of its subqueries are known.
pub(super) fn as_if_known(condition: &Expr) -> Expr {
    let mut condition = condition.clone();
    for_each_value(&mut condition, &mut |e| *e = Expr::Literal(Value::Null));
    condition
}

/// Does [`Session::fill_in`] have something to do?
fn has_operand(condition: &Expr, target: Target<'_>) -> bool {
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
}

#[cfg(test)]
mod tests {
    use kvist_store::{SimIo, StoreConfig, SystemClock};

    use super::*;
    use crate::interrupt::ticks;

    fn session() -> Session {
        let io = || Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), config).unwrap();
        Session::new(store, "main")
    }

    /// Aggregates outside of a transaction do not tell what they read, but they count rows.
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
                let res = s.execute_sql(&sql).unwrap();
                assert_eq!(res[0].rows[0][0], Value::Int64(want), "{sql}");
                let rows = ticks().wrapping_sub(before);
                assert!(rows < 2_000, "{sql}: {rows} rows");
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
