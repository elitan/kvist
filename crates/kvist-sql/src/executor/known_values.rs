//! Running the subqueries that a table's key is compared with before the plan is made, so that an
//! index can be used: `id >= (SELECT ..)` becomes `id >= 5`.
//!
//! Nobody may notice if no row needs such a value: the subquery has no effects, and an error is left
//! to the first row that gets there. The result is kept, so `WHERE` does not run it again.

use serde_json::Value as Json;

use super::constants::{fixed_value, is_clock, is_constant, uses_clock};
use super::joined_table::same_kind;
use super::*;
use crate::key_lookup::is_in_lookup_key;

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
    /// `condition`, whose types are resolved, with the values of the subqueries that columns of a key
    /// are compared with. `None` if there are none, or if running them could be for nothing. For
    /// `EXPLAIN`, `run` is false, and each value is an unknown constant.
    #[inline(never)]
    pub(super) fn with_known_values(
        &self,
        planning: &Planning<'_>,
        target: Target<'_>,
        condition: &Expr,
        ctes: &CteMap,
        run: bool,
    ) -> SqlResult<Option<Expr>> {
        if !contains_subquery(condition) || !has_operand(condition, target) {
            return Ok(None);
        }
        // One of these may leave out all rows before a subquery has to run.
        let mut conjuncts = Vec::new();
        split_and_conjuncts(condition, &mut conjuncts);
        let holds = |c: &Expr| matches!(fixed_value(c, planning.env), Some(Value::Bool(true)));
        if (conjuncts.iter()).any(|c| is_constant(c, false) && !holds(c)) {
            return Ok(None);
        }
        if rough_table_size(planning, target.table)? == 0 {
            return Ok(None);
        }
        let Target { table, alias, .. } = target;
        let qual = alias.unwrap_or(&table.name);
        let own = self.condition_for_indexes((table, qual), condition, planning.env.params);
        let finds_few = match plan_table_scan(planning, table, alias, Some(&own), &[], None) {
            Ok(ScanPlan::SeqScan { .. }) => false,
            Ok(ScanPlan::KeyLookup(lookup)) => lookup.cost <= FEW_LOOKUPS,
            Ok(plan) => {
                estimate_cost(planning, table, &plan, false).is_ok_and(|cost| cost <= FEW_LOOKUPS)
            }
            // The scan reports it.
            Err(e) => self.if_retry_may_help(e).map(|()| true)?,
        };
        if finds_few {
            return Ok(None);
        }
        let mut known = condition.clone();
        let mut found = false;
        self.fill_in(&mut known, target, planning.env, ctes, run, &mut found)?;
        Ok(found.then_some(known))
    }

    /// Is `plan`, which uses values of [`Self::with_known_values`], better than reading the table?
    pub(super) fn is_worth_values(
        &self,
        planning: &Planning<'_>,
        table: &TableSchema,
        plan: &ScanPlan,
    ) -> SqlResult<bool> {
        let cost = match plan {
            // No more than the table.
            ScanPlan::PkLookup { .. } | ScanPlan::IndexRangeScan { index: None, .. } => {
                return Ok(true);
            }
            ScanPlan::KeyLookup(lookup) => Ok(lookup.cost),
            ScanPlan::IndexScan { .. } | ScanPlan::IndexRangeScan { .. } => {
                estimate_cost(planning, table, plan, false)
            }
            // These use other conditions.
            _ => return Ok(true),
        };
        let max = rough_table_size(planning, table)? / SCANNED_ROWS_PER_VALUE_LOOKUP;
        match cost {
            Ok(cost) => Ok(cost <= max.max(FEW_LOOKUPS)),
            Err(e) => self.if_retry_may_help(e).map(|()| false),
        }
    }

    fn fill_in(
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
                op: BinaryOp::And | BinaryOp::Or,
                right,
            } => {
                self.fill_in(left, target, env, ctes, run, found)?;
                self.fill_in(right, target, env, ctes, run, found)?;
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

/// Does [`Session::fill_in`] have something to do?
fn has_operand(condition: &Expr, target: Target<'_>) -> bool {
    let is_key = |e: &Expr| key_column(e, target).is_some();
    match condition {
        Expr::Binary {
            left,
            op: BinaryOp::And | BinaryOp::Or,
            right,
        } => has_operand(left, target) || has_operand(right, target),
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
