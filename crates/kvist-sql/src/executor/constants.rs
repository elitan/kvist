//! Computing the parts of a condition that are the same for all rows, so that an index can be used:
//! `at > now() - interval '1 hour'` becomes `at > '2025-01-01 11:00:00+00'`.
//!
//! This happens again each time a statement runs, so `now()` is never too old.

use super::*;
use crate::eval::volatile_calls;
use crate::planner::{extract_col_for_scan, is_const_or_param};

impl Session {
    /// `condition`, whose types are resolved, with values for the constants that it compares with.
    #[inline(never)]
    pub(super) fn fold_constants<'e>(
        &self,
        condition: &'e Expr,
        params: &[Value],
    ) -> Cow<'e, Expr> {
        let env = RowEnv::empty(params, &self.branch);
        self.fold_with(condition, &env, |e| fixed_value(e, &env))
    }

    /// The same before the types of `condition` are resolved, for use before a join.
    pub(super) fn fold_unresolved<'e>(
        &self,
        condition: &'e Expr,
        params: &[Value],
        ctes: &CteMap,
    ) -> Cow<'e, Expr> {
        let env = RowEnv::empty(params, &self.branch);
        self.fold_with(condition, &env, |e| {
            fixed_value(&*self.resolve_expr(e, &[], &[], ctes).ok()?, &env).filter(shows_type)
        })
    }

    /// A live query runs again only if something changes in what it has read. If its scan of `table`
    /// stops at a limit, can rows after that belong to the result later, just because time goes on?
    /// Not if those that expire are always the last ones.
    #[inline(never)]
    pub(super) fn limit_depends_on_time(
        &self,
        condition: Option<&Expr>,
        order_by: &[OrderByExpr],
        (table, alias): (&TableSchema, Option<&str>),
        params: &[Value],
    ) -> bool {
        let Some(condition) = condition.filter(|c| self.is_tracking_reads() && uses_clock(c))
        else {
            return false;
        };
        let column = |e| extract_col_for_scan(e, table, alias);
        let newest_first = order_by.first().filter(|o| !o.asc);
        let Some(sorted) = newest_first.and_then(|o| column(&o.expr)) else {
            return true;
        };
        let env = RowEnv::empty(params, &self.branch);
        let value = |e: &Expr| fixed_value(e, &env);
        let is_sorted = |e| column(e).is_some_and(|c| c.eq_ignore_ascii_case(sorted));
        let mut conjuncts = Vec::new();
        split_and_conjuncts(condition, &mut conjuncts);
        !conjuncts.into_iter().all(|c| match c {
            c if !uses_clock(c) => true,
            Expr::Binary {
                left,
                op: BinaryOp::Gt | BinaryOp::Gte,
                right,
            } => is_sorted(left) && grows(right, &value),
            Expr::Binary {
                left,
                op: BinaryOp::Lt | BinaryOp::Lte,
                right,
            } => is_sorted(right) && grows(left, &value),
            _ => false,
        })
    }

    fn fold_with<'e>(
        &self,
        condition: &'e Expr,
        env: &RowEnv<'_>,
        value: impl Fn(&Expr) -> Option<Value>,
    ) -> Cow<'e, Expr> {
        let mut found = false;
        for_each_operand(condition, &mut |e, _| found |= is_foldable(e));
        if !found {
            return Cow::Borrowed(condition);
        }
        // A live query reads what its conditions allow at the time. Rows that a growing lower bound
        // leaves out, like in `at > now() - interval '1 hour'`, will not come back. But a row of
        // tomorrow can come in with `day = current_date`.
        let is_live = self.is_tracking_reads();
        let mut folded = condition.clone();
        for_each_operand_mut(&mut folded, &mut |e, is_lower| {
            let is_fixed = !is_live || !uses_clock(e) || is_lower && grows(e, &value);
            // An error is left to the rows, as there may be none that gets this far.
            if is_fixed
                && is_foldable(e)
                && let Some(value) = value(e)
            {
                *e = Expr::Literal(value);
            }
        });
        // It would read nothing then, and so never run again, whatever a setting is later.
        if is_live && is_never_true(&folded, env) && !is_never_true(condition, env) {
            return Cow::Borrowed(condition);
        }
        Cow::Owned(folded)
    }
}

/// `None` if it cannot be computed, or not once for all rows.
fn fixed_value(e: &Expr, env: &RowEnv<'_>) -> Option<Value> {
    let before = volatile_calls();
    eval_expr(e, env)
        .ok()
        .filter(|_| volatile_calls() == before)
}

/// Is `condition` false or NULL for every row, whatever is in it? Clients send `WHERE 1 = 0` for an
/// empty list. If a condition before that may have an effect, or fails, say no.
pub(crate) fn is_never_true(condition: &Expr, env: &RowEnv<'_>) -> bool {
    /// `None` if `e` does not decide it, so that what follows matters.
    fn decide(e: &Expr, env: &RowEnv<'_>) -> Option<bool> {
        if let Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } = e
        {
            return decide(left, env).or_else(|| decide(right, env));
        }
        if contains_volatile(e) {
            return Some(false);
        }
        // What depends on time or on settings can be true later, for a live query.
        if !is_constant(e) || contains_subquery(e) || find_mutable_call(e).is_some() {
            return None;
        }
        match fixed_value(e, env) {
            Some(Value::Null | Value::Bool(false)) => Some(true),
            Some(_) => None,
            None => Some(false),
        }
    }
    decide(condition, env) == Some(true)
}

/// Does `value` alone tell its type? An array without items does not.
fn shows_type(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(|v| !v.is_null() && shows_type(v)),
        _ => true,
    }
}

/// Call `f` for all that the planner may look up in an index if it is a constant, and whether that
/// is a lower bound of the other side.
macro_rules! operands {
    ($name:ident, $($mutable:tt)?) => {
        fn $name<'e>(
            condition: &'e $($mutable)? Expr,
            f: &mut dyn FnMut(&'e $($mutable)? Expr, bool),
        ) {
            use BinaryOp::*;
            match condition {
                Expr::Binary { left, op: And | Or, right } => {
                    $name(left, f);
                    $name(right, f);
                }
                Expr::Binary {
                    left,
                    op: op @ (Eq | Lt | Lte | Gt | Gte | JsonContains),
                    right,
                } => {
                    f(left, matches!(op, Lt | Lte));
                    f(right, matches!(op, Gt | Gte));
                }
                Expr::Between { low, high, negated: false, .. } => {
                    f(low, true);
                    f(high, false);
                }
                Expr::InList { list, negated: false, .. } => {
                    for item in list {
                        f(item, false);
                    }
                }
                Expr::AnyAll { op: Eq, all: false, right, .. } => f(right, false),
                _ => {}
            }
        }
    };
}
operands!(for_each_operand,);
operands!(for_each_operand_mut, mut);

/// Is this a constant that has to be computed, and can be without the session?
fn is_foldable(e: &Expr) -> bool {
    !is_const_or_param(e) && is_constant(e) && !contains_volatile(e) && !contains_subquery(e)
}

/// Only constants and what is made of them. `CASE` is not worth it.
fn is_constant(e: &Expr) -> bool {
    let is_plain = match e {
        Expr::Literal(_) | Expr::Param(_) => return true,
        Expr::Cast { type_name, .. } => type_name.is_none(),
        Expr::Unary { .. }
        | Expr::Binary { .. }
        | Expr::IsNull { .. }
        | Expr::Between { .. }
        | Expr::InList { .. }
        | Expr::AnyAll { .. }
        | Expr::ArrayLiteral(_) => true,
        Expr::Function {
            name,
            distinct: false,
            over: None,
            filter: None,
            order_by,
            ..
        } => order_by.is_empty() && !is_agg_name(name) && !contains_srf(e),
        _ => false,
    };
    let mut found = is_plain;
    for_each_child(e, &mut |e| found = found && is_constant(e));
    found
}

fn is_clock(name: &str) -> bool {
    [
        "now",
        "statement_timestamp",
        "transaction_timestamp",
        "clock_timestamp",
        "current_date",
    ]
    .iter()
    .any(|n| name.eq_ignore_ascii_case(n))
}

fn uses_clock(e: &Expr) -> bool {
    let mut found = matches!(e, Expr::Function { name, .. }
        // The offset of a time zone can be the one of today.
        if is_clock(name) || name.eq_ignore_ascii_case("timezone"));
    for_each_child(e, &mut |e| found = found || uses_clock(e));
    found
}

/// Is the value of `e` never lower at a later time? If unsure, no.
fn grows(e: &Expr, value: &dyn Fn(&Expr) -> Option<Value>) -> bool {
    // The day before a month ago may be the same as a month ago, with a later time.
    let is_fixed_step = |e: &Expr| {
        !uses_clock(e)
            && match value(e) {
                Some(Value::Interval(step)) => step.months == 0,
                Some(Value::Int64(_)) => true,
                _ => false,
            }
    };
    match e {
        Expr::Function { name, args, .. } => is_clock(name) && args.is_empty(),
        Expr::Cast {
            expr,
            data_type: DataType::Date | DataType::Timestamp | DataType::Timestamptz,
            ..
        } => grows(expr, value),
        Expr::Binary {
            left,
            op: BinaryOp::Add | BinaryOp::Sub,
            right,
        } => grows(left, value) && is_fixed_step(right),
        _ => false,
    }
}
