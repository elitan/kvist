//! Computing the parts of a condition that are the same for all rows, so that an index can be used:
//! `at > now() - interval '1 hour'` becomes `at > '2025-01-01 11:00:00+00'`.
//!
//! This happens again each time a statement runs, so `now()` is never too old.

use super::joined_table::same_kind;
use super::*;
use crate::eval::volatile_calls;
use crate::planner::{extract_col_for_scan, is_const_or_param};

impl Session {
    /// `condition` with values for the constants that it compares columns of `table` with.
    #[inline(never)]
    pub(super) fn fold_constants<'e>(
        &self,
        (table, name): (&TableSchema, &str),
        condition: &'e Expr,
        params: &[Value],
    ) -> Cow<'e, Expr> {
        let env = RowEnv::empty(params, &self.branch);
        let column = |e: &Expr| {
            let name = extract_col_for_scan(e, table, Some(name))?;
            Some(table.columns[table.col_index(name)?].data_type.clone())
        };
        self.fold_with(
            condition,
            &env,
            |e| self.fixed_session_value(e, &env),
            column,
        )
    }

    /// The same without knowing which columns there are.
    #[inline(never)]
    pub(super) fn fold_values<'e>(&self, condition: &'e Expr, params: &[Value]) -> Cow<'e, Expr> {
        let env = RowEnv::empty(params, &self.branch);
        self.fold_with(
            condition,
            &env,
            |e| self.fixed_session_value(e, &env),
            |_| None,
        )
    }

    /// The same before the types of `condition` are resolved, for use before a join.
    pub(super) fn fold_unresolved<'e>(
        &self,
        condition: &'e Expr,
        params: &[Value],
        ctes: &CteMap,
    ) -> Cow<'e, Expr> {
        let env = RowEnv::empty(params, &self.branch);
        let value = |e: &Expr| {
            self.fixed_session_value(&*self.resolve_expr(e, &[], &[], ctes).ok()?, &env)
                .filter(shows_type)
        };
        self.fold_with(condition, &env, value, |_| None)
    }

    /// Fold constant subexpressions that use `current_setting`, `current_schema`, `current_schemas`
    /// or `current_database` anywhere in `expr`, so parallel scans see literals.
    pub(super) fn fold_stable_session<'e>(
        &self,
        expr: &'e Expr,
        params: &[Value],
    ) -> Cow<'e, Expr> {
        if !self.settings_are_fixed() || self.is_tracking_reads() || !uses_stable_session(expr) {
            return Cow::Borrowed(expr);
        }
        let env = RowEnv::empty(params, &self.branch);
        let mut folded = expr.clone();
        self.fold_session_subexprs(&mut folded, &env);
        Cow::Owned(folded)
    }

    fn fold_session_subexprs(&self, e: &mut Expr, env: &RowEnv<'_>) {
        if is_foldable(e, true)
            && uses_stable_session(e)
            && let Some(value) = self.fixed_session_value(e, env)
        {
            *e = Expr::Literal(value);
            return;
        }
        for_each_child_mut(e, &mut |child| self.fold_session_subexprs(child, env));
    }

    /// Like [`fixed_value`], also evaluating the four stable session functions when settings are
    /// fixed for this statement. Errors return `None` so they stay unfolded until a row needs them.
    pub(super) fn fixed_session_value(&self, e: &Expr, env: &RowEnv<'_>) -> Option<Value> {
        if !contains_subquery(e) {
            return fixed_value(e, env);
        }
        if !self.settings_are_fixed() || needs_other_session(e) {
            return None;
        }
        let before = volatile_calls();
        self.eval_expr_full(e, env, &CteMap::new())
            .ok()
            .filter(|_| volatile_calls() == before)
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
        // The type of a column.
        column: impl Fn(&Expr) -> Option<DataType>,
    ) -> Cow<'e, Expr> {
        let mut condition = Cow::Borrowed(condition);
        if has_optional_part(&condition, false) {
            keep_needed(condition.to_mut(), &value);
        }
        if has_wordy_null_test(&condition) {
            shorten_null_tests(condition.to_mut(), &value, &column);
        }
        let is_live = self.is_tracking_reads();
        let allow_session = self.settings_are_fixed() && !is_live;
        let mut found = false;
        let mut look =
            |e: &Expr, _: &Expr, _| found |= is_foldable(e, allow_session) || is_default(e);
        for_each_operand(&condition, &mut look);
        if !found {
            return condition;
        }
        // A live query reads what its conditions allow at the time. Rows that a growing lower bound
        // leaves out, like in `at > now() - interval '1 hour'`, will not come back. But a row of
        // tomorrow can come in with `day = current_date`, and a setting can change later.
        let before = is_live.then(|| condition.clone());
        for_each_operand_mut(condition.to_mut(), &mut |e, other, is_lower| {
            let is_fixed = !is_live
                || (!uses_clock(e) && !uses_stable_session(e))
                || is_lower && grows(e, &value);
            // An error is left to the rows, as there may be none that gets this far.
            if is_fixed
                && is_foldable(e, allow_session)
                && let Some(value) = value(e)
            {
                *e = Expr::Literal(value);
            } else if let Some(value) = first_known(e, other, &value, &column) {
                *e = Expr::Literal(value);
            }
        });
        if let Some(before) = before {
            keep_what_is_empty_now(&before, condition.to_mut(), env);
        }
        condition
    }
}

const DISTINCT: &str = "__kvist_distinct_from";
const NOT_DISTINCT: &str = "__kvist_not_distinct_from";

/// Is there anything for [`shorten_null_tests`]?
fn has_wordy_null_test(e: &Expr) -> bool {
    match e {
        Expr::Binary {
            left,
            op: BinaryOp::And | BinaryOp::Or,
            right,
        } => has_wordy_null_test(left) || has_wordy_null_test(right),
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => matches!(**expr, Expr::IsNull { .. }),
        Expr::Function { name, .. } => name == DISTINCT || name == NOT_DISTINCT,
        _ => false,
    }
}

/// Write `NOT (a IS NULL)` and `a IS DISTINCT FROM NULL` as `a IS NOT NULL`, and
/// `a IS NOT DISTINCT FROM $1` as `a = $1`, or as `a IS NULL` if `$1` is NULL.
fn shorten_null_tests(
    e: &mut Expr,
    value: &dyn Fn(&Expr) -> Option<Value>,
    column: &dyn Fn(&Expr) -> Option<DataType>,
) {
    match e {
        Expr::Binary {
            left,
            op: BinaryOp::And | BinaryOp::Or,
            right,
        } => {
            shorten_null_tests(left, value, column);
            shorten_null_tests(right, value, column);
        }
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
        } => {
            // A row value can be neither NULL nor NOT NULL.
            if let Expr::IsNull { expr, negated } = &mut **expr
                && column(expr).is_some_and(|t| !matches!(t, DataType::Composite(_)))
            {
                *e = Expr::IsNull {
                    negated: !*negated,
                    expr: Box::new(take(expr)),
                };
            }
        }
        Expr::Function { name, args, .. } if name == DISTINCT || name == NOT_DISTINCT => {
            let [a, b] = &mut args[..] else {
                return;
            };
            let (tested, other) = match is_const_or_param(b) {
                true => (a, b),
                false => (b, a),
            };
            let has_test = column(tested).is_some_and(|t| !matches!(t, DataType::Composite(_)));
            let Some(value) = value(other).filter(|_| has_test && is_const_or_param(other)) else {
                return;
            };
            let negated = name == DISTINCT;
            *e = match value {
                Value::Null => Expr::IsNull {
                    expr: Box::new(take(tested)),
                    negated,
                },
                _ if negated => return,
                _ => Expr::Binary {
                    left: Box::new(take(tested)),
                    op: BinaryOp::Eq,
                    right: Box::new(take(other)),
                },
            };
        }
        _ => {}
    }
}

/// Undo folding where it shows that no row matches now. A live query would read nothing for that, and
/// so never run again for those rows, whatever a setting is later. This also holds for one side of an
/// `OR`, as each can have a plan of its own.
fn keep_what_is_empty_now(before: &Expr, folded: &mut Expr, env: &RowEnv<'_>) {
    if is_never_true(folded, env) && !is_never_true(before, env) {
        *folded = before.clone();
        return;
    }
    if let (
        Expr::Binary {
            left: left_before,
            op: BinaryOp::And | BinaryOp::Or,
            right: right_before,
        },
        Expr::Binary { left, right, .. },
    ) = (before, folded)
    {
        keep_what_is_empty_now(left_before, left, env);
        keep_what_is_empty_now(right_before, right, env);
    }
}

/// `None` if it cannot be computed, or not once for all rows.
pub(super) fn fixed_value(e: &Expr, env: &RowEnv<'_>) -> Option<Value> {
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
        if !is_constant(e, false) || contains_subquery(e) || find_mutable_call(e).is_some() {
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

/// Is there an `AND` or `OR` with a side that is the same for all rows, below an `OR` or, without
/// `in_or`, at the top?
fn has_optional_part(e: &Expr, in_or: bool) -> bool {
    match e {
        Expr::Binary {
            left,
            op: op @ (BinaryOp::And | BinaryOp::Or),
            right,
        } => {
            let in_or = in_or || *op == BinaryOp::Or;
            has_optional_part(left, in_or) || has_optional_part(right, in_or)
        }
        _ => in_or && is_switch(e),
    }
}

/// Can `e` turn a part of a condition on or off for all rows, like `$1 IS NULL`? This only has
/// functions that need nothing but their arguments.
fn is_switch(e: &Expr) -> bool {
    match e {
        Expr::Literal(_) | Expr::Param(_) => true,
        Expr::Function { name, .. } => {
            let known = [
                "coalesce",
                "nullif",
                "cardinality",
                "array_length",
                "length",
                "lower",
                "upper",
                "trim",
                "btrim",
            ];
            let mut found =
                known.iter().any(|n| name.eq_ignore_ascii_case(n)) && is_constant(e, false);
            for_each_child(e, &mut |e| found = found && is_switch(e));
            found
        }
        _ => {
            let mut found = is_constant(e, false);
            for_each_child(e, &mut |e| found = found && is_switch(e));
            found
        }
    }
}

/// Leave out what makes no difference in `condition` for any row: `$1 IS NULL OR a = $1` becomes
/// `a = 5` or `true`. The rows that it is true for stay the same. NULL may become false.
fn keep_needed(condition: &mut Expr, value: &dyn Fn(&Expr) -> Option<Value>) {
    match condition {
        // A side that is false stays next to the others, which may find few rows.
        Expr::Binary {
            left,
            op: BinaryOp::And,
            right,
        } => {
            keep_needed(left, value);
            keep_needed(right, value);
            let is_true = |e: &Expr| matches!(e, Expr::Literal(Value::Bool(true)));
            let needed = match (is_true(left), is_true(right)) {
                (true, _) => right,
                (_, true) => left,
                _ => return,
            };
            *condition = take(needed);
        }
        Expr::Binary {
            op: BinaryOp::Or, ..
        } => {
            if let Some(known) = decide(condition, value) {
                *condition = Expr::Literal(Value::Bool(known));
            }
        }
        _ => {}
    }
}

/// Is `e` true for all rows, or for none? If neither, this leaves out sides that do not matter.
fn decide(e: &mut Expr, value: &dyn Fn(&Expr) -> Option<Value>) -> Option<bool> {
    let Expr::Binary {
        left,
        op: op @ (BinaryOp::And | BinaryOp::Or),
        right,
    } = e
    else {
        return match is_switch(e).then(|| value(e))?? {
            Value::Bool(known) => Some(known),
            Value::Null => Some(false),
            _ => None,
        };
    };
    // One side like this is enough.
    let decides = *op == BinaryOp::Or;
    let first = decide(left, value);
    if first == Some(decides) {
        return first;
    }
    let second = decide(right, value);
    // What comes before it runs for each row, which can fail or have effects.
    if second == Some(decides) && only_compares(left, value) {
        return second;
    }
    let needed = match (first, second) {
        (Some(_), Some(_)) => return first,
        (Some(_), None) => right,
        (None, Some(known)) if known != decides => left,
        _ => return None,
    };
    *e = take(needed);
    None
}

/// Does this only compare columns and constants, whose types are resolved? If unsure, no.
fn only_compares(e: &Expr, value: &dyn Fn(&Expr) -> Option<Value>) -> bool {
    use BinaryOp::*;
    let is_plain = |e: &Expr| match e {
        Expr::Identifier(_) | Expr::CompoundIdent(_) => true,
        _ => is_switch(e) && value(e).is_some(),
    };
    match e {
        Expr::Binary {
            left,
            op: And | Or,
            right,
        } => only_compares(left, value) && only_compares(right, value),
        Expr::Binary {
            left,
            op: Eq | Neq | Lt | Lte | Gt | Gte,
            right,
        } => is_plain(left) && is_plain(right),
        Expr::IsNull { expr, .. } => is_plain(expr),
        Expr::InList { expr, list, .. } => is_plain(expr) && list.iter().all(is_plain),
        Expr::AnyAll { expr, right, .. } => is_plain(expr) && is_plain(right),
        _ => is_plain(e),
    }
}

fn take(e: &mut Expr) -> Expr {
    std::mem::replace(e, Expr::Literal(Value::Null))
}

/// `COALESCE` that starts with a constant: `a = COALESCE($1, a)`.
fn is_default(e: &Expr) -> bool {
    matches!(e, Expr::Function { name, args, distinct: false, over: None, filter: None, .. }
        if name.eq_ignore_ascii_case("coalesce") && args.first().is_some_and(is_switch))
}

/// The value of [`is_default`] if constants give it. All arguments decide which type it has, and so
/// how it is compared. So this is only for a value of the type that all of them have, and the column
/// `other` too: an index on NUMERIC does not find all values that are equal to a FLOAT8.
fn first_known(
    e: &Expr,
    other: &Expr,
    value: &dyn Fn(&Expr) -> Option<Value>,
    column: &dyn Fn(&Expr) -> Option<DataType>,
) -> Option<Value> {
    let Expr::Function { args, .. } = e else {
        return None;
    };
    if !is_default(e) {
        return None;
    }
    let constants = args.iter().map_while(|e| is_switch(e).then(|| value(e))?);
    let known = constants.into_iter().find(|v| !v.is_null())?;
    let data_type = known.data_type();
    if !column(other).is_some_and(|t| same_kind(&t, &data_type)) {
        return None;
    }
    let fits = |e: &Expr| match e {
        Expr::Literal(Value::Null) => true,
        Expr::Cast { data_type: to, .. } => same_kind(to, &data_type),
        _ if is_switch(e) => {
            value(e).is_some_and(|v| !v.is_null() && same_kind(&v.data_type(), &data_type))
        }
        _ => column(e).is_some_and(|t| same_kind(&t, &data_type)),
    };
    args.iter().all(fits).then_some(known)
}

/// Does `value` alone tell its type? An array without items does not.
fn shows_type(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(|v| !v.is_null() && shows_type(v)),
        _ => true,
    }
}

/// Call `f` for all that the planner may look up in an index if it is a constant, with the other side
/// and whether it is a lower bound of that.
macro_rules! operands {
    ($name:ident, $split:ident, $($mutable:tt)?) => {
        fn $name(
            condition: &$($mutable)? Expr,
            f: &mut dyn FnMut(&$($mutable)? Expr, &Expr, bool),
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
                    f(left, right, matches!(op, Lt | Lte));
                    f(right, left, matches!(op, Gt | Gte));
                }
                Expr::Binary {
                    left,
                    op: Like | ILike,
                    right,
                } => {
                    f(right, left, false);
                }
                Expr::Function {
                    name,
                    args,
                    distinct: false,
                    over: None,
                    filter: None,
                    order_by,
                    ..
                } if order_by.is_empty()
                    && name.eq_ignore_ascii_case("starts_with")
                    && args.len() == 2 =>
                {
                    let (first, rest) = args.$split(1);
                    f(&$($mutable)? rest[0], &first[0], false);
                }
                Expr::Between { expr, low, high, negated: false } => {
                    f(low, expr, true);
                    f(high, expr, false);
                }
                Expr::InList { expr, list, negated: false } => {
                    for item in list {
                        f(item, expr, false);
                    }
                }
                Expr::AnyAll { expr, op: Eq, all: false, right } => f(right, expr, false),
                _ => {}
            }
        }
    };
}
operands!(for_each_operand, split_at,);
operands!(for_each_operand_mut, split_at_mut, mut);

/// Is this a constant that has to be computed, and can be folded for this statement?
fn is_foldable(e: &Expr, allow_session: bool) -> bool {
    !is_const_or_param(e)
        && is_constant(e, false)
        && !contains_volatile(e)
        && match allow_session {
            true => !needs_other_session(e),
            false => !contains_subquery(e),
        }
}

/// Only constants and what is made of them, or of `subqueries`. `CASE` is not worth it.
pub(super) fn is_constant(e: &Expr, subqueries: bool) -> bool {
    let is_plain = match e {
        Expr::Literal(_) | Expr::Param(_) => return true,
        Expr::Subquery(_) => return subqueries,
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
    for_each_child(e, &mut |e| found = found && is_constant(e, subqueries));
    found
}

pub(super) fn is_clock(name: &str) -> bool {
    [
        "now",
        "statement_timestamp",
        "transaction_timestamp",
        "clock_timestamp",
        "current_date",
        "current_time",
        "localtime",
        "localtimestamp",
    ]
    .iter()
    .any(|n| name.eq_ignore_ascii_case(n))
}

pub(super) fn uses_clock(e: &Expr) -> bool {
    let mut found = match e {
        // The offset of a time zone can be the one of today; 1-arg age() uses current_date.
        Expr::Function { name, args, .. } => {
            is_clock(name)
                || name.eq_ignore_ascii_case("timezone")
                || (name.eq_ignore_ascii_case("age") && args.len() == 1)
        }
        Expr::Cast { data_type, .. } => *data_type == DataType::Timetz,
        _ => false,
    };
    for_each_child(e, &mut |e| found = found || uses_clock(e));
    found
}

/// Is the value of `e` never lower at a later time? If unsure, no.
fn grows(e: &Expr, value: &dyn Fn(&Expr) -> Option<Value>) -> bool {
    // Where clocks can be set back, what they show does not always grow.
    let is_steady = time_zone::is_fixed();
    // The day before a month ago may be the same as a month ago, with a later time.
    let is_fixed_step = |e: &Expr| {
        !uses_clock(e)
            && match value(e) {
                Some(Value::Interval(step)) => step.months == 0 && (is_steady || step.days == 0),
                Some(Value::Int64(_)) => true,
                _ => false,
            }
    };
    match e {
        Expr::Function { name, args, .. } => {
            let name = name.to_ascii_lowercase();
            let is_local = matches!(&name[..], "current_date" | "localtimestamp");
            let starts_over = matches!(&name[..], "current_time" | "localtime");
            is_clock(&name) && args.is_empty() && !starts_over && (is_steady || !is_local)
        }
        Expr::Cast {
            expr,
            data_type: DataType::Date | DataType::Timestamp | DataType::Timestamptz,
            ..
        } => is_steady && grows(expr, value),
        Expr::Binary {
            left,
            op: BinaryOp::Add | BinaryOp::Sub,
            right,
        } => grows(left, value) && is_fixed_step(right),
        _ => false,
    }
}
