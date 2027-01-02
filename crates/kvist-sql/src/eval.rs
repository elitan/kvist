use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

use chrono::Utc;
use uuid::Uuid;

thread_local! {
    /// `NOW()` / `CURRENT_TIMESTAMP` / `CURRENT_DATE` of the running statement: when its transaction
    /// began, or the time of the commit that `kvist.as_of_commit` is set to.
    static PINNED_NOW_US: Cell<Option<i64>> = const { Cell::new(None) };
}

/// Scoped RAII guard that pins SQL `NOW()` / `CURRENT_DATE`.
pub struct PinnedNowGuard {
    prev: Option<i64>,
}

impl Drop for PinnedNowGuard {
    fn drop(&mut self) {
        PINNED_NOW_US.with(|c| c.set(self.prev));
    }
}

pub fn pin_now_us(ts_us: Option<i64>) -> PinnedNowGuard {
    let prev = PINNED_NOW_US.with(|c| c.replace(ts_us));
    PinnedNowGuard { prev }
}

pub(crate) fn pinned_now_us() -> Option<i64> {
    PINNED_NOW_US.get()
}

/// Use what [`pinned_now_us`] was on another thread, until the last [`PinnedNowGuard`] is dropped.
pub(crate) fn switch_now_us(pinned: Option<i64>) {
    PINNED_NOW_US.set(pinned);
}

#[inline]
pub(crate) fn effective_now_us() -> i64 {
    PINNED_NOW_US
        .with(|c| c.get())
        .unwrap_or_else(|| Utc::now().timestamp_micros())
}

use crate::ast::{BinaryOp, Expr, UnaryOp};
use crate::composite::{Row, RowField, RowType, eval_field, whole_row};
use crate::error::{SqlError, SqlResult};
use crate::extensions;
use crate::helpers::{self, quote_literal};
use crate::interrupt::count_work;
use crate::interval::PgInterval;
use crate::json_number::{self, Kind};
use crate::multimodal::{
    VectorMetric, inline_bm25_score, jsonb_contains, jsonb_get, vector_distance,
};
use crate::numeric::PgNumeric;
use crate::parser::{NAMED_ARG, VARIADIC_ARG, is_row_star};
use crate::regex;
use crate::time_zone::{self, at_time_zone};
use crate::tsearch;
use crate::types::{DataType, ShownType, Value, vector_text};

/// Column names and values of a row from a surrounding query.
#[derive(Debug, Clone)]
pub struct OuterRow {
    pub names: Vec<(Option<String>, String)>,
    pub values: Vec<Value>,
    /// Their types, see `RowEnv::types`.
    pub types: Vec<DataType>,
    pub was_read: WasRead,
    /// Whether a value decided which rows to read from an index. `was_read` does not cover that.
    pub chose_rows: WasRead,
}

/// Whether a value of a row was used. A copy starts without that.
#[derive(Debug, Default)]
pub struct WasRead(AtomicBool);

impl WasRead {
    pub fn get(&self) -> bool {
        self.0.load(Relaxed)
    }

    pub fn set(&self) {
        self.0.store(true, Relaxed);
    }
}

impl Clone for WasRead {
    fn clone(&self) -> Self {
        Self::default()
    }
}

// Per thread, because a statement stays on its thread and others must not matter.
thread_local!(static VOLATILE_CALLS: Cell<u64> = const { Cell::new(0) });

/// Calls of functions that can return something else the next time, or do something. If this did
/// not change, there was none.
pub(crate) fn volatile_calls() -> u64 {
    VOLATILE_CALLS.get()
}

pub(crate) fn count_volatile_call() {
    VOLATILE_CALLS.set(VOLATILE_CALLS.get() + 1);
}

/// Row binding environment for expression evaluation (supports qualified `alias.col` and unqualified `col`).
pub struct RowEnv<'a> {
    pub col_names: &'a [(Option<String>, String)],
    pub values: &'a [Value],
    /// The types of the columns, or nothing if these are not known.
    pub types: &'a [DataType],
    pub params: &'a [Value],
    pub active_branch: &'a str,
    /// Rows of the surrounding queries, innermost last. Names not found in this row are looked up here.
    pub outer: &'a [OuterRow],
}

impl<'a> RowEnv<'a> {
    pub fn empty(params: &'a [Value], active_branch: &'a str) -> Self {
        Self {
            col_names: &[],
            values: &[],
            types: &[],
            params,
            active_branch,
            outer: &[],
        }
    }

    #[inline(never)]
    pub fn lookup(&self, qualifier: Option<&str>, name: &str) -> SqlResult<Value> {
        if qualifier.is_none() {
            // Columns in any enclosing scope take precedence over whole-row table references
            // (matches PostgreSQL, `typing.rs`, and `view_binding.rs`).
            if let Some(value) = self.own_column(None, name)? {
                return Ok(value.clone());
            }
            for row in self.outer.iter().rev() {
                let env = RowEnv {
                    col_names: &row.names,
                    values: &row.values,
                    types: &row.types,
                    params: self.params,
                    active_branch: self.active_branch,
                    outer: &[],
                };
                if let Some(value) = env.own_column(None, name)? {
                    row.was_read.set();
                    return Ok(value.clone());
                }
            }
            if let Some(row_val) = self.lookup_whole_row(name)? {
                return Ok(row_val);
            }
            for row in self.outer.iter().rev() {
                let env = RowEnv {
                    col_names: &row.names,
                    values: &row.values,
                    types: &row.types,
                    params: self.params,
                    active_branch: self.active_branch,
                    outer: &[],
                };
                if let Some(row_val) = env.lookup_whole_row(name)? {
                    row.was_read.set();
                    return Ok(row_val);
                }
            }
            return Err(SqlError::undefined_column(name));
        }
        // Only a missing name can belong to a surrounding query.
        let is_missing = |r: &SqlResult<Value>| r.as_ref().is_err_and(|e| e.sqlstate() == "42703");
        let own = self.lookup_own(qualifier, name);
        if !is_missing(&own) || self.outer.is_empty() {
            return own;
        }
        let in_row = |row: &OuterRow| {
            let env = RowEnv {
                col_names: &row.names,
                values: &row.values,
                types: &row.types,
                params: self.params,
                active_branch: self.active_branch,
                outer: &[],
            };
            let found = Some(env.lookup_own(qualifier, name)).filter(|r| !is_missing(r))?;
            row.was_read.set();
            Some(found)
        };
        self.outer.iter().rev().find_map(in_row).unwrap_or(own)
    }

    /// The column with this name in this row, if there is one.
    fn own_column(&self, qualifier: Option<&str>, name: &str) -> SqlResult<Option<&'a Value>> {
        let is_table = |table: &Option<String>| match qualifier {
            Some(q) => table.as_deref().is_some_and(|t| t.eq_ignore_ascii_case(q)),
            None => true,
        };
        (self.col_names.iter().zip(self.values))
            .find(|((table, col), _)| is_table(table) && col.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.loaded())
            .transpose()
    }

    fn lookup_whole_row(&self, table: &str) -> SqlResult<Option<Value>> {
        let mut fields = Vec::new();
        let mut values = Vec::new();
        for i in whole_row(self.col_names, table) {
            let value = self.values[i].loaded()?;
            let data_type = self.types.get(i).cloned();
            fields.push(RowField::of_type(
                &self.col_names[i].1,
                data_type.unwrap_or_else(|| value.data_type()),
            ));
            values.push(value.clone());
        }
        if !fields.is_empty() {
            return Ok(Some(Row::new(RowType::of_fields(fields), values).into()));
        }
        Ok(None)
    }

    fn lookup_own(&self, qualifier: Option<&str>, name: &str) -> SqlResult<Value> {
        let name = match qualifier {
            // `t.*` as an argument is the whole row, like `t`.
            Some(table) if name == "*" => table,
            _ => match (self.own_column(qualifier, name)?, qualifier) {
                (Some(value), _) => return Ok(value.clone()),
                (None, Some(q)) => return Err(SqlError::undefined_column_in(q, name)),
                (None, None) => name,
            },
        };
        // The name of a table stands for its whole row.
        if let Some(row_val) = self.lookup_whole_row(name)? {
            return Ok(row_val);
        }
        Err(SqlError::undefined_column(name))
    }
}

/// `eval_expr`, but without a copy of a value that is there already. It can be a large array.
fn eval_ref<'a>(expr: &'a Expr, env: &RowEnv<'a>) -> SqlResult<Cow<'a, Value>> {
    let known = match expr {
        Expr::Literal(v) => Some(v),
        Expr::Param(n) => env.params.get(n.saturating_sub(1)),
        Expr::Identifier(name) => env.own_column(None, name)?,
        Expr::CompoundIdent(parts) => match &parts[..] {
            [table, name] if name != "*" => env.own_column(Some(table), name)?,
            _ => None,
        },
        _ => None,
    };
    match known {
        Some(value) => Ok(Cow::Borrowed(value)),
        None => eval_expr(expr, env).map(Cow::Owned),
    }
}

/// `expr[index]`
#[inline(never)]
fn eval_subscript(expr: &Expr, index: &Expr, env: &RowEnv<'_>) -> SqlResult<Value> {
    let base = eval_ref(expr, env)?;
    let idx = eval_expr(index, env)?;
    if base.is_null() || idx.is_null() {
        return Ok(Value::Null);
    }
    Ok(match &*base {
        Value::Array(items) => {
            let zero_based = is_pg_zero_based_vector_expr(Some(expr));
            let i = idx.as_i64()?.unwrap_or(0);
            let pos = if zero_based {
                Some(i)
            } else {
                i.checked_sub(1)
            };
            let item = pos
                .and_then(|pos| usize::try_from(pos).ok())
                .and_then(|pos| items.get(pos));
            item.cloned().unwrap_or(Value::Null)
        }
        Value::Jsonb(j) => jsonb_get(j, &idx).map_or(Value::Null, Value::Jsonb),
        _ => Value::Null,
    })
}

/// `expr -> key` / `expr ->> key` without cloning a `Value::Jsonb` parameter or column.
#[inline(never)]
fn eval_json_get(op: BinaryOp, left: &Expr, right: &Expr, env: &RowEnv<'_>) -> SqlResult<Value> {
    let lv = eval_ref(left, env)?;
    let rv = eval_expr(right, env)?;
    if lv.is_null() || rv.is_null() {
        return Ok(Value::Null);
    }
    if let Value::Jsonb(j) = &*lv {
        let found = match &rv {
            Value::Int64(0 | -1) if json_number::is_scalar(j) => Some(j.clone()),
            _ => jsonb_get(j, &rv),
        };
        return Ok(match found {
            None => Value::Null,
            Some(j) if op == BinaryOp::JsonGetText => jsonb_as_text(j),
            Some(j) => Value::Jsonb(j),
        });
    }
    eval_binary(op, lv.into_owned(), rv)
}

/// Evaluate a scalar SQL expression (non-subquery, non-aggregate).
pub fn eval_expr(expr: &Expr, env: &RowEnv<'_>) -> SqlResult<Value> {
    match expr {
        Expr::Literal(v) => Ok(v.clone()),
        Expr::Param(n) => env
            .params
            .get(n.saturating_sub(1))
            .cloned()
            .ok_or_else(|| SqlError::invalid_value(format!("missing parameter ${n}"))),
        Expr::Identifier(name) => env.lookup(None, name),
        Expr::CompoundIdent(parts) => match &parts[..] {
            [table, name] => env.lookup(Some(table), name),
            [name] => env.lookup(None, name),
            // `same_names` has settled those with a schema.
            [.., table, _] => Err(SqlError::missing_from_clause(table)),
            [] => Err(SqlError::syntax("empty identifier")),
        },
        Expr::Unary { op, expr } => eval_unary(*op, eval_expr(expr, env)?),
        Expr::Binary { left, op, right } => {
            // Short-circuit SQL three-valued logic for AND / OR
            if *op == BinaryOp::And {
                let lv = eval_expr(left, env)?.as_bool()?;
                if lv == Some(false) {
                    return Ok(Value::Bool(false));
                }
                let rv = eval_expr(right, env)?.as_bool()?;
                return match (lv, rv) {
                    (Some(true), Some(true)) => Ok(Value::Bool(true)),
                    (_, Some(false)) => Ok(Value::Bool(false)),
                    _ => Ok(Value::Null),
                };
            }
            if *op == BinaryOp::Or {
                let lv = eval_expr(left, env)?.as_bool()?;
                if lv == Some(true) {
                    return Ok(Value::Bool(true));
                }
                let rv = eval_expr(right, env)?.as_bool()?;
                return match (lv, rv) {
                    (_, Some(true)) => Ok(Value::Bool(true)),
                    (Some(false), Some(false)) => Ok(Value::Bool(false)),
                    _ => Ok(Value::Null),
                };
            }

            if matches!(op, BinaryOp::JsonGet | BinaryOp::JsonGetText) {
                return eval_json_get(*op, left, right, env);
            }

            let lv = eval_expr(left, env)?;
            let rv = eval_expr(right, env)?;
            if op.is_shift() {
                return eval_shift(*op, left, lv, rv, env);
            }
            eval_binary(*op, lv, rv)
        }
        Expr::IsNull { expr, negated } => {
            let v = eval_expr(expr, env)?;
            Ok(Value::Bool(is_null_test(&v, *negated)))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let v = eval_expr(expr, env)?;
            let lo = eval_expr(low, env)?;
            let hi = eval_expr(high, env)?;
            eval_between(v, lo, hi, *negated)
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_expr(expr, env)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            let mut saw_null = false;
            for item in list {
                let iv = eval_expr(item, env)?;
                if iv.is_null() {
                    saw_null = true;
                } else if eval_binary(BinaryOp::Eq, v.clone(), iv)?.as_bool()? == Some(true) {
                    return Ok(Value::Bool(!negated));
                }
            }
            if saw_null {
                Ok(Value::Null)
            } else {
                Ok(Value::Bool(*negated))
            }
        }
        Expr::Cast {
            expr,
            data_type,
            numeric_precision,
            numeric_scale,
            ..
        } => {
            let v = match eval_expr(expr, env)? {
                Value::Array(items)
                    if *data_type == DataType::Text && is_pg_zero_based_vector_expr(Some(expr)) =>
                {
                    Value::Text(vector_text(&items))
                }
                v => v,
            };
            eval_cast(v, data_type, *numeric_precision, *numeric_scale)
        }
        Expr::Subscript { expr, index } => eval_subscript(expr, index, env),
        Expr::Field { expr, name } => eval_field(eval_expr(expr, env)?, name),
        Expr::AnyAll {
            expr,
            op,
            all,
            right,
        } => {
            let lv = eval_expr(expr, env)?;
            any_all(*op, *all, lv, eval_ref(right, env)?)
        }
        Expr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            if let Some(op_expr) = operand {
                let op_val = eval_expr(op_expr, env)?;
                for (w, t) in when_then {
                    let wv = eval_expr(w, env)?;
                    if !op_val.is_null()
                        && !wv.is_null()
                        && op_val.cmp_sql(&wv) == Some(Ordering::Equal)
                    {
                        return eval_expr(t, env);
                    }
                }
            } else {
                for (w, t) in when_then {
                    if eval_expr(w, env)?.as_bool()? == Some(true) {
                        return eval_expr(t, env);
                    }
                }
            }
            if let Some(el) = else_expr {
                eval_expr(el, env)
            } else {
                Ok(Value::Null)
            }
        }
        Expr::ArrayLiteral(items) => {
            let mut vals = Vec::with_capacity(items.len());
            for it in items {
                vals.push(eval_expr(it, env)?);
            }
            Value::array(vals)
        }
        Expr::Function { name, args, .. } => eval_function(name, args, env),
        Expr::Grouping(_) => Err(SqlError::Pg {
            code: "42803",
            message:
                "arguments to GROUPING must be grouping expressions of the associated query level"
                    .into(),
        }),
        Expr::Wildcard => Err(SqlError::syntax("unexpected '*' in scalar expression")),
        Expr::Default => Err(SqlError::syntax("DEFAULT is not allowed in this context")),
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => {
            Err(SqlError::internal("subquery must be evaluated by executor"))
        }
    }
}

/// `v [NOT] BETWEEN low AND high`, which is `v >= low AND v <= high`: false if one side is false,
/// even if the other is `NULL`.
pub fn eval_between(v: Value, low: Value, high: Value, negated: bool) -> SqlResult<Value> {
    let ge = eval_binary(BinaryOp::Gte, v.clone(), low)?.as_bool()?;
    let le = eval_binary(BinaryOp::Lte, v, high)?.as_bool()?;
    let inside = match (ge, le) {
        (Some(true), Some(true)) => true,
        (Some(false), _) | (_, Some(false)) => false,
        _ => return Ok(Value::Null),
    };
    Ok(Value::Bool(inside != negated))
}

/// `v IS NULL` or `v IS NOT NULL`
pub(crate) fn is_null_test(v: &Value, negated: bool) -> bool {
    match v {
        Value::Row(row) => row.is_null_test(negated),
        v => v.is_null() != negated,
    }
}

pub fn eval_cast(
    v: Value,
    ty: &DataType,
    precision: Option<u16>,
    scale: Option<u16>,
) -> SqlResult<Value> {
    match v.into_type(ty)? {
        Value::Numeric(n) if precision.is_some() || scale.is_some() => n
            .apply_precision_scale(precision, scale)
            .map(Value::Numeric),
        // `varchar(n)`
        Value::Text(s) if *ty == DataType::Text && precision.is_some() => {
            let len = precision.map_or(usize::MAX, usize::from);
            Ok(Value::Text(match s.char_indices().nth(len) {
                Some((end, _)) => s[..end].to_string(),
                None => s,
            }))
        }
        v => Ok(v),
    }
}

pub fn eval_unary(op: UnaryOp, v: Value) -> SqlResult<Value> {
    match (op, v) {
        (_, Value::Null) => Ok(Value::Null),
        (UnaryOp::Not, v) => Ok(v.as_bool()?.map_or(Value::Null, |b| Value::Bool(!b))),
        (UnaryOp::Plus, v) => Ok(v),
        (UnaryOp::Neg, Value::Int64(i)) => i.checked_neg().map(Value::Int64).ok_or_else(int_range),
        (UnaryOp::Neg, Value::Float64(f)) => Ok(Value::Float64(-f)),
        (UnaryOp::Neg, Value::Numeric(n)) => Ok(Value::Numeric(n.neg())),
        (UnaryOp::Neg, Value::Interval(iv)) => iv.neg().map(Value::Interval),
        (UnaryOp::Neg, Value::Time(us)) => Ok(Value::Interval(PgInterval::new(0, 0, -us))),
        (UnaryOp::Neg, v) => Err(SqlError::undefined_prefix_operator(format!(
            "- {}",
            v.data_type().pg_display_name()
        ))),
    }
}

fn no_operator(op: &str, l: &Value, r: &Value) -> SqlError {
    let (l, r) = (l.data_type(), r.data_type());
    SqlError::undefined_operator(format!(
        "{} {op} {}",
        l.pg_display_name(),
        r.pg_display_name()
    ))
}

/// Fails for types that PostgreSQL does not compare, such as `BOOL` and `INT`. Text is fine: it
/// may be an untyped literal or parameter.
fn check_comparable(op: &str, l: &Value, r: &Value) -> SqlResult<()> {
    let class = |v: &Value| match v {
        Value::Null | Value::NotLoaded { .. } | Value::Text(_) | Value::Vector(_) => 0,
        Value::Int64(_) | Value::Float64(_) | Value::Numeric(_) => 1,
        Value::Timestamp(_) | Value::LocalTimestamp(_) | Value::Date(_) => 2,
        Value::Bool(_) => 3,
        Value::Bytea(_) => 4,
        Value::Uuid(_) => 5,
        Value::Interval(_) => 6,
        Value::Jsonb(_) => 7,
        Value::Array(_) => 8,
        Value::TsVector(_) => 9,
        Value::TsQuery(_) => 10,
        Value::Spatial(s) if s.kind() == crate::geo::SpatialKind::Geometry => 11,
        Value::Spatial(_) => 12,
        Value::Time(_) | Value::Timetz(_) => 13,
        Value::Row(_) => 14,
        Value::Inet(_) => 15,
    };
    match (class(l), class(r)) {
        (0, _) | (_, 0) => Ok(()),
        (a, b) if a == b => Ok(()),
        _ => Err(no_operator(op, l, r)),
    }
}

pub fn eval_binary(op: BinaryOp, lv: Value, rv: Value) -> SqlResult<Value> {
    if lv.is_null() || rv.is_null() {
        return match (op, lv, rv) {
            // Appending a `NULL` array changes nothing.
            (BinaryOp::Concat, a @ Value::Array(_), _)
            | (BinaryOp::Concat, _, a @ Value::Array(_)) => Ok(a),
            _ => Ok(Value::Null),
        };
    }
    if let Some(result) = tsearch::functions::combine_operator(op, &lv, &rv) {
        return result;
    }
    if matches!(
        op,
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div
    ) && [&lv, &rv]
        .iter()
        .any(|v| matches!(v, Value::Time(_) | Value::Timetz(_)))
    {
        return crate::clock::arithmetic(op, lv, rv);
    }
    let compare = |symbol: &str, holds: fn(Ordering) -> bool| {
        check_comparable(symbol, &lv, &rv)?;
        let order = lv.cmp_sql(&rv);
        Ok(order.map_or(Value::Null, |o| Value::Bool(holds(o))))
    };
    match op {
        BinaryOp::TsMatch if matches!((&lv, &rv), (Value::Jsonb(_), Value::Text(_))) => {
            crate::jsonpath::match_operator(lv, rv)
        }
        BinaryOp::JsonPathExists => crate::jsonpath::exists_operator(lv, rv),
        BinaryOp::TsMatch => tsearch::functions::match_operator(&lv, &rv).map(Value::Bool),
        BinaryOp::Eq => compare("=", Ordering::is_eq),
        BinaryOp::Neq => compare("<>", Ordering::is_ne),
        BinaryOp::Lt => compare("<", Ordering::is_lt),
        BinaryOp::Lte => compare("<=", Ordering::is_le),
        BinaryOp::Gt => compare(">", Ordering::is_gt),
        BinaryOp::Gte => compare(">=", Ordering::is_ge),
        BinaryOp::Add => match (lv, rv) {
            (Value::Timestamp(us), Value::Interval(iv))
            | (Value::Interval(iv), Value::Timestamp(us)) => {
                Ok(Value::Timestamp(time_zone::add_interval(us, iv)?))
            }
            (Value::LocalTimestamp(us), Value::Interval(iv))
            | (Value::Interval(iv), Value::LocalTimestamp(us)) => {
                Ok(Value::LocalTimestamp(iv.add_to_timestamp_us(us)?))
            }
            (Value::Date(d), Value::Interval(iv)) | (Value::Interval(iv), Value::Date(d)) => {
                let ts = date_as_timestamp(d)?;
                Ok(Value::LocalTimestamp(iv.add_to_timestamp_us(ts)?))
            }
            (Value::Date(d), Value::Int64(delta)) | (Value::Int64(delta), Value::Date(d)) => {
                shift_date(d, Some(delta))
            }
            (Value::Interval(a), Value::Interval(b)) => a.add(b).map(Value::Interval),
            // An untyped literal next to an interval is an interval too.
            (Value::Interval(a), Value::Text(b)) | (Value::Text(b), Value::Interval(a)) => {
                a.add(PgInterval::parse(&b)?).map(Value::Interval)
            }
            (Value::Timestamp(us), Value::Int64(delta))
            | (Value::Int64(delta), Value::Timestamp(us)) => Ok(Value::Timestamp(
                us.checked_add(delta).ok_or_else(ts_range)?,
            )),
            (l, r) => arithmetic(op, l, r),
        },
        BinaryOp::Sub => match (lv, rv) {
            (Value::Timestamp(us), Value::Interval(iv)) => {
                Ok(Value::Timestamp(time_zone::add_interval(us, iv.neg()?)?))
            }
            (Value::LocalTimestamp(us), Value::Interval(iv)) => {
                Ok(Value::LocalTimestamp(iv.sub_from_timestamp_us(us)?))
            }
            (Value::Date(d), Value::Interval(iv)) => {
                let ts = date_as_timestamp(d)?;
                Ok(Value::LocalTimestamp(iv.sub_from_timestamp_us(ts)?))
            }
            (Value::Date(d), Value::Int64(delta)) => shift_date(d, delta.checked_neg()),
            (Value::Date(a), Value::Date(b)) => days_between(a, b),
            (Value::Interval(a), Value::Interval(b)) => a.sub(b).map(Value::Interval),
            (Value::Interval(a), Value::Text(b)) => {
                a.sub(PgInterval::parse(&b)?).map(Value::Interval)
            }
            (Value::Timestamp(us), Value::Int64(delta)) => Ok(Value::Timestamp(
                us.checked_sub(delta).ok_or_else(ts_range)?,
            )),
            (Value::Jsonb(j), key @ (Value::Text(_) | Value::Int64(_) | Value::Array(_))) => {
                jsonb_delete(j, &key).map(Value::Jsonb)
            }
            (l, r) => {
                // The untyped literal in `ts - '2024-01-01'` is a timestamp.
                let r = match (&l, &r) {
                    (
                        Value::Timestamp(_) | Value::LocalTimestamp(_) | Value::Date(_),
                        Value::Text(_),
                    ) => r.cast_to(&l.data_type())?,
                    _ => r,
                };
                let is_zoned = |v: &Value| matches!(v, Value::Timestamp(_));
                let zoned = is_zoned(&l) || is_zoned(&r);
                match (l.time_point(zoned), r.time_point(zoned), &l, &r) {
                    (Some(_), Some(_), Value::Date(a), Value::Date(b)) => days_between(*a, *b),
                    (Some(a), Some(b), ..) => time_between(a, b).map(Value::Interval),
                    _ => arithmetic(op, l, r),
                }
            }
        },
        BinaryOp::Mul => match (lv, rv) {
            (Value::Interval(iv), scalar) | (scalar, Value::Interval(iv)) => {
                let f = scalar.as_f64()?.unwrap_or(0.0);
                Ok(Value::Interval(iv.scale(f)?))
            }
            (l, r) => arithmetic(op, l, r),
        },
        BinaryOp::Div => match (lv, rv) {
            (Value::Interval(iv), scalar) => {
                let f = scalar.as_f64()?.unwrap_or(0.0);
                Ok(Value::Interval(iv.div_scalar(f)?))
            }
            (l, r) => arithmetic(op, l, r),
        },
        BinaryOp::Mod
        | BinaryOp::Similar
        | BinaryOp::WordSimilar
        | BinaryOp::HasSimilarWord
        | BinaryOp::StrictWordSimilar
        | BinaryOp::HasStrictSimilarWord => match (&lv, &rv) {
            (Value::Text(a), Value::Text(b)) => {
                let hit = crate::trgm::is_similar(op, a, b)?;
                hit.map(Value::Bool)
                    .ok_or_else(|| no_operator(op.symbol(), &lv, &rv))
            }
            _ if op == BinaryOp::Mod => arithmetic(op, lv, rv),
            _ => Err(no_operator(op.symbol(), &lv, &rv)),
        },
        BinaryOp::BitAnd => {
            let a = lv.as_i64()?.unwrap_or(0);
            let b = rv.as_i64()?.unwrap_or(0);
            Ok(Value::Int64(a & b))
        }
        BinaryOp::BitOr => {
            let a = lv.as_i64()?.unwrap_or(0);
            let b = rv.as_i64()?.unwrap_or(0);
            Ok(Value::Int64(a | b))
        }
        BinaryOp::BitXor => {
            let a = lv.as_i64()?.unwrap_or(0);
            let b = rv.as_i64()?.unwrap_or(0);
            Ok(Value::Int64(a ^ b))
        }
        BinaryOp::Concat => concat(lv, rv),
        BinaryOp::Like | BinaryOp::ILike | BinaryOp::NotLike | BinaryOp::NotILike => {
            let ignore_case = matches!(op, BinaryOp::ILike | BinaryOp::NotILike);
            let negated = matches!(op, BinaryOp::NotLike | BinaryOp::NotILike);
            let hit = sql_like(&lv.as_pg_text(), &rv.as_pg_text(), ignore_case)?;
            Ok(Value::Bool(hit != negated))
        }
        BinaryOp::StartsWith => Ok(Value::Bool(
            lv.as_pg_text().starts_with(rv.as_pg_text().as_ref()),
        )),
        BinaryOp::RegexMatch
        | BinaryOp::RegexIMatch
        | BinaryOp::RegexNotMatch
        | BinaryOp::RegexNotIMatch => {
            let ignore_case = matches!(op, BinaryOp::RegexIMatch | BinaryOp::RegexNotIMatch);
            let negated = matches!(op, BinaryOp::RegexNotMatch | BinaryOp::RegexNotIMatch);
            let hit = crate::regex::is_match(&lv.to_pg_text(), &rv.to_pg_text(), ignore_case)?;
            Ok(Value::Bool(hit != negated))
        }
        BinaryOp::JsonGet | BinaryOp::JsonGetText | BinaryOp::JsonPath | BinaryOp::JsonPathText => {
            let Value::Jsonb(j) = lv.cast_to(&DataType::Jsonb)? else {
                return Ok(Value::Null);
            };
            let found = if matches!(op, BinaryOp::JsonGet | BinaryOp::JsonGetText) {
                match rv {
                    // To PostgreSQL, a scalar is an array of one here.
                    Value::Int64(0 | -1) if json_number::is_scalar(&j) => Some(j),
                    rv => jsonb_get(&j, &rv),
                }
            } else {
                match text_array(rv)? {
                    // No step is `NULL`.
                    Value::Array(path) if path.iter().any(Value::is_null) => None,
                    path => jsonb_path(j, &text_items(path)?),
                }
            };
            let as_text = matches!(op, BinaryOp::JsonGetText | BinaryOp::JsonPathText);
            Ok(match found {
                None => Value::Null,
                Some(j) if as_text => jsonb_as_text(j),
                Some(j) => Value::Jsonb(j),
            })
        }
        BinaryOp::JsonContains => match &array_operands(lv, rv)? {
            (Value::Array(la), Value::Array(ra)) => Ok(Value::Bool(array_contains(la, ra))),
            (lv, rv) => {
                let lj = match lv.cast_to(&DataType::Jsonb)? {
                    Value::Jsonb(v) => v,
                    _ => return Ok(Value::Bool(false)),
                };
                let rj = match rv.cast_to(&DataType::Jsonb)? {
                    Value::Jsonb(v) => v,
                    _ => return Ok(Value::Bool(false)),
                };
                Ok(Value::Bool(jsonb_contains(&lj, &rj)))
            }
        },
        BinaryOp::ContainedBy => match &array_operands(lv, rv)? {
            (Value::Array(la), Value::Array(ra)) => Ok(Value::Bool(array_contains(ra, la))),
            (lv, rv) => {
                let lj = match lv.cast_to(&DataType::Jsonb)? {
                    Value::Jsonb(v) => v,
                    _ => return Ok(Value::Bool(false)),
                };
                let rj = match rv.cast_to(&DataType::Jsonb)? {
                    Value::Jsonb(v) => v,
                    _ => return Ok(Value::Bool(false)),
                };
                Ok(Value::Bool(jsonb_contains(&rj, &lj)))
            }
        },
        BinaryOp::ArrayOverlap | BinaryOp::ShiftLeft | BinaryOp::ShiftRight
            if matches!(lv, Value::Inet(_)) || matches!(rv, Value::Inet(_)) =>
        {
            crate::net::compare_networks(op, &lv, &rv)
        }
        BinaryOp::NetWithinEq | BinaryOp::NetContainsEq => {
            crate::net::compare_networks(op, &lv, &rv)
        }
        BinaryOp::ArrayOverlap => match &array_operands(lv, rv)? {
            (Value::Array(la), Value::Array(ra)) => {
                let (la, ra) = (flat_items(la), flat_items(ra));
                let shared = |x: &&Value| !x.is_null() && ra.contains(x);
                Ok(Value::Bool(la.iter().any(shared)))
            }
            _ => Ok(Value::Bool(false)),
        },
        BinaryOp::JsonKeyExists => {
            let lj = match lv.cast_to(&DataType::Jsonb)? {
                Value::Jsonb(v) => v,
                _ => return Ok(Value::Bool(false)),
            };
            let key = rv.to_pg_text();
            Ok(Value::Bool(jsonb_has_key(&lj, &key)))
        }
        BinaryOp::JsonKeyAny => {
            let lj = match lv.cast_to(&DataType::Jsonb)? {
                Value::Jsonb(v) => v,
                _ => return Ok(Value::Bool(false)),
            };
            let keys = text_items(rv)?;
            Ok(Value::Bool(keys.iter().any(|k| jsonb_has_key(&lj, k))))
        }
        BinaryOp::JsonKeyAll => {
            let lj = match lv.cast_to(&DataType::Jsonb)? {
                Value::Jsonb(v) => v,
                _ => return Ok(Value::Bool(false)),
            };
            let keys = text_items(rv)?;
            Ok(Value::Bool(keys.iter().all(|k| jsonb_has_key(&lj, k))))
        }
        BinaryOp::VecL2 | BinaryOp::VecCosine | BinaryOp::VecIp => {
            if let (BinaryOp::VecL2, Value::Text(a), Value::Text(b)) = (op, &lv, &rv)
                && let Some(distance) = crate::trgm::text_distance(a, b)
            {
                return Ok(distance);
            }
            let va = match lv.cast_to(&DataType::Vector(0))? {
                Value::Vector(v) => v,
                _ => return Err(SqlError::invalid_value("expected vector operand")),
            };
            let vb = match rv.cast_to(&DataType::Vector(0))? {
                Value::Vector(v) => v,
                _ => return Err(SqlError::invalid_value("expected vector operand")),
            };
            let metric = VectorMetric::from_operator(op).unwrap_or_default();
            Ok(Value::Float64(vector_distance(&va, &vb, metric)?))
        }
        BinaryOp::And | BinaryOp::Or => unreachable!(),
        // The value does not say how large the integer type is.
        BinaryOp::ShiftLeft | BinaryOp::ShiftRight => helpers::shift(shift_name(op, &lv), lv, rv),
    }
}

/// `<<` or `>>` in an expression whose types were not resolved, such as a `CHECK` constraint. The
/// others call the function for their type instead.
#[inline(never)]
fn eval_shift(
    op: BinaryOp,
    left: &Expr,
    lv: Value,
    rv: Value,
    env: &RowEnv<'_>,
) -> SqlResult<Value> {
    if matches!(lv, Value::Inet(_)) || matches!(rv, Value::Inet(_)) {
        return eval_binary(op, lv, rv);
    }
    let name = crate::typing::unresolved_shift(op, left, env).unwrap_or(shift_name(op, &lv));
    helpers::shift(name, lv, rv)
}

/// The function to shift `v`, as a number literal with this value has the smallest type that fits.
fn shift_name(op: BinaryOp, v: &Value) -> &'static str {
    let is_int4 = !matches!(v, Value::Int64(n) if i32::try_from(*n).is_err());
    let ty = if is_int4 {
        DataType::Int4
    } else {
        DataType::Int8
    };
    crate::typing::shift_function(op, &ty)
}

/// `LOCALTIME`, `LOCALTIMESTAMP` or `CURRENT_TIME`, which can have a number of decimals.
#[inline(never)]
fn eval_now(name: &str, args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let mut us = effective_now_us();
    if !args.is_empty() {
        let decimals = eval_arg(args, 0, env)?.as_i64()?.unwrap_or(6).clamp(0, 6);
        let unit = 10_i64.pow(6 - decimals as u32);
        us = (us + unit / 2).div_euclid(unit) * unit;
    }
    Value::Timestamp(us).cast_to(&match name {
        "localtime" => DataType::Time,
        "current_time" => DataType::Timetz,
        _ => DataType::Timestamp,
    })
}

/// Dates go further than timestamps.
pub(crate) fn date_as_timestamp(days: i32) -> SqlResult<i64> {
    if crate::format::infinity_of_days(days).is_some() {
        return Ok(Value::Date(days).as_timestamp_us().unwrap_or_default());
    }
    (i64::from(days).checked_mul(crate::interval::MICROS_PER_DAY))
        .ok_or_else(|| SqlError::datetime_range("date out of range for timestamp"))
}

fn jsonb_has_key(j: &serde_json::Value, key: &str) -> bool {
    match j {
        serde_json::Value::Object(m) => m.contains_key(key),
        serde_json::Value::Array(arr) => arr.iter().any(|v| v.as_str() == Some(key)),
        serde_json::Value::String(s) => s == key,
        _ => false,
    }
}

/// A `TEXT[]` operand may also be an untyped literal such as `'{a,b}'`.
fn text_array(v: Value) -> SqlResult<Value> {
    match v {
        Value::Text(s) if s.trim_start().starts_with('{') => {
            Value::Text(s).cast_to(&DataType::Array(Box::new(DataType::Text)))
        }
        v => Ok(v),
    }
}

/// Items of a `TEXT[]` operand. `NULL` items are skipped.
fn text_items(v: Value) -> SqlResult<Vec<String>> {
    Ok(match text_array(v)? {
        Value::Array(items) => (items.iter().filter(|v| !v.is_null()))
            .map(Value::to_pg_text)
            .collect(),
        other => vec![other.to_pg_text()],
    })
}

/// The value at `path`. Steps into an array are indexes, negative ones from the end.
fn jsonb_path(j: serde_json::Value, path: &[String]) -> Option<serde_json::Value> {
    path.iter().try_fold(j, |cur, step| {
        let key = match (&cur, step.trim().parse()) {
            (serde_json::Value::Array(_), Ok(i)) => Value::Int64(i),
            _ => Value::Text(step.clone()),
        };
        jsonb_get(&cur, &key)
    })
}

/// Result of `->>`: strings without quotes, and `NULL` for a JSON null.
pub(crate) fn jsonb_as_text(j: serde_json::Value) -> Value {
    match j {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::String(s) => Value::Text(s),
        other => Value::Text(crate::format::jsonb_text(&other)),
    }
}

/// `jsonb - key`, `jsonb - index` and `jsonb - keys`.
fn jsonb_delete(j: serde_json::Value, key: &Value) -> SqlResult<serde_json::Value> {
    use serde_json::Value as Json;
    match (j, key) {
        (j, _) if json_number::is_scalar(&j) => Err(SqlError::Pg {
            code: "22023",
            message: "cannot delete from scalar".into(),
        }),
        (_, Value::Null) => Ok(Json::Null),
        (Json::Object(_), Value::Int64(_)) => Err(SqlError::Pg {
            code: "22023",
            message: "cannot delete from object using integer index".into(),
        }),
        (Json::Array(mut items), Value::Int64(i)) => {
            let at = if *i < 0 { items.len() as i64 + i } else { *i };
            if let Ok(at) = usize::try_from(at)
                && at < items.len()
            {
                items.remove(at);
            }
            Ok(Json::Array(items))
        }
        (Json::Object(mut map), key) => {
            for k in text_items(key.clone())? {
                map.remove(&k);
            }
            Ok(Json::Object(map))
        }
        (Json::Array(mut items), key) => {
            let keys = text_items(key.clone())?;
            items.retain(|v| !v.as_str().is_some_and(|s| keys.iter().any(|k| k == s)));
            Ok(Json::Array(items))
        }
        (j, _) => Ok(j),
    }
}

/// Items of an array of any depth.
fn flat_items(items: &[Value]) -> Vec<&Value> {
    let mut out = Vec::with_capacity(items.len());
    for it in items {
        match it {
            Value::Array(inner) => out.extend(flat_items(inner)),
            other => out.push(other),
        }
    }
    out
}

fn count_items(items: &[Value]) -> i64 {
    let count = |item: &Value| match item {
        Value::Array(inner) => count_items(inner),
        _ => 1,
    };
    items.iter().map(count).sum()
}

/// Is every item of `needles` in `items`? `NULL` is never found.
fn array_contains(items: &[Value], needles: &[Value]) -> bool {
    let items = flat_items(items);
    (flat_items(needles).iter()).all(|n| !n.is_null() && items.contains(n))
}

/// `||` for arrays, JSONB, `BYTEA` and text.
fn concat(l: Value, r: Value) -> SqlResult<Value> {
    let literal_array = |v: &Value, like: &Value| match v {
        Value::Text(s) if s.trim_start().starts_with('{') => v.cast_to(&like.data_type()).ok(),
        _ => None,
    };
    let is_nested = |items: &[Value]| matches!(items.first(), Some(Value::Array(_)));
    match (l, r) {
        (Value::Array(mut a), r) => {
            let r = literal_array(&r, &Value::Array(a.clone())).unwrap_or(r);
            match r {
                // A row is added to a two-dimensional array.
                Value::Array(b) if !b.is_empty() && is_nested(&a) && !is_nested(&b) => {
                    a.push(Value::Array(b));
                }
                Value::Array(b) if !a.is_empty() && is_nested(&b) && !is_nested(&a) => {
                    a = std::iter::once(Value::Array(a)).chain(b).collect();
                }
                Value::Array(b) => a.extend(b),
                item => a.push(item),
            }
            Value::array(a)
        }
        (l, Value::Array(b)) => {
            let mut out = match literal_array(&l, &Value::Array(b.clone())) {
                Some(Value::Array(a)) => a,
                _ => vec![l],
            };
            out.extend(b);
            Value::array(out)
        }
        (Value::Jsonb(a), Value::Jsonb(b)) => Value::jsonb(jsonb_concat(a, b)),
        (l @ Value::Jsonb(_), r @ Value::Text(_)) | (l @ Value::Text(_), r @ Value::Jsonb(_)) => {
            match (l.cast_to(&DataType::Jsonb), r.cast_to(&DataType::Jsonb)) {
                (Ok(Value::Jsonb(a)), Ok(Value::Jsonb(b))) => Value::jsonb(jsonb_concat(a, b)),
                _ => helpers::concat_text(l.to_pg_text(), &r.to_pg_text()),
            }
        }
        (Value::Bytea(mut a), Value::Bytea(b)) => {
            helpers::check_text_size(a.len().saturating_add(b.len()))?;
            a.extend(b);
            Ok(Value::Bytea(a))
        }
        (l, r) => {
            let text = |v: Value| match v {
                Value::Bool(b) => b.to_string(),
                v => v.to_pg_text(),
            };
            if !matches!((&l, &r), (Value::Text(_), _) | (_, Value::Text(_))) {
                return Err(no_operator("||", &l, &r));
            }
            helpers::concat_text(text(l), &text(r))
        }
    }
}

/// Two objects are merged; anything else is joined as arrays.
fn jsonb_concat(a: serde_json::Value, b: serde_json::Value) -> serde_json::Value {
    use serde_json::Value as Json;
    let are_objects = [&a, &b]
        .iter()
        .all(|j| json_number::kind(j) == Kind::Object);
    match (a, b) {
        (Json::Object(mut a), Json::Object(b)) if are_objects => {
            a.extend(b);
            Json::Object(a)
        }
        (a, b) => {
            let items = |j| match j {
                Json::Array(items) => items,
                other => vec![other],
            };
            let mut out = items(a);
            out.extend(items(b));
            Json::Array(out)
        }
    }
}

/// An untyped literal such as `'{1,2}'`, whose item type depends on what it is compared with.
pub(crate) fn is_array_text(v: &Value) -> bool {
    matches!(v, Value::Text(s) if s.trim_start().starts_with('{'))
}

/// The items that `= ANY(list)` and the like compare with a value of type `item`, also those of
/// nested arrays. `None` if the list is NULL.
pub(crate) fn any_all_items(list: Value, item: DataType) -> SqlResult<Option<Vec<Value>>> {
    let list = if is_array_text(&list) {
        list.cast_to(&DataType::Array(Box::new(item)))?
    } else {
        list
    };
    Ok(match list {
        Value::Null => None,
        Value::Array(items) if items.iter().any(|i| matches!(i, Value::Array(_))) => {
            Some(flat_items(&items).into_iter().cloned().collect())
        }
        Value::Array(items) => Some(items),
        other => Some(vec![other]),
    })
}

pub fn eval_any_all(op: BinaryOp, all: bool, lv: Value, rv: Value) -> SqlResult<Value> {
    any_all(op, all, lv, Cow::Owned(rv))
}

fn any_all(op: BinaryOp, all: bool, lv: Value, rv: Cow<'_, Value>) -> SqlResult<Value> {
    let is_flat = |items: &[Value]| !items.iter().any(|i| matches!(i, Value::Array(_)));
    let made;
    let items = match &*rv {
        Value::Array(items) if is_flat(items) => items,
        _ => match any_all_items(rv.into_owned(), lv.data_type())? {
            Some(items) => {
                made = items;
                &made
            }
            None => return Ok(Value::Null),
        },
    };
    if items.is_empty() {
        return Ok(Value::Bool(all));
    }
    if lv.is_null() {
        return Ok(Value::Null);
    }
    // Each comparison is worth a few steps.
    count_work(items.len().saturating_mul(64))?;
    let mut saw_null = false;
    for item in items {
        let res = eval_binary(op, lv.clone(), item.clone())?;
        match res.as_bool()? {
            Some(true) if !all => return Ok(Value::Bool(true)),
            Some(false) if all => return Ok(Value::Bool(false)),
            None => saw_null = true,
            _ => {}
        }
    }
    if saw_null {
        Ok(Value::Null)
    } else {
        Ok(Value::Bool(all))
    }
}

fn int_range() -> SqlError {
    SqlError::out_of_range("bigint")
}

fn ts_range() -> SqlError {
    SqlError::datetime_range("timestamp out of range")
}

/// `date - date`
fn days_between(a: i32, b: i32) -> SqlResult<Value> {
    use crate::format::infinity_of_days;
    if infinity_of_days(a).or(infinity_of_days(b)).is_some() {
        return Err(SqlError::datetime_range("cannot subtract infinite dates"));
    }
    Ok(Value::Int64(i64::from(a) - i64::from(b)))
}

/// `timestamp - timestamp`
fn time_between(a: i64, b: i64) -> SqlResult<PgInterval> {
    use crate::format::infinity_of_micros;
    if infinity_of_micros(a).or(infinity_of_micros(b)).is_some() {
        let interval = |us| match infinity_of_micros(us) {
            Some(true) => PgInterval::INFINITY,
            Some(false) => PgInterval::NEG_INFINITY,
            None => PgInterval::default(),
        };
        return interval(a).sub(interval(b));
    }
    let us = a.checked_sub(b).ok_or_else(ts_range)?;
    let days = us / crate::interval::MICROS_PER_DAY;
    let rest = us % crate::interval::MICROS_PER_DAY;
    Ok(PgInterval::new(0, days as i32, rest))
}

fn shift_date(d: i32, days: Option<i64>) -> SqlResult<Value> {
    if crate::format::infinity_of_days(d).is_some() {
        return Ok(Value::Date(d));
    }
    days.and_then(|n| i64::from(d).checked_add(n))
        .filter(|n| crate::format::DATE_RANGE.contains(n))
        .map(|n| Value::Date(n as i32))
        .ok_or_else(|| SqlError::datetime_range("date out of range"))
}

/// An untyped literal next to an array is an array of the same type.
fn array_operands(l: Value, r: Value) -> SqlResult<(Value, Value)> {
    Ok(match (&l, &r) {
        (Value::Array(_), Value::Text(_)) => {
            let r = r.cast_to(&l.data_type())?;
            (l, r)
        }
        (Value::Text(_), Value::Array(_)) => (l.cast_to(&r.data_type())?, r),
        _ => (l, r),
    })
}

/// `+`, `-`, `*`, `/` and `%` on numbers.
pub(crate) fn arithmetic(op: BinaryOp, l: Value, r: Value) -> SqlResult<Value> {
    // An untyped literal takes the type of the other operand.
    let (l, r) = match (&l, &r) {
        (Value::Text(_), Value::Int64(_) | Value::Float64(_) | Value::Numeric(_)) => {
            (l.cast_to(&r.data_type())?, r)
        }
        (Value::Int64(_) | Value::Float64(_) | Value::Numeric(_), Value::Text(_)) => {
            let r = r.cast_to(&l.data_type())?;
            (l, r)
        }
        _ => (l, r),
    };
    match (&l, &r) {
        (Value::Int64(a), Value::Int64(b)) => int_arithmetic(op, *a, *b).map(Value::Int64),
        (Value::Float64(_), Value::Int64(_) | Value::Float64(_) | Value::Numeric(_))
        | (Value::Int64(_) | Value::Numeric(_), Value::Float64(_)) => {
            let (a, b) = (l.as_f64()?.unwrap_or(0.0), r.as_f64()?.unwrap_or(0.0));
            float_arithmetic(op, a, b).map(Value::Float64)
        }
        (Value::Numeric(_), Value::Int64(_) | Value::Numeric(_))
        | (Value::Int64(_), Value::Numeric(_)) => {
            let (Some(a), Some(b)) = (l.as_numeric()?, r.as_numeric()?) else {
                return Ok(Value::Null);
            };
            Ok(Value::Numeric(match op {
                BinaryOp::Add => a.add(&b)?,
                BinaryOp::Sub => a.sub(&b)?,
                BinaryOp::Mul => a.mul(&b)?,
                BinaryOp::Div => a.div(&b)?,
                _ => a.rem(&b)?,
            }))
        }
        _ => Err(no_operator(arithmetic_symbol(op), &l, &r)),
    }
}

fn arithmetic_symbol(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Add => "+",
        BinaryOp::Sub => "-",
        BinaryOp::Mul => "*",
        BinaryOp::Div => "/",
        _ => "%",
    }
}

fn int_arithmetic(op: BinaryOp, a: i64, b: i64) -> SqlResult<i64> {
    let out = match op {
        BinaryOp::Add => a.checked_add(b),
        BinaryOp::Sub => a.checked_sub(b),
        BinaryOp::Mul => a.checked_mul(b),
        _ if b == 0 => return Err(SqlError::division_by_zero()),
        BinaryOp::Div => a.checked_div(b),
        _ => Some(a.wrapping_rem(b)),
    };
    out.ok_or_else(int_range)
}

fn float_arithmetic(op: BinaryOp, a: f64, b: f64) -> SqlResult<f64> {
    let out = match op {
        BinaryOp::Add => a + b,
        BinaryOp::Sub => a - b,
        BinaryOp::Mul => a * b,
        _ if b == 0.0 && !a.is_nan() => return Err(SqlError::division_by_zero()),
        BinaryOp::Div => a / b,
        _ => a % b,
    };
    if out.is_infinite() && a.is_finite() && b.is_finite() {
        return Err(SqlError::float_range("overflow"));
    }
    // Zero from non-zero operands. Dividing by infinity is exact.
    let underflow = match op {
        BinaryOp::Mul => a != 0.0 && b != 0.0,
        BinaryOp::Div => a != 0.0 && b.is_finite(),
        _ => false,
    };
    if out == 0.0 && underflow {
        return Err(SqlError::float_range("underflow"));
    }
    Ok(out)
}

fn eval_scalar_function(name: &str, args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let fname = name.to_ascii_lowercase();
    if matches!(fname.as_str(), "num_nulls" | "num_nonnulls") {
        return count_nulls(&fname, args, env);
    }
    if crate::datetime::named_params(&fname).is_some() {
        let slots = crate::datetime::bind_named_args(&fname, args, None)?;
        let values: Vec<Value> = args
            .iter()
            .map(|a| eval_expr(crate::parser::argument_value(a), env))
            .collect::<SqlResult<_>>()?;
        return crate::datetime::eval_make(&fname, &slots, &values);
    }
    if args
        .iter()
        .any(|a| matches!(a, Expr::Function { name, .. } if name == NAMED_ARG))
    {
        return Err(SqlError::feature_not_supported(
            "names of arguments for built-in functions",
        ));
    }
    if let Some(Expr::Function { name: last, .. }) = args.last()
        && last.starts_with("__kvist_")
        && let Some(args) = spread(args, env)?
    {
        return eval_scalar_function(name, &args, env);
    }
    match fname.as_str() {
        "coalesce" => {
            for a in args {
                let v = eval_expr(a, env)?;
                if !v.is_null() {
                    return Ok(v);
                }
            }
            Ok(Value::Null)
        }
        "nullif" => {
            if args.len() != 2 {
                return Err(SqlError::syntax("nullif requires 2 arguments"));
            }
            let a = eval_expr(&args[0], env)?;
            let b = eval_expr(&args[1], env)?;
            if !a.is_null() && a == b {
                Ok(Value::Null)
            } else {
                Ok(a)
            }
        }
        "version" => Ok(Value::Text(
            "PostgreSQL 17.0 (KvistDB 0.3.0 native Rust CoW engine)".into(),
        )),
        "merge_action" => Err(SqlError::Pg {
            code: "42601",
            message: "MERGE_ACTION() can only be used in the RETURNING list of a MERGE command"
                .into(),
        }),
        "current_database" => Ok(Value::Text("postgres".into())),
        "current_schema" => Ok(Value::Text("public".into())),
        "current_schemas" => Ok(Value::Array(vec![
            Value::Text("public".into()),
            Value::Text("pg_catalog".into()),
        ])),
        "current_user" | "current_role" | "session_user" => Ok(Value::Text("postgres".into())),
        "current_branch" | "kvist_branch" => Ok(Value::Text(env.active_branch.to_string())),
        "pg_get_userbyid" => Ok(Value::Text("postgres".into())),
        "pg_tablespace_location" => {
            let oid = args.first().map(|a| eval_expr(a, env)?.as_i64());
            match oid.transpose()?.flatten() {
                None => Ok(Value::Null),
                // Those of PostgreSQL itself are not elsewhere.
                Some(0 | 1663 | 1664) => Ok(Value::Text(String::new())),
                Some(oid) => Err(SqlError::Pg {
                    code: "58P01",
                    message: format!(
                        "could not stat file \"pg_tblspc/{oid}\": No such file or directory"
                    ),
                }),
            }
        }
        "pg_encoding_to_char" => Ok(Value::Text("UTF8".into())),
        "pg_database_size" => Ok(Value::Int64(65_536)),
        "pg_total_relation_size" | "pg_relation_size" | "pg_table_size" => Ok(Value::Int64(8_192)),
        "pg_size_pretty" => {
            let bytes = if let Some(a0) = args.first() {
                eval_expr(a0, env)?.as_i64()?.unwrap_or(0)
            } else {
                0
            };
            let s = if bytes >= 1024 * 1024 {
                format!("{} MB", bytes / (1024 * 1024))
            } else if bytes >= 1024 {
                format!("{} kB", bytes / 1024)
            } else {
                format!("{bytes} bytes")
            };
            Ok(Value::Text(s))
        }
        "pg_current_wal_lsn" | "pg_last_wal_replay_lsn" => Ok(Value::Text("0/1000000".into())),
        "pg_is_in_recovery" => Ok(Value::Bool(false)),
        "pg_postmaster_start_time" => Ok(Value::Timestamp(Utc::now().timestamp_micros())),
        "current_setting" => {
            let name = args
                .first()
                .map(|a| eval_expr(a, env).map(|v| v.to_pg_text()))
                .transpose()?
                .unwrap_or_default();
            let val = match name.to_ascii_lowercase().as_str() {
                "server_version" => "17.0 (KvistDB)",
                "client_encoding" | "server_encoding" => "UTF8",
                "timezone" => return Ok(Value::Text(time_zone::session_name())),
                "standard_conforming_strings" => "on",
                "default_text_search_config" => "pg_catalog.english",
                _ => "",
            };
            Ok(Value::Text(val.into()))
        }
        "clock_timestamp" => {
            count_volatile_call();
            Ok(Value::Timestamp(Utc::now().timestamp_micros()))
        }
        "now" | "statement_timestamp" | "transaction_timestamp" => {
            Ok(Value::Timestamp(effective_now_us()))
        }
        "current_date" => Value::Timestamp(effective_now_us()).cast_to(&DataType::Date),
        "localtime" | "localtimestamp" | "current_time" => eval_now(&fname, args, env),
        "gen_random_uuid" | "uuid_generate_v4" => {
            count_volatile_call();
            Ok(Value::Uuid(Uuid::new_v4()))
        }
        "uuidv7" | "gen_uuid_v7" => {
            count_volatile_call();
            Ok(Value::Uuid(Uuid::now_v7()))
        }
        "pg_typeof" => {
            let is_jp = args.first().is_some_and(crate::typing::is_jsonpath);
            let is_jp_arr = args.first().is_some_and(crate::typing::is_jsonpath_array);
            let v = eval_arg(args, 0, env)?;
            if is_jp {
                return Ok(Value::Text("jsonpath".into()));
            }
            if is_jp_arr {
                return Ok(Value::Text("jsonpath[]".into()));
            }
            Ok(Value::Text(match v {
                Value::Null => "unknown".into(),
                v => v.data_type().pg_display_name(),
            }))
        }
        // Session-less fallback only; SQL queries dispatch `pg_backend_pid` via `Session::eval_session_function`.
        "pg_backend_pid" => Ok(Value::Int64(std::process::id() as i64)),
        "pg_table_is_visible" => Ok(Value::Bool(true)),
        "lower" => Ok(map_text(eval_arg(args, 0, env)?, sql_lower)),
        "upper" => Ok(map_text(eval_arg(args, 0, env)?, sql_upper)),
        "length" | "char_length" | "character_length" => match eval_arg(args, 0, env)? {
            Value::Null => Ok(Value::Null),
            Value::Text(s) => Ok(Value::Int64(s.chars().count() as i64)),
            Value::Bytea(b) => Ok(Value::Int64(b.len() as i64)),
            Value::TsVector(v) => Ok(Value::Int64(v.len() as i64)),
            other => Ok(Value::Int64(other.to_pg_text().chars().count() as i64)),
        },
        "octet_length" => match eval_arg(args, 0, env)? {
            Value::Null => Ok(Value::Null),
            Value::Text(s) => Ok(Value::Int64(s.len() as i64)),
            Value::Bytea(b) => Ok(Value::Int64(b.len() as i64)),
            other => Ok(Value::Int64(other.to_pg_text().len() as i64)),
        },
        "trim" | "btrim" | "ltrim" | "rtrim" => {
            let s = eval_arg(args, 0, env)?;
            let set = match args.get(1) {
                Some(a) => eval_expr(a, env)?,
                None => Value::Text(" ".into()),
            };
            if s.is_null() || set.is_null() {
                return Ok(Value::Null);
            }
            let set: Vec<char> = set.to_pg_text().chars().collect();
            let s = s.to_pg_text();
            let mut out = s.as_str();
            if fname != "rtrim" {
                out = out.trim_start_matches(&set[..]);
            }
            if fname != "ltrim" {
                out = out.trim_end_matches(&set[..]);
            }
            Ok(Value::Text(out.to_string()))
        }
        "concat" => eval_concat(args, env),
        "concat_ws" => eval_concat_ws(args, env),
        "replace" => eval_replace(args, env),
        "repeat" | "lpad" | "rpad" => eval_padding(&fname, args, env),
        "overlay" => helpers::overlay(&eval_args(args, env)?),
        "get_byte" => eval_get_byte(args, env),
        "set_byte" => eval_set_byte(args, env),
        "int2shl" | "int2shr" | "int4shl" | "int4shr" | "int8shl" | "int8shr" => {
            helpers::shift(&fname, eval_arg(args, 0, env)?, eval_arg(args, 1, env)?)
        }
        "substring" | "substr" => {
            let s = eval_arg(args, 0, env)?;
            let from = eval_arg(args, 1, env)?;
            let len = match args.get(2) {
                Some(a) => Some(eval_expr(a, env)?),
                None => None,
            };
            if s.is_null() || from.is_null() || len.as_ref().is_some_and(Value::is_null) {
                return Ok(Value::Null);
            }
            if let (Value::Text(pattern), None) = (&from, &len) {
                let found = crate::regex::first_match(&s.to_pg_text(), pattern)?;
                return Ok(found.map_or(Value::Null, Value::Text));
            }
            // Positions before the first character count towards the length.
            let start = from.as_i64()?.unwrap_or(1);
            let end = match len.map(|l| l.as_i64()).transpose()?.flatten() {
                Some(n) if n < 0 => {
                    return Err(SqlError::Pg {
                        code: "22011",
                        message: "negative substring length not allowed".into(),
                    });
                }
                Some(n) => start.saturating_add(n),
                None => i64::MAX,
            };
            let skip = usize::try_from(start.max(1) - 1).unwrap_or(usize::MAX);
            let take = usize::try_from(end.saturating_sub(start.max(1))).unwrap_or(0);
            Ok(match s {
                Value::Bytea(b) => Value::Bytea(b.into_iter().skip(skip).take(take).collect()),
                s => Value::Text(s.to_pg_text().chars().skip(skip).take(take).collect()),
            })
        }
        "left" | "right" => {
            let s = eval_arg(args, 0, env)?;
            let Some(n) = eval_arg(args, 1, env)?.as_i64()? else {
                return Ok(Value::Null);
            };
            Ok(map_text(s, |s| {
                let len = s.chars().count();
                let n_abs = usize::try_from(n.unsigned_abs()).unwrap_or(usize::MAX);
                // A negative `n` keeps all but the last (or first) characters.
                let keep = if n < 0 {
                    len.saturating_sub(n_abs)
                } else {
                    n_abs.min(len)
                };
                let skip = if fname == "left" { 0 } else { len - keep };
                s.chars().skip(skip).take(keep).collect()
            }))
        }
        "json_to_record" | "jsonb_to_record" | "json_to_recordset" | "jsonb_to_recordset" => {
            Err(SqlError::syntax(
                "a column definition list is required for functions returning \"record\"",
            ))
        }
        "unnest"
        | "generate_series"
        | "jsonb_array_elements"
        | "jsonb_array_elements_text"
        | "json_array_elements"
        | "json_array_elements_text"
        | "jsonb_each"
        | "jsonb_each_text"
        | "json_each"
        | "json_each_text"
        | "jsonb_object_keys"
        | "json_object_keys"
        | "jsonb_path_query"
        | "json_populate_record"
        | "jsonb_populate_record"
        | "json_populate_recordset"
        | "jsonb_populate_recordset"
        | "regexp_matches"
        | "regexp_split_to_table"
        | "string_to_table" => Err(srf_not_allowed()),
        "normalize" => eval_normalize(args, env),
        "starts_with" => eval_starts_with(args, env),
        "hashtext" | "hashtextextended" => eval_hashtext(&fname, args, env),
        "array_fill" => eval_array_fill(args, env),
        "jsonb_path_exists"
        | "jsonb_path_match"
        | "jsonb_path_query_array"
        | "jsonb_path_query_first" => eval_jsonb_path_scalar(&fname, args, env),
        "regexp_match" => eval_regexp_match(args, env),
        "regexp_split_to_array" => eval_regexp_split_to_array(args, env),
        "regexp_replace" => {
            let args = (args.iter().map(|a| eval_expr(a, env))).collect::<SqlResult<Vec<_>>>()?;
            regexp_replace(&args)
        }
        "md5" => Ok(match eval_arg(args, 0, env)? {
            Value::Null => Value::Null,
            Value::Bytea(data) => Value::Text(extensions::md5_hex(&data)),
            other => Value::Text(extensions::md5_hex(other.to_pg_text().as_bytes())),
        }),
        "split_part" => {
            let s = eval_arg(args, 0, env)?;
            let delim = eval_arg(args, 1, env)?;
            let field = eval_arg(args, 2, env)?.as_i64()?;
            let (false, false, Some(field)) = (s.is_null(), delim.is_null(), field) else {
                return Ok(Value::Null);
            };
            if field == 0 {
                return Err(SqlError::Pg {
                    code: "22023",
                    message: "field position must not be zero".into(),
                });
            }
            let text = s.to_pg_text();
            let sep = delim.to_pg_text();
            let parts: Vec<&str> = if sep.is_empty() {
                vec![&text]
            } else {
                text.split(&sep).collect()
            };
            let at = usize::try_from(field.unsigned_abs() - 1).unwrap_or(usize::MAX);
            let part = if field > 0 {
                parts.get(at)
            } else {
                parts.iter().rev().nth(at)
            };
            Ok(Value::Text(part.map_or(String::new(), |p| p.to_string())))
        }
        "abs" => match eval_arg(args, 0, env)? {
            Value::Null => Ok(Value::Null),
            Value::Int64(i) => (i.checked_abs().map(Value::Int64)).ok_or_else(int_range),
            Value::Numeric(n) => Ok(Value::Numeric(n.abs())),
            Value::Float64(f) => Ok(Value::Float64(f.abs())),
            other => Ok(Value::Float64(other.as_f64()?.unwrap_or(0.0).abs())),
        },
        "round" | "trunc" => {
            let v = eval_arg(args, 0, env)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            let digits = match args.get(1) {
                None => None,
                Some(digits) => match eval_expr(digits, env)?.as_i64()? {
                    Some(n) => {
                        Some(i32::try_from(n).map_err(|_| SqlError::out_of_range("integer"))?)
                    }
                    None => return Ok(Value::Null),
                },
            };
            match (v, digits) {
                (v, None) if !matches!(v, Value::Numeric(_)) => {
                    let f = v.as_f64()?.unwrap_or_default();
                    // Ties go to the even neighbour.
                    let whole = if fname == "round" {
                        f.round_ties_even()
                    } else {
                        f.trunc()
                    };
                    Ok(Value::Float64(whole))
                }
                (v, digits) => {
                    let n = v.as_numeric()?.unwrap_or_else(PgNumeric::zero);
                    let digits = digits.unwrap_or(0);
                    Ok(match v {
                        _ if fname == "round" => Value::Numeric(n.round(digits)?),
                        Value::Float64(_) => Value::Float64(n.trunc(digits)?.to_f64()),
                        _ => Value::Numeric(n.trunc(digits)?),
                    })
                }
            }
        }
        "ceil" | "ceiling" => match eval_arg(args, 0, env)? {
            Value::Null => Ok(Value::Null),
            Value::Numeric(n) => n.ceil().map(Value::Numeric),
            v => Ok(Value::Float64(v.as_f64()?.unwrap().ceil())),
        },
        "floor" => match eval_arg(args, 0, env)? {
            Value::Null => Ok(Value::Null),
            Value::Numeric(n) => n.floor().map(Value::Numeric),
            v => Ok(Value::Float64(v.as_f64()?.unwrap().floor())),
        },
        "sqrt" => match eval_arg(args, 0, env)? {
            Value::Null => Ok(Value::Null),
            v => {
                let f = v.as_f64()?.unwrap();
                if f < 0.0 {
                    return Err(SqlError::Pg {
                        code: "2201F",
                        message: "cannot take square root of a negative number".into(),
                    });
                }
                Ok(Value::Float64(f.sqrt()))
            }
        },
        "log" => eval_log(args, env),
        "power" | "pow" => {
            let a = eval_arg(args, 0, env)?;
            let b = eval_arg(args, 1, env)?;
            if a.is_null() || b.is_null() {
                return Ok(Value::Null);
            }
            let (a, b) = (a.as_f64()?.unwrap(), b.as_f64()?.unwrap());
            let undefined = match (a, b) {
                (0.0, b) if b < 0.0 => Some("zero raised to a negative power is undefined"),
                (a, b) if a < 0.0 && a.is_finite() && b.is_finite() && b.fract() != 0.0 => {
                    Some("a negative number raised to a non-integer power yields a complex result")
                }
                _ => None,
            };
            if let Some(message) = undefined {
                return Err(SqlError::Pg {
                    code: "2201F",
                    message: message.into(),
                });
            }
            let out = a.powf(b);
            if out.is_infinite() && a.is_finite() && b.is_finite() {
                return Err(SqlError::float_range("overflow"));
            }
            if out == 0.0 && a != 0.0 && a.is_finite() && b.is_finite() {
                return Err(SqlError::float_range("underflow"));
            }
            Ok(Value::Float64(out))
        }
        "greatest" => {
            let mut best: Option<Value> = None;
            for a in args {
                let v = eval_expr(a, env)?;
                if !v.is_null() && (best.is_none() || v > *best.as_ref().unwrap()) {
                    best = Some(v);
                }
            }
            Ok(best.unwrap_or(Value::Null))
        }
        "least" => {
            let mut best: Option<Value> = None;
            for a in args {
                let v = eval_expr(a, env)?;
                if !v.is_null() && (best.is_none() || v < *best.as_ref().unwrap()) {
                    best = Some(v);
                }
            }
            Ok(best.unwrap_or(Value::Null))
        }
        "pg_type_is_visible"
        | "pg_function_is_visible"
        | "pg_collation_is_visible"
        | "has_schema_privilege"
        | "has_table_privilege"
        | "has_database_privilege"
        | "has_sequence_privilege"
        | "has_function_privilege" => Ok(Value::Bool(true)),
        "pg_blocking_pids"
        | "pg_has_role"
        | "has_any_column_privilege"
        | "has_parameter_privilege"
        | "_pg_truetypid"
        | "_pg_truetypmod"
        | "_pg_char_max_length"
        | "format"
        | "jsonb_set"
        | "format_type"
        | "pg_get_expr" => eval_catalog_and_format_function(&fname, args, env),
        "quote_ident" => {
            let v = eval_arg(args, 0, env)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            Ok(Value::Text(pg_quote_ident(&v.to_pg_text())))
        }
        "quote_literal" | "quote_nullable" => {
            let v = eval_arg(args, 0, env)?;
            Ok(match v.is_null() {
                true if fname == "quote_nullable" => Value::Text("NULL".into()),
                true => Value::Null,
                false => Value::Text(quote_literal(&v.to_pg_text())),
            })
        }
        "timezone" => at_time_zone(&eval_arg(args, 0, env)?, eval_arg(args, 1, env)?),
        "shobj_description" => Ok(Value::Null),
        "pg_partition_ancestors" => {
            let v = eval_arg(args, 0, env)?;
            Ok(v)
        }
        // Kvist has no rules, partitions and privileges.
        "pg_get_statisticsobjdef_columns"
        | "pg_get_ruledef"
        | "pg_get_partkeydef"
        | "acldefault" => Ok(Value::Null),
        "pg_relation_is_publishable" => Ok(Value::Bool(false)),
        "array_upper" | "array_lower" | "array_length" | "generate_subscripts" => {
            eval_array_meta_function(&fname, args, env)
        }
        "cardinality" => match &*eval_arg_ref(args, 0, env)? {
            Value::Array(items) => Ok(Value::Int64(count_items(items))),
            Value::Null => Ok(Value::Null),
            _ => Err(SqlError::invalid_value("expected array in cardinality")),
        },
        "txid_current" | "pg_current_xact_id" => {
            crate::interrupt::before_side_effect("txid_current")?;
            count_volatile_call();
            Ok(Value::Int64(1))
        }
        "__kvist_enum_rank" | "__kvist_enum_label" => {
            let value = eval_arg(args, 0, env)?;
            let Some(Expr::Literal(labels)) = args.get(1) else {
                return Err(SqlError::invalid_value("expected the labels of an enum"));
            };
            swap_enum_value(value, labels, &|| eval_arg(args, 2, env))
        }
        "__kvist_distinct_from" => {
            let a = eval_arg(args, 0, env)?;
            let b = eval_arg(args, 1, env)?;
            let eq = match (&a, &b) {
                (Value::Null, Value::Null) => true,
                (Value::Null, _) | (_, Value::Null) => false,
                _ => a.cmp_sql(&b) == Some(Ordering::Equal),
            };
            Ok(Value::Bool(!eq))
        }
        "__kvist_not_distinct_from" => {
            let a = eval_arg(args, 0, env)?;
            let b = eval_arg(args, 1, env)?;
            let eq = match (&a, &b) {
                (Value::Null, Value::Null) => true,
                (Value::Null, _) | (_, Value::Null) => false,
                _ => a.cmp_sql(&b) == Some(Ordering::Equal),
            };
            Ok(Value::Bool(eq))
        }
        "strpos" | "position" => match (eval_arg(args, 0, env)?, eval_arg(args, 1, env)?) {
            (Value::Null, _) | (_, Value::Null) => Ok(Value::Null),
            (text, part) => {
                let text = text.to_pg_text();
                let at = text.find(&part.to_pg_text());
                Ok(Value::Int64(
                    at.map_or(0, |at| text[..at].chars().count() as i64 + 1),
                ))
            }
        },
        "__kvist_jsonpath" | "__kvist_like_escape" | "__kvist_similar_to" => {
            eval_pattern_and_jsonpath_function(&fname, args, env)
        }
        "__kvist_jsonpath_array" => {
            let v = eval_arg(args, 0, env)?;
            check_jsonpath_array_value(v)
        }
        "__kvist_row" => eval_row(args, env),
        "__kvist_compare_rows" => eval_compare_rows(args, env),
        "__kvist_slice" => {
            let array = eval_arg(args, 0, env)?;
            let (from, to) = (
                eval_arg(args, 1, env)?.as_i64()?,
                eval_arg(args, 2, env)?.as_i64()?,
            );
            match (array, from, to) {
                (Value::Array(items), Some(from), Some(to)) => {
                    if items.iter().any(|v| matches!(v, Value::Array(_))) {
                        return Err(SqlError::feature_not_supported(
                            "slices of arrays with several dimensions",
                        ));
                    }
                    let first = usize::try_from(from.max(1) - 1).unwrap_or(usize::MAX);
                    let last = usize::try_from(to.max(0))
                        .unwrap_or(usize::MAX)
                        .min(items.len());
                    Ok(Value::Array(
                        items.get(first..last).unwrap_or_default().to_vec(),
                    ))
                }
                _ => Ok(Value::Null),
            }
        }
        "array_position" => {
            let arr = eval_arg_ref(args, 0, env)?;
            let needle = eval_arg(args, 1, env)?;
            match &*arr {
                Value::Array(items) => {
                    for (i, it) in items.iter().enumerate() {
                        if it == &needle {
                            return Ok(Value::Int64((i + 1) as i64));
                        }
                    }
                    Ok(Value::Null)
                }
                _ => Ok(Value::Null),
            }
        }
        "array_append" => {
            let mut arr = match eval_arg(args, 0, env)? {
                Value::Array(a) => a,
                Value::Null => Vec::new(),
                other => vec![other],
            };
            arr.push(eval_arg(args, 1, env)?);
            Value::array(arr)
        }
        "array_prepend" => {
            let elem = eval_arg(args, 0, env)?;
            let mut arr = match eval_arg(args, 1, env)? {
                Value::Array(a) => a,
                Value::Null => Vec::new(),
                other => vec![other],
            };
            arr.insert(0, elem);
            Value::array(arr)
        }
        "array_cat" => {
            let (a, b) = (eval_arg(args, 0, env)?, eval_arg(args, 1, env)?);
            if a.is_null() || b.is_null() {
                return Ok(if a.is_null() { b } else { a });
            }
            eval_binary(BinaryOp::Concat, a, b)
        }
        "string_to_array" => {
            let s = eval_arg(args, 0, env)?;
            let delim = eval_arg(args, 1, env)?;
            let null_text = match args.get(2) {
                Some(a) => eval_expr(a, env)?,
                None => Value::Null,
            };
            if s.is_null() {
                return Ok(Value::Null);
            }
            let text = s.to_pg_text();
            let delim = (!delim.is_null()).then(|| delim.to_pg_text());
            let parts: Vec<String> = match delim {
                _ if text.is_empty() => Vec::new(),
                None => text.chars().map(String::from).collect(),
                Some(d) if d.is_empty() => vec![text],
                Some(d) => text.split(&d).map(String::from).collect(),
            };
            let item = |p| match &null_text {
                Value::Text(n) if *n == p => Value::Null,
                _ => Value::Text(p),
            };
            Ok(Value::Array(parts.into_iter().map(item).collect()))
        }
        "jsonb_build_array" | "json_build_array" => {
            let mut arr = Vec::with_capacity(args.len());
            for a in args {
                arr.push(value_to_json(eval_expr(a, env)?));
            }
            Value::jsonb(serde_json::Value::Array(arr))
        }
        "to_json" | "to_jsonb" | "row_to_json" => {
            let a0 = args
                .first()
                .ok_or_else(|| SqlError::syntax("to_jsonb/row_to_json requires 1 argument"))?;
            let v = eval_expr(a0, env)?;
            if v.is_null() {
                Ok(Value::Null)
            } else {
                Value::jsonb(value_to_json(v))
            }
        }
        "jsonb_typeof" | "json_typeof" => {
            let v = eval_arg(args, 0, env)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            let Value::Jsonb(j) = v.cast_to(&DataType::Jsonb)? else {
                return Ok(Value::Null);
            };
            let t = match json_number::kind(&j) {
                Kind::Object => "object",
                Kind::Array => "array",
                Kind::String => "string",
                Kind::Number => "number",
                Kind::Bool => "boolean",
                Kind::Null => "null",
            };
            Ok(Value::Text(t.into()))
        }
        "jsonb_array_length" | "json_array_length" => {
            let v = eval_arg(args, 0, env)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            let Value::Jsonb(j) = v.cast_to(&DataType::Jsonb)? else {
                return Ok(Value::Null);
            };
            match j {
                serde_json::Value::Array(a) => Ok(Value::Int64(a.len() as i64)),
                _ => Err(SqlError::Pg {
                    code: "22023",
                    message: "cannot get array length of a non-array".into(),
                }),
            }
        }
        "jsonb_strip_nulls" | "json_strip_nulls" => {
            let v = eval_arg(args, 0, env)?;
            if v.is_null() {
                return Ok(Value::Null);
            }
            let Value::Jsonb(j) = v.cast_to(&DataType::Jsonb)? else {
                return Ok(Value::Null);
            };
            let in_arrays = match args.get(1) {
                Some(a) => match eval_expr(a, env)?.as_bool()? {
                    Some(b) => b,
                    None => return Ok(Value::Null),
                },
                None => false,
            };
            Ok(Value::Jsonb(strip_json_nulls(j, in_arrays)))
        }
        "jsonb_extract_path"
        | "json_extract_path"
        | "jsonb_extract_path_text"
        | "json_extract_path_text" => {
            let base = eval_arg(args, 0, env)?;
            let mut path = Vec::with_capacity(args.len());
            for a in args.iter().skip(1) {
                let step = eval_expr(a, env)?;
                if step.is_null() {
                    return Ok(Value::Null);
                }
                path.push(step.to_pg_text());
            }
            let Value::Jsonb(j) = base.cast_to(&DataType::Jsonb)? else {
                return Ok(Value::Null);
            };
            Ok(match jsonb_path(j, &path) {
                None => Value::Null,
                Some(j) if fname.ends_with("_text") => jsonb_as_text(j),
                Some(j) => Value::Jsonb(j),
            })
        }
        "date_trunc" => {
            let field = eval_arg(args, 0, env)?;
            let v = eval_arg(args, 1, env)?;
            if field.is_null() || v.is_null() {
                return Ok(Value::Null);
            }
            let field = field.to_pg_text();
            if let Some(zone) = args.get(2) {
                let zone = eval_expr(zone, env)?;
                if zone.is_null() {
                    return Ok(Value::Null);
                }
                return crate::datetime::date_trunc(&field, &v, Some(&zone));
            }
            crate::datetime::date_trunc(&field, &v, None)
        }
        "array_to_string" => {
            let v = eval_arg(args, 0, env)?;
            let delim = eval_arg(args, 1, env)?;
            let null_text = match args.get(2) {
                Some(a) => eval_expr(a, env)?,
                None => Value::Null,
            };
            if delim.is_null() {
                return Ok(Value::Null);
            }
            match v {
                Value::Array(items) => {
                    let parts: Vec<String> = flat_items(&items)
                        .into_iter()
                        .map(|x| if x.is_null() { &null_text } else { x })
                        .filter(|x| !x.is_null())
                        .map(Value::to_pg_text)
                        .collect();
                    helpers::join_texts(&parts, &delim.to_pg_text())
                }
                Value::Null => Ok(Value::Null),
                other => Ok(Value::Text(other.to_pg_text())),
            }
        }
        "jsonb_build_object" | "json_build_object" => {
            if !args.len().is_multiple_of(2) {
                return Err(SqlError::Pg {
                    code: "22023",
                    message: "argument list must have even number of elements".into(),
                });
            }
            let mut map = serde_json::Map::new();
            for (i, pair) in args.as_chunks::<2>().0.iter().enumerate() {
                let bad_key = |message: String| {
                    Err(SqlError::Pg {
                        code: "22023",
                        message,
                    })
                };
                let k = match eval_expr(&pair[0], env)? {
                    Value::Null => {
                        return bad_key(format!("argument {}: key must not be null", i * 2 + 1));
                    }
                    Value::Array(_) | Value::Jsonb(_) | Value::Row(_) => {
                        let problem = "key value must be scalar, not array, composite, or json";
                        return bad_key(problem.into());
                    }
                    // `true`, not `t`.
                    Value::Bool(b) => b.to_string(),
                    k => k.to_pg_text(),
                };
                map.insert(k, value_to_json(eval_expr(&pair[1], env)?));
            }
            Value::jsonb(serde_json::Value::Object(map))
        }
        "rrf_score" => {
            // Reciprocal Rank Fusion: `rrf_score(rank_a, rank_b [, k=60])`
            let k = if let Some(a2) = args.get(2) {
                eval_expr(a2, env)?.as_f64()?.unwrap_or(60.0)
            } else {
                60.0
            };
            let mut sum = 0.0f64;
            for a in args.iter().take(2) {
                if let Some(rank) = eval_expr(a, env)?.as_f64()?
                    && rank > 0.0
                {
                    sum += 1.0 / (k + rank);
                }
            }
            Ok(Value::Float64(sum))
        }
        "bm25_score" => {
            let doc = eval_arg(args, 0, env)?;
            let q = eval_arg(args, 1, env)?;
            if doc.is_null() || q.is_null() {
                return Ok(Value::Float64(0.0));
            }
            Ok(Value::Float64(inline_bm25_score(
                &doc.to_pg_text(),
                &q.to_pg_text(),
            )))
        }
        "fts_match" => {
            let doc = eval_arg(args, 0, env)?;
            let q = eval_arg(args, 1, env)?;
            if doc.is_null() || q.is_null() {
                return Ok(Value::Bool(false));
            }
            Ok(Value::Bool(
                inline_bm25_score(&doc.to_pg_text(), &q.to_pg_text()) > 0.0,
            ))
        }
        "random" => {
            crate::interrupt::before_side_effect("random")?;
            count_volatile_call();
            use std::sync::atomic::{AtomicU64, Ordering};
            static SEED: AtomicU64 = AtomicU64::new(0x9e37_79b9_7f4a_7c15);
            let prev = SEED.fetch_add(0x6c62_272e_07bb_0142, Ordering::Relaxed);
            let mut z = prev.wrapping_add(Utc::now().timestamp_nanos_opt().unwrap_or(0) as u64);
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^= z >> 31;
            let f = ((z >> 11) as f64) / ((1u64 << 53) as f64);
            Ok(Value::Float64(f))
        }
        "date_part" | "extract" => {
            let field = eval_arg(args, 0, env)?;
            let v = eval_arg(args, 1, env)?;
            if field.is_null() {
                return Ok(Value::Null);
            }
            let out = crate::datetime::extract(&field.to_pg_text(), &v)?;
            Ok(match out {
                None => Value::Null,
                Some(n) if fname == "date_part" => Value::Float64(n.to_f64()),
                Some(n) => Value::Numeric(n),
            })
        }
        other => {
            if tsearch::functions::result_type(other).is_some() {
                let args: SqlResult<Vec<Value>> = args.iter().map(|a| eval_expr(a, env)).collect();
                if let Some(result) = tsearch::functions::call(other, &args?) {
                    return result;
                }
            }
            type Call = fn(&str, &[Value]) -> SqlResult<Value>;
            let call: Option<Call> = if crate::extensions::result_type(other).is_some() {
                Some(crate::extensions::call)
            } else if crate::geo::functions::is_function(other) {
                Some(crate::geo::functions::call)
            } else if crate::encoding::result_type(other).is_some() {
                Some(crate::encoding::call)
            } else if crate::net::is_function(other) {
                Some(crate::net::call)
            } else if crate::scalar::is_function(other) && !crate::executor::is_agg_name(other) {
                Some(crate::scalar::call)
            } else {
                None
            };
            if let Some(call) = call {
                let args: SqlResult<Vec<Value>> = args.iter().map(|a| eval_expr(a, env)).collect();
                return call(other, &args?);
            }
            if crate::executor::is_agg_name(other) {
                // Aggregates are computed before anything else is, except for conditions.
                return Err(SqlError::Pg {
                    code: "42803",
                    message: "aggregate functions are not allowed in WHERE".into(),
                });
            }
            Err(SqlError::Pg {
                code: "42883",
                message: format!("function {other}() does not exist"),
            })
        }
    }
}

const MAX_ARRAY_FILL_ELEMENTS: usize = 1_000_000;
const MAX_ARRAY_FILL_BYTES: usize = 16 * 1024 * 1024;
const MAX_ARRAY_FILL_DIMS: usize = 6;

#[inline(never)]
fn eval_normalize(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    use unicode_normalization::UnicodeNormalization;

    let vals: Vec<Value> = args
        .iter()
        .map(|a| eval_expr(a, env))
        .collect::<SqlResult<_>>()?;
    let (input, form) = match vals.as_slice() {
        [input] => (input, None),
        [input, form] => (input, Some(form)),
        _ => return Err(extensions::undefined_function("normalize", &vals)),
    };
    if input.is_null() || form.is_some_and(Value::is_null) {
        return Ok(Value::Null);
    }
    let Value::Text(text) = input else {
        return Err(extensions::undefined_function("normalize", &vals));
    };
    let form_name = match form {
        None => "NFC",
        Some(Value::Text(f)) => f.as_str(),
        Some(_) => return Err(extensions::undefined_function("normalize", &vals)),
    };
    let normalized = match form_name.to_ascii_uppercase().as_str() {
        "NFC" => text.nfc().collect::<String>(),
        "NFD" => text.nfd().collect::<String>(),
        "NFKC" => text.nfkc().collect::<String>(),
        "NFKD" => text.nfkd().collect::<String>(),
        _ => {
            return Err(SqlError::Pg {
                code: "22023",
                message: format!("invalid normalization form: \"{form_name}\""),
            });
        }
    };
    Ok(Value::Text(normalized))
}

#[inline(never)]
fn eval_starts_with(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let vals: Vec<Value> = args
        .iter()
        .map(|a| eval_expr(a, env))
        .collect::<SqlResult<_>>()?;
    let [string, prefix] = vals.as_slice() else {
        return Err(extensions::undefined_function("starts_with", &vals));
    };
    if string.is_null() || prefix.is_null() {
        return Ok(Value::Null);
    }
    match (string, prefix) {
        (Value::Text(s), Value::Text(p)) => Ok(Value::Bool(s.starts_with(p.as_str()))),
        _ => Err(extensions::undefined_function("starts_with", &vals)),
    }
}

#[inline(never)]
fn eval_hashtext(fname: &str, args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    use sha2::{Digest, Sha256};

    let digest_with_seed = |s: &str, seed: i64| -> [u8; 8] {
        let digest = if seed == 0 {
            Sha256::digest(s.as_bytes())
        } else {
            let mut hasher = Sha256::new();
            hasher.update(seed.to_le_bytes());
            hasher.update(s.as_bytes());
            hasher.finalize()
        };
        [
            digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
        ]
    };

    let vals: Vec<Value> = args
        .iter()
        .map(|a| eval_expr(a, env))
        .collect::<SqlResult<_>>()?;
    match (fname, vals.as_slice()) {
        ("hashtext", [Value::Null]) => Ok(Value::Null),
        ("hashtext", [Value::Text(s)]) => {
            let bytes = digest_with_seed(s, 0);
            let hash = i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            Ok(Value::Int64(i64::from(hash)))
        }
        ("hashtextextended", [Value::Null, _] | [_, Value::Null]) => Ok(Value::Null),
        ("hashtextextended", [Value::Text(s), seed_val]) => {
            let seed = match seed_val {
                Value::Int64(n) => *n,
                Value::Text(_) => match seed_val.cast_to(&DataType::Int8)? {
                    Value::Int64(n) => n,
                    _ => return Err(extensions::undefined_function(fname, &vals)),
                },
                _ => return Err(extensions::undefined_function(fname, &vals)),
            };
            let bytes = digest_with_seed(s, seed);
            Ok(Value::Int64(i64::from_le_bytes(bytes)))
        }
        _ => Err(extensions::undefined_function(fname, &vals)),
    }
}

#[inline(never)]
fn eval_array_fill(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let vals: Vec<Value> = args
        .iter()
        .map(|a| eval_expr(a, env))
        .collect::<SqlResult<_>>()?;
    let (val, dims_val, lower_val) = match vals.as_slice() {
        [val, dims] => (val, dims, None),
        [val, dims, lower] => (val, dims, Some(lower)),
        _ => return Err(extensions::undefined_function("array_fill", &vals)),
    };
    if matches!(val, Value::Array(_)) {
        return Err(SqlError::Pg {
            code: "42704",
            message: format!(
                "could not find array type for data type {}",
                val.data_type().pg_display_name()
            ),
        });
    }

    let parse_int_array = |v: &Value, label: &str| -> SqlResult<Vec<i32>> {
        if v.is_null() {
            return Err(SqlError::Pg {
                code: "2202E",
                message: "dimension array or low bound array cannot be null".into(),
            });
        }
        let items = match v {
            Value::Array(items) => items.clone(),
            Value::Text(_) => match v.cast_to(&DataType::Array(Box::new(DataType::Int4)))? {
                Value::Array(items) => items,
                _ => return Err(extensions::undefined_function("array_fill", &vals)),
            },
            _ => return Err(extensions::undefined_function("array_fill", &vals)),
        };
        if items.iter().any(|it| matches!(it, Value::Array(_))) {
            return Err(SqlError::Pg {
                code: "2202E",
                message: "wrong number of array subscripts".into(),
            });
        }
        let mut out = Vec::with_capacity(items.len());
        for it in &items {
            if it.is_null() {
                return Err(SqlError::Pg {
                    code: "2202E",
                    message: format!("{label} values cannot be null"),
                });
            }
            let Value::Int64(n) = it.cast_to(&DataType::Int4)? else {
                return Err(extensions::undefined_function("array_fill", &vals));
            };
            out.push(n as i32);
        }
        Ok(out)
    };

    let dims = parse_int_array(dims_val, "dimension")?;
    if dims.len() > MAX_ARRAY_FILL_DIMS {
        return Err(SqlError::Pg {
            code: "54000",
            message: format!(
                "number of array dimensions exceeds the maximum allowed ({MAX_ARRAY_FILL_DIMS})"
            ),
        });
    }
    for &d in &dims {
        if d < 0 {
            return Err(SqlError::Pg {
                code: "2202E",
                message: format!("dimension value cannot be negative: {d}"),
            });
        }
    }
    if let Some(lv) = lower_val {
        let lowers = parse_int_array(lv, "lower bound")?;
        if lowers.len() != dims.len() {
            return Err(SqlError::Pg {
                code: "2202E",
                message: "wrong number of array subscripts".into(),
            });
        }
        for (&lb, &d) in lowers.iter().zip(&dims) {
            if d > 0 && i64::from(lb) + i64::from(d) - 1 > i64::from(i32::MAX) {
                return Err(SqlError::Pg {
                    code: "2202E",
                    message: "array upper bound exceeds the maximum allowed".into(),
                });
            }
        }
    }

    if dims.is_empty() || dims.contains(&0) {
        return Ok(Value::Array(Vec::new()));
    }

    let mut total: usize = 1;
    for &d in &dims {
        total = total
            .checked_mul(d as usize)
            .filter(|&n| n <= MAX_ARRAY_FILL_ELEMENTS)
            .ok_or_else(|| SqlError::Pg {
                code: "54000",
                message: "array size exceeds the maximum allowed".into(),
            })?;
    }
    let elem_bytes = estimate_value_bytes(val).max(16);
    if total
        .checked_mul(elem_bytes)
        .is_none_or(|bytes| bytes > MAX_ARRAY_FILL_BYTES)
    {
        return Err(SqlError::Pg {
            code: "54000",
            message: "array size exceeds the maximum allowed".into(),
        });
    }
    if total > 1_024 || total.saturating_mul(elem_bytes) > 64 * 1024 {
        kvist_store::check_blocking_allowed("array_fill")?;
    }

    let mut current = val.clone();
    for &d in dims.iter().rev() {
        current = Value::Array(vec![current; d as usize]);
    }
    Ok(current)
}

fn estimate_value_bytes(v: &Value) -> usize {
    match v {
        Value::Text(s) => s.len(),
        Value::Bytea(b) => b.len(),
        Value::Jsonb(j) => j.to_string().len(),
        Value::Vector(v) => v.len() * 4,
        Value::TsVector(ts) => ts.lexemes().iter().map(|l| l.word.len() + 16).sum(),
        _ => 16,
    }
}

#[inline(never)]
pub(crate) fn check_jsonpath_array_value(v: Value) -> SqlResult<Value> {
    fn check_items(items: &[Value]) -> SqlResult<()> {
        for item in items {
            match item {
                Value::Null => {}
                Value::Text(s) => crate::jsonpath::check(s)?,
                Value::Array(nested) => check_items(nested)?,
                other => {
                    return Err(SqlError::Pg {
                        code: "42846",
                        message: format!(
                            "cannot cast type {}[] to jsonpath[]",
                            other.data_type().pg_display_name()
                        ),
                    });
                }
            }
        }
        Ok(())
    }
    match v {
        Value::Null => Ok(Value::Null),
        Value::Text(_) => {
            let arr = v.into_type(&DataType::Array(Box::new(DataType::Text)))?;
            if let Value::Array(ref items) = arr {
                check_items(items)?;
            }
            Ok(arr)
        }
        Value::Array(items) => {
            check_items(&items)?;
            Ok(Value::Array(items))
        }
        other => Err(SqlError::Pg {
            code: "42846",
            message: format!(
                "cannot cast type {} to jsonpath[]",
                other.data_type().pg_display_name()
            ),
        }),
    }
}

#[inline(never)]
fn eval_jsonb_path_scalar(fname: &str, args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let vals: Vec<Value> = args
        .iter()
        .map(|a| eval_expr(a, env))
        .collect::<SqlResult<_>>()?;
    if fname == "jsonb_path_match" {
        return crate::jsonpath::eval_jsonb_path_match(&vals);
    }
    let Some(items) = crate::jsonpath::eval_jsonb_path(fname, &vals)? else {
        return Ok(Value::Null);
    };
    if fname == "jsonb_path_exists" {
        Ok(Value::Bool(!items.is_empty()))
    } else if fname == "jsonb_path_query_array" {
        Value::jsonb(serde_json::Value::Array(items))
    } else {
        Ok(items
            .into_iter()
            .next()
            .map(Value::Jsonb)
            .unwrap_or(Value::Null))
    }
}

fn strip_json_nulls(v: serde_json::Value, in_arrays: bool) -> serde_json::Value {
    match v {
        serde_json::Value::Object(m) => {
            let mut out = serde_json::Map::new();
            for (k, val) in m {
                if !val.is_null() {
                    out.insert(k, strip_json_nulls(val, in_arrays));
                }
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(a) => {
            let kept = a.into_iter().filter(|v| !(in_arrays && v.is_null()));
            serde_json::Value::Array(kept.map(|v| strip_json_nulls(v, in_arrays)).collect())
        }
        other => other,
    }
}

fn eval_arg(args: &[Expr], idx: usize, env: &RowEnv<'_>) -> SqlResult<Value> {
    let e = args.get(idx).ok_or_else(|| {
        SqlError::syntax(format!("missing argument {} in function call", idx + 1))
    })?;
    eval_expr(e, env)
}

fn eval_arg_ref<'a>(args: &'a [Expr], idx: usize, env: &RowEnv<'a>) -> SqlResult<Cow<'a, Value>> {
    match args.get(idx) {
        Some(arg) => eval_ref(arg, env),
        None => eval_arg(args, idx, env).map(Cow::Owned),
    }
}

fn eval_args(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Vec<Value>> {
    args.iter().map(|a| eval_expr(a, env)).collect()
}

/// `num_nulls` or `num_nonnulls`. With `VARIADIC array` these count its elements, but without an
/// array there is nothing to count.
#[inline(never)]
fn count_nulls(name: &str, args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    if args.is_empty() {
        return Err(SqlError::Pg {
            code: "42883",
            message: format!("function {name}() does not exist"),
        });
    }
    if let [
        Expr::Function {
            name: marker, args, ..
        },
    ] = args
        && marker == VARIADIC_ARG
        && eval_arg(args, 0, env)?.is_null()
    {
        return Ok(Value::Null);
    }
    let elements = spread(args, env)?;
    let values = eval_args(elements.as_deref().unwrap_or(args), env)?;
    let count = |nulls: bool| values.iter().filter(|v| v.is_null() == nulls).count();
    Ok(Value::Int64(count(name == "num_nulls") as i64))
}

/// The arguments if the last one is `VARIADIC array`, whose elements are arguments themselves.
#[inline(never)]
fn spread(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Option<Vec<Expr>>> {
    let is =
        |arg: &Expr, marker: &str| matches!(arg, Expr::Function { name, .. } if name == marker);
    if args.iter().any(|a| is(a, NAMED_ARG)) {
        return Err(SqlError::feature_not_supported(
            "names of arguments for built-in functions",
        ));
    }
    let Some((Expr::Function { args: array, .. }, first)) =
        (args.split_last()).filter(|(last, _)| is(last, VARIADIC_ARG))
    else {
        return Ok(None);
    };
    let mut args = first.to_vec();
    match eval_arg(array, 0, env)? {
        Value::Null => {}
        Value::Array(items) => {
            args.extend(flat_items(&items).into_iter().cloned().map(Expr::Literal));
        }
        _ => {
            return Err(SqlError::Pg {
                code: "42804",
                message: "VARIADIC argument must be an array".into(),
            });
        }
    }
    Ok(Some(args))
}

#[inline(never)]
fn srf_not_allowed() -> SqlError {
    SqlError::feature_not_supported("set-returning functions are not allowed in this context")
}

/// `eval_scalar_function`, whose result must not be too large. Its frame is large as well, so what
/// only some functions need is not in there.
#[inline(never)]
fn eval_function(name: &str, args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    helpers::check_value_size(eval_scalar_function(name, args, env)?)
}

#[inline(never)]
fn eval_concat(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let mut out = String::new();
    for a in args {
        let v = eval_expr(a, env)?;
        if !v.is_null() {
            let text = v.to_pg_text();
            helpers::check_text_size(out.len().saturating_add(text.len()))?;
            out.push_str(&text);
        }
    }
    Ok(Value::Text(out))
}

#[inline(never)]
fn eval_concat_ws(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let separator = eval_arg(args, 0, env)?;
    if separator.is_null() {
        return Ok(Value::Null);
    }
    let mut parts = Vec::new();
    for a in args.iter().skip(1) {
        let v = eval_expr(a, env)?;
        if !v.is_null() {
            parts.push(v.to_pg_text());
        }
    }
    helpers::join_texts(&parts, &separator.to_pg_text())
}

#[inline(never)]
fn eval_replace(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let s = eval_arg(args, 0, env)?;
    let from = eval_arg(args, 1, env)?;
    let to = eval_arg(args, 2, env)?;
    if s.is_null() || from.is_null() || to.is_null() {
        return Ok(Value::Null);
    }
    helpers::replace(s.to_pg_text(), &from.to_pg_text(), &to.to_pg_text())
}

#[inline(never)]
fn eval_padding(name: &str, args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let args = eval_args(args, env)?;
    match name {
        "repeat" => helpers::repeat(&args),
        _ => helpers::pad(name, &args),
    }
}

#[inline(never)]
fn eval_get_byte(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    helpers::get_byte(&eval_args(args, env)?)
}

#[inline(never)]
fn eval_set_byte(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    helpers::set_byte(&eval_args(args, env)?)
}

#[inline(never)]
fn eval_log(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    helpers::log(&eval_args(args, env)?)
}

/// `ROW(...)`, where `t.*` stands for all columns of `t`.
#[inline(never)]
fn eval_row(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let mut values = Vec::with_capacity(args.len());
    for arg in args {
        match eval_expr(arg, env)? {
            Value::Row(row) if is_row_star(arg) => values.extend(row.into_values()),
            value => values.push(value),
        }
    }
    Ok(Row::record(values).into())
}

/// Compare two row tuples element-by-element using PostgreSQL row-comparison semantics.
/// Supports `=`, `<>`, `<`, `<=`, `>`, `>=`, `IS DISTINCT FROM`, `IS NOT DISTINCT FROM`.
pub(crate) fn compare_row_values(op: &str, left: &[Value], right: &[Value]) -> SqlResult<Value> {
    if left.len() != right.len() {
        return Err(SqlError::syntax(
            "unequal number of entries in row expressions",
        ));
    }
    if matches!(op, "IS DISTINCT FROM" | "IS NOT DISTINCT FROM") {
        let negated = op == "IS NOT DISTINCT FROM";
        for (a, b) in left.iter().zip(right) {
            let distinct = match (a, b) {
                (Value::Null, Value::Null) => false,
                (Value::Null, _) | (_, Value::Null) => true,
                _ => {
                    check_comparable("=", a, b)?;
                    a.cmp_sql(b) != Some(Ordering::Equal)
                }
            };
            if distinct {
                return Ok(Value::Bool(!negated));
            }
        }
        return Ok(Value::Bool(negated));
    }
    let mut has_null = false;
    for (a, b) in left.iter().zip(right) {
        let order = match (a, b) {
            (Value::Null, _) | (_, Value::Null) => None,
            _ => {
                check_comparable(op, a, b)?;
                a.cmp_sql(b)
            }
        };
        match (order, op) {
            (Some(Ordering::Equal), _) => {}
            // A later field may still differ.
            (None, "=" | "<>") => has_null = true,
            (None, _) => return Ok(Value::Null),
            (Some(order), op) => {
                return Ok(Value::Bool(match op {
                    "=" => false,
                    "<>" => true,
                    "<" | "<=" => order == Ordering::Less,
                    ">" | ">=" => order == Ordering::Greater,
                    _ => return Err(SqlError::feature_not_supported("this operator for rows")),
                }));
            }
        }
    }
    Ok(match has_null {
        true => Value::Null,
        false => Value::Bool(matches!(op, "=" | "<=" | ">=")),
    })
}

/// `ROW(...) op ROW(...)`, which compares field by field. NULL if that depends on a NULL.
#[inline(never)]
fn eval_compare_rows(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let args = eval_args(args, env)?;
    let [Value::Text(op), Value::Row(l), Value::Row(r)] = &args[..] else {
        return Err(SqlError::invalid_value("expected two rows"));
    };
    compare_row_values(op, l.values(), r.values())
}

#[inline(never)]
fn eval_regexp_match(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let args = (args.iter().map(|a| eval_expr(a, env))).collect::<SqlResult<Vec<_>>>()?;
    regexp_match(&args)
}

#[inline(never)]
fn eval_regexp_split_to_array(args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    let args = eval_args(args, env)?;
    regexp_split_to_array(&args)
}

/// `regexp_split_to_array(text, pattern [, flags]) -> text[]`
fn regexp_split_to_array(args: &[Value]) -> SqlResult<Value> {
    let (text, pattern, flags) = match args {
        [text, pattern] => (text, pattern, None),
        [text, pattern, flags] => (text, pattern, Some(flags)),
        _ => {
            return Err(extensions::undefined_function(
                "regexp_split_to_array",
                args,
            ));
        }
    };
    if text.is_null() || pattern.is_null() || flags.is_some_and(Value::is_null) {
        return Ok(Value::Null);
    }
    let flags = match flags {
        Some(f) => regex::Flags::parse(&f.to_pg_text())?,
        None => regex::Flags::default(),
    };
    if flags.global {
        return Err(SqlError::Pg {
            code: "22023",
            message: "regexp_split_to_array() does not support the \"global\" option".into(),
        });
    }
    let parts = regex::split(&text.to_pg_text(), &pattern.to_pg_text(), flags)?;
    Value::array(parts.into_iter().map(Value::Text).collect())
}

/// `regexp_match(text, pattern [, flags]) -> text[]`
fn regexp_match(args: &[Value]) -> SqlResult<Value> {
    let (text, pattern, flags) = match args {
        [text, pattern] => (text, pattern, None),
        [text, pattern, flags] => (text, pattern, Some(flags)),
        _ => return Err(extensions::undefined_function("regexp_match", args)),
    };
    if text.is_null() || pattern.is_null() || flags.is_some_and(Value::is_null) {
        return Ok(Value::Null);
    }
    let flags = match flags {
        Some(f) => regex::Flags::parse(&f.to_pg_text())?,
        None => regex::Flags::default(),
    };
    if flags.global {
        return Err(SqlError::Pg {
            code: "22023",
            message: "regexp_match() does not support the \"global\" option".into(),
        }
        .with_hint("Use the regexp_matches function instead."));
    }
    match regex::match_first(&text.to_pg_text(), &pattern.to_pg_text(), flags)? {
        None => Ok(Value::Null),
        Some(groups) => Value::array(
            groups
                .into_iter()
                .map(|g| g.map(Value::Text).unwrap_or(Value::Null))
                .collect(),
        ),
    }
}

/// `regexp_replace(text, pattern, replacement [, start [, n]] [, flags])`
fn regexp_replace(args: &[Value]) -> SqlResult<Value> {
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let (args, flags) = match args {
        [args @ .., Value::Text(flags)] if matches!(args.len(), 3 | 5) => (args, flags.as_str()),
        args => (args, ""),
    };
    let [text, pattern, replacement, numbers @ ..] = args else {
        return Err(extensions::undefined_function("regexp_replace", args));
    };
    let flags = regex::Flags::parse(flags)?;
    let (start, nth) = match numbers {
        [] => (Some(1), Some(i64::from(!flags.global))),
        [start] => (start.as_i64()?, Some(1)),
        [start, nth] => (start.as_i64()?, nth.as_i64()?),
        _ => return Err(extensions::undefined_function("regexp_replace", args)),
    };
    let number = |value: Option<i64>, least: i64, name: &str| {
        let value = value.unwrap_or_default();
        (usize::try_from(value).ok())
            .filter(|_| value >= least)
            .ok_or_else(|| SqlError::Pg {
                code: "22023",
                message: format!("invalid value for parameter \"{name}\": {value}"),
            })
    };
    regex::replace(
        &text.to_pg_text(),
        &pattern.to_pg_text(),
        &replacement.to_pg_text(),
        (number(start, 1, "start")?, number(nth, 0, "n")?),
        flags,
    )
    .map(Value::Text)
}

/// Lowercase `s` into `out` (reusing `out`'s buffer for pure ASCII) with the exact semantics of
/// SQL `lower(text)` (`str::to_lowercase`, including context-sensitive rules such as Greek final
/// sigma). Shared by `eval_expr` and parallel index builds so indexed keys and queries never differ.
#[inline]
pub(crate) fn sql_lower_into(s: &str, out: &mut String) {
    out.clear();
    if s.is_ascii() {
        out.push_str(s);
        out.make_ascii_lowercase();
    } else {
        *out = s.to_lowercase();
    }
}

/// Uppercase `s` into `out` (reusing `out`'s buffer for pure ASCII) with the exact semantics of
/// SQL `upper(text)` (`str::to_uppercase`). Shared by `eval_expr` and parallel index builds.
#[inline]
pub(crate) fn sql_upper_into(s: &str, out: &mut String) {
    out.clear();
    if s.is_ascii() {
        out.push_str(s);
        out.make_ascii_uppercase();
    } else {
        *out = s.to_uppercase();
    }
}

#[inline]
fn sql_lower(mut s: String) -> String {
    if s.is_ascii() {
        s.make_ascii_lowercase();
        s
    } else {
        s.to_lowercase()
    }
}

#[inline]
fn sql_upper(mut s: String) -> String {
    if s.is_ascii() {
        s.make_ascii_uppercase();
        s
    } else {
        s.to_uppercase()
    }
}

fn map_text<F: FnOnce(String) -> String>(v: Value, f: F) -> Value {
    match v {
        Value::Null => Value::Null,
        other => Value::Text(f(other.to_pg_text())),
    }
}

/// Length of dimension `dim` (from 1) of an array.
fn array_dimension(items: &[Value], dim: i64) -> Option<usize> {
    match (dim, items.first()) {
        (1, _) => Some(items.len()),
        (2.., Some(Value::Array(inner))) => array_dimension(inner, dim - 1),
        _ => None,
    }
}

pub fn value_to_json(v: Value) -> serde_json::Value {
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(b),
        Value::Int64(i) => serde_json::json!(i),
        // Whole numbers have no decimals, and JSON cannot represent NaN or infinity.
        Value::Float64(f) if f.fract() == 0.0 && f.abs() < 1e15 => serde_json::json!(f as i64),
        Value::Float64(f) if f.is_finite() => serde_json::json!(f),
        Value::Timestamp(us) => {
            // The offset always has minutes in JSON.
            let offset = time_zone::session_offset(us);
            let zone = time_zone::offset_text(offset);
            let minutes = if zone.contains(':') { "" } else { ":00" };
            let text = match crate::format::infinity_of_micros(us) {
                Some(_) => crate::format::timestamp_text(us, ""),
                None => {
                    let clock = time_zone::clock_parts(us, offset);
                    crate::format::clock_text_of(clock, &(zone + minutes))
                }
            };
            serde_json::Value::String(text.replacen(' ', "T", 1))
        }
        Value::LocalTimestamp(us) => {
            let text = crate::format::timestamp_text(us, "");
            serde_json::Value::String(text.replacen(' ', "T", 1))
        }
        Value::Numeric(n) if n.is_finite() => json_number::from_numeric_text(&n.to_pg_text()),
        Value::Text(s) => serde_json::Value::String(s),
        Value::Jsonb(j) => j,
        Value::Spatial(s) => s.to_json(),
        Value::Row(row) => row.into_json(),
        Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(value_to_json).collect())
        }
        other => serde_json::Value::String(other.to_pg_text()),
    }
}

/// SQL `LIKE` / `ILIKE` pattern matching (`%` = 0+ chars, `_` = 1 char).
pub fn sql_like(text: &str, pattern: &str, case_insensitive: bool) -> SqlResult<bool> {
    crate::like::sql_like(text, pattern, case_insensitive)
}

#[inline(never)]
fn eval_catalog_and_format_function(
    fname: &str,
    args: &[Expr],
    env: &RowEnv<'_>,
) -> SqlResult<Value> {
    match fname {
        "pg_blocking_pids" => {
            // Session-less fallback only; live SQL queries dispatch via `Session::eval_session_function`.
            let vals = args
                .iter()
                .map(|a| eval_expr(a, env))
                .collect::<SqlResult<Vec<_>>>()?;
            let [pid] = vals.as_slice() else {
                return Err(crate::extensions::undefined_function(fname, &vals));
            };
            Ok(if pid.cast_to(&DataType::Int4)?.is_null() {
                Value::Null
            } else {
                Value::Array(Vec::new())
            })
        }
        "pg_has_role" | "has_any_column_privilege" | "has_parameter_privilege" => {
            if !matches!(args.len(), 2 | 3) {
                let vals = args
                    .iter()
                    .map(|a| eval_expr(a, env))
                    .collect::<SqlResult<Vec<_>>>()?;
                return Err(crate::extensions::undefined_function(fname, &vals));
            }
            for (i, a) in args.iter().enumerate() {
                let v = eval_expr(a, env)?;
                if v.is_null() {
                    return Ok(Value::Null);
                }
                if fname == "has_parameter_privilege" && i + 1 == args.len() {
                    for privilege in v.to_pg_text().split(',') {
                        let p = privilege.trim().to_ascii_uppercase();
                        if !matches!(
                            p.strip_suffix(" WITH GRANT OPTION").unwrap_or(&p),
                            "SET" | "ALTER SYSTEM"
                        ) {
                            return Err(SqlError::Pg {
                                code: "22023",
                                message: format!("unrecognized privilege type \"{privilege}\""),
                            });
                        }
                    }
                }
            }
            Ok(Value::Bool(true))
        }
        "_pg_truetypid" | "_pg_truetypmod" => {
            if args.len() != 2 {
                let vals = args
                    .iter()
                    .map(|a| eval_expr(a, env))
                    .collect::<SqlResult<Vec<_>>>()?;
                return Err(crate::extensions::undefined_function(fname, &vals));
            }
            let attr = eval_expr(&args[0], env)?;
            let ty = eval_expr(&args[1], env)?;
            if attr.is_null() || ty.is_null() {
                return Ok(Value::Null);
            }
            let (Value::Row(attr_row), Value::Row(type_row)) = (&attr, &ty) else {
                return Err(crate::extensions::undefined_function(fname, &[attr, ty]));
            };
            let is_domain = matches!(type_row.field("typtype")?, Value::Text(s) if s == "d");
            if fname == "_pg_truetypid" {
                let val = if is_domain {
                    type_row.field("typbasetype")?
                } else {
                    attr_row.field("atttypid")?
                };
                Ok(val.clone())
            } else {
                let val = if is_domain {
                    type_row.field("typtypmod")?
                } else {
                    attr_row.field("atttypmod")?
                };
                Ok(val.clone())
            }
        }
        "_pg_char_max_length" => {
            if args.len() != 2 {
                let vals = args
                    .iter()
                    .map(|a| eval_expr(a, env))
                    .collect::<SqlResult<Vec<_>>>()?;
                return Err(crate::extensions::undefined_function(fname, &vals));
            }
            let v0 = eval_expr(&args[0], env)?;
            let v1 = eval_expr(&args[1], env)?;
            if v0.is_null() || v1.is_null() {
                return Ok(Value::Null);
            }
            let typid = v0.as_i64()?.unwrap_or(0);
            let typmod = v1.as_i64()?.unwrap_or(-1);
            if typmod == -1 {
                Ok(Value::Null)
            } else if matches!(typid, 1042 | 1043) {
                Ok(Value::Int64(typmod - 4))
            } else if matches!(typid, 1560 | 1562) {
                Ok(Value::Int64(typmod))
            } else {
                Ok(Value::Null)
            }
        }
        "format" => {
            let template = eval_arg(args, 0, env)?;
            if template.is_null() {
                return Ok(Value::Null);
            }
            let args = args[1..].iter().map(|a| eval_expr(a, env));
            let args = args.collect::<SqlResult<Vec<_>>>()?;
            helpers::format(&template.to_pg_text(), &args).map(Value::Text)
        }
        "jsonb_set" => {
            let vals = args.iter().map(|a| eval_expr(a, env));
            let vals = vals.collect::<SqlResult<Vec<_>>>()?;
            if !matches!(vals.len(), 3 | 4) {
                return Err(SqlError::Pg {
                    code: "42883",
                    message: "function jsonb_set needs 3 or 4 arguments".into(),
                });
            }
            if vals.iter().any(Value::is_null) {
                return Ok(Value::Null);
            }
            let create = match vals.get(3) {
                Some(v) => v.cast_to(&DataType::Bool)?.as_bool()? == Some(true),
                None => true,
            };
            let path = vals[1].cast_to(&DataType::Array(Box::new(DataType::Text)))?;
            match (
                vals[0].cast_to(&DataType::Jsonb)?,
                path,
                vals[2].cast_to(&DataType::Jsonb)?,
            ) {
                (Value::Jsonb(target), Value::Array(path), Value::Jsonb(new)) => {
                    helpers::jsonb_set(target, &path, new, create)
                }
                _ => Ok(Value::Null),
            }
        }
        "format_type" => {
            let type_oid = eval_arg(args, 0, env)?.as_i64()?.unwrap_or(25) as i32;
            let typmod = if args.len() >= 2 {
                eval_arg(args, 1, env)?.as_i64()?.unwrap_or(-1) as i32
            } else {
                -1
            };
            Ok(Value::Text(crate::catalog::format_pg_type(
                type_oid,
                typmod,
                &[],
            )))
        }
        "pg_get_expr" => {
            let expr_val = eval_arg(args, 0, env)?;
            if expr_val.is_null() {
                Ok(Value::Null)
            } else {
                let sql = expr_val.to_pg_text();
                let pretty = match args.get(2) {
                    Some(pretty) => eval_expr(pretty, env)? == Value::Bool(true),
                    None => false,
                };
                Ok(Value::Text(if pretty {
                    without_outer_parens(sql)
                } else {
                    sql
                }))
            }
        }
        _ => unreachable!(),
    }
}

#[inline(never)]
fn eval_array_meta_function(fname: &str, args: &[Expr], env: &RowEnv<'_>) -> SqlResult<Value> {
    match fname {
        "array_upper" | "array_lower" | "array_length" => {
            let v = eval_arg_ref(args, 0, env)?;
            let dim = match args.get(1) {
                Some(a) => eval_expr(a, env)?.as_i64()?,
                None => Some(1),
            };
            let (items, Some(dim)) = (
                match &*v {
                    Value::Array(items) => items,
                    Value::Null => return Ok(Value::Null),
                    _ => {
                        return Err(SqlError::invalid_value(format!(
                            "expected array in {fname}"
                        )));
                    }
                },
                dim,
            ) else {
                return Ok(Value::Null);
            };
            let len = match array_dimension(items, dim) {
                Some(n) if n > 0 => n as i64,
                _ => return Ok(Value::Null),
            };
            let zero_based = i64::from(is_pg_zero_based_vector_expr(args.first()));
            Ok(Value::Int64(match fname {
                "array_length" => len,
                "array_upper" => len - zero_based,
                _ => 1 - zero_based,
            }))
        }
        "generate_subscripts" => {
            let arr = eval_arg(args, 0, env)?;
            let zero_based = is_pg_zero_based_vector_expr(args.first());
            let reverse = args
                .get(2)
                .map(|a| eval_expr(a, env).and_then(|v| v.as_bool()))
                .transpose()?
                .flatten()
                .unwrap_or(false);
            match arr {
                Value::Array(items) => {
                    let mut subs: Vec<Value> = if zero_based {
                        (0..items.len() as i64).map(Value::Int64).collect()
                    } else {
                        (1..=items.len() as i64).map(Value::Int64).collect()
                    };
                    if reverse {
                        subs.reverse();
                    }
                    Ok(Value::Array(subs))
                }
                _ => Ok(Value::Array(Vec::new())),
            }
        }
        _ => unreachable!(),
    }
}

#[inline(never)]
fn eval_pattern_and_jsonpath_function(
    fname: &str,
    args: &[Expr],
    env: &RowEnv<'_>,
) -> SqlResult<Value> {
    match fname {
        "__kvist_jsonpath" => {
            let v = eval_arg(args, 0, env)?;
            match v {
                Value::Null => Ok(Value::Null),
                Value::Text(s) => {
                    crate::jsonpath::check(&s)?;
                    Ok(Value::Text(s))
                }
                other => Err(SqlError::Pg {
                    code: "42846",
                    message: format!(
                        "cannot cast type {} to jsonpath",
                        other.data_type().pg_display_name()
                    ),
                }),
            }
        }
        "__kvist_like_escape" => {
            let (pattern, escape) = (eval_arg(args, 0, env)?, eval_arg(args, 1, env)?);
            if pattern.is_null() || escape.is_null() {
                return Ok(Value::Null);
            }
            crate::like::like_escape(&pattern.as_pg_text(), &escape.as_pg_text()).map(Value::Text)
        }
        "__kvist_similar_to" => {
            let text = eval_arg(args, 0, env)?;
            let pattern = eval_arg(args, 1, env)?;
            let escape = if args.len() >= 3 {
                Some(eval_arg(args, 2, env)?)
            } else {
                None
            };
            if pattern.is_null() || escape.as_ref().is_some_and(Value::is_null) {
                return Ok(Value::Null);
            }
            let esc = escape.as_ref().map(Value::to_pg_text);
            let pat = pattern.to_pg_text();
            crate::regex::validate_similar_escape(&pat, esc.as_deref())?;
            if text.is_null() {
                return Ok(Value::Null);
            }
            let translated = crate::regex::translate_similar(&pat, esc.as_deref())?;
            crate::regex::is_similar_match(&text.to_pg_text(), &translated).map(Value::Bool)
        }
        _ => unreachable!(),
    }
}

/// Quote a PostgreSQL identifier when it contains uppercase/special characters or is a reserved keyword.
pub(crate) fn pg_quote_ident(s: &str) -> String {
    let simple = !s.is_empty()
        && s.bytes().enumerate().all(|(i, b)| {
            if i == 0 {
                b.is_ascii_lowercase() || b == b'_'
            } else {
                b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'
            }
        })
        && !is_pg_reserved_keyword(s);
    if simple {
        s.to_string()
    } else {
        format!("\"{}\"", s.replace('"', "\"\""))
    }
}

fn is_pg_reserved_keyword(s: &str) -> bool {
    matches!(
        s,
        "all"
            | "analyse"
            | "analyze"
            | "and"
            | "any"
            | "array"
            | "as"
            | "asc"
            | "asymmetric"
            | "authorization"
            | "binary"
            | "both"
            | "case"
            | "cast"
            | "check"
            | "collate"
            | "collation"
            | "column"
            | "concurrently"
            | "constraint"
            | "create"
            | "cross"
            | "current_catalog"
            | "current_date"
            | "current_role"
            | "current_schema"
            | "current_time"
            | "current_timestamp"
            | "current_user"
            | "default"
            | "deferrable"
            | "desc"
            | "distinct"
            | "do"
            | "else"
            | "end"
            | "except"
            | "false"
            | "fetch"
            | "for"
            | "foreign"
            | "freeze"
            | "from"
            | "full"
            | "grant"
            | "group"
            | "having"
            | "ilike"
            | "in"
            | "initially"
            | "inner"
            | "intersect"
            | "into"
            | "is"
            | "isnull"
            | "join"
            | "lateral"
            | "leading"
            | "left"
            | "like"
            | "limit"
            | "localtime"
            | "localtimestamp"
            | "natural"
            | "not"
            | "notnull"
            | "null"
            | "offset"
            | "on"
            | "only"
            | "or"
            | "order"
            | "outer"
            | "overlaps"
            | "placing"
            | "primary"
            | "references"
            | "returning"
            | "right"
            | "select"
            | "session_user"
            | "similar"
            | "some"
            | "symmetric"
            | "system_user"
            | "table"
            | "tablesample"
            | "then"
            | "to"
            | "trailing"
            | "true"
            | "union"
            | "unique"
            | "user"
            | "using"
            | "variadic"
            | "verbose"
            | "when"
            | "where"
            | "window"
            | "with"
    )
}

/// PostgreSQL catalog `int2vector` / `oidvector` columns have 0-based array subscripts
/// (`array_lower = 0`), unlike regular 1-based SQL arrays.
pub(crate) fn is_pg_zero_based_vector_expr(expr: Option<&Expr>) -> bool {
    let col = match expr {
        Some(Expr::Identifier(s)) => s.as_str(),
        Some(Expr::CompoundIdent(parts)) => parts.last().map(|s| s.as_str()).unwrap_or(""),
        _ => return false,
    };
    ShownType::of_vector_column(col).is_some()
}

/// `a + b` for `(a + b)`, but `(a) + (b)` stays as it is.
pub(crate) fn without_outer_parens(sql: String) -> String {
    match has_outer_parens(&sql) {
        true => sql[1..sql.len() - 1].to_string(),
        false => sql,
    }
}

/// Whether one pair of parentheses goes around all of it.
pub(crate) fn has_outer_parens(sql: &str) -> bool {
    let mut depth = 0;
    let mut quote = None;
    for (i, c) in sql.char_indices() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), _) => {}
            (None, '\'' | '"') => quote = Some(c),
            (None, '(') => depth += 1,
            (None, ')') => depth -= 1,
            _ => {}
        }
        if depth == 0 && i + 1 < sql.len() {
            return false;
        }
    }
    sql.starts_with('(') && sql.ends_with(')')
}

/// The position of a label, or the other way around. Arrays keep their form.
pub(crate) fn swap_enum_value(
    value: Value,
    labels: &Value,
    name: &dyn Fn() -> SqlResult<Value>,
) -> SqlResult<Value> {
    match (value, labels) {
        (Value::Null, _) => Ok(Value::Null),
        (Value::Array(items), labels) if !labels.is_null() => {
            let items = items.into_iter().map(|v| swap_enum_value(v, labels, name));
            items.collect::<SqlResult<_>>().map(Value::Array)
        }
        (Value::Row(row), Value::Row(labels)) => {
            let ty = row.row_type().clone();
            let labels = (labels.values().iter()).chain(std::iter::repeat(&Value::Null));
            let values = (row.into_values().into_iter().zip(labels))
                .map(|(v, labels)| swap_enum_value(v, labels, name));
            Ok(Row::new(ty, values.collect::<SqlResult<_>>()?).into())
        }
        (Value::Int64(i), Value::Array(labels)) => {
            let label = usize::try_from(i).ok().and_then(|i| labels.get(i));
            Ok(label.cloned().unwrap_or(Value::Null))
        }
        (value, Value::Array(labels)) => match labels.iter().position(|l| *l == value) {
            Some(i) => Ok(Value::Int64(i as i64)),
            None => Err(SqlError::Pg {
                code: "22P02",
                message: format!(
                    "invalid input value for enum {}: \"{}\"",
                    name()?,
                    value.to_pg_text()
                ),
            }),
        },
        // A field that is no enum.
        (value, _) => Ok(value),
    }
}
