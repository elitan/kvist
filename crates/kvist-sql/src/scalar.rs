//! Functions with a fixed list of argument types, and how a call picks one of them.

use std::cmp::Ordering;

use serde_json::Value as Json;

use crate::error::{SqlError, SqlResult};
use crate::executor::is_ordered_set;
use crate::extensions::undefined_function;
use crate::numeric::{NumericSpecial, PgNumeric};
use crate::types::{DataType, ShownType, Value};
use crate::typing::common_type;

use DataType as T;

/// The types of the arguments and of the result.
type Overload = (&'static [T], T);

/// All forms of a function, in the order of `pg_proc`. Empty for a name that is not one of these.
fn overloads(name: &str) -> &'static [Overload] {
    match name {
        "mod" => &[
            (&[T::Int2, T::Int2], T::Int2),
            (&[T::Int4, T::Int4], T::Int4),
            (&[T::Int8, T::Int8], T::Int8),
            (&[T::Numeric, T::Numeric], T::Numeric),
        ],
        "sign" => &[(&[T::Float8], T::Float8), (&[T::Numeric], T::Numeric)],
        "ln" | "log10" => &[(&[T::Float8], T::Float8), (&[T::Numeric], T::Numeric)],
        "div" => &[(&[T::Numeric, T::Numeric], T::Numeric)],
        "sha224" | "sha256" | "sha384" | "sha512" => &[(&[T::Bytea], T::Bytea)],
        "initcap" => &[(&[T::Text], T::Text)],
        "ascii" => &[(&[T::Text], T::Int4)],
        "reverse" => &[(&[T::Text], T::Text), (&[T::Bytea], T::Bytea)],
        "translate" => &[(&[T::Text, T::Text, T::Text], T::Text)],
        "to_hex" => &[(&[T::Int4], T::Text), (&[T::Int8], T::Text)],
        HEX_OF_INT8 => &[(&[T::Int8], T::Text)],
        CHAR_OF_FLOAT4 => &[(&[T::Float4, T::Text], T::Text)],
        "isfinite" => &[
            (&[T::Date], T::Bool),
            (&[T::Timestamptz], T::Bool),
            (&[T::Interval], T::Bool),
            (&[T::Timestamp], T::Bool),
        ],
        "jsonb_pretty" => &[(&[T::Jsonb], T::Text)],
        // It returns `void`, which looks like an empty text.
        "pg_sleep" => &[(&[T::Float8], T::Text)],
        "to_char" => &[
            (&[T::Interval, T::Text], T::Text),
            (&[T::Timestamptz, T::Text], T::Text),
            (&[T::Numeric, T::Text], T::Text),
            (&[T::Int4, T::Text], T::Text),
            (&[T::Int8, T::Text], T::Text),
            (&[T::Float4, T::Text], T::Text),
            (&[T::Float8, T::Text], T::Text),
            (&[T::Timestamp, T::Text], T::Text),
        ],
        "to_timestamp" => &[
            (&[T::Float8], T::Timestamptz),
            (&[T::Text, T::Text], T::Timestamptz),
        ],
        "to_date" => &[(&[T::Text, T::Text], T::Date)],
        "age" => &[
            (&[T::Timestamptz], T::Interval),
            (&[T::Timestamp], T::Interval),
            (&[T::Timestamptz, T::Timestamptz], T::Interval),
            (&[T::Timestamp, T::Timestamp], T::Interval),
        ],
        "justify_days" | "justify_hours" | "justify_interval" => &[(&[T::Interval], T::Interval)],
        // Aggregates.
        "bit_and" | "bit_or" | "bit_xor" => &[
            (&[T::Int2], T::Int2),
            (&[T::Int4], T::Int4),
            (&[T::Int8], T::Int8),
        ],
        "string_agg" => &[
            (&[T::Text, T::Text], T::Text),
            (&[T::Bytea, T::Bytea], T::Bytea),
        ],
        _ => &[],
    }
}

const HEX_OF_INT8: &str = "__kvist_to_hex_int8";
const CHAR_OF_FLOAT4: &str = "__kvist_to_char_float4";

/// Whether this module has the function `name`.
pub fn is_function(name: &str) -> bool {
    matches!(name, "array_replace" | "array_remove" | "date")
        || is_ordered_set(name)
        || !overloads(name).is_empty()
}

/// The name of a call whose first argument has type `first`, if it depends on this type.
pub(crate) fn name_for(name: &str, first: Option<&T>) -> Option<&'static str> {
    match (name, first?) {
        ("to_hex", T::Int8) => Some(HEX_OF_INT8),
        ("to_char", T::Float4) => Some(CHAR_OF_FLOAT4),
        _ => None,
    }
}

fn is_int(t: &T) -> bool {
    matches!(t, T::Int2 | T::Int4 | T::Int8)
}

/// Does a value of type `from` become one of type `to` without a cast in the query?
fn converts(from: &T, to: &T) -> bool {
    let rank = |t: &T| match t {
        T::Int2 => 1,
        T::Int4 => 2,
        T::Int8 => 3,
        T::Numeric => 4,
        T::Float4 => 5,
        T::Float8 => 6,
        T::Date => 11,
        T::Timestamp => 12,
        T::Timestamptz => 13,
        _ => 0,
    };
    let (a, b) = (rank(from), rank(to));
    from == to
        || (a != 0 && b != 0 && a / 10 == b / 10 && a < b)
        || (*from == T::Time && *to == T::Interval)
}

/// The type of its category that PostgreSQL picks first.
fn is_preferred(t: &T) -> bool {
    matches!(
        t,
        T::Float8 | T::Text | T::Timestamptz | T::Interval | T::Bool
    )
}

enum Choice {
    One(&'static Overload),
    Many,
    None,
}

/// Picks the form of a function for arguments of these types, by the rules in "Function Type
/// Resolution" of the PostgreSQL manual.
fn choose(name: &str, args: &[Option<T>]) -> Choice {
    // Text-backed shown types (`varchar(n)`, enums) match `text` overloads in `describe()`.
    fn norm(t: &T) -> &T {
        match t {
            T::Shown(s) if !s.is_vector() && *s != ShownType::VOID => &T::Text,
            t => t,
        }
    }
    let mut left: Vec<&'static Overload> = overloads(name)
        .iter()
        .filter(|(params, _)| {
            params.len() == args.len()
                && (args.iter().zip(*params))
                    .all(|(arg, param)| arg.as_ref().is_none_or(|t| converts(norm(t), param)))
        })
        .collect();
    // Only those that have the most arguments for which `fits` holds.
    let keep_best = |left: &mut Vec<&'static Overload>, fits: &dyn Fn(&T, &T) -> bool| {
        let score = |o: &Overload| {
            (args.iter().zip(o.0))
                .filter(|(arg, param)| arg.as_ref().is_some_and(|t| fits(norm(t), param)))
                .count()
        };
        let best = left.iter().map(|o| score(o)).max().unwrap_or(0);
        left.retain(|o| score(o) == best);
    };
    keep_best(&mut left, &|t, param| t == param);
    if left.len() > 1 {
        keep_best(&mut left, &|t, param| t == param || is_preferred(param));
    }
    if left.len() > 1 {
        // Literals: texts if possible, or else the preferred type if all are of one category.
        for i in (0..args.len()).filter(|i| args[*i].is_none()) {
            let is_number = |t: &T| is_int(t) || matches!(t, T::Numeric | T::Float4 | T::Float8);
            let is_datetime = |t: &T| matches!(t, T::Date | T::Timestamp | T::Timestamptz);
            if left.iter().any(|o| o.0[i] == T::Text) {
                left.retain(|o| o.0[i] == T::Text);
            } else if (left.iter().all(|o| is_number(&o.0[i]))
                || left.iter().all(|o| is_datetime(&o.0[i])))
                && left.iter().any(|o| is_preferred(&o.0[i]))
            {
                left.retain(|o| is_preferred(&o.0[i]));
            }
        }
    }
    if left.len() > 1 {
        // Literals have the type of the other arguments.
        let mut known = args.iter().flatten().map(norm);
        if let Some(t) = known.next()
            && known.all(|other| other == t)
        {
            left.retain(|o| o.0.iter().all(|param| converts(t, param)));
            keep_best(&mut left, &|t, param| t == param);
            if let Some(o) = left.iter().find(|o| o.0.iter().all(|param| param == t)) {
                left = vec![o];
            }
        }
    }
    match left[..] {
        [] => Choice::None,
        [one] => Choice::One(one),
        _ => Choice::Many,
    }
}

/// The array type of `array_remove(array, element)`, which fits both.
fn array_and_element(args: &[Option<T>]) -> Option<T> {
    let array = args.first()?.clone();
    let mut item = match array {
        Some(T::Array(item)) => Some(*item),
        Some(_) => return None,
        None => None,
    };
    for arg in args[1..].iter().flatten() {
        item = Some(match item {
            Some(item) => common_type(&item, arg)?,
            None => arg.clone(),
        });
    }
    Some(T::Array(Box::new(item.unwrap_or(T::Text))))
}

/// The types of the value and the fraction of `percentile_cont` or `percentile_disc`.
fn percentile(name: &str, args: &[Option<T>]) -> Option<[T; 2]> {
    let [value, fraction] = args else {
        return None;
    };
    let fraction = match fraction {
        Some(T::Array(item)) if converts(item, &T::Float8) => T::Array(Box::new(T::Float8)),
        Some(t) if !converts(t, &T::Float8) => return None,
        _ => T::Float8,
    };
    let value = match value {
        value if name == "percentile_disc" => value.clone().unwrap_or(T::Text),
        Some(T::Interval | T::Time) => T::Interval,
        Some(t) if !converts(t, &T::Float8) => return None,
        _ => T::Float8,
    };
    Some([value, fraction])
}

/// The type of a call with arguments of these types.
pub fn result_type(name: &str, args: &[Option<T>]) -> Option<T> {
    match name {
        "array_replace" | "array_remove" => array_and_element(args),
        "date" => Some(T::Date),
        "mode" => {
            let [value] = args else { return None };
            Some(value.clone().unwrap_or(T::Text))
        }
        "percentile_cont" | "percentile_disc" => {
            let [value, fraction] = percentile(name, args)?;
            Some(match fraction {
                T::Array(_) => T::Array(Box::new(value)),
                _ => value,
            })
        }
        _ => match choose(name, args) {
            Choice::One((_, result)) => Some(result.clone()),
            _ => None,
        },
    }
}

/// The types that a call with arguments of these types wants for them.
pub(crate) fn argument_types(name: &str, args: &[Option<T>]) -> SqlResult<Vec<T>> {
    let show = || {
        let mut args = args.to_vec();
        if is_ordered_set(name) && args.len() == 2 {
            args.swap(0, 1);
        }
        let types: Vec<String> = (args.iter())
            .map(|t| t.as_ref().map_or("unknown".into(), T::pg_display_name))
            .collect();
        format!("function {name}({})", types.join(", "))
    };
    let missing = || {
        SqlError::Pg {
            code: "42883",
            message: format!("{} does not exist", show()),
        }
        .with_hint(
            "No function matches the given name and argument types. You might need to add explicit \
         type casts.",
        )
    };
    match name {
        "array_replace" | "array_remove" => {
            let count = if name == "array_replace" { 3 } else { 2 };
            let array = Some(args)
                .filter(|args| args.len() == count)
                .and_then(array_and_element)
                .ok_or_else(missing)?;
            let T::Array(item) = &array else {
                unreachable!()
            };
            let item = (**item).clone();
            let mut types = vec![item; count];
            types[0] = array;
            Ok(types)
        }
        // The same as a cast.
        "date" => match args {
            [None | Some(T::Date | T::Timestamp | T::Timestamptz | T::Text)] => Ok(vec![T::Date]),
            _ => Err(missing()),
        },
        "mode" if matches!(args, [None]) => Err(SqlError::Pg {
            code: "42804",
            message: "could not determine polymorphic type because input has type unknown".into(),
        }),
        "mode" => match args {
            [Some(t)] => Ok(vec![t.clone()]),
            _ => Err(missing()),
        },
        "percentile_disc" if matches!(args, [None, _]) => Err(SqlError::Pg {
            code: "42804",
            message: "could not determine polymorphic type because input has type unknown".into(),
        }),
        "percentile_cont" | "percentile_disc" => {
            Ok(percentile(name, args).ok_or_else(missing)?.to_vec())
        }
        _ => match choose(name, args) {
            // The same text as for the `bigint`.
            Choice::One(([T::Int8, T::Text], _)) => Ok(vec![T::Numeric, T::Text]),
            Choice::One((params, _)) => Ok(params.to_vec()),
            Choice::None => Err(missing()),
            Choice::Many => Err(SqlError::Pg {
                code: "42725",
                message: format!("{} is not unique", show()),
            }
            .with_hint(
                "Could not choose a best candidate function. You might need to add explicit type \
                 casts.",
            )),
        },
    }
}

/// Calls a function that [`is_function`] knows. Its arguments have the types that
/// [`argument_types`] gives, unless nothing told them before.
#[inline(never)]
pub(crate) fn call(name: &str, args: &[Value]) -> SqlResult<Value> {
    match (name, args) {
        ("array_replace", [array, from, to]) => return array_replace(name, args, array, from, to),
        ("array_remove", [array, item]) => return array_remove(name, args, array, item),
        _ if args.iter().any(Value::is_null) => return Ok(Value::Null),
        _ => {}
    }
    Ok(match (name, args) {
        ("mod", [Value::Int64(a), Value::Int64(b)]) => {
            if *b == 0 {
                return Err(SqlError::division_by_zero());
            }
            Value::Int64(a.wrapping_rem(*b))
        }
        ("mod", [a, b]) => {
            let (a, b) = (numeric(name, args, a)?, numeric(name, args, b)?);
            Value::Numeric(a.rem(&b)?)
        }
        ("div", [a, b]) => {
            let (a, b) = (numeric(name, args, a)?, numeric(name, args, b)?);
            Value::Numeric(a.div_trunc(&b)?)
        }
        ("ln", [x]) => return crate::helpers::log_unary("ln", x, true),
        ("log10", [x]) => return crate::helpers::log_unary("log10", x, false),
        ("sha224" | "sha256" | "sha384" | "sha512", [Value::Bytea(data)]) => {
            Value::Bytea(crate::extensions::sha2_digest(name, data).unwrap())
        }
        ("sign", [Value::Numeric(n)]) => Value::Numeric(numeric_sign(n)),
        ("sign", [v @ (Value::Int64(_) | Value::Float64(_) | Value::Text(_))]) => {
            let f = v.as_f64()?.unwrap_or_default();
            Value::Float64(match f.partial_cmp(&0.0) {
                Some(Ordering::Greater) => 1.0,
                Some(Ordering::Less) => -1.0,
                // Also for NaN.
                _ => 0.0,
            })
        }
        ("initcap", [Value::Text(s)]) => Value::Text(initcap(s)),
        ("ascii", [Value::Text(s)]) => {
            Value::Int64(s.chars().next().map_or(0, |c| i64::from(u32::from(c))))
        }
        ("reverse", [Value::Text(s)]) => Value::Text(s.chars().rev().collect()),
        ("reverse", [Value::Bytea(b)]) => Value::Bytea(b.iter().rev().copied().collect()),
        ("translate", [Value::Text(s), Value::Text(from), Value::Text(to)]) => {
            Value::Text(translate(s, from, to))
        }
        (HEX_OF_INT8, [Value::Int64(n)]) => Value::Text(format!("{n:x}")),
        ("to_hex", [Value::Int64(n)]) => Value::Text(match i32::try_from(*n) {
            Ok(n) => format!("{n:x}"),
            Err(_) => format!("{n:x}"),
        }),
        ("isfinite", [v]) => Value::Bool(match v {
            Value::Date(_)
            | Value::Timestamp(_)
            | Value::LocalTimestamp(_)
            | Value::Interval(_) => v.infinity().is_none(),
            _ => return Err(undefined_function(name, args)),
        }),
        ("jsonb_pretty", [v @ (Value::Jsonb(_) | Value::Text(_))]) => {
            let Value::Jsonb(j) = v.cast_to(&T::Jsonb)? else {
                unreachable!()
            };
            let mut out = String::new();
            pretty(&j, 0, &mut out);
            Value::Text(out)
        }
        ("date", [v]) => return v.cast_to(&T::Date),
        ("to_char", [v, Value::Text(pattern)]) => {
            return crate::to_char::to_char(v, pattern, f64::DIGITS);
        }
        (CHAR_OF_FLOAT4, [v, Value::Text(pattern)]) => {
            return crate::to_char::to_char(v, pattern, f32::DIGITS);
        }
        ("to_timestamp", [v]) => {
            let f = v.cast_to(&T::Float8)?.as_f64()?.unwrap_or_default();
            return crate::datetime::to_timestamp_epoch(f).map(Value::Timestamp);
        }
        ("to_timestamp", [Value::Text(input), Value::Text(pattern)]) => {
            return crate::to_char::to_timestamp_text(input, pattern).map(Value::Timestamp);
        }
        ("to_date", [Value::Text(input), Value::Text(pattern)]) => {
            return crate::to_char::to_date_text(input, pattern).map(Value::Date);
        }
        ("age", [a]) => return crate::datetime::age_values(a, None),
        ("age", [a, b]) => return crate::datetime::age_values(a, Some(b)),
        ("justify_days", [v]) => {
            let Value::Interval(iv) = v.cast_to(&T::Interval)? else {
                return Ok(Value::Null);
            };
            return iv.justify_days().map(Value::Interval);
        }
        ("justify_hours", [v]) => {
            let Value::Interval(iv) = v.cast_to(&T::Interval)? else {
                return Ok(Value::Null);
            };
            return iv.justify_hours().map(Value::Interval);
        }
        ("justify_interval", [v]) => {
            let Value::Interval(iv) = v.cast_to(&T::Interval)? else {
                return Ok(Value::Null);
            };
            return iv.justify_interval().map(Value::Interval);
        }
        _ => return Err(undefined_function(name, args)),
    })
}

fn numeric(name: &str, args: &[Value], v: &Value) -> SqlResult<PgNumeric> {
    match v {
        Value::Numeric(n) => Ok(n.clone()),
        Value::Int64(n) => Ok(PgNumeric::from_i64(*n)),
        Value::Text(s) => PgNumeric::parse(s),
        _ => Err(undefined_function(name, args)),
    }
}

fn numeric_sign(n: &PgNumeric) -> PgNumeric {
    match n.special {
        NumericSpecial::NaN => PgNumeric::nan(),
        NumericSpecial::PosInf => PgNumeric::from_i64(1),
        NumericSpecial::NegInf => PgNumeric::from_i64(-1),
        NumericSpecial::Normal if n.is_zero() => PgNumeric::zero(),
        NumericSpecial::Normal => PgNumeric::from_i64(if n.neg { -1 } else { 1 }),
    }
}

/// Every word starts with an upper case letter, and goes on in lower case.
fn initcap(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_word = false;
    for c in s.chars() {
        // One character stays one, as in PostgreSQL.
        let mut one = |mut changed: Box<dyn Iterator<Item = char>>| {
            let first = changed.next().unwrap_or(c);
            out.push(if changed.next().is_none() { first } else { c });
        };
        match in_word {
            true => one(Box::new(c.to_lowercase())),
            false => one(Box::new(c.to_uppercase())),
        }
        in_word = c.is_alphanumeric();
    }
    out
}

/// Each character of `from` becomes the one at the same place in `to`, or nothing.
fn translate(s: &str, from: &str, to: &str) -> String {
    let mut changes = std::collections::HashMap::new();
    let mut to = to.chars();
    for c in from.chars() {
        let new = to.next();
        // The first one counts.
        changes.entry(c).or_insert(new);
    }
    s.chars()
        .filter_map(|c| changes.get(&c).copied().unwrap_or(Some(c)))
        .collect()
}

fn pretty(j: &Json, depth: usize, out: &mut String) {
    let newline = |out: &mut String, depth: usize| {
        out.push('\n');
        out.push_str(&"    ".repeat(depth));
    };
    match j {
        scalar if crate::json_number::is_scalar(scalar) => {
            out.push_str(&crate::format::jsonb_text(scalar));
        }
        Json::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                newline(out, depth + 1);
                pretty(item, depth + 1, out);
            }
            newline(out, depth);
            out.push(']');
        }
        Json::Object(map) => {
            out.push('{');
            for (i, (key, value)) in crate::format::sorted_entries(map).into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                newline(out, depth + 1);
                out.push_str(&Json::String(key.clone()).to_string());
                out.push_str(": ");
                pretty(value, depth + 1, out);
            }
            newline(out, depth);
            out.push('}');
        }
        _ => {}
    }
}

/// The items of an array argument. `None` for NULL.
fn items<'a>(name: &str, args: &[Value], array: &'a Value) -> SqlResult<Option<&'a [Value]>> {
    match array {
        Value::Null => Ok(None),
        Value::Array(items) => Ok(Some(items)),
        _ => Err(undefined_function(name, args)),
    }
}

/// Is `item` the one that the call looks for? NULL is equal to NULL here.
fn is_same(item: &Value, wanted: &Value) -> bool {
    match (item.is_null(), wanted.is_null()) {
        (false, false) => item.cmp_sql(wanted) == Some(Ordering::Equal),
        (a, b) => a && b,
    }
}

fn array_replace(
    name: &str,
    args: &[Value],
    array: &Value,
    from: &Value,
    to: &Value,
) -> SqlResult<Value> {
    fn replace(items: &[Value], from: &Value, to: &Value) -> Vec<Value> {
        (items.iter())
            .map(|item| match item {
                Value::Array(inner) => Value::Array(replace(inner, from, to)),
                item if is_same(item, from) => to.clone(),
                item => item.clone(),
            })
            .collect()
    }
    fn count(items: &[Value], from: &Value) -> usize {
        (items.iter())
            .map(|item| match item {
                Value::Array(inner) => count(inner, from),
                item => usize::from(is_same(item, from)),
            })
            .sum()
    }
    let Some(items) = items(name, args, array)? else {
        return Ok(Value::Null);
    };
    let added = count(items, from).saturating_mul(to.to_pg_text().len());
    crate::helpers::check_text_size(added)?;
    Ok(Value::Array(replace(items, from, to)))
}

fn array_remove(name: &str, args: &[Value], array: &Value, item: &Value) -> SqlResult<Value> {
    let Some(items) = items(name, args, array)? else {
        return Ok(Value::Null);
    };
    if items.iter().any(|i| matches!(i, Value::Array(_))) {
        return Err(SqlError::feature_not_supported(
            "removing elements from multidimensional arrays is not supported".to_string(),
        ));
    }
    let left = items.iter().filter(|i| !is_same(i, item));
    Ok(Value::Array(left.cloned().collect()))
}
