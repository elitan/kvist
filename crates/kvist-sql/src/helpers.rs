//! `format()`, `quote_literal()` and `jsonb_set()`

#![deny(clippy::unreachable)]

use serde_json::Value as Json;

use crate::error::{SqlError, SqlResult};
use crate::eval::pg_quote_ident;
use crate::json_number;
use crate::types::{DataType, Value};

fn invalid_parameter(message: impl Into<String>) -> SqlError {
    SqlError::Pg {
        code: "22023",
        message: message.into(),
    }
}

/// `s` as a string constant.
pub(crate) fn quote_literal(s: &str) -> String {
    let quoted = s.replace('\'', "''");
    match s.contains('\\') {
        true => format!("E'{}'", quoted.replace('\\', "\\\\")),
        false => format!("'{quoted}'"),
    }
}

/// `overlay(string PLACING new FROM start FOR count)`, for texts or `bytea`.
#[inline(never)]
pub(crate) fn overlay(args: &[Value]) -> SqlResult<Value> {
    let ([string, new, start] | [string, new, start, _]) = args else {
        return Err(SqlError::Pg {
            code: "42883",
            message: "function overlay does not exist for these arguments".into(),
        });
    };
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let start = start.as_i64()?.unwrap_or(1);
    let count = args.get(3).map(Value::as_i64).transpose()?.flatten();
    Ok(match (string, new) {
        (Value::Bytea(s), Value::Bytea(new)) => Value::Bytea(replace_range(s, new, start, count)?),
        (Value::Bytea(s), t @ Value::Text(_)) => {
            let Value::Bytea(new) = t.cast_to(&DataType::Bytea)? else {
                return Err(SqlError::internal("expected bytea after cast"));
            };
            Value::Bytea(replace_range(s, &new, start, count)?)
        }
        (t @ Value::Text(_), Value::Bytea(new)) => {
            let Value::Bytea(s) = t.cast_to(&DataType::Bytea)? else {
                return Err(SqlError::internal("expected bytea after cast"));
            };
            Value::Bytea(replace_range(&s, new, start, count)?)
        }
        (Value::Bytea(_), _) | (_, Value::Bytea(_)) => {
            return Err(SqlError::Pg {
                code: "42883",
                message: "function overlay does not exist for text and bytea".into(),
            });
        }
        (s, new) => {
            let chars = |v: &Value| v.to_pg_text().chars().collect::<Vec<char>>();
            let out = replace_range(&chars(s), &chars(new), start, count)?;
            Value::Text(out.into_iter().collect())
        }
    })
}

/// `s` with `new` instead of the `count` elements from position `start`, which counts from 1. A
/// negative `count` repeats the ones before.
fn replace_range<T: Clone>(
    s: &[T],
    new: &[T],
    start: i64,
    count: Option<i64>,
) -> SqlResult<Vec<T>> {
    if start < 1 {
        return Err(SqlError::Pg {
            code: "22011",
            message: "negative substring length not allowed".into(),
        });
    }
    let end = start.saturating_add(count.unwrap_or(new.len() as i64));
    if i32::try_from(end).is_err() {
        return Err(SqlError::out_of_range("integer"));
    }
    let position = |n: i64| usize::try_from(n - 1).unwrap_or(0).min(s.len());
    let parts = [&s[..position(start)], new, &s[position(end)..]];
    // Each element is at least one byte.
    check_text_size(parts.iter().map(|p| p.len()).sum())?;
    Ok(parts.concat())
}

/// `int4shl(value, by)` and the like, which `<<` and `>>` stand for. As in PostgreSQL, only the
/// lowest bits of `by` count.
#[inline(never)]
pub(crate) fn shift(name: &str, value: Value, by: Value) -> SqlResult<Value> {
    let (Some(value), Some(by)) = (value.as_i64()?, by.as_i64()?) else {
        return Ok(Value::Null);
    };
    let by = by as u32;
    let left = name.ends_with("shl");
    Ok(Value::Int64(match (name.starts_with("int8"), left) {
        (true, true) => value.wrapping_shl(by),
        (true, false) => value.wrapping_shr(by),
        (false, true) => {
            let shifted = (value as i32).wrapping_shl(by);
            match name.starts_with("int2") {
                true => i64::from(shifted as i16),
                false => i64::from(shifted),
            }
        }
        (false, false) => i64::from((value as i32).wrapping_shr(by)),
    }))
}

fn bytea_arg(name: &str, args: &[Value], v: &Value) -> SqlResult<Vec<u8>> {
    match v {
        Value::Bytea(b) => Ok(b.clone()),
        // Untyped string literal in an unresolved expression.
        Value::Text(_) => match v.cast_to(&DataType::Bytea)? {
            Value::Bytea(b) => Ok(b),
            _ => Err(SqlError::internal("expected bytea after cast")),
        },
        _ => Err(crate::extensions::undefined_function(name, args)),
    }
}

fn int4_arg(name: &str, args: &[Value], v: &Value) -> SqlResult<i32> {
    match v {
        Value::Int64(n) => i32::try_from(*n).map_err(|_| SqlError::out_of_range("integer")),
        Value::Text(_) => match v.cast_to(&DataType::Int4)? {
            Value::Int64(n) => i32::try_from(n).map_err(|_| SqlError::out_of_range("integer")),
            _ => Err(SqlError::internal("expected integer after cast")),
        },
        _ => Err(crate::extensions::undefined_function(name, args)),
    }
}

fn bytea_index(len: usize, offset: i32) -> SqlResult<usize> {
    usize::try_from(offset)
        .ok()
        .filter(|&i| i < len)
        .ok_or_else(|| SqlError::Pg {
            code: "2202E",
            message: format!("index {offset} out of valid range, 0..{}", len as i64 - 1),
        })
}

/// `get_byte(bytes bytea, offset int) -> int4`
#[inline(never)]
pub(crate) fn get_byte(args: &[Value]) -> SqlResult<Value> {
    let [bytes, offset] = args else {
        return Err(crate::extensions::undefined_function("get_byte", args));
    };
    if bytes.is_null() || offset.is_null() {
        return Ok(Value::Null);
    }
    let bytes = bytea_arg("get_byte", args, bytes)?;
    let offset = int4_arg("get_byte", args, offset)?;
    let idx = bytea_index(bytes.len(), offset)?;
    Ok(Value::Int64(i64::from(bytes[idx])))
}

/// `set_byte(bytes bytea, offset int, new_value int) -> bytea`
#[inline(never)]
pub(crate) fn set_byte(args: &[Value]) -> SqlResult<Value> {
    let [bytes, offset, new_value] = args else {
        return Err(crate::extensions::undefined_function("set_byte", args));
    };
    if bytes.is_null() || offset.is_null() || new_value.is_null() {
        return Ok(Value::Null);
    }
    let mut bytes = bytea_arg("set_byte", args, bytes)?;
    let offset = int4_arg("set_byte", args, offset)?;
    let new_value = int4_arg("set_byte", args, new_value)?;
    let idx = bytea_index(bytes.len(), offset)?;
    bytes[idx] = (new_value & 0xff) as u8;
    Ok(Value::Bytea(bytes))
}

fn check_log_domain_f64(v: f64) -> SqlResult<()> {
    if v == 0.0 {
        return Err(SqlError::Pg {
            code: "2201E",
            message: "cannot take logarithm of zero".into(),
        });
    }
    if v < 0.0 {
        return Err(SqlError::Pg {
            code: "2201E",
            message: "cannot take logarithm of a negative number".into(),
        });
    }
    Ok(())
}

fn check_log_domain_numeric(n: &crate::numeric::PgNumeric) -> SqlResult<()> {
    use crate::numeric::NumericSpecial;
    if n.is_zero() {
        return Err(SqlError::Pg {
            code: "2201E",
            message: "cannot take logarithm of zero".into(),
        });
    }
    if n.special == NumericSpecial::NegInf || (n.special == NumericSpecial::Normal && n.neg) {
        return Err(SqlError::Pg {
            code: "2201E",
            message: "cannot take logarithm of a negative number".into(),
        });
    }
    Ok(())
}

fn is_numeric_one(n: &crate::numeric::PgNumeric) -> bool {
    n.is_finite() && !n.neg && n.weight == 0 && n.digits.as_slice() == [1]
}

/// Unary logarithm: natural (`ln`) when `natural` is true, base-10 (`log` / `log10`) otherwise.
#[inline(never)]
pub(crate) fn log_unary(name: &str, x: &Value, natural: bool) -> SqlResult<Value> {
    use crate::numeric::{NumericSpecial, PgNumeric};
    match x {
        Value::Null => Ok(Value::Null),
        Value::Numeric(n) => {
            if n.is_nan() {
                return Ok(Value::Numeric(PgNumeric::nan()));
            }
            check_log_domain_numeric(n)?;
            if n.special == NumericSpecial::PosInf {
                return Ok(Value::Numeric(PgNumeric::pos_inf()));
            }
            if natural {
                n.ln_nat().map(Value::Numeric)
            } else {
                n.log(&PgNumeric::from_i64(10)).map(Value::Numeric)
            }
        }
        Value::Int64(_) | Value::Float64(_) | Value::Text(_) => {
            let f = x.as_f64()?.unwrap();
            check_log_domain_f64(f)?;
            Ok(Value::Float64(if natural { f.ln() } else { f.log10() }))
        }
        _ => Err(crate::extensions::undefined_function(
            name,
            std::slice::from_ref(x),
        )),
    }
}

/// `log(x)` (base-10 logarithm) and `log(base, x)` (base-`base` logarithm).
#[inline(never)]
pub(crate) fn log(args: &[Value]) -> SqlResult<Value> {
    use crate::numeric::{NumericSpecial, PgNumeric};
    match args {
        [x] => log_unary("log", x, false),
        [base, x] => {
            if base.is_null() || x.is_null() {
                return Ok(Value::Null);
            }
            let to_numeric = |v: &Value| -> SqlResult<PgNumeric> {
                match v {
                    Value::Numeric(n) => Ok(n.clone()),
                    Value::Int64(i) => Ok(PgNumeric::from_i64(*i)),
                    Value::Text(s) => PgNumeric::parse(s),
                    _ => Err(crate::extensions::undefined_function("log", args)),
                }
            };
            let (b, v) = (to_numeric(base)?, to_numeric(x)?);
            // Match PostgreSQL `numeric_log`: NaN short-circuits before domain / base==1 checks.
            if b.is_nan() || v.is_nan() {
                return Ok(Value::Numeric(PgNumeric::nan()));
            }
            check_log_domain_numeric(&b)?;
            check_log_domain_numeric(&v)?;
            if is_numeric_one(&b) {
                return Err(SqlError::Pg {
                    code: "22012",
                    message: "division by zero".into(),
                });
            }
            match (b.special, v.special) {
                (NumericSpecial::PosInf, NumericSpecial::PosInf) => {
                    return Ok(Value::Numeric(PgNumeric::nan()));
                }
                (NumericSpecial::PosInf, _) => return Ok(Value::Numeric(PgNumeric::zero())),
                (_, NumericSpecial::PosInf) => return Ok(Value::Numeric(PgNumeric::pos_inf())),
                _ => {}
            }
            v.log(&b).map(Value::Numeric)
        }
        _ => Err(crate::extensions::undefined_function("log", args)),
    }
}

/// `format(template, args...)`
pub(crate) fn format(template: &str, args: &[Value]) -> SqlResult<String> {
    let mut out = String::with_capacity(template.len());
    let mut chars = template.chars().peekable();
    let unterminated = || {
        invalid_parameter("unterminated format() type specifier")
            .with_hint("For a single \"%\" use \"%%\".")
    };
    // The position of the argument that was used last.
    let mut last = 0usize;
    let argument = |position: usize| match position.checked_sub(1) {
        None => Err(invalid_parameter(
            "format specifies argument 0, but arguments are numbered from 1",
        )),
        Some(i) => (args.get(i)).ok_or_else(|| invalid_parameter("too few arguments for format()")),
    };
    while let Some(c) = chars.next() {
        if c != '%' {
            out.push(c);
            continue;
        }
        if chars.next_if_eq(&'%').is_some() {
            out.push('%');
            continue;
        }
        let mut number = || -> SqlResult<Option<usize>> {
            let mut n = None;
            while let Some(digit) = chars.peek().and_then(|c| c.to_digit(10)) {
                chars.next();
                let next = (n.unwrap_or(0usize) * 10) + digit as usize;
                if next > i32::MAX as usize {
                    return Err(SqlError::Pg {
                        code: "22003",
                        message: "number is out of range".into(),
                    });
                }
                n = Some(next);
            }
            Ok(n)
        };
        // `%1$s`, or a width.
        let first = number()?;
        let width;
        let mut position = None;
        let mut to_left = false;
        if first.is_some() && chars.next_if_eq(&'$').is_none() {
            width = first.map(|n| n as i64);
        } else {
            position = first;
            while chars.next_if_eq(&'-').is_some() {
                to_left = true;
            }
            if chars.next_if_eq(&'*').is_some() {
                // The width is an argument, too.
                let mut digits = String::new();
                while let Some(c) = chars.next_if(char::is_ascii_digit) {
                    digits.push(c);
                }
                let at = match digits.is_empty() {
                    true => last + 1,
                    false => {
                        if chars.next_if_eq(&'$').is_none() {
                            return Err(invalid_parameter(
                                "width argument position must be ended by \"$\"",
                            ));
                        }
                        digits.parse().map_err(|_| unterminated())?
                    }
                };
                width = Some(argument(at)?.as_i64()?.unwrap_or(0));
                last = at;
            } else {
                let mut n = None;
                while let Some(digit) = chars.peek().and_then(|c| c.to_digit(10)) {
                    chars.next();
                    n = Some((n.unwrap_or(0i64) * 10 + i64::from(digit)).min(i64::from(i32::MAX)));
                }
                width = n;
            }
        }
        let kind = chars.next().ok_or_else(unterminated)?;
        if !matches!(kind, 's' | 'I' | 'L') {
            return Err(invalid_parameter(format!(
                "unrecognized format() type specifier \"{kind}\""
            ))
            .with_hint("For a single \"%\" use \"%%\"."));
        }
        let at = position.unwrap_or(last + 1);
        let value = argument(at)?;
        last = at;
        let text = match (kind, value.is_null()) {
            ('s', true) => String::new(),
            ('L', true) => "NULL".into(),
            ('I', true) => {
                return Err(SqlError::Pg {
                    code: "22004",
                    message: "null values cannot be formatted as an SQL identifier".into(),
                });
            }
            ('I', false) => pg_quote_ident(&value.to_pg_text()),
            ('L', false) => quote_literal(&value.to_pg_text()),
            _ => value.to_pg_text(),
        };
        let width = width.unwrap_or(0);
        to_left |= width < 0;
        let wanted = usize::try_from(width.unsigned_abs()).unwrap_or(usize::MAX);
        let missing = wanted.saturating_sub(text.chars().count());
        check_text_size(out.len().saturating_add(missing).saturating_add(text.len()))?;
        let padding = std::iter::repeat_n(' ', missing);
        if to_left {
            out.push_str(&text);
            out.extend(padding);
        } else {
            out.extend(padding);
            out.push_str(&text);
        }
    }
    Ok(out)
}

/// How long a text or `bytea` can be that an expression builds, in bytes.
const MAX_TEXT_BYTES: usize = 100_000_000;

/// Maximum text or `bytea` size allowed during an inline attempt on a Tokio worker.
const INLINE_MAX_TEXT_BYTES: usize = 32 * 1024;

/// To be called before a text or `bytea` of this size is built.
pub(crate) fn check_text_size(bytes: usize) -> SqlResult<()> {
    if bytes > INLINE_MAX_TEXT_BYTES && kvist_store::is_inline_attempt() {
        return Err(SqlError::needs_offload());
    }
    if bytes <= MAX_TEXT_BYTES {
        return Ok(());
    }
    Err(SqlError::Pg {
        code: "54000",
        message: format!("the result is longer than the maximum of {MAX_TEXT_BYTES} bytes"),
    })
}

/// The same for the result of a function that did not check it. This stops a loop that makes a text
/// longer each time.
pub(crate) fn check_value_size(value: Value) -> SqlResult<Value> {
    match &value {
        Value::Text(s) => check_text_size(s.len())?,
        Value::Bytea(b) => check_text_size(b.len())?,
        _ => {}
    }
    Ok(value)
}

/// `a || b` for texts.
pub(crate) fn concat_text(a: String, b: &str) -> SqlResult<Value> {
    check_text_size(a.len().saturating_add(b.len()))?;
    Ok(Value::Text(a + b))
}

/// `concat_ws` and `array_to_string`.
#[inline(never)]
pub(crate) fn join_texts(parts: &[String], separator: &str) -> SqlResult<Value> {
    let separators = (parts.len().saturating_sub(1)).saturating_mul(separator.len());
    let bytes = (parts.iter()).fold(separators, |sum, p| sum.saturating_add(p.len()));
    check_text_size(bytes)?;
    Ok(Value::Text(parts.join(separator)))
}

/// `replace(text, from, to)`
#[inline(never)]
pub(crate) fn replace(text: String, from: &str, to: &str) -> SqlResult<Value> {
    if from.is_empty() {
        return Ok(Value::Text(text));
    }
    if to.len() > from.len() {
        let added = (text.matches(from).count()).saturating_mul(to.len() - from.len());
        check_text_size(text.len().saturating_add(added))?;
    }
    Ok(Value::Text(text.replace(from, to)))
}

/// `repeat(text, count)`
#[inline(never)]
pub(crate) fn repeat(args: &[Value]) -> SqlResult<Value> {
    let [text, count] = args else {
        return Err(crate::extensions::undefined_function("repeat", args));
    };
    let (false, Some(count)) = (text.is_null(), count.as_i64()?) else {
        return Ok(Value::Null);
    };
    let (text, count) = (text.to_pg_text(), usize::try_from(count).unwrap_or(0));
    check_text_size(text.len().saturating_mul(count))?;
    Ok(Value::Text(text.repeat(count)))
}

/// `lpad(text, length [, fill])` and `rpad`. A text that is too long loses its end.
#[inline(never)]
pub(crate) fn pad(name: &str, args: &[Value]) -> SqlResult<Value> {
    let ([text, length] | [text, length, _]) = args else {
        return Err(crate::extensions::undefined_function(name, args));
    };
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let text = text.to_pg_text();
    let fill = args.get(2).map_or(" ".into(), Value::to_pg_text);
    let length = usize::try_from(length.as_i64()?.unwrap_or(0)).unwrap_or(0);
    let width = text.chars().count();
    if width >= length || fill.is_empty() {
        return Ok(Value::Text(text.chars().take(length).collect()));
    }
    let missing = length - width;
    let fill_width = fill.chars().count();
    let rest: String = fill.chars().take(missing % fill_width).collect();
    let bytes = (missing / fill_width).saturating_mul(fill.len());
    check_text_size(bytes.saturating_add(rest.len() + text.len()))?;
    let padding = fill.repeat(missing / fill_width) + &rest;
    Ok(Value::Text(match name {
        "lpad" => padding + &text,
        _ => text + &padding,
    }))
}

/// `jsonb_set(target, path, new_value, create_if_missing)`. Nothing but the last step of the path
/// is created.
pub(crate) fn jsonb_set(
    mut target: Json,
    path: &[Value],
    new_value: Json,
    create: bool,
) -> SqlResult<Value> {
    if json_number::is_scalar(&target) {
        return Err(invalid_parameter("cannot set path in scalar"));
    }
    let mut at = &mut target;
    for (i, step) in path.iter().enumerate() {
        if step.is_null() {
            return Err(SqlError::Pg {
                code: "22004",
                message: format!("path element at position {} is null", i + 1),
            });
        }
        let step = step.to_pg_text();
        let is_last = i + 1 == path.len();
        let next = match at {
            at if json_number::is_scalar(at) => None,
            Json::Object(fields) => {
                if is_last {
                    if create || fields.contains_key(&step) {
                        fields.insert(step, new_value);
                    }
                    break;
                }
                fields.get_mut(&step)
            }
            Json::Array(items) => {
                let index: i64 = step.trim().parse().map_err(|_| SqlError::Pg {
                    code: "22P02",
                    message: format!(
                        "path element at position {} is not an integer: \"{step}\"",
                        i + 1
                    ),
                })?;
                let len = items.len() as i64;
                let known = if index < 0 { index + len } else { index };
                let known = usize::try_from(known).ok().filter(|i| *i < items.len());
                if is_last {
                    match known {
                        Some(i) => items[i] = new_value,
                        None if create && index < 0 => items.insert(0, new_value),
                        None if create => items.push(new_value),
                        None => {}
                    }
                    break;
                }
                known.and_then(|i| items.get_mut(i))
            }
            _ => None,
        };
        match next {
            Some(next) => at = next,
            None => break,
        }
    }
    Value::jsonb(target)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn text(s: &str) -> Value {
        Value::Text(s.into())
    }

    #[test]
    fn formats() {
        let args = [text("a"), text("My Table"), Value::Null, text("it's")];
        let ok = |template| format(template, &args).unwrap();
        assert_eq!(ok("%s %I 100%%"), "a \"My Table\" 100%");
        assert_eq!(ok("%2$I %1$s %s"), "\"My Table\" a My Table");
        assert_eq!(ok("%3$s|%3$L|%4$L"), "|NULL|'it''s'");
        assert_eq!(ok("[%5s][%1$-5s][%1$5s]"), "[    a][a    ][    a]");
        for (template, code) in [
            ("%5$s", "22023"),
            ("%0$s", "22023"),
            ("%x", "22023"),
            ("%", "22023"),
            ("%3$I", "22004"),
        ] {
            assert_eq!(format(template, &args).unwrap_err().sqlstate(), code);
        }
        assert_eq!(quote_literal(r"a\b'"), r"E'a\\b'''");
        let huge = "%1$60000000s".repeat(100);
        assert_eq!(format(&huge, &args).unwrap_err().sqlstate(), "54000");
    }

    #[test]
    fn sets_json() {
        let set = |path: &[&str], create| {
            let target = json!({"a": {"b": 1}, "l": [1, 2, 3]});
            let path: Vec<Value> = path.iter().map(|s| text(s)).collect();
            jsonb_set(target, &path, json!("x"), create)
                .unwrap()
                .to_pg_text()
        };
        assert_eq!(
            set(&["a", "b"], false),
            r#"{"a": {"b": "x"}, "l": [1, 2, 3]}"#
        );
        assert_eq!(
            set(&["a", "c"], true),
            r#"{"a": {"b": 1, "c": "x"}, "l": [1, 2, 3]}"#
        );
        let same = r#"{"a": {"b": 1}, "l": [1, 2, 3]}"#;
        assert_eq!(set(&["a", "c"], false), same);
        assert_eq!(set(&["q", "c"], true), same);
        assert_eq!(set(&[], true), same);
        assert_eq!(
            set(&["l", "-1"], true),
            r#"{"a": {"b": 1}, "l": [1, 2, "x"]}"#
        );
        assert_eq!(
            set(&["l", "9"], true),
            r#"{"a": {"b": 1}, "l": [1, 2, 3, "x"]}"#
        );
        assert_eq!(
            set(&["l", "-9"], true),
            r#"{"a": {"b": 1}, "l": ["x", 1, 2, 3]}"#
        );
    }
}
