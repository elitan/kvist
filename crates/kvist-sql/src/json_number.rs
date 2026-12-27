//! Numbers in JSON that keep all their digits, such as `3.00`.
//!
//! `serde_json` only has integers and floats. Any other number is a [`Json::Object`] with the one
//! key [`KEY`], which no document can have, and the digits as a string.

use std::borrow::Cow;
use std::cmp::Ordering;

use serde_json::{Map, Number, Value as Json};

use crate::error::SqlResult;
use crate::numeric::PgNumeric;

const KEY: &str = "\0";

/// The type of a JSON value, in the order in which JSONB sorts them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    Null,
    String,
    Number,
    Bool,
    Array,
    Object,
}

pub fn kind(j: &Json) -> Kind {
    match j {
        Json::Null => Kind::Null,
        Json::String(_) => Kind::String,
        Json::Number(_) => Kind::Number,
        Json::Bool(_) => Kind::Bool,
        Json::Array(_) => Kind::Array,
        Json::Object(_) if digits(j).is_some() => Kind::Number,
        Json::Object(_) => Kind::Object,
    }
}

/// Whether it is neither an array nor an object.
pub fn is_scalar(j: &Json) -> bool {
    !matches!(kind(j), Kind::Array | Kind::Object)
}

/// The digits of a number that is not a [`Json::Number`].
pub fn digits(j: &Json) -> Option<&str> {
    match j {
        Json::Object(map) if map.len() == 1 => map.get(KEY)?.as_str(),
        _ => None,
    }
}

/// The text of a number.
pub fn text(j: &Json) -> Option<Cow<'_, str>> {
    match j {
        Json::Number(n) => Some(Cow::Owned(text_of(n))),
        j => digits(j).map(Cow::Borrowed),
    }
}

/// JSONB numbers are decimals and never use an exponent.
pub fn text_of(n: &Number) -> String {
    if n.as_f64() == Some(0.0) && n.is_f64() {
        return "0.0".into();
    }
    let s = n.to_string();
    if s.contains(['e', 'E'])
        && let Ok(n) = PgNumeric::parse(&s)
    {
        return n.to_pg_text();
    }
    s
}

pub fn to_numeric(j: &Json) -> SqlResult<Option<PgNumeric>> {
    text(j).map(|s| PgNumeric::parse(&s)).transpose()
}

pub fn to_f64(j: &Json) -> Option<f64> {
    match j {
        Json::Number(n) => n.as_f64(),
        j => digits(j)?.parse().ok(),
    }
}

/// The number with the text of a `NUMERIC` that is not NaN or infinite.
pub fn from_numeric_text(s: &str) -> Json {
    if let Ok(n) = s.parse::<i64>() {
        return n.into();
    }
    if let Ok(n) = s.parse::<u64>() {
        return n.into();
    }
    let float = s.parse().ok().and_then(Number::from_f64);
    if let Some(n) = float.filter(|n| text_of(n) == s) {
        return Json::Number(n);
    }
    let mut map = Map::new();
    map.insert(KEY.into(), Json::String(s.into()));
    Json::Object(map)
}

/// Whether `serde_json` reads this number without a change.
fn is_plain(token: &str) -> bool {
    match token.split_once('.') {
        _ if token.contains(['e', 'E']) => false,
        None => token.len() <= 18 && token != "-0",
        Some((_, fraction)) => {
            // A float has at least 15 digits.
            token.len() <= 16
                && (fraction == "0" || !fraction.ends_with('0'))
                && !token.starts_with("-0.0")
        }
    }
}

/// Whether JSON allows this number.
fn is_valid(token: &str) -> bool {
    let is_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let token = token.strip_prefix('-').unwrap_or(token);
    let (number, exponent) = match token.split_once(['e', 'E']) {
        Some((number, e)) => (number, Some(e.strip_prefix(['+', '-']).unwrap_or(e))),
        None => (token, None),
    };
    let (whole, fraction) = match number.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (number, None),
    };
    is_digits(whole)
        && (whole == "0" || !whole.starts_with('0'))
        && fraction.is_none_or(is_digits)
        && exponent.is_none_or(is_digits)
}

/// If JSON text has numbers that `serde_json` would change: what to read with it instead.
pub fn mark(json: &str) -> SqlResult<Option<String>> {
    replace_numbers(json, |token| {
        let number = PgNumeric::parse(token)?;
        Ok(from_numeric_text(&number.to_pg_text()).to_string())
    })
}

/// JSON text with zeros in the place of numbers that `serde_json` can't read or would change.
pub fn with_plain_numbers(json: &str) -> SqlResult<Option<String>> {
    replace_numbers(json, |_| Ok("0".into()))
}

fn replace_numbers(
    json: &str,
    replace: impl Fn(&str) -> SqlResult<String>,
) -> SqlResult<Option<String>> {
    let bytes = json.as_bytes();
    let mut out = String::new();
    let (mut copied, mut i) = (0, 0);
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    i += if bytes[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < bytes.len()
                    && matches!(bytes[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                let token = &json[start..i];
                if !is_plain(token) && is_valid(token) {
                    out.push_str(&json[copied..start]);
                    out.push_str(&replace(token)?);
                    copied = i;
                }
            }
            _ => i += 1,
        }
    }
    if copied == 0 {
        return Ok(None);
    }
    out.push_str(&json[copied..]);
    Ok(Some(out))
}

pub fn has_digits(j: &Json) -> bool {
    match j {
        Json::Array(items) => items.iter().any(has_digits),
        Json::Object(map) => digits(j).is_some() || map.values().any(has_digits),
        _ => false,
    }
}

/// `j` as JSON for programs, with the digits of each number changed by `change`.
pub fn write_plain(j: &Json, change: &dyn Fn(&str) -> String, out: &mut String) {
    let list = |out: &mut String, open, close, items: &mut dyn Iterator<Item = (_, &Json)>| {
        out.push(open);
        for (i, (key, item)) in items.enumerate() {
            if i > 0 {
                out.push(',');
            }
            if let Some(key) = key {
                out.push_str(&Json::String(String::clone(key)).to_string());
                out.push(':');
            }
            write_plain(item, change, out);
        }
        out.push(close);
    };
    match j {
        j if let Some(digits) = digits(j) => out.push_str(&change(digits)),
        Json::Array(items) => list(out, '[', ']', &mut items.iter().map(|v| (None, v))),
        Json::Object(map) => list(out, '{', '}', &mut map.iter().map(|(k, v)| (Some(k), v))),
        scalar => out.push_str(&scalar.to_string()),
    }
}

/// `j` with only numbers of `serde_json`, which may have fewer digits. Those too large for it become
/// strings.
pub fn to_plain(j: &Json) -> Json {
    match j {
        j if let Some(digits) = digits(j) => (to_f64(j).and_then(Number::from_f64))
            .map_or_else(|| Json::String(digits.into()), Json::Number),
        Json::Array(items) => Json::Array(items.iter().map(to_plain).collect()),
        Json::Object(map) => {
            Json::Object(map.iter().map(|(k, v)| (k.clone(), to_plain(v))).collect())
        }
        scalar => scalar.clone(),
    }
}

/// Without zeros at the end.
pub fn strip_zeros(digits: &str) -> &str {
    match digits.contains('.') {
        true => digits.trim_end_matches('0').trim_end_matches('.'),
        false => digits,
    }
}

/// The text in index keys. Older versions kept a number like `3.00` as a float, and this is the
/// text that it had.
pub fn key_text(digits: &str) -> String {
    let number = strip_zeros(digits);
    // They had `3` as an integer, but not `3.0`.
    let is_float = |n: &Number| digits.contains('.') && strip_zeros(&text_of(n)) == number;
    (number.parse().ok())
        .and_then(Number::from_f64)
        .filter(is_float)
        .map_or_else(|| number.into(), |n| n.to_string())
}

/// The same value for all numbers that are equal, at least for those of a usual size.
pub fn normalized(j: &Json) -> Option<Json> {
    match j {
        Json::Number(n) => Some(Json::Number(whole(n).unwrap_or_else(|| n.clone()))),
        j => Some(from_numeric_text(strip_zeros(digits(j)?))),
    }
}

/// The integer that equals a number, for numbers in the range of JSON integers.
pub fn whole(n: &Number) -> Option<Number> {
    if !n.is_f64() {
        return Some(n.clone());
    }
    let f = n.as_f64().filter(|f| f.fract() == 0.0)?;
    if f.abs() < 1e15 {
        return Some(Number::from(f as i64));
    }
    // The value is the one of the decimal text, like in `compare`.
    if f.abs() >= 1.9e19 {
        return None;
    }
    let text = PgNumeric::parse(&n.to_string())
        .ok()?
        .trunc(0)
        .ok()?
        .to_pg_text();
    (text.parse::<i64>().map(Number::from))
        .or_else(|_| text.parse::<u64>().map(Number::from))
        .ok()
}

/// Compare two numbers.
pub fn compare(a: &Json, b: &Json) -> Ordering {
    if let (Some(a), Some(b)) = (a.as_i64(), b.as_i64()) {
        return a.cmp(&b);
    }
    match (to_numeric(a), to_numeric(b)) {
        (Ok(Some(a)), Ok(Some(b))) => a.cmp(&b),
        _ => Ordering::Equal,
    }
}

#[cfg(test)]
mod tests {
    use crate::format::{jsonb_text, parse_jsonb};

    #[test]
    fn numbers_keep_their_digits() {
        for (input, text) in [
            ("3.00", "3.00"),
            ("[1.50,-0,-0.0,0.000]", "[1.50, 0, 0.0, 0.000]"),
            ("{\"a\":1e5,\"b\":1.0e2}", "{\"a\": 100000, \"b\": 100}"),
            ("1.10e-3", "0.00110"),
            ("12345678901234567890123", "12345678901234567890123"),
            ("0.1234567890123456789", "0.1234567890123456789"),
            ("\"3.00\"", "\"3.00\""),
            ("{\"3.00\":\"\\\"1.50\"}", "{\"3.00\": \"\\\"1.50\"}"),
        ] {
            assert_eq!(jsonb_text(&parse_jsonb(input).unwrap()), text);
        }
        // Also next to a number that is too large for a float.
        for input in ["01.50", "1.", "1.e5", "-", "1e400", "1-2.50", "2 1"] {
            assert!(parse_jsonb(&format!("[1e400,{input}")).is_err(), "{input}");
            let is_number = input == "1e400";
            let array = parse_jsonb(&format!("[1e400,{input}]"));
            assert_eq!(array.is_ok(), is_number, "{input}");
        }
    }

    #[test]
    fn keys_are_those_of_older_versions() {
        for (digits, key) in [
            ("3.00", "3.0"),
            ("0.00000010", "1e-7"),
            ("100000000000000000000.0", "1e+20"),
            ("1.50", "1.5"),
            ("0.1234567890123456789", "0.1234567890123456789"),
            ("12345678901234567890123.0", "12345678901234567890123"),
        ] {
            assert_eq!(super::key_text(digits), key);
        }
    }
}
