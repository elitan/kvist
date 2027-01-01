//! What expressions that are stored, such as defaults and views, have to do with the time zone of
//! the session.
//!
//! A `timestamptz` that is written without an offset means the time zone of whoever wrote it.
//! PostgreSQL stores the point in time, and [`pin_times`] adds the offset. What else depends on the
//! time zone cannot be a part of an index: see [`uses_session_zone`].

use std::cell::RefCell;
use std::collections::HashMap;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;

use crate::ast::{BinaryOp, Expr};
use crate::builtins::is_builtin;
use crate::catalog::{JSON_STACK, TableSchema, with_stack};
use crate::error::{SqlError, SqlResult};
use crate::executor::{for_each_child, row_exprs};
use crate::time_zone::{self, in_utc, use_fixed, use_zone};
use crate::types::{DataType, Value};
use crate::typing::{TypeEnv, in_rows, in_table, resolve, resolve_assigned, static_type};

thread_local! {
    /// The strings with a mark that turned out to have a time zone, and their types, while
    /// [`pin_times`] runs.
    static ZONED: RefCell<Option<HashMap<usize, DataType>>> = const { RefCell::new(None) };
}

/// Spaces that are allowed after a date. They stand for the digits of a number.
const MARKS: [char; 2] = ['\u{2002}', '\u{2003}'];

fn mark(number: usize) -> String {
    let digits = (0..usize::BITS - number.leading_zeros()).map(|bit| MARKS[number >> bit & 1]);
    digits.collect()
}

fn number_of(text: &str) -> usize {
    let mut number = 0;
    for c in text.chars().rev().take_while(|c| MARKS.contains(c)) {
        number = number << 1 | usize::from(c == MARKS[1]);
    }
    number
}

/// Is this `timestamptz` or `timetz`, or an array or a row with them?
fn has_zone(ty: &DataType) -> bool {
    match ty {
        DataType::Array(item) => has_zone(item),
        DataType::Composite(row) => row.fields().iter().any(|f| has_zone(&f.data_type)),
        _ => matches!(ty, DataType::Timestamptz | DataType::Timetz),
    }
}

/// The types of an expression are being resolved, and the string `text` turned out to be a `to`.
pub(crate) fn note_literal(text: &str, to: &DataType) {
    if has_zone(to) && text.ends_with(MARKS) {
        ZONED.with_borrow_mut(|zoned| {
            if let Some(zoned) = zoned {
                zoned.insert(number_of(text), to.clone());
            }
        });
    }
}

/// Whether [`pin_times`] looks for what the strings are.
pub(crate) fn is_pinning() -> bool {
    ZONED.with_borrow(Option::is_some)
}

/// Could this be another time in another time zone, as a `timestamptz`, a `timetz` or an array?
fn needs_zone(text: &str) -> bool {
    if text.ends_with(MARKS) || !text.contains(|c: char| c.is_ascii_digit()) {
        return false;
    }
    let start = text.trim_start();
    // Only its type tells what is in a row.
    if start.starts_with('(') || start.starts_with("{\"(") {
        return true;
    }
    let is_array = start.starts_with('{');
    [DataType::Timestamptz, DataType::Timetz]
        .into_iter()
        .any(|ty| {
            let ty = match is_array {
                true => DataType::Array(Box::new(ty)),
                false => ty,
            };
            let read = || Value::Text(text.into()).cast_to(&ty).ok();
            let Some(utc) = in_utc(read) else {
                return false;
            };
            // The session may know an abbreviation, like `CST`.
            let is_same = |v: Option<Value>| v.as_ref() == Some(&utc);
            !is_same(read()) || {
                let _zone_guard = use_fixed(3600);
                !is_same(read())
            }
        })
}

/// Is there something for [`pin_times`] in `expr`?
pub(crate) fn has_times(expr: &Expr) -> bool {
    let mut found = matches!(expr, Expr::Literal(Value::Text(text)) if needs_zone(text));
    for_each_child(expr, &mut |e| found = found || has_times(e));
    found
}

/// Call `f` for each string in `node` that needs a time zone, with its type if that is `known`. The
/// order is always the same.
fn for_each_time(
    node: &mut Json,
    known: Option<&DataType>,
    f: &mut dyn FnMut(&mut String, Option<&DataType>),
) {
    match node {
        Json::Array(items) => {
            items
                .iter_mut()
                .for_each(|item| for_each_time(item, None, f));
        }
        Json::Object(fields) => {
            if let Some(Json::Object(value)) = fields.get_mut("Literal") {
                if let Some(Json::String(text)) = value.get_mut("Text")
                    && needs_zone(text)
                {
                    f(text, known);
                }
                return;
            }
            // `ARRAY['2026-01-01']::timestamptz[]`
            if let (Some(Json::Array(items)), Some(DataType::Array(of_item))) =
                (fields.get_mut("ArrayLiteral"), known)
            {
                for item in items {
                    let known = match item.get("ArrayLiteral") {
                        Some(_) => known,
                        None => Some(&**of_item),
                    };
                    for_each_time(item, known, f);
                }
                return;
            }
            let cast_to = (fields.get("data_type"))
                .and_then(|t| DataType::deserialize(t).ok())
                .filter(has_zone);
            // `'2026-01-01' AT TIME ZONE 'UTC'`
            let is_shift = fields.get("name").is_some_and(|n| n == "timezone");
            for (name, field) in fields {
                match (field, &name[..]) {
                    (Json::Array(args), "args") if is_shift && args.len() == 2 => {
                        for_each_time(&mut args[0], None, f);
                        for_each_time(&mut args[1], Some(&DataType::Timestamptz), f);
                    }
                    (field, "expr") => for_each_time(field, cast_to.as_ref(), f),
                    (field, _) => for_each_time(field, None, f),
                }
            }
        }
        _ => {}
    }
}

/// Is there a string in this JSON that [`for_each_time`] finds?
fn may_have_times(json: &str) -> bool {
    const LITERAL: &str = r#"{"Literal":{"Text":"#;
    json.match_indices(LITERAL).any(|(at, _)| {
        let rest = &json[at + LITERAL.len()..];
        let mut strings = serde_json::Deserializer::from_str(rest).into_iter::<String>();
        matches!(strings.next(), Some(Ok(text)) if needs_zone(&text))
    })
}

/// Change the strings of `json` that [`for_each_time`] finds. This may be nested too deeply for the
/// stack of this thread.
fn change_times<T: DeserializeOwned + Send>(
    json: &str,
    f: impl FnMut(&mut String, Option<&DataType>) + Send,
) -> SqlResult<T> {
    let zone = time_zone::current();
    with_stack(JSON_STACK, move || {
        let _zone_guard = use_zone(zone);
        let mut f = f;
        let mut json = serde_json::Deserializer::from_str(json);
        json.disable_recursion_limit();
        let changed = Json::deserialize(&mut json).and_then(|mut json| {
            for_each_time(&mut json, None, &mut f);
            T::deserialize(json)
        });
        changed.map_err(|e| SqlError::internal(e.to_string()))
    })?
}

/// Add the offset to each `timestamptz` and `timetz` in `value` that has none, as it is in the time
/// zone of the session. `value` is a query or an expression, and `resolve` finds out the types in it.
pub(crate) fn pin_times<T: Serialize + DeserializeOwned + Send>(
    value: &mut T,
    resolve: impl FnOnce(&mut T),
) -> SqlResult<()> {
    let json = serde_json::to_string(&*value).map_err(|e| SqlError::internal(e.to_string()))?;
    if !may_have_times(&json) {
        return Ok(());
    }
    let mut count = 0;
    let mut certain = HashMap::new();
    let mut marked = change_times(&json, |text, known| {
        count += 1;
        text.push_str(&mark(count));
        if let Some(ty) = known {
            certain.insert(count, ty.clone());
        }
    })?;
    let before = ZONED.replace(Some(certain));
    resolve(&mut marked);
    let zoned = ZONED.replace(before).unwrap_or_default();
    if zoned.is_empty() {
        return Ok(());
    }
    let mut number = 0;
    let mut result = Ok(());
    *value = change_times(&json, |text, _| {
        number += 1;
        if let Some(ty) = zoned.get(&number) {
            match Value::Text(text.clone()).cast_to(ty) {
                Ok(v) => *text = in_utc(|| v.to_pg_text()),
                Err(e) if e.sqlstate() == "22008" => result = Err(e),
                // Something else reports it.
                Err(_) => {}
            }
        }
    })?;
    result
}

/// Add the offset to the times of a table from a version that did not do that. They meant UTC.
pub(crate) fn pin_first_times(table: &mut TableSchema) -> SqlResult<()> {
    let defaults = table.columns.iter().filter_map(|c| c.default_expr.as_ref());
    let conditions = table.triggers.iter().filter_map(|t| t.condition.as_ref());
    if !defaults.chain(conditions).any(has_times) && !row_exprs(table).any(|e| has_times(e)) {
        return Ok(());
    }
    let of_table = table.clone();
    in_utc(|| {
        in_table(&of_table, |env| {
            for expr in row_exprs(table) {
                pin_times(expr, |marked| drop(resolve(marked, env)))?;
            }
            for col in &mut table.columns {
                if let Some(expr) = &mut col.default_expr {
                    let assign = |marked: &mut Expr| {
                        drop(resolve_assigned(marked, env, &col.data_type, &col.name));
                    };
                    pin_times(expr, assign)?;
                }
            }
            Ok::<_, SqlError>(())
        })?;
        in_rows(&of_table, &["old", "new"], |env| {
            let conditions = table
                .triggers
                .iter_mut()
                .filter_map(|t| t.condition.as_mut());
            for expr in conditions {
                pin_times(expr, |marked| drop(resolve(marked, env)))?;
            }
            Ok(())
        })
    })
}

/// Strings, whose offset was added when they were stored.
fn is_pinned(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) => true,
        Expr::ArrayLiteral(items) => items.iter().all(is_pinned),
        _ => false,
    }
}

/// Is something with a date or a time passed to a function of the user in `expr`? Even if that is
/// said to be immutable, it may depend on the time zone.
pub(crate) fn passes_times(expr: &Expr, env: &TypeEnv<'_>) -> bool {
    let mut found = matches!(expr, Expr::Function { name, args, .. }
        if !is_builtin(name)
            && args.iter().any(|a| static_type(a, env).is_some_and(|t| is_time(&t))));
    for_each_child(expr, &mut |e| found = found || passes_times(e, env));
    found
}

/// Does a value of this type have a date or a time of day?
pub(crate) fn is_time(ty: &DataType) -> bool {
    use DataType as T;
    match ty {
        T::Array(item) => is_time(item),
        T::Date | T::Time | T::Timetz | T::Timestamp | T::Timestamptz | T::Composite(_) => true,
        _ => false,
    }
}

/// Can the value of `expr` differ between sessions with other time zones? Its types have to be
/// resolved.
pub(crate) fn uses_session_zone(expr: &Expr, env: &TypeEnv<'_>) -> bool {
    use DataType as T;
    let type_of = |e: &Expr| {
        let mut ty = static_type(e, env);
        while let Some(T::Array(item)) = ty {
            ty = Some(*item);
        }
        ty
    };
    let is_local = |t: &T| matches!(t, T::Date | T::Timestamp | T::Time);
    let mut kids = Vec::new();
    for_each_child(expr, &mut |e| kids.push(type_of(e)));
    let has = |t: T| kids.iter().flatten().any(|k| *k == t);
    // Both kinds are compared as points in time.
    let mixes = has(T::Timestamptz) && (has(T::Date) || has(T::Timestamp))
        || has(T::Timetz) && has(T::Time);
    let found = match expr {
        Expr::Cast {
            expr, data_type, ..
        } => {
            let mut to = data_type;
            while let T::Array(item) = to {
                to = item;
            }
            match type_of(expr) {
                _ if is_pinned(expr) => false,
                Some(T::Timestamptz) => !matches!(to, T::Timestamptz),
                Some(from) if is_local(&from) || from == T::Text => {
                    matches!(to, T::Timestamptz | T::Timetz)
                }
                _ => false,
            }
        }
        Expr::Binary { op, .. } => match op {
            BinaryOp::And | BinaryOp::Or => false,
            BinaryOp::Add | BinaryOp::Sub if has(T::Timestamptz) => mixes || has(T::Interval),
            BinaryOp::Concat => has(T::Timestamptz),
            _ => mixes,
        },
        Expr::Function { name, args, .. } if is_builtin(name) => {
            let is_epoch = matches!(args.first(), Some(Expr::Literal(Value::Text(field)))
                if field.eq_ignore_ascii_case("epoch"));
            match name.to_ascii_lowercase().as_str() {
                // It takes a `timestamptz`, and what else has a time zone of its own.
                "timezone" => (args.get(1)).is_some_and(|v| {
                    !is_pinned(v) && matches!(type_of(v), Some(T::Date | T::Time | T::Text))
                }),
                "date_trunc" if args.len() == 3 => {
                    !is_pinned(&args[1]) && type_of(&args[1]) != Some(T::Timestamptz)
                }
                "date_trunc" => has(T::Timestamptz) || has(T::Date),
                "make_timestamptz" => {
                    args.len() < 7
                        && !args.iter().any(|a| {
                            crate::parser::named_arg_parts(a)
                                .is_some_and(|(pname, _)| pname == "timezone")
                        })
                }
                "to_timestamp" if args.len() == 2 => true,
                "age" if args.len() == 1 => true,
                "age" => has(T::Timestamptz),
                "quote_literal" | "quote_nullable" => has(T::Timestamptz),
                "extract" | "date_part" => has(T::Timestamptz) && !is_epoch,
                _ => mixes,
            }
        }
        _ => mixes,
    };
    let mut found = found;
    for_each_child(expr, &mut |e| found = found || uses_session_zone(e, env));
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marks_are_numbers() {
        for n in 1..300 {
            assert_eq!(number_of(&format!("2026-01-01{}", mark(n))), n);
        }
    }

    #[test]
    fn marks_do_not_change_values() {
        let array = |item| DataType::Array(Box::new(item));
        for (text, ty) in [
            ("2026-01-01 12:00", DataType::Timestamptz),
            ("12:00", DataType::Timetz),
            ("{2026-01-01 12:00}", array(DataType::Timestamptz)),
            ("{12:00,13:00}", array(DataType::Timetz)),
        ] {
            assert!(needs_zone(text), "{text}");
            let read = |text: String| Value::Text(text).cast_to(&ty).unwrap();
            let value = read(text.into());
            assert_eq!(read(format!("{text}{}", mark(5))), value, "{text}");
            assert!(!needs_zone(&in_utc(|| value.to_pg_text())), "{text}");
        }
        for text in ["2026-01-01 12:00+02", "infinity", "{1,2}", "12", "a1", ""] {
            assert!(!needs_zone(text), "{text}");
        }
    }
}
