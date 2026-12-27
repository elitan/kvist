//! Built-in set-returning / table functions (`jsonb_array_elements`, `jsonb_each`,
//! `jsonb_object_keys`, `regexp_matches`, `regexp_split_to_table`, `string_to_table`, and their
//! `json_*` counterparts).

use crate::ast::Expr;
use crate::composite::Row;
use crate::error::{SqlError, SqlResult};
use crate::eval::jsonb_as_text;
use crate::extensions;
use crate::json_number;
use crate::regex;
use crate::types::{DataType, Value};

use super::{CteMap, RowEnv, Session};

/// Whether `name` (case-insensitive) is one of the built-in set-returning functions handled here.
pub(crate) fn is_builtin_srf(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "jsonb_array_elements"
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
            | "regexp_matches"
            | "regexp_split_to_table"
            | "string_to_table"
    )
}

/// Allowed `(min_args, max_args)` for a built-in SRF.
pub(super) fn builtin_srf_arity(name: &str) -> Option<(usize, usize)> {
    match name.to_ascii_lowercase().as_str() {
        "jsonb_array_elements"
        | "jsonb_array_elements_text"
        | "json_array_elements"
        | "json_array_elements_text"
        | "jsonb_each"
        | "jsonb_each_text"
        | "json_each"
        | "json_each_text"
        | "jsonb_object_keys"
        | "json_object_keys" => Some((1, 1)),
        "jsonb_path_query" => Some((2, 4)),
        "regexp_matches" | "regexp_split_to_table" | "string_to_table" => Some((2, 3)),
        _ => None,
    }
}

/// Whether the first argument should be inferred as `jsonb` when it is an untyped parameter.
pub(super) fn takes_json_first_arg(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "jsonb_array_elements"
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
    )
}

/// Expected parameter types for built-in SRFs.
pub(super) fn builtin_srf_param_type(name: &str, index: usize) -> Option<DataType> {
    if name.eq_ignore_ascii_case("jsonb_path_query") {
        return match index {
            0 | 2 => Some(DataType::Jsonb),
            1 => Some(DataType::Text),
            3 => Some(DataType::Bool),
            _ => None,
        };
    }
    if takes_json_first_arg(name) {
        (index == 0).then_some(DataType::Jsonb)
    } else {
        Some(DataType::Text)
    }
}

/// Default `(column_name, data_type)` pairs returned by a built-in SRF in `FROM`.
pub(super) fn builtin_srf_schema(name: &str) -> Option<Vec<(&'static str, DataType)>> {
    let lower = name.to_ascii_lowercase();
    Some(match lower.as_str() {
        "jsonb_array_elements" | "json_array_elements" => vec![("value", DataType::Jsonb)],
        "jsonb_array_elements_text" | "json_array_elements_text" => vec![("value", DataType::Text)],
        "jsonb_each" | "json_each" => vec![("key", DataType::Text), ("value", DataType::Jsonb)],
        "jsonb_each_text" | "json_each_text" => {
            vec![("key", DataType::Text), ("value", DataType::Text)]
        }
        "jsonb_object_keys" => vec![("jsonb_object_keys", DataType::Text)],
        "json_object_keys" => vec![("json_object_keys", DataType::Text)],
        "jsonb_path_query" => vec![("jsonb_path_query", DataType::Jsonb)],
        "regexp_matches" => vec![("regexp_matches", DataType::Array(Box::new(DataType::Text)))],
        "regexp_split_to_table" => vec![("regexp_split_to_table", DataType::Text)],
        "string_to_table" => vec![("string_to_table", DataType::Text)],
        _ => return None,
    })
}

/// Output `(bindings, types)` of a built-in SRF in `FROM`, applying table/column aliases and
/// optional `WITH ORDINALITY`.
pub(crate) fn builtin_srf_columns(
    name: &str,
    alias: &Option<String>,
    col_aliases: &[String],
    with_ordinality: bool,
) -> (Vec<(Option<String>, String)>, Vec<DataType>) {
    let Some(schema) = builtin_srf_schema(name) else {
        return (Vec::new(), Vec::new());
    };
    let width = schema.len();
    let qualifier = alias.clone().or_else(|| Some(name.to_ascii_lowercase()));
    let mut names = Vec::with_capacity(width + usize::from(with_ordinality));
    let mut types = Vec::with_capacity(width + usize::from(with_ordinality));
    for (i, (default_col, dt)) in schema.into_iter().enumerate() {
        let col_name = match col_aliases.get(i) {
            Some(c) => c.clone(),
            None if width == 1 => alias.clone().unwrap_or_else(|| default_col.to_string()),
            None => default_col.to_string(),
        };
        names.push((qualifier.clone(), col_name));
        types.push(dt);
    }
    if with_ordinality {
        let ord_name = col_aliases
            .get(width)
            .cloned()
            .unwrap_or_else(|| "ordinality".into());
        names.push((qualifier, ord_name));
        types.push(DataType::Int8);
    }
    (names, types)
}

fn eval_json_arg(name: &str, args: &[Value]) -> SqlResult<Option<serde_json::Value>> {
    if args.len() != 1 {
        return Err(extensions::undefined_function(name, args));
    }
    match &args[0] {
        Value::Null => Ok(None),
        Value::Jsonb(j) => Ok(Some(j.clone())),
        Value::Text(_) => match args[0].cast_to(&DataType::Jsonb)? {
            Value::Jsonb(j) => Ok(Some(j)),
            _ => Ok(None),
        },
        _ => Err(extensions::undefined_function(name, args)),
    }
}

/// Evaluate a built-in SRF into its rows (without `WITH ORDINALITY`).
pub(super) fn eval_builtin_srf_rows(name: &str, args: &[Value]) -> SqlResult<Vec<Vec<Value>>> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "jsonb_array_elements"
        | "json_array_elements"
        | "jsonb_array_elements_text"
        | "json_array_elements_text" => {
            let Some(j) = eval_json_arg(&lower, args)? else {
                return Ok(Vec::new());
            };
            let as_text = lower.ends_with("_text");
            match j {
                j if json_number::is_scalar(&j) => Err(SqlError::Pg {
                    code: "22023",
                    message: "cannot extract elements from a scalar".into(),
                }),
                serde_json::Value::Array(items) => Ok(items
                    .into_iter()
                    .map(|v| {
                        vec![if as_text {
                            jsonb_as_text(v)
                        } else {
                            Value::Jsonb(v)
                        }]
                    })
                    .collect()),
                _ => Err(SqlError::Pg {
                    code: "22023",
                    message: "cannot extract elements from an object".into(),
                }),
            }
        }
        "jsonb_each" | "json_each" | "jsonb_each_text" | "json_each_text" => {
            let Some(j) = eval_json_arg(&lower, args)? else {
                return Ok(Vec::new());
            };
            let as_text = lower.ends_with("_text");
            match j {
                j if json_number::is_scalar(&j) => Err(SqlError::Pg {
                    code: "22023",
                    message: "cannot deconstruct a scalar".into(),
                }),
                serde_json::Value::Object(map) => Ok(map
                    .into_iter()
                    .map(|(k, v)| {
                        let val = if as_text {
                            jsonb_as_text(v)
                        } else {
                            Value::Jsonb(v)
                        };
                        vec![Value::Text(k), val]
                    })
                    .collect()),
                _ => Err(SqlError::Pg {
                    code: "22023",
                    message: "cannot deconstruct an array as an object".into(),
                }),
            }
        }
        "jsonb_object_keys" | "json_object_keys" => {
            let Some(j) = eval_json_arg(&lower, args)? else {
                return Ok(Vec::new());
            };
            match j {
                j if json_number::is_scalar(&j) => Err(SqlError::Pg {
                    code: "22023",
                    message: format!("cannot call {lower} on a scalar"),
                }),
                serde_json::Value::Object(map) => {
                    Ok(map.into_iter().map(|(k, _)| vec![Value::Text(k)]).collect())
                }
                _ => Err(SqlError::Pg {
                    code: "22023",
                    message: format!("cannot call {lower} on an array"),
                }),
            }
        }
        "jsonb_path_query" => {
            let Some(values) = crate::jsonpath::eval_jsonb_path("jsonb_path_query", args)? else {
                return Ok(Vec::new());
            };
            Ok(values.into_iter().map(|v| vec![Value::Jsonb(v)]).collect())
        }
        "regexp_matches" => {
            let (text, pattern, flags) = match args {
                [text, pattern] => (text, pattern, None),
                [text, pattern, flags] => (text, pattern, Some(flags)),
                _ => return Err(extensions::undefined_function("regexp_matches", args)),
            };
            if text.is_null() || pattern.is_null() || flags.is_some_and(Value::is_null) {
                return Ok(Vec::new());
            }
            let flags = match flags {
                Some(f) => regex::Flags::parse(&f.to_pg_text())?,
                None => regex::Flags::default(),
            };
            let matches = regex::match_all(&text.to_pg_text(), &pattern.to_pg_text(), flags)?;
            matches
                .into_iter()
                .map(|groups| {
                    let arr = Value::array(
                        groups
                            .into_iter()
                            .map(|g| g.map(Value::Text).unwrap_or(Value::Null))
                            .collect(),
                    )?;
                    Ok(vec![arr])
                })
                .collect()
        }
        "regexp_split_to_table" => {
            let (text, pattern, flags) = match args {
                [text, pattern] => (text, pattern, None),
                [text, pattern, flags] => (text, pattern, Some(flags)),
                _ => {
                    return Err(extensions::undefined_function(
                        "regexp_split_to_table",
                        args,
                    ));
                }
            };
            if text.is_null() || pattern.is_null() || flags.is_some_and(Value::is_null) {
                return Ok(Vec::new());
            }
            let flags = match flags {
                Some(f) => regex::Flags::parse(&f.to_pg_text())?,
                None => regex::Flags::default(),
            };
            if flags.global {
                return Err(SqlError::Pg {
                    code: "22023",
                    message: "regexp_split_to_table() does not support the \"global\" option"
                        .into(),
                });
            }
            let parts = regex::split(&text.to_pg_text(), &pattern.to_pg_text(), flags)?;
            Ok(parts.into_iter().map(|p| vec![Value::Text(p)]).collect())
        }
        "string_to_table" => {
            let (input, delim, null_str) = match args {
                [input, delim] => (input, delim, None),
                [input, delim, null_str] => (input, delim, Some(null_str)),
                _ => return Err(extensions::undefined_function("string_to_table", args)),
            };
            if input.is_null() {
                return Ok(Vec::new());
            }
            let text = input.to_pg_text();
            if text.is_empty() {
                return Ok(Vec::new());
            }
            let null_str = null_str.filter(|v| !v.is_null()).map(Value::to_pg_text);
            let make_val = |part: String| {
                if null_str.as_deref() == Some(part.as_str()) {
                    Value::Null
                } else {
                    Value::Text(part)
                }
            };
            if delim.is_null() {
                return Ok(text
                    .chars()
                    .map(|c| vec![make_val(c.to_string())])
                    .collect());
            }
            let d = delim.to_pg_text();
            if d.is_empty() {
                return Ok(vec![vec![make_val(text)]]);
            }
            Ok(text
                .split(&d)
                .map(|part| vec![make_val(part.to_string())])
                .collect())
        }
        _ => Err(extensions::undefined_function(name, args)),
    }
}

impl Session {
    /// Scan a built-in set-returning function in `FROM` (including `LATERAL`).
    /// Marked `#[inline(never)]` to keep `scan_table_factor`'s stack frame small.
    #[inline(never)]
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(super) fn scan_builtin_srf(
        &self,
        name: &str,
        args: &[Expr],
        alias: &Option<String>,
        col_aliases: &[String],
        with_ordinality: bool,
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(
        Vec<(Option<String>, String)>,
        Vec<DataType>,
        Vec<Vec<Value>>,
    )> {
        let outer = self.outer();
        let env = RowEnv {
            col_names: &[],
            values: &[],
            types: &[],
            params,
            active_branch: &self.branch,
            outer: &outer,
        };
        let mut values = Vec::with_capacity(args.len());
        if name.eq_ignore_ascii_case("jsonb_path_query") {
            let call_expr = Expr::Function {
                name: name.to_string(),
                function_id: None,
                args: args.to_vec(),
                distinct: false,
                over: None,
                filter: None,
                order_by: Vec::new(),
            };
            let resolved_call = self.resolve_expr(&call_expr, &[], &[], ctes)?;
            let Expr::Function {
                args: resolved_args,
                ..
            } = &*resolved_call
            else {
                return Err(SqlError::internal("expected resolved function call"));
            };
            for arg in resolved_args {
                values.push(self.eval_expr_full(arg, &env, ctes)?);
            }
        } else {
            for arg in args {
                let resolved = self.resolve_expr(arg, &[], &[], ctes)?;
                values.push(self.eval_expr_full(&resolved, &env, ctes)?);
            }
        }
        let mut rows = eval_builtin_srf_rows(name, &values)?;
        if with_ordinality {
            for (i, row) in rows.iter_mut().enumerate() {
                self.interrupt.tick()?;
                row.push(Value::Int64(i as i64 + 1));
            }
        }
        let (names, types) = builtin_srf_columns(name, alias, col_aliases, with_ordinality);
        Ok((names, types, rows))
    }

    /// Evaluate a built-in set-returning function in a `SELECT` projection list.
    #[inline(never)]
    pub(super) fn eval_builtin_srf(
        &self,
        name: &str,
        args: &[Expr],
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Vec<Value>> {
        let mut values = Vec::with_capacity(args.len());
        for arg in args {
            values.push(self.eval_expr_full(arg, env, ctes)?);
        }
        let rows = eval_builtin_srf_rows(name, &values)?;
        Ok(rows
            .into_iter()
            .map(|mut row| {
                if row.len() == 1 {
                    row.pop().unwrap_or(Value::Null)
                } else {
                    Value::Row(Box::new(Row::record(row)))
                }
            })
            .collect())
    }
}
