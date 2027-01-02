//! Built-in set-returning / table functions (`jsonb_array_elements`, `jsonb_each`,
//! `jsonb_object_keys`, `jsonb_to_record`, `jsonb_to_recordset`, `jsonb_populate_record`,
//! `jsonb_populate_recordset`, `regexp_matches`, `regexp_split_to_table`, `string_to_table`,
//! and their `json_*` counterparts).

use std::collections::HashSet;

use crate::ast::{
    CopySource, Cte, CteBody, DeleteStmt, Expr, InsertSource, InsertStmt, Join, MergeAction,
    MergeMatchKind, MergeStmt, OnConflictAction, OrderByExpr, Query, SelectItem, SelectStmt,
    SetExpr, Statement, TableFactor, UpdateStmt,
};
use crate::composite::{Row, RowField, RowType, cast_to_row};
use crate::error::{SqlError, SqlResult};
use crate::eval::jsonb_as_text;
use crate::extensions;
use crate::json_number;
use crate::parser::optional_rows::marked;
use crate::parser::{argument_value, base_name};
use crate::regex;
use crate::types::{DataType, Value};
use crate::typing::{TypeEnv, static_type, unify_or_fail};

use super::describe::{
    Columns as DescribeColumns, Describer, Relation as DescribeRelation, values_types,
};
use super::select::{
    Bindings, canonical, collect_aggregates, collect_groupings, collect_leaf_srfs_matching,
    collect_windows, contains_srf_matching, for_each_child, for_each_child_mut, is_srf_call,
    item_name, merge_using_columns_for, natural_common_columns, placeholder,
    rewrite_canonical_srfs,
};
use super::{CteMap, RowEnv, Session, default_expr_name};
use crate::builtins::is_builtin;
use crate::memory::{self, MemoryReservation};

/// Whether `name` (case-insensitive) is one of the built-in table/SRF functions handled here.
pub(crate) fn is_builtin_srf(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "pg_control_system"
            | "pg_partition_tree"
            | "aclexplode"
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
            | "json_to_record"
            | "jsonb_to_record"
            | "json_to_recordset"
            | "jsonb_to_recordset"
            | "json_populate_record"
            | "jsonb_populate_record"
            | "json_populate_recordset"
            | "jsonb_populate_recordset"
            | "regexp_matches"
            | "regexp_split_to_table"
            | "string_to_table"
    )
}

/// Whether `name` is a set-returning built-in (can emit multiple rows in a `SELECT` list).
/// Single-row record functions (`json[b]_to_record`, `json[b]_populate_record`) are NOT set-returning.
pub(crate) fn is_builtin_set_srf(name: &str) -> bool {
    is_builtin_srf(name)
        && !matches!(
            name.to_ascii_lowercase().as_str(),
            "json_to_record" | "jsonb_to_record" | "json_populate_record" | "jsonb_populate_record"
        )
}

/// Whether `name` is `json[b]_to_record[set]` (requires a typed column-definition list).
pub(crate) fn is_to_record_srf(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "json_to_record" | "jsonb_to_record" | "json_to_recordset" | "jsonb_to_recordset"
    )
}

/// Whether `name` is `json[b]_populate_record[set]` (derives row shape from its first argument).
pub(crate) fn is_populate_record_srf(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "json_populate_record"
            | "jsonb_populate_record"
            | "json_populate_recordset"
            | "jsonb_populate_recordset"
    )
}

/// Whether `name` is `json[b]_populate_record` (scalar single-row variant).
pub(crate) fn is_populate_record_scalar(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "json_populate_record" | "jsonb_populate_record"
    )
}

fn is_recordset_srf(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "json_to_recordset"
            | "jsonb_to_recordset"
            | "json_populate_recordset"
            | "jsonb_populate_recordset"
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
        | "json_object_keys"
        | "json_to_record"
        | "jsonb_to_record"
        | "json_to_recordset"
        | "jsonb_to_recordset"
        | "pg_partition_tree"
        | "aclexplode" => Some((1, 1)),
        "json_populate_record"
        | "jsonb_populate_record"
        | "json_populate_recordset"
        | "jsonb_populate_recordset" => Some((2, 2)),
        "pg_control_system" => Some((0, 0)),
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
            | "json_to_record"
            | "jsonb_to_record"
            | "json_to_recordset"
            | "jsonb_to_recordset"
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
    if is_populate_record_srf(name) {
        return (index == 1).then_some(DataType::Jsonb);
    }
    if name.eq_ignore_ascii_case("pg_partition_tree") {
        return (index == 0).then_some(DataType::Oid);
    }
    if name.eq_ignore_ascii_case("aclexplode") {
        return (index == 0).then_some(DataType::Array(Box::new(DataType::Text)));
    }
    if takes_json_first_arg(name) {
        (index == 0).then_some(DataType::Jsonb)
    } else {
        Some(DataType::Text)
    }
}

/// Fixed output columns `(named_out_param, data_type)` returned by a built-in SRF in `FROM`.
///
/// Mirrors PostgreSQL's `pg_proc` metadata:
/// - `Some(name)` means the function declares a named `OUT` parameter (e.g. `jsonb_array_elements`
///   has `OUT value`, `jsonb_each` has `OUT key, OUT value`). When aliased without an explicit
///   column list (`FROM func(...) AS t`), PostgreSQL preserves the `OUT` parameter name (`t.value`),
///   even for single-column functions.
/// - `None` means the function returns an unnamed scalar/array type (no `OUT` parameters in
///   `pg_proc`, e.g. `jsonb_object_keys`, `jsonb_path_query`, `regexp_matches`,
///   `regexp_split_to_table`, `string_to_table`). When aliased without a column list, the column
///   takes the table alias (`t`), or the function name if unaliased.
pub(super) fn builtin_srf_schema(name: &str) -> Option<Vec<(Option<&'static str>, DataType)>> {
    let lower = name.to_ascii_lowercase();
    Some(match lower.as_str() {
        "pg_control_system" => vec![
            (Some("pg_control_version"), DataType::Int4),
            (Some("catalog_version_no"), DataType::Int4),
            (Some("system_identifier"), DataType::Int8),
            (Some("pg_control_last_modified"), DataType::Timestamptz),
        ],
        "pg_partition_tree" => vec![
            (Some("relid"), DataType::Int4),
            (Some("parentrelid"), DataType::Int4),
            (Some("isleaf"), DataType::Bool),
            (Some("level"), DataType::Int4),
        ],
        "aclexplode" => vec![
            (Some("grantor"), DataType::Int4),
            (Some("grantee"), DataType::Int4),
            (Some("privilege_type"), DataType::Text),
            (Some("is_grantable"), DataType::Bool),
        ],
        "jsonb_array_elements" | "json_array_elements" => vec![(Some("value"), DataType::Jsonb)],
        "jsonb_array_elements_text" | "json_array_elements_text" => {
            vec![(Some("value"), DataType::Text)]
        }
        "jsonb_each" | "json_each" => {
            vec![
                (Some("key"), DataType::Text),
                (Some("value"), DataType::Jsonb),
            ]
        }
        "jsonb_each_text" | "json_each_text" => {
            vec![
                (Some("key"), DataType::Text),
                (Some("value"), DataType::Text),
            ]
        }
        "jsonb_object_keys" | "json_object_keys" => vec![(None, DataType::Text)],
        "jsonb_path_query" => vec![(None, DataType::Jsonb)],
        "regexp_matches" => vec![(None, DataType::Array(Box::new(DataType::Text)))],
        "regexp_split_to_table" | "string_to_table" => vec![(None, DataType::Text)],
        _ => return None,
    })
}

/// Named `OUT` parameter for built-in single-column table functions handled via the generic
/// `TableFactor::Unnest { without_unnest: true, .. }` path (e.g. `pg_partition_ancestors` ->
/// `OUT relid regclass` in PostgreSQL's `pg_proc`).
pub(crate) fn builtin_unnest_out_name(
    exprs: &[Expr],
    without_unnest: bool,
) -> Option<&'static str> {
    if !without_unnest {
        return None;
    }
    let [Expr::Function { name, .. }] = exprs else {
        return None;
    };
    if name.eq_ignore_ascii_case("pg_partition_ancestors") {
        Some("relid")
    } else {
        None
    }
}

/// Output fields of `unnest(tsvector)`: `(lexeme text, positions smallint[], weights text[])`.
pub(crate) fn tsvector_unnest_fields() -> Vec<RowField> {
    vec![
        RowField::of_type("lexeme", DataType::Text),
        RowField::of_type("positions", DataType::Array(Box::new(DataType::Int2))),
        RowField::of_type("weights", DataType::Array(Box::new(DataType::Text))),
    ]
}

/// Anonymous `record` type carrying the field names and types of `unnest(tsvector)`.
pub(crate) fn tsvector_unnest_row_type() -> RowType {
    RowType::of_fields(tsvector_unnest_fields())
}

/// Whether `ty` resolves to `tsvector` (unwrapping `DataType::Shown`).
pub(crate) fn is_tsvector_type(ty: &Option<DataType>) -> bool {
    ty.as_ref()
        .is_some_and(|t| matches!(crate::typing::plain(t), DataType::TsVector))
}

/// Fast syntactic check for expressions known to yield `tsvector` without a full `TypeEnv`
/// (used by `enums.rs` and `plpgsql/bind.rs`).
pub(crate) fn expr_is_tsvector(expr: &Expr) -> bool {
    match expr {
        Expr::Cast { data_type, .. } => *data_type == DataType::TsVector,
        Expr::Function { name, args, .. } => {
            let lower = base_name(name);
            if matches!(
                lower.to_ascii_lowercase().as_str(),
                "to_tsvector"
                    | "setweight"
                    | "strip"
                    | "array_to_tsvector"
                    | "json_to_tsvector"
                    | "jsonb_to_tsvector"
                    | "tsvector_delete"
                    | "tsvector_filter"
            ) {
                return true;
            }
            if lower.eq_ignore_ascii_case("coalesce") || lower.eq_ignore_ascii_case("nullif") {
                return args.iter().any(expr_is_tsvector);
            }
            false
        }
        Expr::Binary {
            op: crate::ast::BinaryOp::Concat,
            left,
            right,
        } => expr_is_tsvector(left) || expr_is_tsvector(right),
        Expr::Case {
            when_then,
            else_expr,
            ..
        } => {
            when_then.iter().any(|(_, r)| expr_is_tsvector(r))
                || else_expr.as_deref().is_some_and(expr_is_tsvector)
        }
        _ => false,
    }
}

/// PostgreSQL error for `unnest(unknown)` when overloaded between `anyarray` and `tsvector`.
pub(crate) fn unnest_ambiguous_unknown() -> SqlError {
    SqlError::Pg {
        code: "42725",
        message: "function unnest(unknown) is not unique".into(),
    }
    .with_hint(
        "Could not choose a best candidate function. You might need to add explicit type casts.",
    )
}

/// Expand a `tsvector` into `(lexeme, positions, weights)` rows matching PostgreSQL 18.
/// Lexemes without position information yield `NULL` for both `positions` and `weights`.
#[inline(never)]
pub(crate) fn unnest_tsvector_rows(tv: &crate::tsearch::TsVector) -> SqlResult<Vec<Vec<Value>>> {
    let mut srf_mem = crate::memory::MemoryReservation::new();
    let mut out = Vec::with_capacity(tv.len());
    for lexeme in tv.lexemes() {
        let (positions, weights) = if lexeme.positions.is_empty() {
            (Value::Null, Value::Null)
        } else {
            let mut pos = Vec::with_capacity(lexeme.positions.len());
            let mut wts = Vec::with_capacity(lexeme.positions.len());
            for p in &lexeme.positions {
                pos.push(Value::Int64(i64::from(p.at())));
                let label = match p.weight() {
                    3 => "A",
                    2 => "B",
                    1 => "C",
                    _ => "D",
                };
                wts.push(Value::Text(label.into()));
            }
            (Value::Array(pos), Value::Array(wts))
        };
        let row = vec![Value::Text(lexeme.word.clone()), positions, weights];
        srf_mem.try_grow_row(&row)?;
        out.push(row);
    }
    Ok(out)
}

/// Expand a `tsvector` into `record` values for target-list `SELECT unnest(tsvector)`.
#[inline(never)]
pub(crate) fn unnest_tsvector_records(tv: &crate::tsearch::TsVector) -> SqlResult<Vec<Value>> {
    let row_type = tsvector_unnest_row_type();
    let rows = unnest_tsvector_rows(tv)?;
    Ok(rows
        .into_iter()
        .map(|vals| Row::new(row_type.clone(), vals).into())
        .collect())
}

/// Output `(bindings, types)` of `TableFactor::Unnest` given the resolved argument types.
/// Shared by `Describer::factor` and `Session::scan_unnest`.
#[inline(never)]
#[allow(clippy::type_complexity)]
pub(super) fn unnest_columns(
    exprs: &[Expr],
    arg_types: &[Option<DataType>],
    without_unnest: bool,
    with_ordinality: bool,
    alias: &Option<String>,
    col_aliases: &[String],
) -> SqlResult<(Vec<(Option<String>, String)>, Vec<DataType>)> {
    if without_unnest {
        let out_name = builtin_unnest_out_name(exprs, true);
        let names = super::describe::unnest_names(
            exprs.len(),
            with_ordinality,
            alias,
            col_aliases,
            out_name,
        );
        let mut types: Vec<DataType> = arg_types
            .iter()
            .map(|ty| match ty {
                Some(DataType::Array(inner)) => (**inner).clone(),
                Some(other) => other.clone(),
                None => DataType::Text,
            })
            .collect();
        if with_ordinality {
            types.push(DataType::Int8);
        }
        return Ok((names, types));
    }

    let mut base: Vec<(String, DataType)> = Vec::with_capacity(arg_types.len());
    for ty in arg_types {
        if is_tsvector_type(ty) {
            base.push(("lexeme".into(), DataType::Text));
            base.push((
                "positions".into(),
                DataType::Array(Box::new(DataType::Int2)),
            ));
            base.push(("weights".into(), DataType::Array(Box::new(DataType::Text))));
        } else {
            let col_name = if exprs.len() == 1 {
                alias.clone().unwrap_or_else(|| "unnest".into())
            } else {
                "unnest".into()
            };
            let dt = match ty {
                Some(DataType::Array(inner)) => (**inner).clone(),
                Some(other) => other.clone(),
                None => DataType::Text,
            };
            base.push((col_name, dt));
        }
    }

    let avail = base.len() + usize::from(with_ordinality);
    if col_aliases.len() > avail {
        let tbl = alias.as_deref().unwrap_or("unnest");
        return Err(SqlError::Pg {
            code: "42P10",
            message: format!(
                "table \"{tbl}\" has {avail} columns available but {} columns specified",
                col_aliases.len()
            ),
        });
    }

    let qualifier = alias.clone().or_else(|| Some("unnest".into()));
    let mut names = Vec::with_capacity(avail);
    let mut types = Vec::with_capacity(avail);
    for (i, (default_name, dt)) in base.into_iter().enumerate() {
        let name = col_aliases.get(i).cloned().unwrap_or(default_name);
        names.push((qualifier.clone(), name));
        types.push(dt);
    }
    if with_ordinality {
        let ord_name = col_aliases
            .get(names.len())
            .cloned()
            .unwrap_or_else(|| "ordinality".into());
        names.push((qualifier, ord_name));
        types.push(DataType::Int8);
    }
    Ok((names, types))
}

/// Output `(bindings, types)` of a fixed-schema built-in SRF in `FROM`, applying table/column
/// aliases and optional `WITH ORDINALITY`.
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
    let qualifier = alias.clone().unwrap_or_else(|| name.to_ascii_lowercase());
    let mut names = Vec::with_capacity(width + usize::from(with_ordinality));
    let mut types = Vec::with_capacity(width + usize::from(with_ordinality));
    for (i, (out_name, dt)) in schema.into_iter().enumerate() {
        let col_name = match col_aliases.get(i) {
            Some(c) => c.clone(),
            None => match out_name {
                Some(out) => out.to_string(),
                None => qualifier.clone(),
            },
        };
        names.push((Some(qualifier.clone()), col_name));
        types.push(dt);
    }
    if with_ordinality {
        let ord_name = col_aliases
            .get(width)
            .cloned()
            .unwrap_or_else(|| "ordinality".into());
        names.push((Some(qualifier), ord_name));
        types.push(DataType::Int8);
    }
    (names, types)
}

fn fields_to_bindings(
    name: &str,
    fields: &[RowField],
    alias: &Option<String>,
    col_aliases: &[String],
    with_ordinality: bool,
) -> (Vec<(Option<String>, String)>, Vec<DataType>) {
    let width = fields.len();
    let qualifier = alias.clone().or_else(|| Some(name.to_ascii_lowercase()));
    let mut names = Vec::with_capacity(width + usize::from(with_ordinality));
    let mut types = Vec::with_capacity(width + usize::from(with_ordinality));
    for (i, field) in fields.iter().enumerate() {
        let col_name = col_aliases
            .get(i)
            .cloned()
            .unwrap_or_else(|| field.name.clone());
        names.push((qualifier.clone(), col_name));
        types.push(field.data_type.clone());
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

fn eval_json_value(
    name: &str,
    arg: &Value,
    all_args: &[Value],
) -> SqlResult<Option<serde_json::Value>> {
    match arg {
        Value::Null => Ok(None),
        Value::Jsonb(j) => Ok(Some(j.clone())),
        Value::Text(_) => match arg.cast_to(&DataType::Jsonb)? {
            Value::Jsonb(j) => Ok(Some(j)),
            _ => Ok(None),
        },
        _ => Err(extensions::undefined_function(name, all_args)),
    }
}

fn eval_json_arg(name: &str, args: &[Value]) -> SqlResult<Option<serde_json::Value>> {
    if args.len() != 1 {
        return Err(extensions::undefined_function(name, args));
    }
    eval_json_value(name, &args[0], args)
}

/// Evaluate a fixed-schema built-in SRF into its rows (without `WITH ORDINALITY`).
pub(super) fn eval_builtin_srf_rows(name: &str, args: &[Value]) -> SqlResult<Vec<Vec<Value>>> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "pg_partition_tree" | "aclexplode" => {
            if args.len() != 1 {
                return Err(extensions::undefined_function(&lower, args));
            }
            Ok(Vec::new())
        }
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
                serde_json::Value::Array(items) => {
                    let mut srf_mem = crate::memory::MemoryReservation::new();
                    let mut out = Vec::with_capacity(items.len());
                    for v in items {
                        let row = vec![if as_text {
                            jsonb_as_text(v)
                        } else {
                            Value::Jsonb(v)
                        }];
                        srf_mem.try_grow_row(&row)?;
                        out.push(row);
                    }
                    Ok(out)
                }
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
                serde_json::Value::Object(map) => {
                    let mut srf_mem = crate::memory::MemoryReservation::new();
                    let mut out = Vec::with_capacity(map.len());
                    for (k, v) in map {
                        let val = if as_text {
                            jsonb_as_text(v)
                        } else {
                            Value::Jsonb(v)
                        };
                        let row = vec![Value::Text(k), val];
                        srf_mem.try_grow_row(&row)?;
                        out.push(row);
                    }
                    Ok(out)
                }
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
            let mut srf_mem = crate::memory::MemoryReservation::new();
            let mut out = Vec::new();
            for part in text.split(&d) {
                let row = vec![make_val(part.to_string())];
                srf_mem.try_grow_row(&row)?;
                out.push(row);
            }
            Ok(out)
        }
        _ => Err(extensions::undefined_function(name, args)),
    }
}

impl Session {
    /// Resolve a typed column-definition list `AS alias (col1 type1, col2 type2, ...)` against the
    /// catalog, validating duplicate column names and named enum/composite types.
    pub(super) fn resolve_col_defs(&self, col_defs: &[RowField]) -> SqlResult<Vec<RowField>> {
        let mut fields = col_defs.to_vec();
        for i in 0..fields.len() {
            let name = &fields[i].name;
            if fields[..i].iter().any(|f| f.name == *name) {
                return Err(SqlError::Pg {
                    code: "42701",
                    message: format!("column \"{name}\" specified more than once"),
                });
            }
            let field = &mut fields[i];
            self.resolve_named_type(&mut field.type_name, &mut field.data_type)?;
        }
        Ok(fields)
    }

    /// Resolve a composite, table, or view type name into its `RowType` (preserving named
    /// `CompositeSchema` identity for composites, and building an unnamed record type for tables
    /// and views).
    pub(super) fn resolve_row_type_by_name(&self, type_name: &str) -> SqlResult<Option<RowType>> {
        if let Some(row_ty) = self.find_composite(type_name)? {
            return Ok(Some(row_ty));
        }
        let (schema, base) = match type_name.split_once('.') {
            Some((s, b)) => (Some(s), b),
            None => (None, type_name),
        };
        if let Some(table) = self.resolve_table_cached(schema, base)? {
            let fields: Vec<RowField> = table.columns.iter().map(RowField::from).collect();
            return Ok(Some(RowType::of_fields(fields)));
        }
        if let Some(cols) = self.columns_of_relation(schema, base)? {
            let fields: Vec<RowField> = cols.iter().map(RowField::from).collect();
            return Ok(Some(RowType::of_fields(fields)));
        }
        Ok(None)
    }

    /// Resolve the `RowType` of the `base` argument to `json[b]_populate_record[set]`.
    pub(super) fn resolve_populate_record_row_type(
        &self,
        func_name: &str,
        base_expr: &Expr,
        env: Option<&TypeEnv<'_>>,
    ) -> SqlResult<RowType> {
        let lower = func_name.to_ascii_lowercase();
        let not_row = || SqlError::Pg {
            code: "22023",
            message: format!("first argument of {lower} must be a row type"),
        };
        let base_expr = argument_value(base_expr);
        if let Expr::Cast {
            data_type,
            type_name,
            ..
        } = base_expr
        {
            if matches!(data_type, DataType::Array(_)) {
                return Err(not_row());
            }
            if let DataType::Composite(row_ty) = data_type
                && !row_ty.is_record()
            {
                return Ok(row_ty.clone());
            }
            if let Some(tn) = type_name {
                if let Some(row_ty) = self.resolve_row_type_by_name(tn)? {
                    return Ok(row_ty);
                }
                if self.find_enum(tn)?.is_some() {
                    return Err(not_row());
                }
                return Err(SqlError::Pg {
                    code: "42704",
                    message: format!("type \"{tn}\" does not exist"),
                });
            }
            return Err(not_row());
        }
        if matches!(base_expr, Expr::Literal(Value::Null)) {
            return Err(SqlError::Pg {
                code: "42P18",
                message: "could not determine polymorphic type because input has type unknown"
                    .into(),
            });
        }
        if let Some(env) = env {
            match static_type(base_expr, env) {
                Some(DataType::Composite(row_ty)) if !row_ty.is_record() => {
                    return Ok(row_ty);
                }
                Some(_) => return Err(not_row()),
                None => {}
            }
        }
        Err(not_row())
    }

    /// Resolve the row fields of the `base` argument to `json[b]_populate_record[set]`.
    pub(super) fn resolve_populate_record_fields(
        &self,
        func_name: &str,
        base_expr: &Expr,
        env: Option<&TypeEnv<'_>>,
    ) -> SqlResult<Vec<RowField>> {
        Ok(self
            .resolve_populate_record_row_type(func_name, base_expr, env)?
            .fields()
            .to_vec())
    }

    /// Output `(bindings, types)` of any built-in SRF in `FROM`, validating `col_defs` and
    /// resolving `json[b]_to_record[set]` and `json[b]_populate_record[set]` schemas.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(super) fn resolve_builtin_srf_columns(
        &self,
        name: &str,
        args: &[Expr],
        alias: &Option<String>,
        col_aliases: &[String],
        col_defs: &[RowField],
        with_ordinality: bool,
        env: Option<&TypeEnv<'_>>,
    ) -> SqlResult<(Vec<(Option<String>, String)>, Vec<DataType>)> {
        if is_to_record_srf(name) {
            if col_defs.is_empty() {
                return Err(SqlError::syntax(
                    "a column definition list is required for functions returning \"record\"",
                ));
            }
            let fields = self.resolve_col_defs(col_defs)?;
            return Ok(fields_to_bindings(
                name,
                &fields,
                alias,
                col_aliases,
                with_ordinality,
            ));
        }
        if !col_defs.is_empty() {
            return Err(SqlError::syntax(
                "a column definition list is only allowed for functions returning \"record\"",
            ));
        }
        if is_populate_record_srf(name) {
            let Some(base_expr) = args.first() else {
                return Err(SqlError::Pg {
                    code: "42883",
                    message: format!("function {name}() does not exist"),
                });
            };
            let fields = self.resolve_populate_record_fields(name, base_expr, env)?;
            return Ok(fields_to_bindings(
                name,
                &fields,
                alias,
                col_aliases,
                with_ordinality,
            ));
        }
        Ok(builtin_srf_columns(
            name,
            alias,
            col_aliases,
            with_ordinality,
        ))
    }

    fn validate_enum_text(&self, text: &str, type_name: &str) -> SqlResult<()> {
        let Some(enum_schema) = self.find_enum(type_name)? else {
            return Ok(());
        };
        if enum_schema.variants.iter().any(|v| v == text) {
            return Ok(());
        }
        Err(SqlError::invalid_value(format!(
            "invalid input value for enum {}: \"{text}\"",
            enum_schema.name
        )))
    }

    fn validate_enum_value(
        &self,
        val: &Value,
        data_type: &DataType,
        type_name: Option<&str>,
    ) -> SqlResult<()> {
        match val {
            Value::Null => Ok(()),
            Value::Text(s) => match type_name {
                Some(tn) => self.validate_enum_text(s, tn),
                None => Ok(()),
            },
            Value::Array(items) => {
                let inner = match data_type {
                    DataType::Array(inner) => inner.as_ref(),
                    other => other,
                };
                for it in items {
                    let elem_ty = match it {
                        Value::Array(_) => data_type,
                        _ => inner,
                    };
                    self.validate_enum_value(it, elem_ty, type_name)?;
                }
                Ok(())
            }
            Value::Row(row) => {
                let fields = match data_type {
                    DataType::Composite(row_ty) => row_ty.fields(),
                    _ => row.row_type().fields(),
                };
                for (v, f) in row.values().iter().zip(fields) {
                    self.validate_enum_value(v, &f.data_type, f.type_name.as_deref())?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    fn json_value_to_field(&self, j: &serde_json::Value, field: &RowField) -> SqlResult<Value> {
        self.json_value_to_type(j, &field.data_type, field.type_name.as_deref(), Some(field))
    }

    fn json_value_to_type(
        &self,
        j: &serde_json::Value,
        target: &DataType,
        type_name: Option<&str>,
        field: Option<&RowField>,
    ) -> SqlResult<Value> {
        use serde_json::Value as Json;
        if matches!(j, Json::Null) {
            return Ok(Value::Null);
        }
        let apply_field = |val: Value| -> SqlResult<Value> {
            match field {
                Some(f) => crate::executor::coerce_column_value(val, &f.column()),
                None => Ok(val),
            }
        };
        match target {
            DataType::Jsonb => Ok(Value::Jsonb(j.clone())),
            DataType::Array(inner) => match j {
                Json::Array(items) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        let v = if matches!(item, Json::Array(_))
                            && !matches!(inner.as_ref(), DataType::Jsonb | DataType::Array(_))
                        {
                            self.json_value_to_type(item, target, type_name, None)?
                        } else {
                            self.json_value_to_type(item, inner, type_name, None)?
                        };
                        out.push(v);
                    }
                    Value::array(out)
                }
                Json::String(s) => {
                    let arr = Value::Text(s.clone()).cast_to(target)?;
                    self.validate_enum_value(&arr, target, type_name)?;
                    Ok(arr)
                }
                _ => Err(SqlError::Pg {
                    code: "22023",
                    message: "expected JSON array".into(),
                }),
            },
            DataType::Composite(row_ty) => match j {
                Json::Object(map) if json_number::digits(j).is_none() => {
                    if row_ty.is_record() {
                        return Err(SqlError::invalid_value(
                            "cannot populate anonymous composite type",
                        ));
                    }
                    let mut vals = Vec::with_capacity(row_ty.fields().len());
                    for sub in row_ty.fields() {
                        let v = match map.get(&sub.name) {
                            Some(sub_j) => self.json_value_to_field(sub_j, sub)?,
                            None => Value::Null,
                        };
                        vals.push(v);
                    }
                    Ok(Row::new(row_ty.clone(), vals).into())
                }
                Json::String(s) => {
                    let row = Value::Text(s.clone()).cast_to(target)?;
                    self.validate_enum_value(&row, target, type_name)?;
                    Ok(row)
                }
                other => {
                    let text = crate::format::jsonb_text(other);
                    Value::Text(text).cast_to(target)
                }
            },
            DataType::Text | DataType::Shown(_) => {
                let text = match j {
                    Json::String(s) => s.clone(),
                    other => crate::format::jsonb_text(other),
                };
                if let Some(tn) = type_name {
                    self.validate_enum_text(&text, tn)?;
                }
                apply_field(Value::Text(text))
            }
            DataType::Bool => match j {
                Json::Bool(b) => Ok(Value::Bool(*b)),
                Json::String(s) => Value::Text(s.clone()).cast_to(&DataType::Bool),
                other => {
                    let text = crate::format::jsonb_text(other);
                    Value::Text(text).cast_to(&DataType::Bool)
                }
            },
            DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid => {
                let text = match j {
                    Json::String(s) => s.clone(),
                    other if let Some(digits) = json_number::text(other) => digits.into_owned(),
                    other => crate::format::jsonb_text(other),
                };
                Value::Text(text).cast_to(target)
            }
            DataType::Float4 | DataType::Float8 | DataType::Numeric => {
                let text = match j {
                    Json::String(s) => s.clone(),
                    other if let Some(digits) = json_number::text(other) => digits.into_owned(),
                    other => crate::format::jsonb_text(other),
                };
                apply_field(Value::Text(text).cast_to(target)?)
            }
            _ => {
                let text = match j {
                    Json::String(s) => s.clone(),
                    other => crate::format::jsonb_text(other),
                };
                apply_field(Value::Text(text).cast_to(target)?)
            }
        }
    }

    fn populate_row_from_object(
        &self,
        fields: &[RowField],
        base: Option<&[Value]>,
        map: &serde_json::Map<String, serde_json::Value>,
    ) -> SqlResult<Vec<Value>> {
        let mut row = Vec::with_capacity(fields.len());
        for (i, field) in fields.iter().enumerate() {
            let val = match map.get(&field.name) {
                Some(j) => self.json_value_to_field(j, field)?,
                None => base.and_then(|b| b.get(i)).cloned().unwrap_or(Value::Null),
            };
            row.push(val);
        }
        Ok(row)
    }

    fn eval_json_record_rows(
        &self,
        name: &str,
        fields: &[RowField],
        base: Option<&[Value]>,
        json: Option<serde_json::Value>,
    ) -> SqlResult<Vec<Vec<Value>>> {
        let lower = name.to_ascii_lowercase();
        let default_row = || -> Vec<Value> {
            match base {
                Some(b) => {
                    let mut out = Vec::with_capacity(fields.len());
                    for i in 0..fields.len() {
                        out.push(b.get(i).cloned().unwrap_or(Value::Null));
                    }
                    out
                }
                None => vec![Value::Null; fields.len()],
            }
        };
        if is_recordset_srf(&lower) {
            let Some(j) = json else {
                return Ok(Vec::new());
            };
            let serde_json::Value::Array(items) = j else {
                return Err(SqlError::Pg {
                    code: "22023",
                    message: format!("cannot call {lower} on a non-array"),
                });
            };
            let mut rows = Vec::with_capacity(items.len());
            for item in &items {
                self.interrupt.tick()?;
                match item {
                    serde_json::Value::Null => rows.push(default_row()),
                    serde_json::Value::Object(map) if json_number::digits(item).is_none() => {
                        rows.push(self.populate_row_from_object(fields, base, map)?);
                    }
                    _ => {
                        return Err(SqlError::Pg {
                            code: "22023",
                            message: format!("cannot call {lower} on a non-object"),
                        });
                    }
                }
            }
            Ok(rows)
        } else {
            let Some(j) = json else {
                return Ok(vec![default_row()]);
            };
            match &j {
                serde_json::Value::Object(map) if json_number::digits(&j).is_none() => {
                    Ok(vec![self.populate_row_from_object(fields, base, map)?])
                }
                _ => Err(SqlError::Pg {
                    code: "22023",
                    message: format!("cannot call {lower} on a non-object"),
                }),
            }
        }
    }

    fn eval_populate_base_arg(
        &self,
        base_expr: &Expr,
        row_type: &RowType,
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Value> {
        let base_expr = argument_value(base_expr);
        if let Expr::Cast {
            expr: inner,
            type_name: Some(_),
            ..
        } = base_expr
        {
            if matches!(**inner, Expr::Literal(Value::Null)) {
                return Ok(Value::Null);
            }
            let resolved = self.resolve_expr(inner, env.col_names, env.types, ctes)?;
            let val = self.eval_expr_full(&resolved, env, ctes)?;
            if val.is_null() {
                return Ok(Value::Null);
            }
            return cast_to_row(&val, row_type);
        }
        let resolved = self.resolve_expr(base_expr, env.col_names, env.types, ctes)?;
        self.eval_expr_full(&resolved, env, ctes)
    }

    /// Evaluate `json_populate_record` / `jsonb_populate_record` in scalar expression context.
    #[inline(never)]
    pub(super) fn eval_populate_record_scalar(
        &self,
        name: &str,
        args: &[Expr],
        env: &RowEnv<'_>,
        ctes: &CteMap,
    ) -> SqlResult<Value> {
        if args.len() != 2 {
            return Err(SqlError::Pg {
                code: "42883",
                message: format!("function {name} takes 2 arguments"),
            });
        }
        let row_type = self.with_types(env.col_names, env.types, ctes, |tenv| {
            self.resolve_populate_record_row_type(name, &args[0], Some(tenv))
        })?;
        let fields = row_type.fields();
        let base_val = self.eval_populate_base_arg(&args[0], &row_type, env, ctes)?;
        let json_expr =
            self.resolve_expr(argument_value(&args[1]), env.col_names, env.types, ctes)?;
        let json_val = self.eval_expr_full(&json_expr, env, ctes)?;
        let json = eval_json_value(name, &json_val, &[base_val.clone(), json_val.clone()])?;
        if json.is_none() && base_val.is_null() {
            return Ok(Value::Null);
        }
        let base_slice = match &base_val {
            Value::Row(r) => Some(r.values()),
            _ => None,
        };
        let mut rows = self.eval_json_record_rows(name, fields, base_slice, json)?;
        let row_vals = rows
            .pop()
            .unwrap_or_else(|| vec![Value::Null; fields.len()]);
        let out_type = match base_val {
            Value::Row(r) if !r.row_type().is_record() => r.row_type().clone(),
            _ => row_type,
        };
        Ok(Row::new(out_type, row_vals).into())
    }

    fn fixed_function_rows(&self, name: &str, values: &[Value]) -> SqlResult<Vec<Vec<Value>>> {
        if !name.eq_ignore_ascii_case("pg_control_system") {
            return eval_builtin_srf_rows(name, values);
        }
        if !values.is_empty() {
            return Err(extensions::undefined_function(name, values));
        }
        // Kvist has no pg_control file. Report the advertised PostgreSQL 17
        // format, this store's identity and the visible commit's timestamp.
        let modified = self
            .store
            .commit_timestamp_ms(self.active_commit_id()?)
            .unwrap_or_default();
        Ok(vec![vec![
            Value::Int64(1700),
            Value::Int64(202406281),
            Value::Int64(self.store.store_id() as i64),
            Value::Timestamp((modified as i64).saturating_mul(1000)),
        ]])
    }

    /// Scan `unnest(...)` or another non-`srf.rs` built-in table function in `FROM`.
    /// Marked `#[inline(never)]` to keep `scan_table_factor`'s stack frame small.
    #[inline(never)]
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(super) fn scan_unnest(
        &self,
        exprs: &[Expr],
        without_unnest: bool,
        with_ordinality: bool,
        alias: &Option<String>,
        col_aliases: &[String],
        col_defs: &[RowField],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(
        Vec<(Option<String>, String)>,
        Vec<DataType>,
        Vec<Vec<Value>>,
    )> {
        if !col_defs.is_empty() {
            return Err(SqlError::syntax(
                "a column definition list is only allowed for functions returning \"record\"",
            ));
        }
        let outer = self.outer();
        let env = RowEnv {
            col_names: &[],
            values: &[],
            types: &[],
            params,
            active_branch: &self.branch,
            outer: &outer,
        };
        if without_unnest {
            let mut arrays: Vec<Vec<Value>> = Vec::with_capacity(exprs.len());
            let mut col_types: Vec<DataType> = Vec::with_capacity(exprs.len());
            for e in exprs {
                let known = self.with_types(&[], &[], ctes, |env| static_type(e, env));
                let v = self.eval_expr_full(&*self.resolve_expr(e, &[], &[], ctes)?, &env, ctes)?;
                let items = super::unnest(v);
                let sample = || items.iter().find(|v| !v.is_null()).map(Value::data_type);
                let known = known.map(|t| match t {
                    DataType::Array(inner) => *inner,
                    t => t,
                });
                col_types.push(known.or_else(sample).unwrap_or(DataType::Text));
                arrays.push(items);
            }
            let max_len = arrays.iter().map(|a| a.len()).max().unwrap_or(0);
            let out_name = builtin_unnest_out_name(exprs, true);
            let names = super::describe::unnest_names(
                exprs.len(),
                with_ordinality,
                alias,
                col_aliases,
                out_name,
            );
            if with_ordinality {
                col_types.push(DataType::Int8);
            }
            let mut rows = Vec::with_capacity(max_len);
            for r_i in 0..max_len {
                self.interrupt.tick()?;
                let mut r = Vec::with_capacity(names.len());
                for arr in &arrays {
                    r.push(arr.get(r_i).cloned().unwrap_or(Value::Null));
                }
                if with_ordinality {
                    r.push(Value::Int64((r_i + 1) as i64));
                }
                rows.push(r);
            }
            return Ok((names, col_types, rows));
        }

        if exprs.is_empty() {
            return Err(extensions::undefined_function("unnest", &[]));
        }

        enum UnnestGroup {
            Array(Vec<Value>),
            TsVector(Vec<Vec<Value>>),
        }
        impl UnnestGroup {
            fn len(&self) -> usize {
                match self {
                    Self::Array(v) => v.len(),
                    Self::TsVector(rows) => rows.len(),
                }
            }
        }

        let mut groups: Vec<UnnestGroup> = Vec::with_capacity(exprs.len());
        let mut effective_types: Vec<Option<DataType>> = Vec::with_capacity(exprs.len());
        for e in exprs {
            let known = self.with_types(&[], &[], ctes, |tenv| static_type(e, tenv));
            if known.is_none() {
                if crate::typing::defaults_unknown_to_text(e) {
                    return Err(extensions::undefined_function(
                        "unnest",
                        &[Value::Text(String::new())],
                    ));
                }
                if matches!(e, Expr::Literal(Value::Text(_) | Value::Null)) {
                    return Err(unnest_ambiguous_unknown());
                }
            }
            let v = self.eval_expr_full(&*self.resolve_expr(e, &[], &[], ctes)?, &env, ctes)?;
            let static_is_tsvector = is_tsvector_type(&known);
            match v {
                Value::TsVector(tv) => {
                    groups.push(UnnestGroup::TsVector(unnest_tsvector_rows(&tv)?));
                    effective_types.push(Some(DataType::TsVector));
                }
                Value::Null if static_is_tsvector => {
                    groups.push(UnnestGroup::TsVector(Vec::new()));
                    effective_types.push(Some(DataType::TsVector));
                }
                Value::Array(_) => {
                    let items = super::unnest(v);
                    let sample = || items.iter().find(|v| !v.is_null()).map(Value::data_type);
                    let elem = known
                        .map(|t| match crate::typing::plain(&t) {
                            DataType::Array(inner) => *inner,
                            other => other,
                        })
                        .or_else(sample)
                        .unwrap_or(DataType::Text);
                    groups.push(UnnestGroup::Array(items));
                    effective_types.push(Some(DataType::Array(Box::new(elem))));
                }
                Value::Null => {
                    let elem = known
                        .map(|t| match crate::typing::plain(&t) {
                            DataType::Array(inner) => *inner,
                            other => other,
                        })
                        .unwrap_or(DataType::Text);
                    groups.push(UnnestGroup::Array(Vec::new()));
                    effective_types.push(Some(DataType::Array(Box::new(elem))));
                }
                other => {
                    return Err(extensions::undefined_function("unnest", &[other]));
                }
            }
        }

        let (names, col_types) = unnest_columns(
            exprs,
            &effective_types,
            false,
            with_ordinality,
            alias,
            col_aliases,
        )?;
        let max_len = groups.iter().map(UnnestGroup::len).max().unwrap_or(0);
        let mut srf_mem = crate::memory::MemoryReservation::new();
        let mut rows = Vec::with_capacity(max_len);
        for r_i in 0..max_len {
            self.interrupt.tick()?;
            let mut r = Vec::with_capacity(names.len());
            for g in &groups {
                match g {
                    UnnestGroup::Array(items) => {
                        r.push(items.get(r_i).cloned().unwrap_or(Value::Null));
                    }
                    UnnestGroup::TsVector(tv_rows) => {
                        if let Some(tv_row) = tv_rows.get(r_i) {
                            r.extend(tv_row.iter().cloned());
                        } else {
                            r.push(Value::Null);
                            r.push(Value::Null);
                            r.push(Value::Null);
                        }
                    }
                }
            }
            if with_ordinality {
                r.push(Value::Int64((r_i + 1) as i64));
            }
            srf_mem.try_grow_row(&r)?;
            rows.push(r);
        }
        Ok((names, col_types, rows))
    }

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
        col_defs: &[RowField],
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

        if is_to_record_srf(name) {
            if col_defs.is_empty() {
                return Err(SqlError::syntax(
                    "a column definition list is required for functions returning \"record\"",
                ));
            }
            if args.len() != 1 {
                let mut vals = Vec::with_capacity(args.len());
                for arg in args {
                    let resolved = self.resolve_expr(arg, &[], &[], ctes)?;
                    vals.push(self.eval_expr_full(&resolved, &env, ctes)?);
                }
                return Err(extensions::undefined_function(name, &vals));
            }
            let fields = self.resolve_col_defs(col_defs)?;
            let resolved = self.resolve_expr(argument_value(&args[0]), &[], &[], ctes)?;
            let val = self.eval_expr_full(&resolved, &env, ctes)?;
            let json = eval_json_value(name, &val, std::slice::from_ref(&val))?;
            let mut rows = self.eval_json_record_rows(name, &fields, None, json)?;
            if with_ordinality {
                for (i, row) in rows.iter_mut().enumerate() {
                    self.interrupt.tick()?;
                    row.push(Value::Int64(i as i64 + 1));
                }
            }
            let (names, types) =
                fields_to_bindings(name, &fields, alias, col_aliases, with_ordinality);
            return Ok((names, types, rows));
        }

        if !col_defs.is_empty() {
            return Err(SqlError::syntax(
                "a column definition list is only allowed for functions returning \"record\"",
            ));
        }

        if is_populate_record_srf(name) {
            if args.len() != 2 {
                let mut vals = Vec::with_capacity(args.len());
                for arg in args {
                    let resolved = self.resolve_expr(arg, &[], &[], ctes)?;
                    vals.push(self.eval_expr_full(&resolved, &env, ctes)?);
                }
                return Err(extensions::undefined_function(name, &vals));
            }
            let row_type = self.with_types(&[], &[], ctes, |tenv| {
                self.resolve_populate_record_row_type(name, &args[0], Some(tenv))
            })?;
            let fields = row_type.fields();
            let base_val = self.eval_populate_base_arg(&args[0], &row_type, &env, ctes)?;
            let json_expr = self.resolve_expr(argument_value(&args[1]), &[], &[], ctes)?;
            let json_val = self.eval_expr_full(&json_expr, &env, ctes)?;
            let json = eval_json_value(name, &json_val, &[base_val.clone(), json_val.clone()])?;
            let base_slice = match &base_val {
                Value::Row(r) => Some(r.values()),
                _ => None,
            };
            let mut rows = self.eval_json_record_rows(name, fields, base_slice, json)?;
            if with_ordinality {
                for (i, row) in rows.iter_mut().enumerate() {
                    self.interrupt.tick()?;
                    row.push(Value::Int64(i as i64 + 1));
                }
            }
            let (names, types) =
                fields_to_bindings(name, fields, alias, col_aliases, with_ordinality);
            return Ok((names, types, rows));
        }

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
        let mut rows = self.fixed_function_rows(name, &values)?;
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
        if is_to_record_srf(name) {
            return Err(SqlError::syntax(
                "a column definition list is required for functions returning \"record\"",
            ));
        }
        if is_populate_record_srf(name) {
            if args.len() != 2 {
                return Err(SqlError::Pg {
                    code: "42883",
                    message: format!("function {name} takes 2 arguments"),
                });
            }
            let row_type = self.with_types(env.col_names, env.types, ctes, |tenv| {
                self.resolve_populate_record_row_type(name, &args[0], Some(tenv))
            })?;
            let fields = row_type.fields();
            let base_val = self.eval_populate_base_arg(&args[0], &row_type, env, ctes)?;
            let json_expr =
                self.resolve_expr(argument_value(&args[1]), env.col_names, env.types, ctes)?;
            let json_val = self.eval_expr_full(&json_expr, env, ctes)?;
            let json = eval_json_value(name, &json_val, &[base_val.clone(), json_val.clone()])?;
            let base_slice = match &base_val {
                Value::Row(r) => Some(r.values()),
                _ => None,
            };
            let rows = self.eval_json_record_rows(name, fields, base_slice, json)?;
            let out_type = match base_val {
                Value::Row(r) if !r.row_type().is_record() => r.row_type().clone(),
                _ => row_type,
            };
            return Ok(rows
                .into_iter()
                .map(|r| Row::new(out_type.clone(), r).into())
                .collect());
        }
        let mut values = Vec::with_capacity(args.len());
        for arg in args {
            values.push(self.eval_expr_full(arg, env, ctes)?);
        }
        let rows = self.fixed_function_rows(name, &values)?;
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

    /// If `tf` is a single-column scalar-returning function in `FROM` (not composite, not
    /// `record`, and without `WITH ORDINALITY`), return its output column name.
    ///
    /// In PostgreSQL, bare references to the table alias of such an `RTE_FUNCTION` (e.g.
    /// `SELECT t` or `t ->> 'k'` on `jsonb_array_elements(...) AS t`, or `SELECT t` on
    /// `unnest(arr) AS t(v)` or `RETURNS TABLE(x int)`) resolve to that single scalar column
    /// (`t.value` / `t.v` / `t.x`) rather than a whole-row composite `record`.
    pub(super) fn scalar_srf_column(
        &self,
        tf: &TableFactor,
        relation: &DescribeRelation,
        env: &TypeEnv<'_>,
    ) -> Option<String> {
        if relation.0.len() != 1 {
            return None;
        }
        let col = &relation.0[0].1;
        match tf {
            TableFactor::GenerateSeries { .. } => Some(col.clone()),
            TableFactor::Unnest {
                exprs,
                is_call,
                without_unnest,
                with_ordinality: false,
                col_defs,
                ..
            } if col_defs.is_empty() && exprs.len() == 1 => {
                if *is_call {
                    let Expr::Function { name, args, .. } = &exprs[0] else {
                        return None;
                    };
                    let types = args.iter().map(|e| static_type(e, env)).collect();
                    self.function_is_scalar_srf(name, args, types)
                        .then(|| col.clone())
                } else if *without_unnest {
                    let Expr::Function { name, .. } = &exprs[0] else {
                        return None;
                    };
                    if is_to_record_srf(name) || is_populate_record_srf(name) {
                        return None;
                    }
                    if is_builtin_srf(name)
                        || !matches!(relation.1.first(), Some(DataType::Composite(_)))
                    {
                        Some(col.clone())
                    } else {
                        None
                    }
                } else {
                    (!matches!(relation.1.first(), Some(DataType::Composite(_))))
                        .then(|| col.clone())
                }
            }
            _ => None,
        }
    }

    /// Fast O(AST) check: whether `stmt` contains at least one single-column scalar SRF whose
    /// qualifier is referenced as a bare identifier or `qualifier.*` expression. Avoids cloning
    /// `stmt` or running `Describer` (which would re-enter `columns_of_relation` on deep view
    /// chains like `w20 -> f19() -> w19 -> ...`) when no rewrite is possible.
    #[inline(never)]
    pub(super) fn stmt_may_need_scalar_srf_rewrite(&self, stmt: &Statement) -> bool {
        let mut scan = ScalarSrfScan {
            session: self,
            qualifiers: HashSet::new(),
            all_scalar_qualifiers: HashSet::new(),
            refs: HashSet::new(),
            star_refs: HashSet::new(),
        };
        scan.statement(stmt);
        scan.has_match()
    }

    /// Same as [`Self::stmt_may_need_scalar_srf_rewrite`] for a standalone expression.
    #[inline(never)]
    pub(super) fn expr_may_need_scalar_srf_rewrite(&self, expr: &Expr) -> bool {
        let mut scan = ScalarSrfScan {
            session: self,
            qualifiers: HashSet::new(),
            all_scalar_qualifiers: HashSet::new(),
            refs: HashSet::new(),
            star_refs: HashSet::new(),
        };
        scan.expr(expr);
        scan.has_match()
    }

    /// Rewrite bare table-alias references (and `alias.*` expression references) to single-column
    /// scalar functions in `FROM` into `alias.col`, matching PostgreSQL's `RTE_FUNCTION` rule.
    /// Returns `true` if any expression was rewritten.
    #[inline(never)]
    pub(super) fn resolve_scalar_srf_aliases(&self, stmt: &mut Statement) -> bool {
        if !self.stmt_may_need_scalar_srf_rewrite(stmt) {
            return false;
        }
        let mut d = Describer::new(self, None);
        d.add_transitions();
        let mut resolver = ScalarSrfResolver {
            session: self,
            scopes: Vec::new(),
            rewrites: 0,
        };
        resolver.statement(&d, stmt);
        resolver.rewrites > 0
    }

    /// Same as [`Self::resolve_scalar_srf_aliases`] for a standalone expression (e.g. a subquery
    /// inside a PL/pgSQL expression).
    #[inline(never)]
    pub(super) fn resolve_scalar_srf_aliases_in_expr(&self, expr: &mut Expr) -> bool {
        if !self.expr_may_need_scalar_srf_rewrite(expr) {
            return false;
        }
        let mut d = Describer::new(self, None);
        d.add_transitions();
        let mut resolver = ScalarSrfResolver {
            session: self,
            scopes: Vec::new(),
            rewrites: 0,
        };
        let empty = DescribeRelation::default();
        let subquery = |q: &Query, env: &TypeEnv<'_>| d.query_types_in(q, env);
        let env = d.env(&empty, None, &subquery);
        resolver.expr(&d, expr, &env);
        resolver.rewrites > 0
    }
}

/// Fast, non-recursive AST pre-scan that collects candidate single-column scalar SRF qualifiers
/// and bare/`alias.*` expression references without invoking `Describer` or expanding views.
struct ScalarSrfScan<'a> {
    session: &'a Session,
    qualifiers: HashSet<String>,
    all_scalar_qualifiers: HashSet<String>,
    refs: HashSet<String>,
    star_refs: HashSet<String>,
}

impl ScalarSrfScan<'_> {
    fn has_match(&self) -> bool {
        (!self.qualifiers.is_empty() && self.qualifiers.iter().any(|q| self.refs.contains(q)))
            || (!self.all_scalar_qualifiers.is_empty()
                && self
                    .all_scalar_qualifiers
                    .iter()
                    .any(|q| self.star_refs.contains(q)))
    }

    fn statement(&mut self, stmt: &Statement) {
        match stmt {
            Statement::Query(q) => self.query(q),
            Statement::CreateView { query: q, .. }
            | Statement::CopyToStdout {
                source: CopySource::Query(q),
                ..
            } => self.query(q),
            Statement::CreateTableAs(ctas) => self.query(&ctas.query),
            Statement::CreateMaterializedView(mv) => self.query(&mv.query),
            Statement::Explain { inner, .. } => self.statement(inner),
            Statement::Insert(ins) => self.insert(ins),
            Statement::Update(upd) => self.update(upd),
            Statement::Delete(del) => self.delete(del),
            Statement::Merge(merge) => self.merge(merge),
            Statement::Call(call) => call.args.iter().for_each(|e| self.expr(e)),
            _ => {}
        }
    }

    fn with_ctes(&mut self, ctes: &[Cte]) {
        for cte in ctes {
            match &cte.body {
                CteBody::Query(q) => self.query(q),
                CteBody::Insert(ins) => self.insert(ins),
                CteBody::Update(upd) => self.update(upd),
                CteBody::Delete(del) => self.delete(del),
            }
        }
    }

    fn query(&mut self, q: &Query) {
        self.with_ctes(&q.with);
        self.body(&q.body);
        q.order_by.iter().for_each(|o| self.expr(&o.expr));
        q.limit.iter().chain(&q.offset).for_each(|e| self.expr(e));
    }

    fn body(&mut self, body: &SetExpr) {
        match body {
            SetExpr::Select(sel) => self.select(sel),
            SetExpr::Query(q) => self.query(q),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                self.body(left);
                self.body(right);
            }
            SetExpr::Values(rows) => rows.iter().flatten().for_each(|e| self.expr(e)),
        }
    }

    fn select(&mut self, sel: &SelectStmt) {
        self.from(&sel.from, &sel.joins);
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                self.expr(expr);
            }
        }
        sel.where_clause
            .iter()
            .chain(&sel.having)
            .chain(&sel.distinct_on)
            .for_each(|e| self.expr(e));
        sel.for_each_group_expr(&mut |e| self.expr(e));
    }

    fn insert(&mut self, ins: &InsertStmt) {
        self.with_ctes(&ins.with);
        match &ins.source {
            InsertSource::Query(q) => self.query(q),
            InsertSource::Values(rows) => rows.iter().flatten().for_each(|e| self.expr(e)),
            InsertSource::DefaultValues => {}
        }
        if let Some(oc) = &ins.on_conflict {
            oc.target_where.iter().for_each(|e| self.expr(e));
            if let OnConflictAction::DoUpdate {
                assignments,
                where_clause,
            } = &oc.action
            {
                assignments.iter().for_each(|(_, e)| self.expr(e));
                where_clause.iter().for_each(|e| self.expr(e));
            }
        }
        for item in &ins.returning {
            if let SelectItem::Expr { expr, .. } = item {
                self.expr(expr);
            }
        }
    }

    fn update(&mut self, upd: &UpdateStmt) {
        self.with_ctes(&upd.with);
        self.from(&upd.from, &upd.from_joins);
        upd.assignments.iter().for_each(|(_, e)| self.expr(e));
        upd.where_clause.iter().for_each(|e| self.expr(e));
        for item in &upd.returning {
            if let SelectItem::Expr { expr, .. } = item {
                self.expr(expr);
            }
        }
    }

    fn delete(&mut self, del: &DeleteStmt) {
        self.with_ctes(&del.with);
        self.from(&del.using, &del.using_joins);
        del.where_clause.iter().for_each(|e| self.expr(e));
        for item in &del.returning {
            if let SelectItem::Expr { expr, .. } = item {
                self.expr(expr);
            }
        }
    }

    fn merge(&mut self, merge: &MergeStmt) {
        self.with_ctes(&merge.with);
        self.factor(&merge.source);
        self.expr(&merge.on);
        for clause in &merge.clauses {
            clause.condition.iter().for_each(|e| self.expr(e));
            match &clause.action {
                MergeAction::Update { assignments } => {
                    assignments.iter().for_each(|(_, e)| self.expr(e));
                }
                MergeAction::Insert {
                    values: Some(vals), ..
                } => vals.iter().for_each(|e| self.expr(e)),
                MergeAction::Insert { values: None, .. }
                | MergeAction::Delete
                | MergeAction::DoNothing => {}
            }
        }
        for item in &merge.returning {
            if let SelectItem::Expr { expr, .. } = item {
                self.expr(expr);
            }
        }
    }

    fn from(&mut self, from: &[TableFactor], joins: &[Join]) {
        from.iter().for_each(|tf| self.factor(tf));
        for j in joins {
            self.factor(&j.right);
            j.on.iter().for_each(|e| self.expr(e));
        }
    }

    fn factor(&mut self, tf: &TableFactor) {
        if let Some((from, joins)) = tf.as_joins() {
            self.from(from, joins);
            return;
        }
        match tf {
            TableFactor::Table { .. } => {}
            TableFactor::Subquery { query, .. } => self.query(query),
            TableFactor::GenerateSeries {
                start,
                stop,
                step,
                alias,
                column,
                ..
            } => {
                self.expr(start);
                self.expr(stop);
                step.iter().for_each(|e| self.expr(e));
                let qual = alias
                    .as_deref()
                    .unwrap_or("generate_series")
                    .to_ascii_lowercase();
                if column.is_some() {
                    self.qualifiers.insert(qual.clone());
                }
                self.all_scalar_qualifiers.insert(qual);
            }
            TableFactor::Unnest {
                exprs,
                is_call,
                without_unnest,
                with_ordinality,
                alias,
                col_aliases,
                col_defs,
                ..
            } => {
                exprs.iter().for_each(|e| self.expr(e));
                if *with_ordinality || !col_defs.is_empty() || exprs.len() != 1 {
                    return;
                }
                let (is_scalar, default_qual, may_differ) = if *is_call {
                    match &exprs[0] {
                        Expr::Function { name, .. } => (
                            self.session.function_may_be_scalar_srf(name),
                            base_name(name),
                            true,
                        ),
                        _ => (false, "", false),
                    }
                } else if *without_unnest {
                    match &exprs[0] {
                        Expr::Function { name, .. } => {
                            if is_to_record_srf(name) || is_populate_record_srf(name) {
                                (false, "", false)
                            } else if let Some(schema) = builtin_srf_schema(name) {
                                let is_one = schema.len() == 1;
                                let has_out = schema.first().is_some_and(|(o, _)| o.is_some());
                                (is_one, base_name(name), has_out || !col_aliases.is_empty())
                            } else {
                                let has_out = builtin_unnest_out_name(exprs, true).is_some();
                                (true, base_name(name), has_out || !col_aliases.is_empty())
                            }
                        }
                        _ => (false, "", false),
                    }
                } else {
                    (true, "unnest", !col_aliases.is_empty())
                };
                if is_scalar {
                    let qual = alias
                        .as_deref()
                        .unwrap_or(default_qual)
                        .to_ascii_lowercase();
                    if may_differ {
                        self.qualifiers.insert(qual.clone());
                    }
                    self.all_scalar_qualifiers.insert(qual);
                }
            }
        }
    }

    fn expr(&mut self, expr: &Expr) {
        match expr {
            Expr::Identifier(name) => {
                self.refs.insert(name.to_ascii_lowercase());
                return;
            }
            Expr::CompoundIdent(parts) => {
                if let [table, star] = &parts[..]
                    && star == "*"
                {
                    let lower = table.to_ascii_lowercase();
                    self.refs.insert(lower.clone());
                    self.star_refs.insert(lower);
                }
                return;
            }
            Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
                self.query(q);
                return;
            }
            Expr::InSubquery { expr, subquery, .. } => {
                self.expr(expr);
                self.query(subquery);
                return;
            }
            _ => {}
        }
        for_each_child(expr, &mut |child| self.expr(child));
    }
}

#[derive(Default)]
struct SrfScope {
    /// Column names visible in this scope (lower-case matching via `eq_ignore_ascii_case`).
    columns: Vec<String>,
    /// `(qualifier, scalar_col)` for every `FROM` item in this scope. `Some(col)` when the item is
    /// a single-column scalar-returning function; `None` for regular tables, subqueries, and
    /// composite/record/multi-column SRFs (so they properly shadow outer scalar SRFs).
    items: Vec<(String, Option<String>)>,
}

struct ScalarSrfResolver<'a> {
    session: &'a Session,
    scopes: Vec<SrfScope>,
    rewrites: usize,
}

impl ScalarSrfResolver<'_> {
    fn statement(&mut self, d: &Describer<'_>, stmt: &mut Statement) {
        match stmt {
            Statement::Query(q) => {
                self.query(d, q, None);
            }
            Statement::CreateView { query, .. } => {
                self.query(d, query, None);
            }
            Statement::CreateTableAs(ctas) => {
                self.query(d, &mut ctas.query, None);
            }
            Statement::CreateMaterializedView(mv) => {
                self.query(d, &mut mv.query, None);
            }
            Statement::CopyToStdout {
                source: CopySource::Query(query),
                ..
            } => {
                self.query(d, query, None);
            }
            Statement::Explain { inner, .. } => self.statement(d, inner),
            Statement::Insert(ins) => self.insert(d, ins),
            Statement::Update(upd) => self.update(d, upd),
            Statement::Delete(del) => self.delete(d, del),
            Statement::Merge(merge) => self.merge(d, merge),
            Statement::Call(call) => {
                let empty = DescribeRelation::default();
                let subquery = |q: &Query, env: &TypeEnv<'_>| d.query_types_in(q, env);
                let env = d.env(&empty, None, &subquery);
                for arg in &mut call.args {
                    self.expr(d, arg, &env);
                }
            }
            _ => {}
        }
    }

    fn with_ctes<'a>(
        &mut self,
        d: &Describer<'a>,
        ctes: &mut [Cte],
        recursive: bool,
        parent: Option<&TypeEnv<'_>>,
    ) -> Describer<'a> {
        let mut inner = d.nested();
        for cte in ctes {
            if recursive {
                inner.add_cte(cte, true, parent);
            }
            match &mut cte.body {
                CteBody::Query(q) => {
                    self.query(&inner, q, parent);
                }
                CteBody::Insert(ins) => self.insert(&inner, ins),
                CteBody::Update(upd) => self.update(&inner, upd),
                CteBody::Delete(del) => self.delete(&inner, del),
            }
            inner.add_cte(cte, recursive, parent);
        }
        inner
    }

    fn query(
        &mut self,
        d: &Describer<'_>,
        q: &mut Query,
        parent: Option<&TypeEnv<'_>>,
    ) -> DescribeColumns {
        let inner = self.with_ctes(d, &mut q.with, q.recursive, parent);
        let cols = match &mut q.body {
            SetExpr::Select(sel) => self.select(&inner, sel, &mut q.order_by, parent),
            body => {
                let cols = self.body(&inner, body, parent);
                let empty = DescribeRelation::default();
                let subquery = |sq: &Query, env: &TypeEnv<'_>| inner.query_types_in(sq, env);
                let env = inner.env(&empty, parent, &subquery);
                for ob in &mut q.order_by {
                    self.expr(&inner, &mut ob.expr, &env);
                }
                cols
            }
        };
        let empty = DescribeRelation::default();
        let subquery = |sq: &Query, env: &TypeEnv<'_>| inner.query_types_in(sq, env);
        let env = inner.env(&empty, parent, &subquery);
        for e in q.limit.iter_mut().chain(&mut q.offset) {
            self.expr(&inner, e, &env);
        }
        cols
    }

    fn body(
        &mut self,
        d: &Describer<'_>,
        body: &mut SetExpr,
        parent: Option<&TypeEnv<'_>>,
    ) -> DescribeColumns {
        match body {
            SetExpr::Select(sel) => self.select(d, sel, &mut [], parent),
            SetExpr::Query(q) => self.query(d, q, parent),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => {
                let mut cols = self.body(d, left, parent);
                let right_cols = self.body(d, right, parent);
                for (l, r) in cols.iter_mut().zip(right_cols) {
                    if let Ok(t) = unify_or_fail("", [&l.1, &r.1].into_iter()) {
                        l.1 = t;
                    }
                }
                cols
            }
            SetExpr::Values(rows) => {
                let empty = DescribeRelation::default();
                let subquery = |sq: &Query, env: &TypeEnv<'_>| d.query_types_in(sq, env);
                let env = d.env(&empty, parent, &subquery);
                for row in &mut *rows {
                    for e in row {
                        self.expr(d, e, &env);
                    }
                }
                let unknown = |_| vec![None; rows.first().map_or(0, Vec::len)];
                values_types(rows, &env)
                    .unwrap_or_else(unknown)
                    .into_iter()
                    .enumerate()
                    .map(|(i, t)| (format!("column{}", i + 1), t))
                    .collect()
            }
        }
    }

    fn target_relation(
        &self,
        d: &Describer<'_>,
        schema: &Option<String>,
        table: &str,
        alias: &Option<String>,
    ) -> (DescribeRelation, String) {
        let cols = d.table(schema.as_deref(), table);
        let qual = alias.clone().unwrap_or_else(|| table.to_string());
        let rel = cols
            .into_iter()
            .map(|c| ((Some(qual.clone()), c.name), c.data_type))
            .unzip();
        (rel, qual)
    }

    fn insert(&mut self, d: &Describer<'_>, ins: &mut InsertStmt) {
        let inner = self.with_ctes(d, &mut ins.with, ins.recursive, None);
        match &mut ins.source {
            InsertSource::Query(q) => {
                self.query(&inner, q, None);
            }
            InsertSource::Values(rows) => {
                let empty = DescribeRelation::default();
                let subquery = |sq: &Query, env: &TypeEnv<'_>| inner.query_types_in(sq, env);
                let env = inner.env(&empty, None, &subquery);
                for row in rows {
                    for e in row {
                        self.expr(&inner, e, &env);
                    }
                }
            }
            InsertSource::DefaultValues => {}
        }
        let (rel, qual) = self.target_relation(&inner, &ins.schema, &ins.table, &ins.alias);
        let mut scope = SrfScope::default();
        scope.columns.extend(rel.0.iter().map(|(_, c)| c.clone()));
        scope.items.push((qual, None));
        self.scopes.push(scope);
        let subquery = |sq: &Query, env: &TypeEnv<'_>| inner.query_types_in(sq, env);
        let env = inner.env(&rel, None, &subquery);
        if let Some(oc) = &mut ins.on_conflict {
            if let Some(w) = &mut oc.target_where {
                self.expr(&inner, w, &env);
            }
            if let OnConflictAction::DoUpdate {
                assignments,
                where_clause,
            } = &mut oc.action
            {
                for (_, e) in assignments {
                    self.expr(&inner, e, &env);
                }
                if let Some(w) = where_clause {
                    self.expr(&inner, w, &env);
                }
            }
        }
        for item in &mut ins.returning {
            self.select_item(&inner, item, &env);
        }
        self.scopes.pop();
    }

    fn update(&mut self, d: &Describer<'_>, upd: &mut UpdateStmt) {
        let inner = self.with_ctes(d, &mut upd.with, upd.recursive, None);
        let (mut rel, qual) = self.target_relation(&inner, &upd.schema, &upd.table, &upd.alias);
        let mut scope = SrfScope::default();
        scope.columns.extend(rel.0.iter().map(|(_, c)| c.clone()));
        scope.items.push((qual, None));
        self.scopes.push(scope);
        self.from(&inner, &mut upd.from, &mut upd.from_joins, &mut rel, None);
        let subquery = |sq: &Query, env: &TypeEnv<'_>| inner.query_types_in(sq, env);
        let env = inner.env(&rel, None, &subquery);
        for (_, e) in &mut upd.assignments {
            self.expr(&inner, e, &env);
        }
        if let Some(w) = &mut upd.where_clause {
            self.expr(&inner, w, &env);
        }
        for item in &mut upd.returning {
            self.select_item(&inner, item, &env);
        }
        self.scopes.pop();
    }

    fn delete(&mut self, d: &Describer<'_>, del: &mut DeleteStmt) {
        let inner = self.with_ctes(d, &mut del.with, del.recursive, None);
        let (mut rel, qual) = self.target_relation(&inner, &del.schema, &del.table, &del.alias);
        let mut scope = SrfScope::default();
        scope.columns.extend(rel.0.iter().map(|(_, c)| c.clone()));
        scope.items.push((qual, None));
        self.scopes.push(scope);
        self.from(&inner, &mut del.using, &mut del.using_joins, &mut rel, None);
        let subquery = |sq: &Query, env: &TypeEnv<'_>| inner.query_types_in(sq, env);
        let env = inner.env(&rel, None, &subquery);
        if let Some(w) = &mut del.where_clause {
            self.expr(&inner, w, &env);
        }
        for item in &mut del.returning {
            self.select_item(&inner, item, &env);
        }
        self.scopes.pop();
    }

    fn merge(&mut self, d: &Describer<'_>, merge: &mut MergeStmt) {
        let inner = self.with_ctes(d, &mut merge.with, merge.recursive, None);
        let (target_rel, target_qual) =
            self.target_relation(&inner, &merge.schema, &merge.table, &merge.alias);
        let mut src_rel = DescribeRelation::default();
        self.scopes.push(SrfScope::default());
        self.factor(&inner, &mut merge.source, &mut src_rel, None);
        let src_scope = self.scopes.pop().unwrap_or_default();

        let mut both_rel = target_rel.clone();
        both_rel.0.extend(src_rel.0.iter().cloned());
        both_rel.1.extend(src_rel.1.iter().cloned());

        let mut target_scope = SrfScope::default();
        target_scope
            .columns
            .extend(target_rel.0.iter().map(|(_, c)| c.clone()));
        target_scope.items.push((target_qual.clone(), None));

        let mut both_scope = SrfScope::default();
        both_scope
            .columns
            .extend(target_scope.columns.iter().cloned());
        both_scope.items.extend(target_scope.items.iter().cloned());
        both_scope.columns.extend(src_scope.columns.iter().cloned());
        both_scope.items.extend(src_scope.items.iter().cloned());

        self.scopes.push(both_scope);
        let subquery = |sq: &Query, env: &TypeEnv<'_>| inner.query_types_in(sq, env);
        let env = inner.env(&both_rel, None, &subquery);
        self.expr(&inner, &mut merge.on, &env);
        for clause in &mut merge.clauses {
            let clause_scope = match clause.match_kind {
                MergeMatchKind::Matched => None,
                MergeMatchKind::NotMatchedByTarget => {
                    let mut s = SrfScope::default();
                    s.columns.extend(src_scope.columns.iter().cloned());
                    s.items.extend(src_scope.items.iter().cloned());
                    Some(s)
                }
                MergeMatchKind::NotMatchedBySource => {
                    let mut s = SrfScope::default();
                    s.columns.extend(target_scope.columns.iter().cloned());
                    s.items.extend(target_scope.items.iter().cloned());
                    Some(s)
                }
            };
            // Temporarily replace `both_scope` so target columns do not shadow source aliases
            // in `WHEN NOT MATCHED`, and source aliases do not leak into `WHEN NOT MATCHED BY SOURCE`.
            let saved = clause_scope.map(|s| {
                let prev = self.scopes.pop();
                self.scopes.push(s);
                prev
            });
            let clause_env = match clause.match_kind {
                MergeMatchKind::Matched => inner.env(&both_rel, None, &subquery),
                MergeMatchKind::NotMatchedByTarget => inner.env(&src_rel, None, &subquery),
                MergeMatchKind::NotMatchedBySource => inner.env(&target_rel, None, &subquery),
            };
            if let Some(cond) = &mut clause.condition {
                self.expr(&inner, cond, &clause_env);
            }
            match &mut clause.action {
                MergeAction::Update { assignments } => {
                    for (_, e) in assignments {
                        self.expr(&inner, e, &clause_env);
                    }
                }
                MergeAction::Insert {
                    values: Some(vals), ..
                } => {
                    for e in vals {
                        self.expr(&inner, e, &clause_env);
                    }
                }
                MergeAction::Insert { values: None, .. }
                | MergeAction::Delete
                | MergeAction::DoNothing => {}
            }
            if let Some(prev) = saved {
                self.scopes.pop();
                if let Some(prev) = prev {
                    self.scopes.push(prev);
                }
            }
        }
        for item in &mut merge.returning {
            self.select_item(&inner, item, &env);
        }
        self.scopes.pop();
    }

    fn select(
        &mut self,
        d: &Describer<'_>,
        sel: &mut SelectStmt,
        order_by: &mut [OrderByExpr],
        parent: Option<&TypeEnv<'_>>,
    ) -> DescribeColumns {
        let mut rel = DescribeRelation::default();
        self.scopes.push(SrfScope::default());
        self.from(d, &mut sel.from, &mut sel.joins, &mut rel, parent);
        let subquery = |sq: &Query, env: &TypeEnv<'_>| d.query_types_in(sq, env);
        let env = d.env(&rel, parent, &subquery);

        // Explicit or implicit SELECT output names take precedence over table aliases in GROUP BY.
        let select_aliases: Vec<String> = sel.projection.iter().filter_map(item_name).collect();

        for item in &mut sel.projection {
            self.select_item(d, item, &env);
        }
        let output_names: Vec<String> = sel.projection.iter().filter_map(item_name).collect();

        if let Some(w) = &mut sel.where_clause {
            self.expr(d, w, &env);
        }
        if let Some(h) = &mut sel.having {
            self.expr(d, h, &env);
        }
        for g in &mut sel.group_by {
            let _ = g.try_for_each_expr_mut(&mut |e| {
                let is_alias = matches!(e, Expr::Identifier(name)
                    if select_aliases.iter().any(|a| a.eq_ignore_ascii_case(name)));
                if !is_alias {
                    self.expr(d, e, &env);
                }
                Ok::<(), SqlError>(())
            });
        }
        for e in (sel.distinct_on.iter_mut()).chain(order_by.iter_mut().map(|o| &mut o.expr)) {
            let is_output = matches!(e, Expr::Identifier(name)
                if output_names.iter().any(|o| o.eq_ignore_ascii_case(name)));
            if !is_output {
                self.expr(d, e, &env);
            }
        }
        let out_cols = d.outputs_in(&sel.projection, &env);
        self.scopes.pop();
        out_cols
    }

    fn from(
        &mut self,
        d: &Describer<'_>,
        from: &mut [TableFactor],
        joins: &mut [Join],
        rel: &mut DescribeRelation,
        parent: Option<&TypeEnv<'_>>,
    ) {
        for tf in from {
            self.factor(d, tf, rel, parent);
        }
        for join in joins {
            let left = rel.0.len();
            self.factor(d, &mut join.right, rel, parent);
            let natural_cols;
            let using_cols: &[String] = if join.natural {
                natural_cols =
                    natural_common_columns(&rel.0[..left], &rel.0[left..]).unwrap_or_default();
                &natural_cols
            } else {
                &join.using
            };
            if !using_cols.is_empty() {
                let (names, types) = std::mem::take(rel);
                let (names, types, _) = merge_using_columns_for(
                    (names, types, Vec::new()),
                    join.join_type,
                    using_cols,
                    left,
                );
                *rel = (names, types);
            }
            if let Some(on) = &mut join.on {
                let subquery = |sq: &Query, env: &TypeEnv<'_>| d.query_types_in(sq, env);
                let env = d.env(rel, parent, &subquery);
                self.expr(d, on, &env);
            }
        }
    }

    fn factor(
        &mut self,
        d: &Describer<'_>,
        tf: &mut TableFactor,
        rel: &mut DescribeRelation,
        parent: Option<&TypeEnv<'_>>,
    ) {
        if tf.as_joins().is_some()
            && let TableFactor::Subquery { query, .. } = tf
            && let SetExpr::Select(sel) = &mut query.body
        {
            // Parenthesized joins isolate their `ON` / `USING` / `NATURAL` scope from preceding tables.
            let mut sub_rel = DescribeRelation::default();
            self.from(d, &mut sel.from, &mut sel.joins, &mut sub_rel, parent);
            rel.0.extend(sub_rel.0);
            rel.1.extend(sub_rel.1);
            return;
        }
        if let TableFactor::Subquery {
            query,
            alias,
            col_aliases,
            lateral,
        } = tf
        {
            // Walk the subquery once and reuse its output columns directly instead of calling
            // `d.factor` (which would re-walk nested subqueries quadratically).
            let cols = if *lateral {
                let subquery = |sq: &Query, env: &TypeEnv<'_>| d.query_types_in(sq, env);
                let env = d.env(rel, parent, &subquery);
                self.query(d, query, Some(&env))
            } else {
                // Non-LATERAL subquery cannot see sibling FROM items in the current scope.
                let cur = self.scopes.pop();
                let cols = self.query(d, query, parent);
                if let Some(cur) = cur {
                    self.scopes.push(cur);
                }
                cols
            };
            let added: DescribeRelation = cols
                .into_iter()
                .enumerate()
                .map(|(i, (col, dt))| {
                    let name = col_aliases.get(i).cloned().unwrap_or(col);
                    ((alias.clone(), name), dt.unwrap_or(DataType::Text))
                })
                .unzip();
            if let Some(scope) = self.scopes.last_mut() {
                scope.columns.extend(added.0.iter().map(|(_, c)| c.clone()));
                if let Some(q) = alias {
                    scope.items.push((q.clone(), None));
                }
            }
            rel.0.extend(added.0);
            rel.1.extend(added.1);
            return;
        }
        match tf {
            TableFactor::Subquery { .. } => unreachable!(),
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => {
                let subquery = |sq: &Query, env: &TypeEnv<'_>| d.query_types_in(sq, env);
                let env = d.env(rel, parent, &subquery);
                self.expr(d, start, &env);
                self.expr(d, stop, &env);
                if let Some(s) = step {
                    self.expr(d, s, &env);
                }
            }
            TableFactor::Unnest { exprs, .. } => {
                let subquery = |sq: &Query, env: &TypeEnv<'_>| d.query_types_in(sq, env);
                let env = d.env(rel, parent, &subquery);
                for e in exprs {
                    self.expr(d, e, &env);
                }
            }
            TableFactor::Table { .. } => {}
        }

        let added = d.factor(tf, rel, parent);
        let subquery = |sq: &Query, env: &TypeEnv<'_>| d.query_types_in(sq, env);
        let env = d.env(rel, parent, &subquery);
        let scalar_col = self.session.scalar_srf_column(tf, &added, &env);
        let qual = added
            .0
            .first()
            .and_then(|(q, _)| q.clone())
            .or_else(|| match tf {
                TableFactor::Table { name, alias, .. } => {
                    Some(alias.clone().unwrap_or_else(|| name.clone()))
                }
                TableFactor::Subquery { alias, .. }
                | TableFactor::GenerateSeries { alias, .. }
                | TableFactor::Unnest { alias, .. } => alias.clone(),
            });
        if let Some(scope) = self.scopes.last_mut() {
            scope.columns.extend(added.0.iter().map(|(_, c)| c.clone()));
            if let Some(q) = qual {
                scope.items.push((q, scalar_col));
            }
        }
        rel.0.extend(added.0);
        rel.1.extend(added.1);
    }

    fn select_item(&mut self, d: &Describer<'_>, item: &mut SelectItem, env: &TypeEnv<'_>) {
        if let SelectItem::Expr { expr, alias } = item {
            if alias.is_none() {
                let orig = default_expr_name(expr);
                let before = self.rewrites;
                self.expr(d, expr, env);
                if self.rewrites != before && default_expr_name(expr) != orig {
                    *alias = Some(orig);
                }
            } else {
                self.expr(d, expr, env);
            }
        }
    }

    fn lookup_scalar_ident(&self, name: &str) -> Option<(String, String)> {
        // Columns in any enclosing scope take precedence over table aliases (PostgreSQL rule).
        for scope in self.scopes.iter().rev() {
            if scope.columns.iter().any(|c| c.eq_ignore_ascii_case(name)) {
                return None;
            }
        }
        for scope in self.scopes.iter().rev() {
            if let Some((qual, scalar_col)) = scope
                .items
                .iter()
                .find(|(q, _)| q.eq_ignore_ascii_case(name))
            {
                return scalar_col.as_ref().map(|col| (qual.clone(), col.clone()));
            }
        }
        None
    }

    fn lookup_scalar_star(&self, table: &str) -> Option<(String, String)> {
        for scope in self.scopes.iter().rev() {
            if let Some((qual, scalar_col)) = scope
                .items
                .iter()
                .find(|(q, _)| q.eq_ignore_ascii_case(table))
            {
                return scalar_col.as_ref().map(|col| (qual.clone(), col.clone()));
            }
        }
        None
    }

    fn resolve_scalar_ref(&self, expr: &Expr) -> Option<Expr> {
        match expr {
            Expr::Identifier(name) => self
                .lookup_scalar_ident(name)
                .map(|(q, c)| Expr::CompoundIdent(vec![q, c])),
            Expr::CompoundIdent(parts) => match &parts[..] {
                [table, star] if star == "*" => self
                    .lookup_scalar_star(table)
                    .map(|(q, c)| Expr::CompoundIdent(vec![q, c])),
                _ => None,
            },
            _ => None,
        }
    }

    fn expr(&mut self, d: &Describer<'_>, expr: &mut Expr, env: &TypeEnv<'_>) {
        if let Some(inner) = marked(expr)
            && let Some(rep) = self.resolve_scalar_ref(inner)
        {
            *expr = rep;
            self.rewrites += 1;
            return;
        }
        if let Some(rep) = self.resolve_scalar_ref(expr) {
            *expr = rep;
            self.rewrites += 1;
            return;
        }
        match expr {
            Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => {
                self.query(d, q, Some(env));
                return;
            }
            Expr::InSubquery {
                expr: inner,
                subquery: q,
                ..
            } => {
                self.expr(d, inner, env);
                self.query(d, q, Some(env));
                return;
            }
            _ => {}
        }
        for_each_child_mut(expr, &mut |child| self.expr(d, child, env));
    }
}

impl Session {
    /// Fast O(1)-catalog pre-check: whether `expr` contains a built-in SRF or a call to any
    /// user-defined function name that has a set-returning overload.
    pub(super) fn expr_may_contain_srf(&self, expr: &Expr) -> bool {
        contains_srf_matching(expr, &|e| {
            is_srf_call(e)
                || matches!(e, Expr::Function { name, over: None, .. }
                    if !is_builtin(name) && self.function_may_return_set(name))
        })
    }

    /// Fast pre-check: whether `sel` mentions any built-in or user-defined SRF in its
    /// projection, `WHERE`, `GROUP BY`, or `HAVING`.
    pub(super) fn select_may_contain_srf(&self, sel: &SelectStmt) -> bool {
        if sel
            .where_clause
            .as_ref()
            .is_some_and(|w| self.expr_may_contain_srf(w))
            || sel
                .having
                .as_ref()
                .is_some_and(|h| self.expr_may_contain_srf(h))
            || sel
                .projection
                .iter()
                .any(|item| matches!(item, SelectItem::Expr { expr, .. } if self.expr_may_contain_srf(expr)))
        {
            return true;
        }
        let mut found = false;
        sel.for_each_group_expr(&mut |g| {
            if !found && self.expr_may_contain_srf(g) {
                found = true;
            }
        });
        found
    }

    /// Whether a single AST node is a built-in or user-defined set-returning function call.
    pub(super) fn is_expr_srf(
        &self,
        expr: &Expr,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> bool {
        if is_srf_call(expr) {
            return true;
        }
        if let Expr::Function {
            name,
            function_id,
            args,
            over: None,
            ..
        } = expr
            && !is_builtin(name)
        {
            return self.is_user_srf_call(name, *function_id, args, names, types, ctes);
        }
        false
    }

    /// Exact check: whether `expr` contains a built-in or user-defined SRF.
    pub(super) fn expr_contains_srf(
        &self,
        expr: &Expr,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> bool {
        if !self.expr_may_contain_srf(expr) {
            return false;
        }
        contains_srf_matching(expr, &|e| self.is_expr_srf(e, names, types, ctes))
    }

    /// Collect innermost (leaf) built-in and user-defined SRF calls in `expr`.
    pub(super) fn collect_leaf_srfs(
        &self,
        expr: &Expr,
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
        out: &mut Vec<Expr>,
    ) {
        if !self.expr_may_contain_srf(expr) {
            return;
        }
        collect_leaf_srfs_matching(expr, &|e| self.is_expr_srf(e, names, types, ctes), out);
    }

    /// Reject PostgreSQL-disallowed SRF placements in grouped/aggregated queries:
    /// - SRFs in `HAVING` (`0A000: set-returning functions are not allowed in HAVING`)
    /// - SRFs inside aggregate or `GROUPING(...)` arguments
    ///   (`0A000: aggregate function calls cannot contain set-returning function calls`)
    #[inline(never)]
    pub(super) fn check_group_srf_placement(
        &self,
        sel: &SelectStmt,
        outer_aggs: &[Expr],
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> SqlResult<()> {
        if let Some(h) = &sel.having
            && self.expr_contains_srf(h, names, types, ctes)
        {
            return Err(SqlError::feature_not_supported(
                "set-returning functions are not allowed in HAVING",
            ));
        }
        let mut aggs = Vec::new();
        let mut groupings = Vec::new();
        let mut windows = Vec::new();
        for item in &sel.projection {
            if let SelectItem::Expr { expr, .. } = item {
                collect_aggregates(expr, &mut aggs);
                collect_groupings(expr, &mut groupings);
                collect_windows(expr, &mut windows);
            }
        }
        for oa in outer_aggs {
            if matches!(oa, Expr::Grouping(_)) {
                groupings.push(oa.clone());
            } else {
                aggs.push(oa.clone());
            }
        }
        for agg in &aggs {
            if self.expr_contains_srf(agg, names, types, ctes) {
                return Err(SqlError::feature_not_supported(
                    "aggregate function calls cannot contain set-returning function calls",
                ));
            }
        }
        for gf in &groupings {
            if self.expr_contains_srf(gf, names, types, ctes) {
                return Err(SqlError::feature_not_supported(
                    "aggregate function calls cannot contain set-returning function calls",
                ));
            }
        }
        if !windows.is_empty() {
            self.check_window_srf_placement(&windows, names, types, ctes)?;
        }
        Ok(())
    }

    /// Reject PostgreSQL-disallowed SRF placements inside window function calls:
    /// - window function arguments (`0A000: window function calls cannot contain set-returning function calls`)
    /// - window `FILTER` clause (`0A000: set-returning functions are not allowed in FILTER`)
    /// - window frame bounds (`0A000: set-returning functions are not allowed in window definitions`)
    ///
    /// `PARTITION BY` and `ORDER BY` inside `OVER (...)` remain allowed (matching PostgreSQL 18).
    #[inline(never)]
    pub(super) fn check_window_srf_placement(
        &self,
        win_exprs: &[Expr],
        names: &Bindings,
        types: &[DataType],
        ctes: &CteMap,
    ) -> SqlResult<()> {
        for win in win_exprs {
            let Expr::Function {
                args,
                filter,
                over: Some(spec),
                ..
            } = win
            else {
                continue;
            };
            for arg in args {
                if self.expr_contains_srf(arg, names, types, ctes) {
                    return Err(SqlError::feature_not_supported(
                        "window function calls cannot contain set-returning function calls",
                    ));
                }
            }
            if let Some(f) = filter
                && self.expr_contains_srf(f, names, types, ctes)
            {
                return Err(SqlError::feature_not_supported(
                    "set-returning functions are not allowed in FILTER",
                ));
            }
            if let Some(frame) = &spec.frame {
                for bound in [&frame.start, &frame.end] {
                    if let crate::ast::FrameBound::Preceding(e)
                    | crate::ast::FrameBound::Following(e) = bound
                        && self.expr_contains_srf(e, names, types, ctes)
                    {
                        return Err(SqlError::feature_not_supported(
                            "set-returning functions are not allowed in window definitions",
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// Pre-aggregation `ProjectSet` for `GROUP BY` expressions containing set-returning functions.
    ///
    /// Matches PostgreSQL 10+ semantics: evaluates leaf SRFs referenced by `GROUP BY` in lockstep
    /// (padding shorter sets with `NULL`, emitting 0 rows when all SRFs return 0 rows), repeats
    /// for nested SRFs (e.g. `unnest(regexp_matches(...))`), attaches each SRF output as a hidden
    /// column (`\0gsrf<n>`), and rewrites matching canonical expressions in `group_exprs` and
    /// `sel.projection` (outside aggregate / `GROUPING` calls) to reference those columns.
    #[inline(never)]
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    pub(super) fn expand_group_by_srfs(
        &self,
        sel: &SelectStmt,
        group_exprs: &mut [Expr],
        names: &Bindings,
        types: &[DataType],
        rows: &[Vec<Value>],
        params: &[Value],
        ctes: &CteMap,
    ) -> SqlResult<(
        SelectStmt,
        Vec<(Option<String>, String)>,
        Vec<DataType>,
        Vec<Vec<Value>>,
    )> {
        let mut cur_sel = sel.clone();
        // Preserve original output column names before rewriting expressions to placeholders.
        for item in &mut cur_sel.projection {
            if let SelectItem::Expr { expr, alias } = item
                && alias.is_none()
            {
                *alias = Some(default_expr_name(expr));
            }
        }
        let mut cur_names = names.to_vec();
        let mut cur_types = types.to_vec();
        let mut cur_rows = rows.to_vec();
        let mut next_slot = 0usize;
        let outer = self.outer();
        let track_mem = memory::is_tracking_active();

        loop {
            let mut calls: Vec<Expr> = Vec::new();
            let mut call_canons: Vec<(String, usize)> = Vec::new();
            for g in group_exprs.iter() {
                let mut found = Vec::new();
                self.collect_leaf_srfs(g, &cur_names, &cur_types, ctes, &mut found);
                for call in found {
                    let canon = canonical(&call, &cur_names);
                    if !call_canons.iter().any(|(c, _)| *c == canon) {
                        let slot = next_slot;
                        next_slot += 1;
                        calls.push(call);
                        call_canons.push((canon, slot));
                    }
                }
            }
            if calls.is_empty() {
                break;
            }

            let old_width = cur_names.len();
            let mut unknown_slots: Vec<usize> = Vec::new();
            for (call, &(_, slot)) in calls.iter().zip(&call_canons) {
                let known =
                    self.with_types(&cur_names, &cur_types, ctes, |env| static_type(call, env));
                if known.is_none() {
                    unknown_slots.push(cur_names.len());
                }
                cur_names.push((None, placeholder("gsrf", slot)));
                cur_types.push(known.unwrap_or(DataType::Text));
            }

            let mut expanded_rows: Vec<Vec<Value>> = Vec::new();
            let mut mem = MemoryReservation::new();
            for r in &cur_rows {
                self.interrupt.tick()?;
                let env = RowEnv {
                    col_names: &cur_names[..old_width],
                    values: r,
                    types: &cur_types[..old_width],
                    params,
                    active_branch: &self.branch,
                    outer: &outer,
                };
                let mut lists = calls
                    .iter()
                    .map(|call| {
                        Ok(self
                            .eval_srf(call, &env, &cur_types[..old_width], None, ctes)?
                            .into_iter())
                    })
                    .collect::<SqlResult<Vec<_>>>()?;
                let max_len = lists.iter().map(ExactSizeIterator::len).max().unwrap_or(0);
                for _ in 0..max_len {
                    self.interrupt.check()?;
                    let mut out_row = Vec::with_capacity(old_width + calls.len());
                    out_row.extend_from_slice(r);
                    out_row.extend(lists.iter_mut().map(|l| l.next().unwrap_or(Value::Null)));
                    if track_mem {
                        mem.try_grow_row(&out_row)?;
                    }
                    expanded_rows.push(out_row);
                }
            }

            for col_idx in unknown_slots {
                if let Some(v) = expanded_rows
                    .iter()
                    .map(|r| &r[col_idx])
                    .find(|v| !v.is_null())
                {
                    cur_types[col_idx] = v.data_type();
                }
            }

            let orig_names = &cur_names[..old_width];
            for g in group_exprs.iter_mut() {
                *g = rewrite_canonical_srfs(g, &call_canons, "gsrf", orig_names, true);
            }
            for item in &mut cur_sel.projection {
                if let SelectItem::Expr { expr, .. } = item {
                    *expr = rewrite_canonical_srfs(expr, &call_canons, "gsrf", orig_names, true);
                }
            }
            cur_rows = expanded_rows;
        }

        Ok((cur_sel, cur_names, cur_types, cur_rows))
    }
}
