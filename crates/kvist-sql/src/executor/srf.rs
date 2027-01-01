//! Built-in set-returning / table functions (`jsonb_array_elements`, `jsonb_each`,
//! `jsonb_object_keys`, `jsonb_to_record`, `jsonb_to_recordset`, `jsonb_populate_record`,
//! `jsonb_populate_recordset`, `regexp_matches`, `regexp_split_to_table`, `string_to_table`,
//! and their `json_*` counterparts).

use crate::ast::Expr;
use crate::composite::{Row, RowField, RowType, cast_to_row};
use crate::error::{SqlError, SqlResult};
use crate::eval::jsonb_as_text;
use crate::extensions;
use crate::json_number;
use crate::parser::argument_value;
use crate::regex;
use crate::types::{DataType, Value};
use crate::typing::{TypeEnv, static_type};

use super::{CteMap, RowEnv, Session};

/// Whether `name` (case-insensitive) is one of the built-in table/SRF functions handled here.
pub(crate) fn is_builtin_srf(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "pg_control_system"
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
        | "jsonb_to_recordset" => Some((1, 1)),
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
        "pg_control_system" => vec![
            ("pg_control_version", DataType::Int4),
            ("catalog_version_no", DataType::Int4),
            ("system_identifier", DataType::Int8),
            ("pg_control_last_modified", DataType::Timestamptz),
        ],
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
}
