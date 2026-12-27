//! Columns that restrict or make their own values: enums and `GENERATED ALWAYS AS (...) STORED`.

use super::*;
use crate::eval::pg_quote_ident;
use crate::typing::resolve_assigned;

/// What applies to new rows of a table before their constraints do.
pub(super) struct RowRules {
    enums: Vec<(usize, Labels)>,
    generated: Vec<(usize, Expr)>,
}

/// Which labels a value may have.
enum Labels {
    Of(EnumSchema),
    /// Those of the fields of a row, by position.
    Fields(Vec<(usize, Labels)>),
}

impl Labels {
    fn check(&self, value: &Value) -> SqlResult<()> {
        match (self, value) {
            (Self::Of(ty), value) => check_label(ty, value),
            (Self::Fields(fields), Value::Row(row)) => (fields.iter())
                .filter_map(|(i, labels)| Some((labels, row.values().get(*i)?)))
                .try_for_each(|(labels, value)| labels.check(value)),
            (Self::Fields(_), Value::Array(items)) => items.iter().try_for_each(|v| self.check(v)),
            _ => Ok(()),
        }
    }
}

/// Whether the user may only write `DEFAULT` to a column.
pub(super) fn is_always_generated(col: &ColumnDef) -> bool {
    col.generated_expr.is_some() || col.identity == Some(Identity::Always)
}

fn why_generated(col: &ColumnDef) -> String {
    match col.identity {
        Some(_) => format!(
            "Column \"{}\" is an identity column defined as GENERATED ALWAYS.",
            col.name
        ),
        None => format!("Column \"{}\" is a generated column.", col.name),
    }
}

/// For anything but `DEFAULT` as the value in an `UPDATE`.
pub(super) fn update_of_generated(col: &ColumnDef) -> SqlError {
    SqlError::Pg {
        code: "428C9",
        message: format!("column \"{}\" can only be updated to DEFAULT", col.name),
    }
    .with_detail(why_generated(col))
}

/// For anything but `DEFAULT` as the value in an `INSERT`.
pub(super) fn write_to_generated(col: &ColumnDef) -> SqlError {
    let error = SqlError::Pg {
        code: "428C9",
        message: format!(
            "cannot insert a non-DEFAULT value into column \"{}\"",
            col.name
        ),
    }
    .with_detail(why_generated(col));
    match col.identity {
        Some(_) => error.with_hint("Use OVERRIDING SYSTEM VALUE to override."),
        None => error,
    }
}

/// The name that columns have for an enum.
pub(super) fn enum_name(e: &EnumSchema) -> String {
    match e.schema.eq_ignore_ascii_case("public") {
        true => e.name.clone(),
        false => format!("{}.{}", e.schema, e.name),
    }
}

/// The name for messages.
pub(super) fn shown_name(e: &EnumSchema) -> String {
    let name = pg_quote_ident(&e.name);
    match e.schema.eq_ignore_ascii_case("public") {
        true => name,
        false => format!("{}.{name}", pg_quote_ident(&e.schema)),
    }
}

pub(super) fn check_label(ty: &EnumSchema, value: &Value) -> SqlResult<()> {
    match value {
        Value::Null => Ok(()),
        Value::Array(items) => items.iter().try_for_each(|v| check_label(ty, v)),
        Value::Text(s) if ty.variants.contains(s) => Ok(()),
        other => Err(SqlError::Pg {
            code: "22P02",
            message: format!(
                "invalid input value for enum {}: \"{}\"",
                shown_name(ty),
                other.to_pg_text()
            ),
        }),
    }
}

impl Session {
    /// The enum with the name that a column has for its type.
    pub(super) fn find_enum(&self, name: &str) -> SqlResult<Option<EnumSchema>> {
        self.with_view(|v| {
            if let Some((schema, name)) = name.split_once('.') {
                return load_enum_in_schema(v, schema, name);
            }
            // Columns only leave out `public`, but older versions could leave out any schema.
            for schema in std::iter::once("public".to_string()).chain(self.search_path()) {
                if let Some(found) = load_enum_in_schema(v, &schema, name)? {
                    return Ok(Some(found));
                }
            }
            Ok(None)
        })
    }

    /// The enum that a column or field has as its type, or in an array. Composite types have a name
    /// too, and an enum in another schema can have the same one.
    pub(super) fn enum_of(
        &self,
        name: Option<&String>,
        data_type: &DataType,
    ) -> SqlResult<Option<EnumSchema>> {
        match name {
            Some(name) if data_type.composite().is_none() => self.find_enum(name),
            _ => Ok(None),
        }
    }

    /// Whether [`Session::enum_of`] is `ty`.
    pub(super) fn is_of_enum(
        &self,
        name: Option<&String>,
        data_type: &DataType,
        ty: &EnumSchema,
    ) -> SqlResult<bool> {
        let key = |e: &EnumSchema| enum_catalog_key_in_schema(&e.schema, &e.name);
        Ok((self.enum_of(name, data_type)?).is_some_and(|found| key(&found) == key(ty)))
    }

    /// The generated columns of a table, with the conversions in their expressions spelled out.
    fn generated_columns(&self, schema: &TableSchema) -> SqlResult<Vec<(usize, Expr)>> {
        if schema.columns.iter().all(|c| c.generated_expr.is_none()) {
            return Ok(Vec::new());
        }
        let (names, types) = (column_bindings(schema, &schema.name), column_types(schema));
        self.with_types(&names, &types, &CteMap::new(), |env| {
            let mut out = Vec::new();
            for (i, col) in schema.columns.iter().enumerate() {
                if let Some(expr) = &col.generated_expr {
                    let mut expr = expr.clone();
                    resolve_assigned(&mut expr, env, &col.data_type, &col.name)?;
                    out.push((i, expr));
                }
            }
            Ok(out)
        })
    }

    /// What a value of a type can have as labels, or `None` if there is no enum in it.
    fn labels_of(&self, name: Option<&String>, ty: &DataType) -> SqlResult<Option<Labels>> {
        if let Some(row) = ty.composite() {
            let mut fields = Vec::new();
            for (i, f) in row.fields().iter().enumerate() {
                if let Some(labels) = self.labels_of(f.type_name.as_ref(), &f.data_type)? {
                    fields.push((i, labels));
                }
            }
            return Ok((!fields.is_empty()).then_some(Labels::Fields(fields)));
        }
        Ok(self.enum_of(name, ty)?.map(Labels::Of))
    }

    pub(super) fn row_rules(&self, schema: &TableSchema) -> SqlResult<RowRules> {
        let mut enums = Vec::new();
        for (i, col) in schema.columns.iter().enumerate() {
            if let Some(labels) = self.labels_of(col.type_display.as_ref(), &col.data_type)? {
                enums.push((i, labels));
            }
        }
        Ok(RowRules {
            enums,
            generated: self.generated_columns(schema)?,
        })
    }
}

impl RowRules {
    pub(super) fn is_empty(&self) -> bool {
        self.enums.is_empty() && self.generated.is_empty()
    }

    /// Check a new value for column `c`.
    pub(super) fn check(&self, c: usize, value: &Value) -> SqlResult<()> {
        match self.enums.iter().find(|(e, _)| *e == c) {
            Some((_, labels)) => labels.check(value),
            None => Ok(()),
        }
    }

    /// Check the values in `row` that differ from `old`, and compute the generated ones.
    pub(super) fn apply(
        &self,
        session: &Session,
        schema: &TableSchema,
        old: Option<&[Value]>,
        row: &mut [Value],
    ) -> SqlResult<()> {
        for (c, labels) in &self.enums {
            if old.is_none_or(|old| old[*c] != row[*c]) {
                labels.check(&row[*c])?;
            }
        }
        compute(session, schema, &self.generated, row)
    }
}

fn compute(
    session: &Session,
    schema: &TableSchema,
    generated: &[(usize, Expr)],
    row: &mut [Value],
) -> SqlResult<()> {
    if generated.is_empty() {
        return Ok(());
    }
    let (names, types) = (column_bindings(schema, &schema.name), column_types(schema));
    for (i, expr) in generated {
        let env = RowEnv {
            col_names: &names,
            values: row,
            types: &types,
            params: &[],
            active_branch: &session.branch,
            outer: &[],
        };
        // They can't refer to each other, so the order does not matter.
        let value = session.eval_table_expr(expr, &env)?;
        row[*i] = coerce_column_value(value, &schema.columns[*i])?;
    }
    Ok(())
}

/// Bring the generated columns of rows up to date.
pub(super) fn compute_generated<'a>(
    session: &Session,
    schema: &TableSchema,
    rows: impl IntoIterator<Item = &'a mut Vec<Value>>,
) -> SqlResult<()> {
    let generated = session.generated_columns(schema)?;
    if generated.is_empty() {
        return Ok(());
    }
    (rows.into_iter()).try_for_each(|row| compute(session, schema, &generated, row))
}

/// The first built-in function in `expr` whose result can change, or depends on settings.
pub(crate) fn find_mutable_call(expr: &Expr) -> Option<String> {
    if let Expr::Function { name, args, .. } = expr
        && is_builtin(name)
    {
        let name = name.to_ascii_lowercase();
        let is_mutable = matches!(
            name.as_str(),
            "random"
                | "gen_random_uuid"
                | "gen_random_bytes"
                | "show_limit"
                | "uuid_generate_v4"
                | "uuidv7"
                | "gen_uuid_v7"
                | "now"
                | "clock_timestamp"
                | "statement_timestamp"
                | "transaction_timestamp"
                | "current_date"
                | "current_time"
                | "current_timestamp"
                | "localtime"
                | "localtimestamp"
                | "timeofday"
                | "current_user"
                | "session_user"
                | "version"
                | "to_char"
                | "pg_sleep"
                | "concat"
                | "concat_ws"
                | "format"
                | "array_to_string"
                | "timezone"
                | "to_json"
                | "to_jsonb"
                | "row_to_json"
                | "json_build_object"
                | "jsonb_build_object"
                | "json_build_array"
                | "jsonb_build_array"
                | "pg_postmaster_start_time"
        );
        // Without a configuration these take the one of the session.
        let uses_config = args.len() == 1
            && matches!(
                name.as_str(),
                "to_tsvector"
                    | "to_tsquery"
                    | "plainto_tsquery"
                    | "phraseto_tsquery"
                    | "websearch_to_tsquery"
            );
        if is_mutable
            || (name == "age" && args.len() == 1)
            || uses_config
            || is_session_function(&name)
        {
            return Some(name);
        }
    }
    let mut found = None;
    for_each_child(expr, &mut |e| {
        if found.is_none() {
            found = find_mutable_call(e);
        }
    });
    found
}
