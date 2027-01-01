//! Columns that restrict or make their own values: enums and `GENERATED ALWAYS AS (...) STORED`.

use super::enums::EnumType;
use super::*;
use crate::eval::pg_quote_ident;
use crate::typing::resolve_assigned;

/// What applies to new rows of a table before their constraints do.
pub(super) struct RowRules {
    enums: Vec<(usize, EnumType)>,
    /// `(col_index, domain, is_array_of_domain, has_domain_default)`
    domains: Vec<(usize, DomainSchema, bool, bool)>,
    generated: Vec<(usize, Expr)>,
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
    type_name_in(&e.schema, &e.name)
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

    pub(super) fn row_rules(&self, schema: &TableSchema) -> SqlResult<RowRules> {
        let mut enums = Vec::new();
        let mut domains = Vec::new();
        for (i, col) in schema.columns.iter().enumerate() {
            if let Some(disp) = col.type_display.as_deref()
                && let Some(dom) = self.find_domain(disp)?
            {
                let is_array = matches!(col.data_type, DataType::Array(_))
                    && !matches!(dom.base_type, DataType::Array(_));
                let has_default = !is_array && self.domain_effective_default(&dom)?.is_some();
                domains.push((i, dom, is_array, has_default));
                continue;
            }
            let ty = self.enum_type(col.type_display.as_ref(), &col.data_type)?;
            enums.extend(ty.filter(EnumType::has_labels).map(|ty| (i, ty)));
        }
        Ok(RowRules {
            enums,
            domains,
            generated: self.generated_columns(schema)?,
        })
    }
}

impl RowRules {
    pub(super) fn is_empty(&self) -> bool {
        self.enums.is_empty() && self.domains.is_empty() && self.generated.is_empty()
    }

    /// Whether any enum, domain, or generated-column rule concerns column `c` (`old_name`).
    pub(super) fn affects_column(&self, schema: &TableSchema, c: usize, old_name: &str) -> bool {
        let has_table_col = schema.col_index(&schema.name).is_some();
        self.enums.iter().any(|(col, _)| *col == c)
            || self.domains.iter().any(|(col, _, _, _)| *col == c)
            || self.generated.iter().any(|(col, expr)| {
                *col == c
                    || super::ddl::expr_uses_column_or_row(
                        expr,
                        &schema.schema,
                        &schema.name,
                        has_table_col,
                        old_name,
                    )
                    || functions::has_user_call(expr)
            })
    }

    pub(super) fn has_domain_default(&self, c: usize) -> bool {
        self.domains
            .iter()
            .any(|(col, _, _, has_def)| *col == c && *has_def)
    }

    /// Check a new value for column `c`.
    pub(super) fn check(&self, c: usize, value: &Value) -> SqlResult<()> {
        match self.enums.iter().find(|(e, _)| *e == c) {
            Some((_, ty)) => ty.check(value),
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
        let is_generated = |c: usize| self.generated.iter().any(|(g, _)| *g == c);
        for (c, ty) in &self.enums {
            if !is_generated(*c) && old.is_none_or(|old| old[*c] != row[*c]) {
                ty.check(&row[*c])?;
            }
        }
        for (c, dom, is_array, _) in &self.domains {
            if !is_generated(*c) && old.is_none_or(|old| old[*c] != row[*c]) {
                row[*c] = session.check_domain_value(row[*c].clone(), dom, *is_array)?;
            }
        }
        compute(session, schema, &self.generated, row)?;
        for (c, ty) in &self.enums {
            if is_generated(*c) {
                ty.check(&row[*c])?;
            }
        }
        for (c, dom, is_array, _) in &self.domains {
            if is_generated(*c) {
                row[*c] = session.check_domain_value(row[*c].clone(), dom, *is_array)?;
            }
        }
        Ok(())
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
        let eval = || session.eval_table_expr(expr, &env);
        let value = match functions::has_user_call(expr) {
            true => eval(),
            // Only columns of older versions can depend on the time zone.
            false => time_zone::in_utc(eval),
        }?;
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
pub fn find_mutable_call(expr: &Expr) -> Option<String> {
    if let Expr::Function { name, args, .. } = expr
        && is_builtin(name)
    {
        let name = name.to_ascii_lowercase();
        let is_mutable = matches!(
            name.as_str(),
            "random"
                | "gen_random_uuid"
                | "gen_random_bytes"
                | "gen_salt"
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
                | "txid_current"
                | "pg_current_xact_id"
                | "current_role"
                | "current_user"
                | "session_user"
                | "version"
                | "to_char"
                | "to_date"
                | "make_timestamptz"
                | "pg_blocking_pids"
                | "pg_control_system"
                | "pg_sleep"
                | "pg_notify"
                | "concat"
                | "concat_ws"
                | "format"
                | "array_to_string"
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
        let uses_config = (args.len() == 1
            && matches!(
                name.as_str(),
                "to_tsvector"
                    | "to_tsquery"
                    | "plainto_tsquery"
                    | "phraseto_tsquery"
                    | "websearch_to_tsquery"
            ))
            || (name == "ts_headline"
                && (args.len() == 2
                    || (args.len() == 3
                        && !matches!(
                            &args[0],
                            Expr::Function { name, .. } if name == "__kvist_regconfig"
                        )
                        && !matches!(
                            &args[0],
                            Expr::Literal(Value::Text(s)) if crate::tsearch::Config::from_name(s).is_ok()
                        ))));
        if is_mutable
            || (name == "age" && args.len() == 1)
            || (name == "to_timestamp" && args.len() == 2)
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
