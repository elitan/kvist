//! SQL-level `PREPARE`, `EXECUTE`, `DEALLOCATE`, `DISCARD PLANS`, and `pg_prepared_statements`.
//!
//! Prepared statements are session-scoped (they survive `ROLLBACK` and `ROLLBACK TO SAVEPOINT`,
//! while an aborted transaction blocks `PREPARE`/`EXECUTE`/`DEALLOCATE` with `25P02`). Named
//! statements created via PG wire `Parse` are mirrored into the same per-session map so SQL
//! `EXECUTE`/`DEALLOCATE`/`pg_prepared_statements` and wire `Parse`/`Close` share one namespace.

use std::sync::atomic::{AtomicU64, Ordering};

use super::columns::check_label;
use super::select::contains_srf;
use super::*;
use crate::ast::{PrepareStmt, PreparedParamType};

/// Maximum named prepared statements per session (matches `kvist-wire`'s per-connection cap).
pub const MAX_PREPARED_STATEMENTS_PER_SESSION: usize = 1_024;

/// Session-scoped prepared statement entry (from SQL `PREPARE` or wire `Parse`).
pub(crate) struct PreparedEntry {
    pub(crate) name: String,
    pub(crate) statement: String,
    pub(crate) prepare_time_us: i64,
    pub(crate) stmt: Statement,
    pub(crate) param_types: Vec<Option<DataType>>,
    pub(crate) declared_types: Vec<Option<PreparedParamType>>,
    pub(crate) result_types: Option<Vec<String>>,
    pub(crate) from_sql: bool,
    pub(crate) generic_plans: AtomicU64,
    pub(crate) custom_plans: AtomicU64,
    pub(crate) check_cache: StatementCheckCache,
}

impl Session {
    /// Whether a named prepared statement currently exists in this session.
    pub fn has_prepared_statement(&self, name: &str) -> bool {
        self.prepared_statements.contains_key(name)
    }

    /// Number of named prepared statements registered in this session.
    pub fn prepared_statement_count(&self) -> usize {
        self.prepared_statements.len()
    }

    /// Export a SQL-prepared statement's AST and parameter types so `kvist-wire` can mirror it
    /// for wire `Bind`/`Describe`.
    pub fn prepared_statement_for_wire(
        &self,
        name: &str,
    ) -> Option<(Statement, Vec<Option<DataType>>)> {
        let entry = self.prepared_statements.get(name)?;
        Some((entry.stmt.clone(), entry.param_types.clone()))
    }

    /// Register a named wire-protocol prepared statement (`Parse`) in the session catalog.
    /// Accepts pre-computed `result_cols` so callers on async worker threads do no storage reads.
    pub fn register_wire_prepared(
        &mut self,
        name: String,
        sql: String,
        stmt: Statement,
        param_types: Vec<Option<DataType>>,
        result_cols: &[ColumnInfo],
    ) {
        if name.is_empty() {
            return;
        }
        let result_types = if result_cols.is_empty() {
            None
        } else {
            Some(
                result_cols
                    .iter()
                    .map(|c| c.data_type.pg_display_name())
                    .collect(),
            )
        };
        let entry = Arc::new(PreparedEntry {
            name: name.clone(),
            statement: sql,
            prepare_time_us: chrono::Utc::now().timestamp_micros(),
            stmt,
            param_types,
            declared_types: Vec::new(),
            result_types,
            from_sql: false,
            generic_plans: AtomicU64::new(0),
            custom_plans: AtomicU64::new(0),
            check_cache: StatementCheckCache::new(),
        });
        self.prepared_statements.insert(name, entry);
    }

    /// Remove a named prepared statement (called by wire `Close`).
    pub fn unregister_prepared(&mut self, name: &str) {
        self.prepared_statements.remove(name);
    }

    /// Clear all session prepared statements (`DEALLOCATE ALL` / `DISCARD ALL`).
    pub(super) fn clear_prepared_statements(&mut self) {
        self.prepared_statements.clear();
    }

    /// Clear cached statement check plans (`DISCARD PLANS`), keeping prepared definitions intact.
    pub(super) fn exec_discard_plans(&mut self) -> SqlResult<QueryResult> {
        for entry in self.prepared_statements.values() {
            entry.check_cache.clear();
        }
        Ok(QueryResult::empty("DISCARD PLANS"))
    }

    /// Execute SQL `PREPARE name [(types)] AS stmt`.
    pub(super) fn exec_prepare(&mut self, prep: &PrepareStmt) -> SqlResult<QueryResult> {
        if self.prepared_statements.contains_key(&prep.name) {
            return Err(SqlError::Pg {
                code: "42P05",
                message: format!("prepared statement \"{}\" already exists", prep.name),
            });
        }
        if self.prepared_statements.len() >= MAX_PREPARED_STATEMENTS_PER_SESSION {
            return Err(SqlError::Pg {
                code: "53200",
                message: "too many prepared statements on this connection".into(),
            });
        }

        // Resolve explicit parameter types declared in `PREPARE name (t1, t2, ...) AS ...`.
        let mut known = Vec::with_capacity(prep.param_types.len());
        let mut declared = Vec::with_capacity(prep.param_types.len());
        for pt in &prep.param_types {
            let mut canonical = pt.clone();
            let resolved = self.resolve_prepared_param_type(&mut canonical)?;
            known.push(resolved);
            declared.push(Some(canonical));
        }

        // Infer remaining parameter types and validate object/operator/type references.
        let param_types = self.parameter_types(&prep.stmt, &known)?;
        check_param_gaps(&prep.stmt, &param_types, prep.param_types.len())?;
        let prev_types = std::mem::replace(self.param_types.get_mut(), param_types.clone());
        let check_res = (|| -> SqlResult<()> {
            let settled = self.settled(&prep.stmt)?;
            self.check_statement(&settled)
        })();
        *self.param_types.get_mut() = prev_types;
        check_res?;

        if declared.len() < param_types.len() {
            declared.resize(param_types.len(), None);
        }

        let result_types = self.prepared_result_types(&prep.stmt, &param_types);
        let entry = Arc::new(PreparedEntry {
            name: prep.name.clone(),
            statement: prep.sql.clone(),
            prepare_time_us: chrono::Utc::now().timestamp_micros(),
            stmt: prep.stmt.clone(),
            param_types,
            declared_types: declared,
            result_types,
            from_sql: true,
            generic_plans: AtomicU64::new(0),
            custom_plans: AtomicU64::new(0),
            check_cache: StatementCheckCache::new(),
        });
        self.prepared_statements.insert(prep.name.clone(), entry);
        Ok(QueryResult::empty("PREPARE"))
    }

    /// Execute SQL `DEALLOCATE [PREPARE] { name | ALL }`.
    pub(super) fn exec_deallocate(&mut self, name: Option<&str>) -> SqlResult<QueryResult> {
        match name {
            None => {
                self.prepared_statements.clear();
                Ok(QueryResult::empty("DEALLOCATE ALL"))
            }
            Some(name) => {
                if self.prepared_statements.remove(name).is_none() {
                    return Err(undefined_prepared_statement(name));
                }
                Ok(QueryResult::empty("DEALLOCATE"))
            }
        }
    }

    /// Execute SQL `EXECUTE name [(args)]`.
    pub(super) fn exec_execute(&mut self, name: &str, args: &[Expr]) -> SqlResult<QueryResult> {
        let entry = self.lookup_executable_prepared(name)?;
        if self.tx.is_none() && args.iter().any(functions::has_user_call) {
            return self.run_in_own_tx("EXECUTE", |s| s.run_prepared_entry(&entry, args));
        }
        self.run_prepared_entry(&entry, args)
    }

    /// Execute `EXPLAIN [ ( options ) ] EXECUTE name [(args)]`.
    pub(super) fn exec_explain_execute(
        &mut self,
        analyze: bool,
        name: &str,
        args: &[Expr],
    ) -> SqlResult<QueryResult> {
        let entry = self.lookup_executable_prepared(name)?;
        let (bound_values, bound_types) = self.eval_execute_args(&entry, args)?;
        let prev_types = std::mem::replace(self.param_types.get_mut(), bound_types);
        let res = (|| -> SqlResult<QueryResult> {
            let settled = self.settled(&entry.stmt)?;
            self.check_statement_cached(&settled, &entry.check_cache)?;
            self.exec_explain(analyze, &settled, &bound_values)
        })();
        *self.param_types.get_mut() = prev_types;
        if res.is_ok() {
            entry.custom_plans.fetch_add(1, Ordering::Relaxed);
        }
        res
    }

    /// Populate `pg_prepared_statements` rows from the current session's prepared statements.
    pub(super) fn fill_prepared_statements(&self, rows: &mut Vec<Vec<Value>>) {
        let mut entries: Vec<&Arc<PreparedEntry>> = self.prepared_statements.values().collect();
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        for entry in entries {
            let param_types = entry
                .param_types
                .iter()
                .enumerate()
                .map(|(i, dt)| {
                    let display = entry
                        .declared_types
                        .get(i)
                        .and_then(|d| d.as_ref())
                        .and_then(|d| format_declared_param_type(d, dt.as_ref()))
                        .unwrap_or_else(|| {
                            dt.as_ref().unwrap_or(&DataType::Text).pg_display_name()
                        });
                    Value::Text(display)
                })
                .collect();
            let result_types = match &entry.result_types {
                Some(cols) => Value::Array(cols.iter().cloned().map(Value::Text).collect()),
                None => Value::Null,
            };
            rows.push(vec![
                Value::Text(entry.name.clone()),
                Value::Text(entry.statement.clone()),
                Value::Timestamp(entry.prepare_time_us),
                Value::Array(param_types),
                result_types,
                Value::Bool(entry.from_sql),
                Value::Int64(entry.generic_plans.load(Ordering::Relaxed) as i64),
                Value::Int64(entry.custom_plans.load(Ordering::Relaxed) as i64),
            ]);
        }
    }

    /// Look up a prepared statement for `Describer::statement` (e.g. wire `Describe` on `EXECUTE`).
    pub(super) fn describe_execute(&self, name: &str) -> Vec<ColumnInfo> {
        let Some(entry) = self.prepared_statements.get(name) else {
            return Vec::new();
        };
        if !is_preparable_stmt(&entry.stmt) {
            return Vec::new();
        }
        self.describe(&entry.stmt, &entry.param_types)
    }

    fn lookup_executable_prepared(&self, name: &str) -> SqlResult<Arc<PreparedEntry>> {
        let entry = self
            .prepared_statements
            .get(name)
            .cloned()
            .ok_or_else(|| undefined_prepared_statement(name))?;
        if !is_preparable_stmt(&entry.stmt) {
            return Err(SqlError::feature_not_supported(format!(
                "cannot EXECUTE utility prepared statement \"{name}\""
            )));
        }
        Ok(entry)
    }

    fn run_prepared_entry(
        &mut self,
        entry: &PreparedEntry,
        args: &[Expr],
    ) -> SqlResult<QueryResult> {
        let (bound_values, bound_types) = self.eval_execute_args(entry, args)?;
        let prev_types = std::mem::replace(self.param_types.get_mut(), bound_types);
        let res = self.execute_offering(&entry.stmt, &bound_values, None, Some(&entry.check_cache));
        *self.param_types.get_mut() = prev_types;
        if res.is_ok() {
            entry.custom_plans.fetch_add(1, Ordering::Relaxed);
        }
        res
    }

    fn prepared_result_types(
        &self,
        stmt: &Statement,
        param_types: &[Option<DataType>],
    ) -> Option<Vec<String>> {
        let cols = self.describe(stmt, param_types);
        if cols.is_empty() {
            None
        } else {
            Some(
                cols.into_iter()
                    .map(|c| c.data_type.pg_display_name())
                    .collect(),
            )
        }
    }

    fn resolve_prepared_param_type(
        &self,
        pt: &mut PreparedParamType,
    ) -> SqlResult<Option<DataType>> {
        if pt.is_serial {
            return Err(SqlError::Pg {
                code: "42704",
                message: "type \"serial\" does not exist".into(),
            });
        }
        let Some(ref name) = pt.type_name else {
            return Ok(Some(pt.data_type.clone()));
        };
        let is_array = matches!(pt.data_type, DataType::Array(_));
        if !is_array && name.eq_ignore_ascii_case("unknown") {
            return Ok(None);
        }
        // Kvist has these as texts.
        if crate::typing::is_jsonpath_name(name) {
            return Ok(Some(pt.data_type.clone()));
        }
        if let Some(found) = self.find_enum(name)? {
            pt.type_name = Some(format!("{}.{}", found.schema, found.name));
            return Ok(Some(match is_array {
                true => DataType::Array(Box::new(DataType::Text)),
                false => DataType::Text,
            }));
        }
        if let Some(domain) = self.find_domain_in_search_path(name)? {
            pt.type_name = Some(format!("{}.{}", domain.schema, domain.name));
            let ty = match is_array {
                true => match domain.base_type {
                    DataType::Array(_) => domain.base_type,
                    inner => DataType::Array(Box::new(inner)),
                },
                false => domain.base_type,
            };
            return Ok(Some(ty));
        }
        if let Some(comp) = self.find_composite(name)? {
            return Ok(Some(crate::composite::composite_type(comp, is_array)));
        }
        Err(SqlError::Pg {
            code: "42704",
            message: format!("type \"{name}\" does not exist"),
        })
    }

    fn eval_execute_args(
        &self,
        entry: &PreparedEntry,
        args: &[Expr],
    ) -> SqlResult<(Vec<Value>, Vec<Option<DataType>>)> {
        let expected = entry.param_types.len();
        let actual = args.len();
        if actual != expected {
            return Err(SqlError::Pg {
                code: "42601",
                message: format!(
                    "wrong number of parameters for prepared statement \"{}\"",
                    entry.name
                ),
            }
            .with_detail(format!("Expected {expected} parameters but got {actual}.")));
        }

        let empty_ctes = CteMap::new();
        let env = RowEnv::empty(&[], &self.branch);
        let mut bound_values = Vec::with_capacity(actual);
        let mut bound_types = Vec::with_capacity(actual);

        for (i, arg) in args.iter().enumerate() {
            validate_execute_arg(arg)?;
            let mut resolved = arg.clone();
            let from_ty = self.with_types(&[], &[], &empty_ctes, |tenv| {
                check_arg_names(&resolved, tenv)?;
                crate::typing::resolve(&mut resolved, tenv)
            })?;

            let target = entry.param_types[i].as_ref();
            let declared = entry.declared_types.get(i).and_then(|d| d.as_ref());

            if let (Some(from), Some(to)) = (&from_ty, target)
                && !crate::typing::is_assignable(from, to)
            {
                return Err(SqlError::Pg {
                    code: "42804",
                    message: format!(
                        "parameter ${} of type {} cannot be coerced from {}",
                        i + 1,
                        to.pg_display_name(),
                        from.pg_display_name()
                    ),
                });
            }

            let val = self.eval_expr_full(&resolved, &env, &empty_ctes)?;
            let coerced = self.coerce_prepared_arg(val, target, declared)?;
            let runtime_ty = target.cloned().or(from_ty);
            bound_values.push(coerced);
            bound_types.push(runtime_ty);
        }

        Ok((bound_values, bound_types))
    }

    fn coerce_prepared_arg(
        &self,
        val: Value,
        target: Option<&DataType>,
        declared: Option<&PreparedParamType>,
    ) -> SqlResult<Value> {
        let Some(target) = target else {
            return Ok(val);
        };
        if let Some(decl) = declared
            && let Some(ref name) = decl.type_name
            && !name.eq_ignore_ascii_case("unknown")
        {
            let is_array = matches!(decl.data_type, DataType::Array(_));
            if let Some(domain) = self.find_domain_in_search_path(name)? {
                return self.check_domain_value(val, &domain, is_array);
            }
            if let Some(enum_schema) = self.find_enum(name)? {
                let coerced = if val.is_null() {
                    Value::Null
                } else {
                    val.into_type(target)?
                };
                check_label(&enum_schema, &coerced)?;
                return Ok(coerced);
            }
        }
        if val.is_null() {
            return Ok(Value::Null);
        }
        let coerced = val.into_type(target)?;
        if let (Value::Numeric(n), Some(decl)) = (&coerced, declared)
            && (decl.numeric_precision.is_some() || decl.numeric_scale.is_some())
        {
            return Ok(Value::Numeric(n.apply_precision_scale(
                decl.numeric_precision,
                decl.numeric_scale,
            )?));
        }
        if let (Value::Text(s), DataType::Text, Some(decl)) = (&coerced, target, declared)
            && let Some(max_len) = decl.char_max_length
            && let Some((end, _)) = s.char_indices().nth(max_len as usize)
        {
            if s[end..].chars().any(|c| c != ' ') {
                return Err(SqlError::Pg {
                    code: "22001",
                    message: format!("value too long for type character varying({max_len})"),
                });
            }
            return Ok(Value::Text(s[..end].to_string()));
        }
        Ok(coerced)
    }
}

fn is_preparable_stmt(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::Query(_)
            | Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::Merge(_)
    )
}

/// Reject undeclared, unreferenced parameter gaps (e.g. `PREPARE p AS SELECT $2 + 1`) with PG `42P18`.
fn check_param_gaps(
    stmt: &Statement,
    param_types: &[Option<DataType>],
    declared_count: usize,
) -> SqlResult<()> {
    if param_types
        .iter()
        .enumerate()
        .all(|(i, ty)| i < declared_count || ty.is_some())
    {
        return Ok(());
    }
    let mut used = vec![false; param_types.len()];
    if let Ok(json) = serde_json::to_value(stmt_as_serializable(stmt)) {
        mark_params_in_json(&json, &mut used);
    } else {
        return Ok(());
    }
    for (i, ty) in param_types.iter().enumerate() {
        if i >= declared_count && ty.is_none() && !used[i] {
            return Err(SqlError::Pg {
                code: "42P18",
                message: format!("could not determine data type of parameter ${}", i + 1),
            });
        }
    }
    Ok(())
}

fn stmt_as_serializable(stmt: &Statement) -> serde_json::Value {
    match stmt {
        Statement::Query(q) => serde_json::to_value(q).unwrap_or(serde_json::Value::Null),
        Statement::Insert(s) => serde_json::to_value(s).unwrap_or(serde_json::Value::Null),
        Statement::Update(s) => serde_json::to_value(s).unwrap_or(serde_json::Value::Null),
        Statement::Delete(s) => serde_json::to_value(s).unwrap_or(serde_json::Value::Null),
        Statement::Merge(s) => serde_json::to_value(s).unwrap_or(serde_json::Value::Null),
        _ => serde_json::Value::Null,
    }
}

fn mark_params_in_json(node: &serde_json::Value, used: &mut [bool]) {
    match node {
        serde_json::Value::Array(items) => {
            for item in items {
                mark_params_in_json(item, used);
            }
        }
        serde_json::Value::Object(map) => {
            if let Some(n) = map.get("Param").and_then(serde_json::Value::as_u64)
                && let Ok(n) = usize::try_from(n)
                && let Some(idx) = n.checked_sub(1)
                && let Some(slot) = used.get_mut(idx)
            {
                *slot = true;
            }
            for val in map.values() {
                mark_params_in_json(val, used);
            }
        }
        _ => {}
    }
}

fn undefined_prepared_statement(name: &str) -> SqlError {
    SqlError::Pg {
        code: "26000",
        message: format!("prepared statement \"{name}\" does not exist"),
    }
}

fn format_declared_param_type(
    decl: &PreparedParamType,
    resolved: Option<&DataType>,
) -> Option<String> {
    let name = decl.type_name.as_deref()?;
    if name.eq_ignore_ascii_case("unknown") {
        return None;
    }
    let short = name.strip_prefix("public.").unwrap_or(name);
    let is_array = matches!(decl.data_type, DataType::Array(_))
        || matches!(resolved, Some(DataType::Array(_)));
    Some(match is_array {
        true => format!("{short}[]"),
        false => short.to_string(),
    })
}

fn validate_execute_arg(expr: &Expr) -> SqlResult<()> {
    if contains_subquery(expr) {
        return Err(SqlError::feature_not_supported(
            "cannot use subquery in EXECUTE parameter",
        ));
    }
    if contains_srf(expr) {
        return Err(SqlError::feature_not_supported(
            "set-returning functions are not allowed in EXECUTE parameters",
        ));
    }
    if contains_aggregate(expr) || contains_grouping(expr) {
        return Err(SqlError::Pg {
            code: "42803",
            message: "aggregate functions are not allowed in EXECUTE parameters".into(),
        });
    }
    if contains_window(expr) {
        return Err(SqlError::Pg {
            code: "42P20",
            message: "window functions are not allowed in EXECUTE parameters".into(),
        });
    }
    check_no_param_or_default(expr)
}

fn check_no_param_or_default(expr: &Expr) -> SqlResult<()> {
    match expr {
        Expr::Param(n) => {
            return Err(SqlError::Pg {
                code: "42P02",
                message: format!("there is no parameter ${n}"),
            });
        }
        Expr::Default => {
            return Err(SqlError::syntax("DEFAULT is not allowed in this context"));
        }
        _ => {}
    }
    let mut err: Option<SqlError> = None;
    for_each_child(expr, &mut |child| {
        if err.is_none()
            && let Err(e) = check_no_param_or_default(child)
        {
            err = Some(e);
        }
    });
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

fn check_arg_names(expr: &Expr, env: &crate::typing::TypeEnv<'_>) -> SqlResult<()> {
    env.check_name(expr)?;
    let mut err: Option<SqlError> = None;
    for_each_child(expr, &mut |child| {
        if err.is_none()
            && let Err(e) = check_arg_names(child, env)
        {
            err = Some(e);
        }
    });
    match err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}
