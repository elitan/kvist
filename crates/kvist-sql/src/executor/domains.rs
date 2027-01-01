//! `CREATE / ALTER / DROP DOMAIN`, domain constraint enforcement, and dependency handling.

use std::cell::Cell;
use std::collections::HashSet;

use super::columns::{check_label, enum_name};
use super::composites::undefined_type;
use super::ddl::json_error;
use super::functions::replace_function;
use super::*;
use crate::ast::{AlterDomainAction, CreateDomainStmt};
use crate::catalog::{
    DomainConstraint, DomainSchema, domain_catalog_key, list_composites, list_domains,
    list_functions, list_tables, list_views, load_domain, save_table_to_batch,
};
use crate::composite::{RowType, composite_type};
use crate::error::{DetailedError, ErrorFields};
use crate::eval::eval_expr;
use crate::pg_catalog::{
    composite_array_type_oid, composite_type_oid, domain_array_type_oid, domain_type_oid,
    enum_array_type_oid, enum_type_oid,
};

const MAX_DOMAIN_DEPTH: usize = 64;
const MAX_DOMAIN_CHECK_DEPTH: usize = if cfg!(debug_assertions) { 16 } else { 64 };

struct DomainDepthGuard<'a>(&'a Cell<usize>);

impl Drop for DomainDepthGuard<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get().saturating_sub(1));
    }
}

fn domain_not_null_error(domain: &DomainSchema) -> SqlError {
    SqlError::Detailed(Box::new(DetailedError {
        code: "23502",
        message: format!("domain {} does not allow null values", domain.shown_name()),
        fields: ErrorFields {
            schema: Some(domain.schema.clone()),
            ..ErrorFields::default()
        },
    }))
}

fn domain_check_error(domain: &DomainSchema, constraint: &str) -> SqlError {
    SqlError::Detailed(Box::new(DetailedError {
        code: "23514",
        message: format!(
            "value for domain {} violates check constraint \"{constraint}\"",
            domain.shown_name()
        ),
        fields: ErrorFields {
            schema: Some(domain.schema.clone()),
            constraint: Some(constraint.to_string()),
            ..ErrorFields::default()
        },
    }))
}

fn same_domain(a: &DomainSchema, b: &DomainSchema) -> bool {
    a.schema.eq_ignore_ascii_case(&b.schema) && a.name.eq_ignore_ascii_case(&b.name)
}

fn column_matches_domain(type_display: Option<&str>, domain: &DomainSchema) -> bool {
    let Some(disp) = type_display else {
        return false;
    };
    let (schema, name) = disp.split_once('.').unwrap_or(("public", disp));
    domain.schema.eq_ignore_ascii_case(schema) && domain.name.eq_ignore_ascii_case(name)
}

fn next_domain_check_name(domain_name: &str, existing: &[DomainConstraint]) -> String {
    let base = format!("{domain_name}_check");
    if !existing.iter().any(|c| c.name.eq_ignore_ascii_case(&base)) {
        return base;
    }
    let mut n = 1usize;
    loop {
        let candidate = format!("{base}{n}");
        if !existing
            .iter()
            .any(|c| c.name.eq_ignore_ascii_case(&candidate))
        {
            return candidate;
        }
        n += 1;
    }
}

/// Validate a domain `CHECK` expression: no subqueries, and any column reference must be `VALUE`.
fn validate_domain_check_expr(expr: &Expr) -> SqlResult<()> {
    match expr {
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => {
            return Err(SqlError::feature_not_supported(
                "cannot use subquery in check constraint",
            ));
        }
        Expr::Identifier(name) if !name.eq_ignore_ascii_case("value") => {
            return Err(SqlError::undefined_column(name));
        }
        Expr::CompoundIdent(parts) => {
            return Err(SqlError::undefined_column(&parts.join(".")));
        }
        _ => {}
    }
    let mut res = Ok(());
    for_each_child(expr, &mut |child| {
        if res.is_ok() {
            res = validate_domain_check_expr(child);
        }
    });
    res
}

/// Validate a domain `DEFAULT` expression: no column references or subqueries.
fn validate_domain_default_expr(expr: &Expr) -> SqlResult<()> {
    match expr {
        Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => {
            return Err(SqlError::feature_not_supported(
                "cannot use subquery in DEFAULT expression",
            ));
        }
        Expr::Identifier(name) => {
            return Err(SqlError::undefined_column(name));
        }
        Expr::CompoundIdent(parts) => {
            return Err(SqlError::undefined_column(&parts.join(".")));
        }
        _ => {}
    }
    let mut res = Ok(());
    for_each_child(expr, &mut |child| {
        if res.is_ok() {
            res = validate_domain_default_expr(child);
        }
    });
    res
}

/// Check whether `val` (or any nested element in a multi-dimensional array) is NULL.
fn array_contains_null(val: &Value) -> bool {
    match val {
        Value::Null => true,
        Value::Array(items) => items.iter().any(array_contains_null),
        _ => false,
    }
}

/// Visit every non-array leaf element inside a possibly multi-dimensional `Value::Array`.
fn visit_array_leaves(val: &Value, f: &mut impl FnMut(&Value) -> SqlResult<()>) -> SqlResult<()> {
    match val {
        Value::Array(items) => {
            for item in items {
                visit_array_leaves(item, f)?;
            }
            Ok(())
        }
        leaf => f(leaf),
    }
}

/// Transform every non-array leaf element inside a possibly multi-dimensional `Value::Array`.
fn map_array_leaves(val: Value, f: &mut impl FnMut(Value) -> SqlResult<Value>) -> SqlResult<Value> {
    match val {
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(map_array_leaves(item, f)?);
            }
            Ok(Value::Array(out))
        }
        leaf => f(leaf),
    }
}

impl Session {
    pub(super) fn lookup_domain(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> SqlResult<Option<DomainSchema>> {
        self.with_view(|v| {
            for s in self.schemas_of(schema) {
                if let Some(found) = load_domain(v, &s, name)? {
                    return Ok(Some(found));
                }
            }
            Ok(None)
        })
    }

    /// Look up a domain from user-written SQL (`::domain`, `'d'::regtype`, casts), respecting
    /// `search_path` order so non-public schemas can shadow `public`.
    pub(super) fn find_domain_in_search_path(&self, name: &str) -> SqlResult<Option<DomainSchema>> {
        match name.split_once('.') {
            Some((schema, base)) => self.lookup_domain(Some(schema), base),
            None => self.lookup_domain(None, name),
        }
    }

    /// Look up a domain by a canonicalized catalog type name (`name` in `public`, `schema.name`
    /// elsewhere).
    pub(super) fn find_domain(&self, name: &str) -> SqlResult<Option<DomainSchema>> {
        self.with_view(|v| {
            if let Some((schema, base)) = name.split_once('.') {
                return load_domain(v, schema, base);
            }
            for s in std::iter::once("public".to_string()).chain(self.search_path()) {
                if let Some(found) = load_domain(v, &s, name)? {
                    return Ok(Some(found));
                }
            }
            Ok(None)
        })
    }

    /// Return the domain hierarchy `[root_domain, ..., domain]` (parent before child).
    pub(super) fn domain_chain(&self, domain: &DomainSchema) -> SqlResult<Vec<DomainSchema>> {
        let mut chain = vec![domain.clone()];
        let mut cur = domain.clone();
        while let Some(base_name) = cur.base_type_name.as_deref() {
            if chain.len() >= MAX_DOMAIN_DEPTH {
                return Err(SqlError::internal("domain hierarchy too deep"));
            }
            let Some(parent) = self.find_domain(base_name)? else {
                break;
            };
            chain.push(parent.clone());
            cur = parent;
        }
        chain.reverse();
        Ok(chain)
    }

    /// Nearest `DEFAULT` expression along the domain hierarchy (child overrides parent).
    /// Stops before crossing a scalar-to-array boundary (`CREATE DOMAIN arr_d AS scalar_d[]`).
    pub(super) fn domain_effective_default(
        &self,
        domain: &DomainSchema,
    ) -> SqlResult<Option<Expr>> {
        let chain = self.domain_chain(domain)?;
        let leaf_is_array = matches!(domain.base_type, DataType::Array(_));
        for d in chain.iter().rev() {
            if leaf_is_array && !matches!(d.base_type, DataType::Array(_)) {
                break;
            }
            if let Some(expr) = &d.default_expr {
                return Ok(Some(expr.clone()));
            }
        }
        Ok(None)
    }

    /// Check whether `candidate` is `target` or inherits from `target`.
    fn domain_inherits_from(
        &self,
        candidate: &DomainSchema,
        target: &DomainSchema,
    ) -> SqlResult<bool> {
        let chain = self.domain_chain(candidate)?;
        Ok(chain.iter().any(|d| same_domain(d, target)))
    }

    /// Evaluate a single domain `CHECK` expression against `val`.
    fn eval_domain_check(&self, expr: &Expr, base_type: &DataType, val: &Value) -> SqlResult<bool> {
        self.interrupt.tick()?;
        let names = [(None, "value".to_string())];
        let values = [val.clone()];
        let types = [base_type.clone()];
        let env = RowEnv {
            col_names: &names,
            values: &values,
            types: &types,
            params: &[],
            active_branch: &self.branch,
            outer: &[],
        };
        let res = if contains_subquery(expr) || functions::has_user_call(expr) {
            self.eval_expr_full(expr, &env, &CteMap::new())?
        } else {
            eval_expr(expr, &env)?
        };
        Ok(res.as_bool()? != Some(false))
    }

    fn check_single_domain_rules(&self, d: &DomainSchema, val: &Value) -> SqlResult<()> {
        if d.not_null && val.is_null() {
            return Err(domain_not_null_error(d));
        }
        for c in &d.constraints {
            if !self.eval_domain_check(&c.expr, &d.base_type, val)? {
                return Err(domain_check_error(d, &c.name));
            }
        }
        Ok(())
    }

    /// Coerce `val` to `domain`'s base type and enforce all `NOT NULL` and `CHECK` constraints
    /// along the domain hierarchy.
    pub(super) fn check_domain_value(
        &self,
        val: Value,
        domain: &DomainSchema,
        is_array: bool,
    ) -> SqlResult<Value> {
        self.check_stack()?;
        let depth = self.domain_check_depth.get();
        if depth >= MAX_DOMAIN_CHECK_DEPTH {
            return Err(SqlError::Pg {
                code: "54001",
                message: "stack depth limit exceeded".into(),
            });
        }
        self.domain_check_depth.set(depth + 1);
        let _guard = DomainDepthGuard(&self.domain_check_depth);

        if is_array {
            if val.is_null() {
                return Ok(Value::Null);
            }
            let arr_ty = match &domain.base_type {
                DataType::Array(_) => domain.base_type.clone(),
                scalar => DataType::Array(Box::new(scalar.clone())),
            };
            let coerced = val.into_type(&arr_ty)?;
            return map_array_leaves(coerced, &mut |leaf| {
                self.check_domain_value(leaf, domain, false)
            });
        }

        let chain = self.domain_chain(domain)?;
        let root = &chain[0];
        let leaf_is_array = matches!(domain.base_type, DataType::Array(_));
        let val = if val.is_null() {
            Value::Null
        } else {
            let tmp_col = ColumnDef {
                comment: None,
                name: domain.name.clone(),
                data_type: domain.base_type.clone(),
                nullable: true,
                primary_key: false,
                unique: false,
                auto_increment: false,
                identity: None,
                default_expr: None,
                generated_expr: None,
                check_expr: None,
                references: None,
                sequence_options: None,
                numeric_precision: domain.numeric_precision.or(root.numeric_precision),
                numeric_scale: domain.numeric_scale.or(root.numeric_scale),
                type_display: root.base_type_name.clone(),
                is_domain: false,
                char_max_length: domain.char_max_length.or(root.char_max_length),
                missing: None,
                missing_value: None,
            };
            let coerced = coerce_column_value(val, &tmp_col)?;
            if let Some(base_name) = &root.base_type_name
                && let Some(enum_ty) = self.find_enum(base_name)?
            {
                check_label(&enum_ty, &coerced)?;
            }
            coerced
        };

        for d in &chain {
            let ancestor_is_scalar_under_array =
                leaf_is_array && !matches!(d.base_type, DataType::Array(_));
            if ancestor_is_scalar_under_array {
                if !val.is_null() {
                    visit_array_leaves(&val, &mut |leaf| self.check_single_domain_rules(d, leaf))?;
                }
            } else {
                self.check_single_domain_rules(d, &val)?;
            }
        }
        Ok(val)
    }

    /// Resolve a domain's root non-domain base type OID (for `pg_basetype()`).
    pub(super) fn domain_root_base_oid(&self, domain: &DomainSchema) -> SqlResult<i64> {
        let chain = self.domain_chain(domain)?;
        let root = &chain[0];
        let is_array = matches!(domain.base_type, DataType::Array(_));
        if let Some(base_name) = &root.base_type_name {
            if let Some(e) = self.find_enum(base_name)? {
                let enums = self.with_view(|v| list_enums(v))?;
                if let Some(i) = enums
                    .iter()
                    .position(|x| x.schema == e.schema && x.name == e.name)
                {
                    return Ok(if is_array {
                        enum_array_type_oid(i)
                    } else {
                        enum_type_oid(i)
                    });
                }
            }
            if let Some(comp) = self.find_composite(base_name)? {
                return Ok(if is_array {
                    composite_array_type_oid(&comp)
                } else {
                    composite_type_oid(&comp)
                });
            }
        }
        let char_max = domain.char_max_length.or(root.char_max_length);
        Ok(match (&domain.base_type, char_max) {
            (DataType::Text, Some(_)) => 1043,
            (DataType::Array(inner), Some(_)) if **inner == DataType::Text => 1015,
            (dt, _) => i64::from(dt.pg_oid()),
        })
    }

    /// Format a domain OID or domain array OID for `format_type()`.
    pub(super) fn format_domain_oid(&self, oid: i64) -> SqlResult<Option<String>> {
        if !crate::pg_catalog::may_be_domain_oid(oid) {
            return Ok(None);
        }
        self.with_catalog(|c, v| {
            for d in c.domains(v)? {
                if domain_type_oid(d.id) == oid {
                    return Ok(Some(d.shown_name()));
                }
                if domain_array_type_oid(d.id) == oid {
                    return Ok(Some(format!("{}[]", d.shown_name())));
                }
            }
            Ok(None)
        })
    }

    // ---- DDL ----

    pub(super) fn exec_create_domain(&mut self, stmt: &CreateDomainStmt) -> SqlResult<QueryResult> {
        let mut effects = Effects::default();
        let schema = self.schema_for_new(stmt.schema.as_deref(), &mut effects)?;
        self.check_new_type(&schema, &stmt.name)?;
        if self.relation_exists(&schema, &stmt.name)? {
            return Err(SqlError::Pg {
                code: "42710",
                message: format!("type \"{}\" already exists", stmt.name),
            });
        }

        let mut base_type = stmt.base_type.clone();
        let mut base_type_name = stmt.base_type_name.clone();
        let mut base_is_array = false;
        let mut char_max_length = stmt.char_max_length;
        let mut numeric_precision = stmt.numeric_precision;
        let mut numeric_scale = stmt.numeric_scale;

        if let Some(given) = base_type_name.clone() {
            if crate::typing::is_jsonpath_name(&given) {
                return Err(SqlError::feature_not_supported(
                    "domain over type jsonpath is not supported",
                ));
            }
            let (b_schema, b_name) = match given.split_once('.') {
                Some((s, n)) => (Some(s), n),
                None => (None, given.as_str()),
            };
            let is_array = matches!(base_type, DataType::Array(_));
            base_is_array = is_array;
            if let Some(parent) = self.lookup_domain(b_schema, b_name)? {
                base_type_name = Some(parent.column_type_name());
                base_type = if is_array && !matches!(parent.base_type, DataType::Array(_)) {
                    DataType::Array(Box::new(parent.base_type.clone()))
                } else {
                    parent.base_type.clone()
                };
                if !is_array {
                    char_max_length = char_max_length.or(parent.char_max_length);
                    numeric_precision = numeric_precision.or(parent.numeric_precision);
                    numeric_scale = numeric_scale.or(parent.numeric_scale);
                }
                effects
                    .catalog
                    .push(domain_catalog_key(&parent.schema, &parent.name));
            } else if let Some(found) = self.lookup_enum(b_schema, b_name)? {
                base_type_name = Some(enum_name(&found));
                effects
                    .catalog
                    .push(enum_catalog_key_in_schema(&found.schema, &found.name));
            } else if let Some(found) = self.lookup_composite(b_schema, b_name)? {
                base_type_name = Some(found.column_type_name());
                effects
                    .catalog
                    .push(composite_catalog_key(&found.schema, &found.name));
                base_type = composite_type(RowType::named(found), is_array);
            } else {
                return Err(undefined_type(&given));
            }
        }

        let default_expr = match &stmt.default_expr {
            Some(expr) => {
                let mut expr = expr.clone();
                validate_domain_default_expr(&expr)?;
                self.qualify_types(&mut expr)?;
                Some(expr)
            }
            None => None,
        };

        let mut constraints: Vec<DomainConstraint> = Vec::with_capacity(stmt.checks.len());
        for (cname, expr) in &stmt.checks {
            let mut expr = expr.clone();
            validate_domain_check_expr(&expr)?;
            self.qualify_types(&mut expr)?;
            let cname = match cname {
                Some(n) => {
                    if constraints.iter().any(|c| c.name.eq_ignore_ascii_case(n)) {
                        return Err(SqlError::Pg {
                            code: "42710",
                            message: format!(
                                "constraint \"{n}\" for domain \"{}\" already exists",
                                stmt.name
                            ),
                        });
                    }
                    n.clone()
                }
                None => next_domain_check_name(&stmt.name, &constraints),
            };
            constraints.push(DomainConstraint {
                name: cname,
                expr,
                validated: true,
            });
        }

        let mut wb =
            WriteBatch::new(&self.branch).with_message(format!("CREATE DOMAIN {}", stmt.name));
        let domain = DomainSchema {
            comment: None,
            id: self.alloc_object_id(&mut wb, 1)?,
            schema,
            name: stmt.name.clone(),
            base_type,
            base_type_name,
            base_is_array,
            char_max_length,
            numeric_precision,
            numeric_scale,
            default_expr,
            not_null: stmt.not_null,
            constraints,
        };
        let key = domain_catalog_key(&domain.schema, &domain.name);
        wb.put(key.clone(), to_json(&domain)?);
        effects.catalog.push(key);
        self.commit_or_stage(wb, effects)?;
        Ok(QueryResult::empty("CREATE DOMAIN"))
    }

    pub(super) fn exec_alter_domain(
        &mut self,
        schema: Option<&str>,
        name: &str,
        action: &AlterDomainAction,
    ) -> SqlResult<QueryResult> {
        let Some(mut domain) = self.lookup_domain(schema, name)? else {
            if self.lookup_enum(schema, name)?.is_some()
                || self.lookup_composite(schema, name)?.is_some()
            {
                return Err(SqlError::Pg {
                    code: "42809",
                    message: format!("\"{name}\" is not a domain"),
                });
            }
            return Err(undefined_type(name));
        };

        match action {
            AlterDomainAction::Nothing => {}
            AlterDomainAction::SetDefault(expr) => {
                let mut expr = expr.clone();
                validate_domain_default_expr(&expr)?;
                self.qualify_types(&mut expr)?;
                domain.default_expr = Some(expr);
                self.save_domain(&domain)?;
            }
            AlterDomainAction::DropDefault => {
                domain.default_expr = None;
                self.save_domain(&domain)?;
            }
            AlterDomainAction::SetNotNull => {
                if !domain.not_null {
                    self.validate_domain_not_null(&domain)?;
                    domain.not_null = true;
                    self.save_domain(&domain)?;
                }
            }
            AlterDomainAction::DropNotNull => {
                if domain.not_null {
                    domain.not_null = false;
                    self.save_domain(&domain)?;
                }
            }
            AlterDomainAction::AddCheck {
                name: cname,
                expr,
                not_valid,
            } => {
                let mut expr = expr.clone();
                validate_domain_check_expr(&expr)?;
                self.qualify_types(&mut expr)?;
                let cname = match cname {
                    Some(n) => {
                        if domain
                            .constraints
                            .iter()
                            .any(|c| c.name.eq_ignore_ascii_case(n))
                        {
                            return Err(SqlError::Pg {
                                code: "42710",
                                message: format!(
                                    "constraint \"{n}\" for domain \"{}\" already exists",
                                    domain.name
                                ),
                            });
                        }
                        n.clone()
                    }
                    None => next_domain_check_name(&domain.name, &domain.constraints),
                };
                if !not_valid {
                    self.validate_domain_check_on_tables(&domain, &cname, &expr)?;
                }
                domain.constraints.push(DomainConstraint {
                    name: cname,
                    expr,
                    validated: !not_valid,
                });
                self.save_domain(&domain)?;
            }
            AlterDomainAction::ValidateConstraint(cname) => {
                let Some(idx) = domain
                    .constraints
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(cname))
                else {
                    return Err(SqlError::Pg {
                        code: "42704",
                        message: format!(
                            "constraint \"{cname}\" of domain \"{}\" does not exist",
                            domain.name
                        ),
                    });
                };
                if !domain.constraints[idx].validated {
                    let expr = domain.constraints[idx].expr.clone();
                    let name = domain.constraints[idx].name.clone();
                    self.validate_domain_check_on_tables(&domain, &name, &expr)?;
                    domain.constraints[idx].validated = true;
                    self.save_domain(&domain)?;
                }
            }
            AlterDomainAction::DropConstraint {
                name: cname,
                if_exists,
                cascade: _,
            } => {
                let Some(idx) = domain
                    .constraints
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(cname))
                else {
                    if *if_exists {
                        return Ok(QueryResult::empty("ALTER DOMAIN"));
                    }
                    return Err(SqlError::Pg {
                        code: "42704",
                        message: format!(
                            "constraint \"{cname}\" of domain \"{}\" does not exist",
                            domain.name
                        ),
                    });
                };
                domain.constraints.remove(idx);
                self.save_domain(&domain)?;
            }
            AlterDomainAction::RenameConstraint { old_name, new_name } => {
                let Some(idx) = domain
                    .constraints
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(old_name))
                else {
                    return Err(SqlError::Pg {
                        code: "42704",
                        message: format!(
                            "constraint \"{old_name}\" of domain \"{}\" does not exist",
                            domain.name
                        ),
                    });
                };
                if domain
                    .constraints
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(new_name))
                {
                    return Err(SqlError::Pg {
                        code: "42710",
                        message: format!(
                            "constraint \"{new_name}\" for domain \"{}\" already exists",
                            domain.name
                        ),
                    });
                }
                domain.constraints[idx].name = new_name.clone();
                self.save_domain(&domain)?;
            }
            AlterDomainAction::RenameTo(new_name) => {
                if !domain.name.eq_ignore_ascii_case(new_name) {
                    self.check_new_type(&domain.schema, new_name)?;
                    if self.relation_exists(&domain.schema, new_name)? {
                        return Err(SqlError::Pg {
                            code: "42710",
                            message: format!("type \"{new_name}\" already exists"),
                        });
                    }
                    let mut renamed = domain.clone();
                    renamed.name = new_name.clone();
                    self.move_domain(&domain, &renamed)?;
                }
            }
            AlterDomainAction::SetSchema(new_schema) => {
                let target_schema = self.resolve_existing_schema(new_schema)?;
                if !domain.schema.eq_ignore_ascii_case(&target_schema) {
                    self.check_new_type(&target_schema, &domain.name)?;
                    if self.relation_exists(&target_schema, &domain.name)? {
                        return Err(SqlError::Pg {
                            code: "42710",
                            message: format!(
                                "type \"{}\" already exists in schema \"{target_schema}\"",
                                domain.name
                            ),
                        });
                    }
                    let mut moved = domain.clone();
                    moved.schema = target_schema;
                    self.move_domain(&domain, &moved)?;
                }
            }
        }

        Ok(QueryResult::empty("ALTER DOMAIN"))
    }

    fn resolve_existing_schema(&self, name: &str) -> SqlResult<String> {
        if name.eq_ignore_ascii_case("public") {
            return Ok("public".to_string());
        }
        let schemas = self.with_view(|v| list_schemas(v))?;
        if let Some(s) = schemas
            .into_iter()
            .find(|s| s.name.eq_ignore_ascii_case(name))
        {
            return Ok(s.name);
        }
        Err(SqlError::Pg {
            code: "3F000",
            message: format!("schema \"{name}\" does not exist"),
        })
    }

    fn save_domain(&mut self, domain: &DomainSchema) -> SqlResult<()> {
        let mut wb = WriteBatch::new(&self.branch).with_message("ALTER DOMAIN");
        let key = domain_catalog_key(&domain.schema, &domain.name);
        wb.put(key, to_json(domain)?);
        self.commit_or_stage(wb, Effects::changing_type())
    }

    /// Move/rename a domain and update all references in tables, views, functions, composites, and
    /// child domains.
    fn move_domain(&mut self, old: &DomainSchema, new: &DomainSchema) -> SqlResult<()> {
        let old_names = self.domain_alias_names(old);
        let new_name = new.column_type_name();
        let message = "ALTER DOMAIN";
        self.run_atomic_stmt(message, |sess| {
            let mut wb = WriteBatch::new(&sess.branch).with_message(message);
            wb.delete(domain_catalog_key(&old.schema, &old.name));
            wb.put(domain_catalog_key(&new.schema, &new.name), to_json(new)?);

            // Update child domains
            for mut d in sess.with_view(|v| list_domains(v))? {
                if same_domain(&d, old) {
                    continue;
                }
                let before = to_json(&d)?;
                if let Some(base) = &mut d.base_type_name
                    && old_names.iter().any(|o| o.eq_ignore_ascii_case(base))
                {
                    *base = new_name.clone();
                }
                rewrite_json_type_names(&mut d, &old_names, &new_name)?;
                let after = to_json(&d)?;
                if after != before {
                    wb.put(domain_catalog_key(&d.schema, &d.name), after);
                }
            }

            // Update tables (column type_display + expressions with casts)
            for mut table in sess.with_view(|v| list_tables(v))? {
                let before = to_json(&table)?;
                for col in &mut table.columns {
                    if let Some(disp) = &mut col.type_display
                        && old_names.iter().any(|o| o.eq_ignore_ascii_case(disp))
                    {
                        *disp = new_name.clone();
                    }
                }
                rewrite_json_type_names(&mut table, &old_names, &new_name)?;
                if to_json(&table)? != before {
                    save_table_to_batch(&mut wb, &table)?;
                }
            }

            // Update composites
            for mut comp in sess.with_view(|v| list_composites(v))? {
                let before = to_json(&comp)?;
                for field in &mut comp.fields {
                    if let Some(tn) = &mut field.type_name
                        && old_names.iter().any(|o| o.eq_ignore_ascii_case(tn))
                    {
                        *tn = new_name.clone();
                    }
                }
                if to_json(&comp)? != before {
                    wb.put(
                        composite_catalog_key(&comp.schema, &comp.name),
                        to_json(&comp)?,
                    );
                }
            }

            // Update functions
            for f in sess.with_view(|v| list_functions(v))? {
                let mut changed = f.clone();
                for ty in changed.types_mut() {
                    if let Some(tn) = &mut ty.name
                        && old_names.iter().any(|o| o.eq_ignore_ascii_case(tn))
                    {
                        *tn = new_name.clone();
                    }
                }
                rewrite_json_type_names(&mut changed, &old_names, &new_name)?;
                replace_function(&mut wb, &f, &changed)?;
            }

            // Update views
            for mut view in sess.with_view(|v| list_views(v))? {
                let before = to_json(&view)?;
                rewrite_json_type_names(&mut view, &old_names, &new_name)?;
                let after = to_json(&view)?;
                if after != before {
                    wb.put(view_catalog_key_in_schema(&view.schema, &view.name), after);
                }
            }

            sess.commit_or_stage(wb, Effects::changing_type())
        })
    }

    fn domain_alias_names(&self, domain: &DomainSchema) -> Vec<String> {
        let full = domain.column_type_name();
        let mut names = vec![full];
        let qualified = format!("{}.{}", domain.schema, domain.name);
        if !names.iter().any(|n| n.eq_ignore_ascii_case(&qualified)) {
            names.push(qualified);
        }
        if domain.schema.eq_ignore_ascii_case("public")
            && !names.iter().any(|n| n.eq_ignore_ascii_case(&domain.name))
        {
            names.push(domain.name.clone());
        }
        names
    }

    /// Find all `(table, col_index, check_elements)` columns whose type is `domain` or a descendant
    /// domain. `check_elements` is true when `domain` is scalar while the column holds an array
    /// (either `domain[]` or a child array domain over `domain`).
    fn table_columns_using_domain(
        &self,
        domain: &DomainSchema,
    ) -> SqlResult<Vec<(TableSchema, usize, bool)>> {
        let tables = self.with_view(|v| list_tables(v))?;
        let domain_is_array = matches!(domain.base_type, DataType::Array(_));
        let mut matches = Vec::new();
        for table in tables {
            for (ci, col) in table.columns.iter().enumerate() {
                let Some(disp) = col.type_display.as_deref() else {
                    continue;
                };
                let Some(col_dom) = self.find_domain(disp)? else {
                    continue;
                };
                if self.domain_inherits_from(&col_dom, domain)? {
                    let check_elements =
                        matches!(col.data_type, DataType::Array(_)) && !domain_is_array;
                    matches.push((table.clone(), ci, check_elements));
                }
            }
        }
        Ok(matches)
    }

    fn validate_domain_not_null(&self, domain: &DomainSchema) -> SqlResult<()> {
        for (table, ci, check_elements) in self.table_columns_using_domain(domain)? {
            for (_, row) in self.table_rows(&table)? {
                self.interrupt.tick()?;
                let val = &row[ci];
                let has_null = if check_elements {
                    matches!(val, Value::Array(_)) && array_contains_null(val)
                } else {
                    val.is_null()
                };
                if has_null {
                    return Err(SqlError::Detailed(Box::new(DetailedError {
                        code: "23502",
                        message: format!(
                            "column \"{}\" of table \"{}\" contains null values",
                            table.columns[ci].name, table.name
                        ),
                        fields: ErrorFields {
                            schema: Some(table.schema.clone()),
                            table: Some(table.name.clone()),
                            column: Some(table.columns[ci].name.clone()),
                            ..ErrorFields::default()
                        },
                    })));
                }
            }
        }
        Ok(())
    }

    fn validate_domain_check_on_tables(
        &self,
        domain: &DomainSchema,
        cname: &str,
        expr: &Expr,
    ) -> SqlResult<()> {
        let make_err = |table: &TableSchema, ci: usize| {
            SqlError::Detailed(Box::new(DetailedError {
                code: "23514",
                message: format!(
                    "column \"{}\" of table \"{}\" contains values that violate the new constraint",
                    table.columns[ci].name, table.name
                ),
                fields: ErrorFields {
                    schema: Some(table.schema.clone()),
                    table: Some(table.name.clone()),
                    column: Some(table.columns[ci].name.clone()),
                    constraint: Some(cname.to_string()),
                    ..ErrorFields::default()
                },
            }))
        };
        for (table, ci, check_elements) in self.table_columns_using_domain(domain)? {
            for (_, row) in self.table_rows(&table)? {
                self.interrupt.tick()?;
                let val = &row[ci];
                if check_elements {
                    if matches!(val, Value::Array(_)) {
                        visit_array_leaves(val, &mut |leaf| {
                            if !self.eval_domain_check(expr, &domain.base_type, leaf)? {
                                return Err(make_err(&table, ci));
                            }
                            Ok(())
                        })?;
                    }
                } else if !self.eval_domain_check(expr, &domain.base_type, val)? {
                    return Err(make_err(&table, ci));
                }
            }
        }
        Ok(())
    }

    pub(super) fn exec_drop_domains(
        &mut self,
        names: &[(Option<String>, String)],
        if_exists: bool,
        cascade: bool,
    ) -> SqlResult<QueryResult> {
        self.run_atomic_stmt("DROP DOMAIN", |sess| {
            // Resolve and deduplicate targets up front, then drop children before parents.
            let mut resolved: Vec<DomainSchema> = Vec::new();
            let mut seen: HashSet<(String, String)> = HashSet::new();
            for (schema, name) in names {
                let Some(domain) = sess.lookup_domain(schema.as_deref(), name)? else {
                    if sess.lookup_enum(schema.as_deref(), name)?.is_some()
                        || sess.lookup_composite(schema.as_deref(), name)?.is_some()
                    {
                        return Err(SqlError::Pg {
                            code: "42809",
                            message: format!("\"{name}\" is not a domain"),
                        });
                    }
                    if if_exists {
                        continue;
                    }
                    return Err(undefined_type(name));
                };
                let key = (
                    domain.schema.to_ascii_lowercase(),
                    domain.name.to_ascii_lowercase(),
                );
                if seen.insert(key) {
                    resolved.push(domain);
                }
            }
            // Sort deeper descendants first so `DROP DOMAIN parent, child RESTRICT` succeeds.
            let mut keyed: Vec<(usize, DomainSchema)> = Vec::with_capacity(resolved.len());
            for d in resolved {
                let depth = sess.domain_chain(&d)?.len();
                keyed.push((depth, d));
            }
            keyed.sort_by_key(|a| std::cmp::Reverse(a.0));

            for (_, domain) in keyed {
                // Skip if an earlier CASCADE in this same statement already dropped it.
                if sess
                    .lookup_domain(Some(&domain.schema), &domain.name)?
                    .is_none()
                {
                    continue;
                }
                sess.drop_domain(&domain, cascade)?;
            }
            Ok(())
        })?;
        Ok(QueryResult::empty("DROP DOMAIN"))
    }

    pub(super) fn drop_domain(&mut self, domain: &DomainSchema, cascade: bool) -> SqlResult<()> {
        let alias_names = self.domain_alias_names(domain);
        let child_domains: Vec<DomainSchema> = self
            .with_view(|v| list_domains(v))?
            .into_iter()
            .filter(|d| {
                !same_domain(d, domain)
                    && column_matches_domain(d.base_type_name.as_deref(), domain)
            })
            .collect();
        let mut dep_tables: Vec<(String, String, String)> = Vec::new();
        let mut dep_matviews: Vec<(String, String)> = Vec::new();
        for t in self.with_view(|v| list_tables(v))? {
            if t.is_matview() {
                let has_col = t
                    .columns
                    .iter()
                    .any(|c| column_matches_domain(c.type_display.as_deref(), domain));
                if has_col {
                    dep_matviews.push((t.schema, t.name));
                }
                continue;
            }
            for c in t.columns {
                if column_matches_domain(c.type_display.as_deref(), domain) {
                    dep_tables.push((t.schema.clone(), t.name.clone(), c.name));
                }
            }
        }
        let dep_composites: Vec<(u32, String, String)> = self
            .with_view(|v| list_composites(v))?
            .into_iter()
            .flat_map(|c| {
                let id = c.id;
                let cname = c.name.clone();
                c.fields.into_iter().filter_map(move |f| {
                    column_matches_domain(f.type_name.as_deref(), domain)
                        .then(|| (id, cname.clone(), f.name))
                })
            })
            .collect();
        let dep_functions: Vec<FunctionSchema> = self
            .with_view(|v| list_functions(v))?
            .into_iter()
            .filter(|f| {
                f.types()
                    .any(|ty| column_matches_domain(ty.name.as_deref(), domain))
            })
            .collect();
        let dep_views: Vec<(String, String)> = self
            .with_view(|v| list_views(v))?
            .into_iter()
            .filter_map(|v| {
                let uses_cast = json_uses_type_name(&v.query, &alias_names).unwrap_or(false);
                uses_cast.then_some((v.schema, v.name))
            })
            .collect();

        let has_deps = !child_domains.is_empty()
            || !dep_tables.is_empty()
            || !dep_matviews.is_empty()
            || !dep_composites.is_empty()
            || !dep_functions.is_empty()
            || !dep_views.is_empty();

        if has_deps && !cascade {
            let mut details = Vec::new();
            for d in &child_domains {
                details.push(format!(
                    "type {} depends on type {}",
                    d.shown_name(),
                    domain.shown_name()
                ));
            }
            for (_, vname) in &dep_views {
                details.push(format!(
                    "view {vname} depends on type {}",
                    domain.shown_name()
                ));
            }
            for (_, mvname) in &dep_matviews {
                details.push(format!(
                    "materialized view {mvname} depends on type {}",
                    domain.shown_name()
                ));
            }
            for (_, tname, cname) in &dep_tables {
                details.push(format!(
                    "column {cname} of table {tname} depends on type {}",
                    domain.shown_name()
                ));
            }
            for (_, cname, fname) in &dep_composites {
                details.push(format!(
                    "column {fname} of composite type {cname} depends on type {}",
                    domain.shown_name()
                ));
            }
            for f in &dep_functions {
                details.push(format!(
                    "function {} depends on type {}",
                    f.name,
                    domain.shown_name()
                ));
            }
            return Err(SqlError::Pg {
                code: "2BP01",
                message: format!(
                    "cannot drop type {} because other objects depend on it",
                    domain.shown_name()
                ),
            }
            .with_detail(details.join("\n"))
            .with_hint("Use DROP ... CASCADE to drop the dependent objects too."));
        }

        if cascade {
            for child in child_domains {
                if self
                    .lookup_domain(Some(&child.schema), &child.name)?
                    .is_some()
                {
                    self.drop_domain(&child, true)?;
                }
            }
            if !dep_views.is_empty() {
                let view_names: Vec<(Option<String>, String)> =
                    dep_views.into_iter().map(|(s, n)| (Some(s), n)).collect();
                self.exec_drop_views(&view_names, true, true)?;
            }
            if !dep_matviews.is_empty() {
                let mv_names: Vec<(Option<String>, String)> = dep_matviews
                    .into_iter()
                    .map(|(s, n)| (Some(s), n))
                    .collect();
                self.exec_drop_materialized_views(&mv_names, true, true)?;
            }
            for f in &dep_functions {
                self.drop_function(f, true)?;
            }
            for (schema, table, col) in dep_tables {
                self.exec_alter_table(
                    Some(&schema),
                    &table,
                    true,
                    &[AlterTableAction::DropColumn {
                        name: col,
                        if_exists: true,
                        cascade: true,
                    }],
                    &[],
                )?;
            }
            for (comp_id, _, field) in dep_composites {
                self.drop_field(comp_id, &field)?;
            }
        }

        let key = domain_catalog_key(&domain.schema, &domain.name);
        self.drop_type_entry(key, format!("DROP DOMAIN {}", domain.name))
    }
}

fn json_uses_type_name<T: serde::Serialize>(value: &T, names: &[String]) -> SqlResult<bool> {
    fn visit(json: &serde_json::Value, names: &[String]) -> bool {
        match json {
            serde_json::Value::Object(map) => {
                for (k, v) in map {
                    if k == "Jsonb" {
                        continue;
                    }
                    if matches!(k.as_str(), "type_name" | "type_display")
                        && let serde_json::Value::String(s) = v
                        && names.iter().any(|o| o.eq_ignore_ascii_case(s))
                    {
                        return true;
                    }
                    if visit(v, names) {
                        return true;
                    }
                }
                false
            }
            serde_json::Value::Array(items) => items.iter().any(|i| visit(i, names)),
            _ => false,
        }
    }
    let json = serde_json::to_value(value).map_err(json_error)?;
    Ok(visit(&json, names))
}

/// Rewrite `type_name` / `type_display` JSON fields inside serialized ASTs (casts in checks/views/functions).
fn rewrite_json_type_names<T: serde::Serialize + serde::de::DeserializeOwned>(
    value: &mut T,
    old_names: &[String],
    new_name: &str,
) -> SqlResult<()> {
    fn visit(json: &mut serde_json::Value, old_names: &[String], new_name: &str) -> bool {
        match json {
            serde_json::Value::Object(map) => {
                let mut changed = false;
                for (k, v) in map.iter_mut() {
                    if k == "Jsonb" {
                        continue;
                    }
                    if matches!(k.as_str(), "type_name" | "type_display")
                        && let serde_json::Value::String(s) = v
                        && old_names.iter().any(|o| o.eq_ignore_ascii_case(s))
                    {
                        *s = new_name.to_string();
                        changed = true;
                        continue;
                    }
                    changed |= visit(v, old_names, new_name);
                }
                changed
            }
            serde_json::Value::Array(items) => {
                let mut changed = false;
                for item in items {
                    changed |= visit(item, old_names, new_name);
                }
                changed
            }
            _ => false,
        }
    }
    let mut json = serde_json::to_value(&*value).map_err(json_error)?;
    if visit(&mut json, old_names, new_name) {
        *value = serde_json::from_value(json).map_err(json_error)?;
    }
    Ok(())
}
