//! Statements that create, change or drop databases, schemas, tables, indexes, views and types.

use super::composites::{TypeChange, undefined_type};
use super::dependents::Dependents;
use super::view_binding::Rename;
use super::view_deps::Needed;
use super::*;

use serde_json::Value as Json;

use super::columns::enum_name;
use super::describe::TableExpr;
use super::enums::{EnumType, Task, TypePart, row_exprs};
use super::functions::replace_function;
use super::sequences::{check_identity_type, delete_sequences, with_altered};
use crate::ctid::relations_in;
use crate::deparse::format_matview_sql;
use crate::entry_search::{
    Children, sequences_in_schema, sequences_owned_by, tables_in_schema, tables_referencing,
    use_pending,
};
use crate::eval::pg_quote_ident;
use crate::extensions::list_extensions;
use crate::foreign_keys::{
    find_odd_key, fk_violation, has_unique_key, lookup_prefix, parent_lookup_range,
    referenced_columns, resolve_new_key, snap_has_int_pk, snap_has_prefix,
};
use crate::plpgsql::{Notice, Severity, TriggerTime};
use crate::types::encode_value;

type Rows = Vec<(Vec<u8>, Vec<Value>)>;
/// Schema (if given) and name of a table, view, index or type.
pub(super) type ObjectName = (Option<String>, String);

#[cfg(test)]
thread_local! {
    /// Force `ADD COLUMN` to read and rewrite all rows, to compare both paths.
    pub(crate) static REWRITE_ON_ADD: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Force validation-only `ALTER TABLE` actions to use `table_rows`, to compare both paths.
    pub(crate) static SCAN_ALL_ON_DDL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Largest encoded default value stored in a table's catalog entry.
const MAX_MISSING_BYTES: usize = 1024;

#[cfg(test)]
fn force_rewrite_on_add() -> bool {
    REWRITE_ON_ADD.get()
}

#[cfg(not(test))]
fn force_rewrite_on_add() -> bool {
    false
}

#[cfg(test)]
fn force_scan_on_ddl() -> bool {
    SCAN_ALL_ON_DDL.get()
}

#[cfg(not(test))]
fn force_scan_on_ddl() -> bool {
    false
}

/// Keeps the validation error from the earliest row in key order across parallel scan workers.
struct FirstError {
    found: std::sync::atomic::AtomicBool,
    first: std::sync::Mutex<Option<(Vec<u8>, SqlError)>>,
}

impl FirstError {
    fn new() -> Self {
        Self {
            found: std::sync::atomic::AtomicBool::new(false),
            first: std::sync::Mutex::new(None),
        }
    }

    #[inline]
    fn has_earlier(&self, key: &[u8]) -> bool {
        if !self.found.load(std::sync::atomic::Ordering::Relaxed) {
            return false;
        }
        let guard = self.first.lock().unwrap();
        guard.as_ref().is_some_and(|(k, _)| k.as_slice() < key)
    }

    fn record(&self, key: &[u8], err: SqlError) {
        let mut guard = self.first.lock().unwrap();
        if guard.as_ref().is_none_or(|(k, _)| key < k.as_slice()) {
            *guard = Some((key.to_vec(), err));
            self.found.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn into_result(self) -> SqlResult<()> {
        match self.first.into_inner().unwrap() {
            Some((_, err)) => Err(err),
            None => Ok(()),
        }
    }
}

fn check_violated_error(schema: &TableSchema, cname: &str) -> SqlError {
    SqlError::Pg {
        code: "23514",
        message: format!(
            "check constraint \"{cname}\" of relation \"{}\" is violated by some row",
            schema.name
        ),
    }
    .on_constraint(schema, cname)
}

/// True if every value stored in `old` coerces to `new` without error and with identical encoded
/// bytes in both rows and indexes (including for tables written by older versions).
/// Only strict widenings qualify: same-type `ALTER TYPE` (e.g. `TEXT -> TEXT` or
/// `INTERVAL -> INTERVAL`) is used to repair mixed legacy storage and must still scan rows.
fn is_identity_widening(old: &ColumnDef, new: &ColumnDef) -> bool {
    if old.type_display.is_some() || new.type_display.is_some() {
        return false;
    }
    match (&old.data_type, &new.data_type) {
        (DataType::Text, DataType::Text) => {
            let old_max = old.char_max_length.or(old.numeric_precision.map(u32::from));
            let new_max = new.char_max_length.or(new.numeric_precision.map(u32::from));
            match (old_max, new_max) {
                (Some(_), None) => true,
                (Some(o), Some(n)) => n > o,
                _ => false,
            }
        }
        (DataType::Int2, DataType::Int4 | DataType::Int8)
        | (DataType::Int4, DataType::Int8)
        | (DataType::Oid, DataType::Int8)
        | (DataType::Float4, DataType::Float8) => true,
        (DataType::Vector(old_dim), DataType::Vector(0)) if *old_dim > 0 => true,
        _ => false,
    }
}

/// True if values of `old` usually keep the same encoded bytes under `new`, so a one-column
/// streaming scan can validate them and fall back to a full rewrite only when a value changes.
fn can_stream_validate_type(old: &ColumnDef, new: &ColumnDef) -> bool {
    if old.type_display.is_some() || new.type_display.is_some() {
        return false;
    }
    matches!(
        (&old.data_type, &new.data_type),
        (
            DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid,
            DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid,
        ) | (DataType::Text, DataType::Text)
            | (
                DataType::Float4 | DataType::Float8,
                DataType::Float4 | DataType::Float8,
            )
            | (DataType::Numeric, DataType::Numeric)
            | (DataType::Vector(_), DataType::Vector(_))
    )
}

fn encoded_value_eq(
    old: &Value,
    new: &Value,
    old_buf: &mut Vec<u8>,
    new_buf: &mut Vec<u8>,
) -> bool {
    match (old, new) {
        (Value::Null, Value::Null) => true,
        (Value::Int64(a), Value::Int64(b)) => a == b,
        (Value::Text(a), Value::Text(b)) => a == b,
        (Value::Float64(a), Value::Float64(b)) => a.to_bits() == b.to_bits(),
        _ => {
            old_buf.clear();
            encode_value(old, old_buf);
            new_buf.clear();
            encode_value(new, new_buf);
            old_buf == new_buf
        }
    }
}

/// Update `col.missing` for its new type. Returns `true` if a full row rewrite is required.
fn coerce_missing_for_type(col: &mut ColumnDef, has_using: bool) -> bool {
    let Some(missing) = col.missing_value.take() else {
        return false;
    };
    if has_using || col.type_display.is_some() || col.data_type.composite().is_some() {
        col.missing = None;
        return true;
    }
    match coerce_column_value(missing, col) {
        Ok(coerced) if coerced.is_null() => {
            col.missing = None;
            false
        }
        Ok(coerced)
            if crate::types::encode_missing_value(&coerced).len() <= MAX_MISSING_BYTES * 2 =>
        {
            col.set_missing(coerced);
            false
        }
        _ => {
            col.missing = None;
            true
        }
    }
}

fn is_null_default(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Value::Null) => true,
        Expr::Cast { expr, .. } => is_null_default(expr),
        _ => false,
    }
}

/// Whether `query` contains any positional parameter (`$1`, `$2`, ...).
fn query_has_param(query: &Query) -> bool {
    fn expr_has_param(expr: &Expr) -> bool {
        if matches!(expr, Expr::Param(_)) {
            return true;
        }
        match expr {
            Expr::Subquery(q) | Expr::Exists { subquery: q, .. } if query_has_param(q) => {
                return true;
            }
            Expr::InSubquery { expr, subquery, .. }
                if expr_has_param(expr) || query_has_param(subquery) =>
            {
                return true;
            }
            _ => {}
        }
        let mut found = false;
        for_each_child(expr, &mut |child| {
            if !found && expr_has_param(child) {
                found = true;
            }
        });
        found
    }

    fn factor_has_param(tf: &TableFactor) -> bool {
        if let Some((from, joins)) = tf.as_joins() {
            return from.iter().any(factor_has_param)
                || joins.iter().any(|j| {
                    factor_has_param(&j.right) || j.on.as_ref().is_some_and(expr_has_param)
                });
        }
        match tf {
            TableFactor::Table { .. } => false,
            TableFactor::Subquery { query, .. } => query_has_param(query),
            TableFactor::GenerateSeries {
                start, stop, step, ..
            } => {
                expr_has_param(start)
                    || expr_has_param(stop)
                    || step.as_ref().is_some_and(expr_has_param)
            }
            TableFactor::Unnest { exprs, .. } => exprs.iter().any(expr_has_param),
        }
    }

    fn set_has_param(body: &SetExpr) -> bool {
        match body {
            SetExpr::Select(sel) => {
                sel.distinct_on.iter().any(expr_has_param)
                    || sel.projection.iter().any(|item| match item {
                        SelectItem::Expr { expr, .. } => expr_has_param(expr),
                        _ => false,
                    })
                    || sel.from.iter().any(factor_has_param)
                    || sel.joins.iter().any(|j| {
                        factor_has_param(&j.right) || j.on.as_ref().is_some_and(expr_has_param)
                    })
                    || sel.where_clause.as_ref().is_some_and(expr_has_param)
                    || sel.group_by.iter().any(|g| match g {
                        GroupingElement::Expr(e) => expr_has_param(e),
                        GroupingElement::Set(s) => grouping_set_has_param(s),
                    })
                    || sel.having.as_ref().is_some_and(expr_has_param)
            }
            SetExpr::Values(rows) => rows.iter().any(|r| r.iter().any(expr_has_param)),
            SetExpr::Query(q) => query_has_param(q),
            SetExpr::Union { left, right, .. }
            | SetExpr::Intersect { left, right, .. }
            | SetExpr::Except { left, right, .. } => set_has_param(left) || set_has_param(right),
        }
    }

    fn grouping_set_has_param(s: &GroupingSetExpr) -> bool {
        match s {
            GroupingSetExpr::Tuple(exprs) => exprs.iter().any(expr_has_param),
            GroupingSetExpr::Rollup(items) | GroupingSetExpr::Cube(items) => {
                items.iter().any(|i| i.iter().any(expr_has_param))
            }
            GroupingSetExpr::GroupingSets(elems) => elems.iter().any(|g| match g {
                GroupingElement::Expr(e) => expr_has_param(e),
                GroupingElement::Set(inner) => grouping_set_has_param(inner),
            }),
        }
    }

    query.with.iter().any(|c| match &c.body {
        CteBody::Query(q) => query_has_param(q),
        _ => false,
    }) || set_has_param(&query.body)
        || query.order_by.iter().any(|o| expr_has_param(&o.expr))
        || query.limit.as_ref().is_some_and(expr_has_param)
        || query.offset.as_ref().is_some_and(expr_has_param)
}

/// Whether any of `unique` needs `table_rows` instead of [`Session::add_index_entries`].
fn unique_needs_rows(schema: &TableSchema, unique: &[NewUnique]) -> bool {
    unique
        .iter()
        .any(|u| !index_entries::is_simple(schema, &IndexSchema::of_constraint(0, u)))
}

/// Whether `expr` is non-volatile, has no subqueries, and only mentions `col_name`.
fn only_uses_column(expr: &Expr, col_name: &str) -> bool {
    if super::exists::is_volatile(expr) || contains_subquery(expr) {
        return false;
    }
    let mut ok = true;
    super::levels::for_each_column(expr, &mut |table, name| {
        if table.is_some() || !name.eq_ignore_ascii_case(col_name) {
            ok = false;
        }
    });
    ok
}

impl Session {
    // ---- Databases and schemas ----

    pub(super) fn exec_create_database(
        &mut self,
        name: &str,
        if_not_exists: bool,
        template: Option<&str>,
    ) -> SqlResult<QueryResult> {
        self.reject_in_transaction("CREATE DATABASE")?;
        let name = name.to_ascii_lowercase();
        if self.with_root_view(|rv| Ok(load_database(rv, &name)?.is_some()))? {
            if if_not_exists {
                return Ok(QueryResult::empty("CREATE DATABASE"));
            }
            return Err(SqlError::Pg {
                code: "42P04",
                message: format!("database \"{name}\" already exists"),
            });
        }
        // `template0` and `template1` are always empty.
        let template = template
            .map(str::to_ascii_lowercase)
            .filter(|t| t != "template0" && t != "template1");
        if let Some(t) = &template
            && self.with_root_view(|rv| Ok(load_database(rv, t)?.is_none()))?
        {
            return Err(SqlError::Pg {
                code: "3D000",
                message: format!("template database \"{t}\" does not exist"),
            });
        }
        let id = self.with_root_view(|rv| next_id(rv, &next_db_id_key()))?;
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("CREATE DATABASE {name}"));
        let meta = DatabaseMeta {
            id,
            name: name.clone(),
        };
        wb.put(db_catalog_key(&name), to_json(&meta)?);
        wb.put(next_db_id_key(), encode_u64(u64::from(id) + 1));

        let mut effects = Effects::default();
        let prefix = template.as_deref().map(db_namespace_prefix);
        if let Some(from) = &prefix {
            let to = db_namespace_prefix(&name);
            let (tables, entries) = self.with_root_view(|rv| {
                let db = DbScopedView {
                    inner: rv,
                    prefix: from,
                };
                Ok((list_tables(&db)?, db.kv_range(None, None)?))
            })?;
            effects.scanned = tables.iter().map(|t| t.id).collect();
            for (k, v) in entries {
                // The default database shares its key space with the list of databases.
                if k.starts_with(PREFIX_CAT_DB)
                    || k == next_db_id_key()
                    || k.first() == Some(&PREFIX_DB_NS)
                {
                    continue;
                }
                wb.put([to.as_slice(), &k].concat(), v);
            }
        }
        self.write(wb, effects, &prefix.unwrap_or_default())?;
        Ok(QueryResult::empty("CREATE DATABASE"))
    }

    pub(super) fn exec_drop_database(
        &mut self,
        name: &str,
        if_exists: bool,
    ) -> SqlResult<QueryResult> {
        self.reject_in_transaction("DROP DATABASE")?;
        let name = name.to_ascii_lowercase();
        if is_default_database(&name) || name.eq_ignore_ascii_case(&self.database) {
            return Err(SqlError::Pg {
                code: "55006",
                message: format!("cannot drop currently open or default database \"{name}\""),
            });
        }
        if self.with_root_view(|rv| Ok(load_database(rv, &name)?.is_none()))? {
            if if_exists {
                return Ok(QueryResult::empty("DROP DATABASE"));
            }
            return Err(SqlError::Pg {
                code: "3D000",
                message: format!("database \"{name}\" does not exist"),
            });
        }
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("DROP DATABASE {name}"));
        wb.delete(db_catalog_key(&name));
        let prefix = db_namespace_prefix(&name);
        let tables = self.with_root_view(|rv| {
            let db = DbScopedView {
                inner: rv,
                prefix: &prefix,
            };
            let tables = list_tables(&db)?;
            delete_prefix(rv, &mut wb, &prefix)?;
            Ok(tables)
        })?;
        let effects = Effects {
            scanned: tables.iter().map(|t| t.id).collect(),
            rekeyed: tables.iter().map(|t| t.id).collect(),
            ..Effects::default()
        };
        self.write(wb, effects, &prefix)?;
        Ok(QueryResult::empty("DROP DATABASE"))
    }

    fn reject_in_transaction(&self, statement: &str) -> SqlResult<()> {
        if self.tx.is_none() {
            return Ok(());
        }
        Err(SqlError::Pg {
            code: "25001",
            message: format!("{statement} cannot run inside a transaction block"),
        })
    }

    pub(super) fn exec_create_schema(
        &mut self,
        name: &str,
        if_not_exists: bool,
        elements: &[Statement],
    ) -> SqlResult<QueryResult> {
        let name = name.to_ascii_lowercase();
        if !elements.is_empty() {
            let elements = elements_in_order(&name, elements)?;
            let message = format!("CREATE SCHEMA {name}");
            return self.run_atomic_stmt(&message, |sess| {
                let done = sess.exec_create_schema(&name, if_not_exists, &[])?;
                sess.with_first_schema(&name, |sess| {
                    for element in elements {
                        sess.execute_inner(element, &[])?;
                    }
                    Ok(done)
                })
            });
        }
        if self.with_view(|v| Ok(load_schema(v, &name)?.is_some()))? {
            if if_not_exists {
                return Ok(QueryResult::empty("CREATE SCHEMA"));
            }
            return Err(SqlError::Pg {
                code: "42P06",
                message: format!("schema \"{name}\" already exists"),
            });
        }
        let id = self.with_view(|v| next_id(v, &next_schema_id_key()))?;
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("CREATE SCHEMA {name}"));
        let meta = SchemaMeta {
            comment: None,
            id,
            name: name.clone(),
        };
        wb.put(schema_catalog_key(&name), to_json(&meta)?);
        wb.put(next_schema_id_key(), encode_u64(u64::from(id) + 1));
        self.commit_or_stage(wb, Effects::default())?;
        Ok(QueryResult::empty("CREATE SCHEMA"))
    }

    /// Run `f` with a schema in front of the search path.
    fn with_first_schema<T>(
        &mut self,
        schema: &str,
        f: impl FnOnce(&mut Self) -> SqlResult<T>,
    ) -> SqlResult<T> {
        let old = self.settings.get("search_path").cloned();
        let rest = old.as_deref().unwrap_or("public");
        let path = format!("{}, {rest}", pg_quote_ident(schema));
        self.settings.insert("search_path".into(), path);
        self.schema_cache.get_mut().1.clear();
        let res = f(self);
        match old {
            Some(old) => self.settings.insert("search_path".into(), old),
            None => self.settings.remove("search_path"),
        };
        self.schema_cache.get_mut().1.clear();
        res
    }

    pub(super) fn exec_drop_schema(
        &mut self,
        name: &str,
        if_exists: bool,
        cascade: bool,
    ) -> SqlResult<QueryResult> {
        let name = name.to_ascii_lowercase();
        if self.with_view(|v| Ok(load_schema(v, &name)?.is_none()))? {
            if if_exists {
                return Ok(QueryResult::empty("DROP SCHEMA"));
            }
            return Err(undefined_schema(&name));
        }
        let (mut tables, mut views, mut enums) =
            self.with_view(|v| Ok((tables_in_schema(v, &name)?, list_views(v)?, list_enums(v)?)))?;
        views.retain(|v| v.schema.eq_ignore_ascii_case(&name));
        enums.retain(|e| e.schema.eq_ignore_ascii_case(&name));
        let sequences = self.with_view(|v| sequences_in_schema(v, &name))?;
        let mut functions = self.with_view(|v| list_functions(v))?;
        functions.retain(|f| f.schema.eq_ignore_ascii_case(&name));
        let mut composites = self.with_view(|v| list_composites(v))?;
        composites.retain(|t| t.schema.eq_ignore_ascii_case(&name));
        // A type can only be in one that was made later.
        composites.sort_by_key(|t| std::cmp::Reverse(t.id));
        let mut domains = self.with_view(|v| list_domains(v))?;
        domains.retain(|d| d.schema.eq_ignore_ascii_case(&name));
        domains.sort_by_key(|d| std::cmp::Reverse(d.id));
        let mut extensions = self.with_view(|v| list_extensions(v))?;
        extensions.retain(|e| e.schema.eq_ignore_ascii_case(&name));
        let is_empty = tables.is_empty()
            && views.is_empty()
            && enums.is_empty()
            && sequences.is_empty()
            && functions.is_empty()
            && composites.is_empty()
            && domains.is_empty()
            && extensions.is_empty();
        if !cascade && !is_empty {
            return Err(SqlError::Pg {
                code: "2BP01",
                message: format!(
                    "cannot drop schema \"{name}\" because other objects depend on it"
                ),
            });
        }
        // Their extensions drop these.
        tables.retain(|t| !extensions.iter().any(|e| e.tables.contains(&t.id)));
        let message = format!("DROP SCHEMA {name}");
        self.run_atomic_stmt(&message, |sess| {
            for f in &functions {
                sess.drop_function(f, true)?;
            }
            for e in extensions {
                sess.drop_extension(e, true)?;
            }
            if !tables.is_empty() {
                let (matviews, regular): (Vec<_>, Vec<_>) =
                    tables.into_iter().partition(TableSchema::is_matview);
                if !matviews.is_empty() {
                    let names: Vec<ObjectName> = matviews
                        .into_iter()
                        .map(|t| (Some(t.schema), t.name))
                        .collect();
                    sess.exec_drop_materialized_views(&names, false, true)?;
                }
                if !regular.is_empty() {
                    let names: Vec<ObjectName> = regular
                        .into_iter()
                        .map(|t| (Some(t.schema), t.name))
                        .collect();
                    sess.exec_drop_tables(&names, false, true)?;
                }
            }
            let left = sess.with_view(|v| sequences_in_schema(v, &name))?;
            let names: Vec<ObjectName> = (left.into_iter())
                .map(|s| (Some(s.schema), s.name))
                .collect();
            sess.exec_drop_sequences(&names, false, true)?;
            for t in &composites {
                sess.drop_composite(t, true)?;
            }
            for d in &domains {
                if sess.lookup_domain(Some(&d.schema), &d.name)?.is_some() {
                    sess.drop_domain(d, true)?;
                }
            }
            for e in &enums {
                sess.exec_drop_type(Some(&e.schema), &e.name, false, true)?;
            }
            // Some are gone along with what they read.
            let names: Vec<ObjectName> = (views.into_iter())
                .map(|v| (Some(v.schema), v.name))
                .collect();
            sess.exec_drop_views(&names, true, true)?;
            let mut wb = WriteBatch::new(&sess.branch).with_message(&message);
            wb.delete(schema_catalog_key(&name));
            sess.commit_or_stage(wb, Effects::default())
        })?;
        Ok(QueryResult::empty("DROP SCHEMA"))
    }

    // ---- Names and ids ----

    /// The schema a new object goes into, which must exist and keep existing.
    pub(super) fn schema_for_new(
        &self,
        given: Option<&str>,
        effects: &mut Effects,
    ) -> SqlResult<String> {
        let schema = match given {
            Some(s) => s.to_ascii_lowercase(),
            None => self.default_create_schema(),
        };
        if self.with_view(|v| Ok(load_schema(v, &schema)?.is_none()))? {
            return Err(undefined_schema(&schema));
        }
        if schema != "public" {
            effects.catalog.push(schema_catalog_key(&schema));
        }
        Ok(schema)
    }

    /// The schemas to look for an existing object in.
    pub(super) fn schemas_of(&self, given: Option<&str>) -> Vec<String> {
        given.map_or_else(|| self.search_path(), |s| vec![s.to_ascii_lowercase()])
    }

    /// Tables, views, sequences and indexes of a schema share their names.
    pub(super) fn relation_exists(&self, schema: &str, name: &str) -> SqlResult<bool> {
        Ok(self.relation_kind_indexed(schema, name)?.is_some())
    }

    /// For `DROP` of a `kind` that is not there: it is something else, or does not exist at all.
    /// Only the latter is fine with `IF EXISTS`.
    pub(super) fn missing_relation(
        &self,
        kind: &str,
        schema: Option<&str>,
        name: &str,
        if_exists: bool,
    ) -> SqlResult<()> {
        let article = |kind: &str| if kind == "index" { "an" } else { "a" };
        for s in self.schemas_of(schema) {
            if let Some(found) = self.relation_kind_indexed(&s, name)? {
                return Err(SqlError::Pg {
                    code: "42809",
                    message: format!("\"{name}\" is not {} {kind}", article(kind)),
                }
                .with_hint(format!(
                    "Use DROP {} to remove {} {found}.",
                    found.to_uppercase(),
                    article(found)
                )));
            }
        }
        if if_exists {
            return Ok(());
        }
        let code = if kind == "index" { "42704" } else { "42P01" };
        Err(undefined_object(code, kind, name))
    }

    pub(super) fn require_table(&self, schema: Option<&str>, name: &str) -> SqlResult<TableSchema> {
        let path = self.search_path();
        self.with_view(|v| resolve_table_in_search_path(v, schema, name, &path))?
            .ok_or_else(|| SqlError::undefined_table(name))
    }

    /// Allocate an id for a new table or index that no branch has used yet. Otherwise two
    /// branches would store different tables under the same keys and mix them up when merged.
    pub(super) fn alloc_object_id(&self, wb: &mut WriteBatch, min: u32) -> SqlResult<u32> {
        let key = next_table_id_key();
        let physical = self.scope_physical_key(&key);
        let stored = |b: Option<Vec<u8>>| b.map_or(1, |b| decode_u64(&b));
        let mut floor = self.with_view(|v| Ok(stored(v.kv_get(&key)?)))?;
        for b in self.store.list_branches() {
            // The branch may be dropped concurrently.
            if let Ok(v) = self.store.get(&b.name, &physical) {
                floor = floor.max(stored(v));
            }
        }
        // No branch has an empty name, so this counter is shared by all of them.
        let id = (self.store).counter_next("", &physical, floor.max(u64::from(min)));
        wb.put(key, encode_u64(id + 1));
        u32::try_from(id).map_err(|_| SqlError::internal("out of table ids"))
    }

    // ---- Tables ----

    /// Find the enum, domain, or composite type that a column has, and write out its schema.
    fn resolve_column_type(&self, col: &mut ColumnDef) -> SqlResult<()> {
        let was_array = matches!(col.data_type, DataType::Array(_));
        col.is_domain = false;
        self.resolve_named_type(&mut col.type_display, &mut col.data_type)?;
        if let Some(disp) = col.type_display.as_deref()
            && let Some(dom) = self.find_domain(disp)?
        {
            col.is_domain = true;
            if !was_array {
                col.char_max_length = col.char_max_length.or(dom.char_max_length);
                col.numeric_precision = col.numeric_precision.or(dom.numeric_precision);
                col.numeric_scale = col.numeric_scale.or(dom.numeric_scale);
            }
        }
        Ok(())
    }

    pub(super) fn lookup_enum(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> SqlResult<Option<EnumSchema>> {
        self.with_view(|v| {
            for s in self.schemas_of(schema) {
                if let Some(found) = load_enum_in_schema(v, &s, name)? {
                    return Ok(Some(found));
                }
            }
            Ok(None)
        })
    }

    pub(super) fn exec_create_table(&mut self, ct: &CreateTableStmt) -> SqlResult<QueryResult> {
        let mut effects = Effects::default();
        let in_schema = self.schema_for_new(ct.schema.as_deref(), &mut effects)?;
        if self.relation_exists(&in_schema, &ct.name)? {
            if ct.if_not_exists {
                return Ok(QueryResult::empty("CREATE TABLE"));
            }
            return Err(SqlError::duplicate_table(&ct.name));
        }
        let mut regular_columns = ct.columns.clone();
        for col in &mut regular_columns {
            self.resolve_column_type(col)?;
        }
        let (columns, table_constraints, extra_indexes) = if ct.likes.is_empty() {
            (regular_columns, ct.table_constraints.clone(), Vec::new())
        } else {
            self.expand_table_likes(ct, &regular_columns, &mut effects)?
        };
        let pk_count = columns.iter().filter(|c| c.primary_key).count()
            + table_constraints
                .iter()
                .filter(|tc| matches!(tc, TableConstraint::PrimaryKey { .. }))
                .count();
        if pk_count > 1 {
            return Err(SqlError::Pg {
                code: "42P16",
                message: format!(
                    "multiple primary keys for table \"{}\" are not allowed",
                    ct.name
                ),
            });
        }
        let mut wb = WriteBatch::new(&self.branch)
            .with_message(format!("CREATE TABLE {in_schema}.{}", ct.name));
        let mut schema = TableSchema::from_create_in_schema(
            self.alloc_object_id(&mut wb, 1)?,
            in_schema,
            ct.name.clone(),
            columns,
            table_constraints,
        )?;
        for idx in &schema.indexes {
            if self.relation_exists(&schema.schema, &idx.name)? {
                return Err(SqlError::duplicate_table(&idx.name));
            }
        }
        let mut taken = vec![schema.name.clone()];
        taken.extend(schema.indexes.iter().map(|i| i.name.clone()));
        for (src_col_names, src_idx) in extra_indexes {
            let remapped_cols = src_idx
                .columns
                .iter()
                .map(|&c| {
                    let cname = &src_col_names[c];
                    schema
                        .col_index(cname)
                        .ok_or_else(|| SqlError::undefined_column(cname))
                })
                .collect::<SqlResult<Vec<usize>>>()?;
            let mut cols_part: Vec<String> = remapped_cols
                .iter()
                .map(|&c| schema.columns[c].name.clone())
                .collect();
            if cols_part.is_empty() {
                cols_part.push("expr".to_string());
            }
            cols_part.extend_from_slice(&src_idx.include_columns);
            let base = format!("{}_{}_idx", schema.name, cols_part.join("_"));
            let mut idx_name = base.clone();
            let mut n = 0;
            while taken.iter().any(|t| t.eq_ignore_ascii_case(&idx_name))
                || self.relation_exists(&schema.schema, &idx_name)?
            {
                n += 1;
                idx_name = format!("{base}{n}");
            }
            taken.push(idx_name.clone());
            let mut idx = IndexSchema {
                comment: None,
                id: self.alloc_object_id(&mut wb, schema.next_index_id())?,
                name: idx_name,
                columns: remapped_cols,
                ..src_idx
            };
            idx.expression_types = self.check_index_exprs(&schema, &idx)?;
            idx.trigram_keys = self.trigram_positions(&schema, &idx);
            schema.indexes.push(idx);
        }
        for c in 0..schema.columns.len() {
            self.check_new_column(&mut schema, c)?;
            if schema.columns[c].auto_increment {
                self.create_column_sequence(&mut wb, &mut schema, c, &mut taken)?;
            }
        }
        for check in &schema.check_constraints {
            self.check_table_expr(check, TableExpr::Check, &schema)?;
        }
        self.settle_exprs_in(&mut schema)?;
        let fks = std::mem::take(&mut schema.foreign_keys);
        schema.foreign_keys = self.resolve_new_keys(&schema, fks, &mut effects)?;
        save_table_to_batch(&mut wb, &schema)?;
        self.commit_or_stage(wb, effects)?;
        Ok(QueryResult::empty("CREATE TABLE"))
    }

    /// Expand one or more `LIKE <source> [INCLUDING|EXCLUDING ...]` clauses in `CREATE TABLE`,
    /// splicing copied columns at their original positions and collecting copied constraints and
    /// secondary indexes.
    #[allow(clippy::type_complexity)]
    fn expand_table_likes(
        &self,
        ct: &CreateTableStmt,
        regular_columns: &[ColumnDef],
        effects: &mut Effects,
    ) -> SqlResult<(
        Vec<ColumnDef>,
        Vec<TableConstraint>,
        Vec<(Vec<String>, IndexSchema)>,
    )> {
        let mut columns = Vec::new();
        let mut table_constraints = ct.table_constraints.clone();
        let mut extra_indexes = Vec::new();
        let mut used_constraint_names: HashSet<String> = table_constraints
            .iter()
            .filter_map(|tc| match tc {
                TableConstraint::Check { name, .. }
                | TableConstraint::Unique { name, .. }
                | TableConstraint::PrimaryKey { name, .. }
                | TableConstraint::ForeignKey { name, .. } => {
                    name.as_ref().map(|n| n.to_ascii_lowercase())
                }
            })
            .collect();
        let mut regular_idx = 0usize;

        for like in &ct.likes {
            while regular_idx < like.insert_at {
                columns.push(regular_columns[regular_idx].clone());
                regular_idx += 1;
            }
            let mut source = self.require_table(like.schema.as_deref(), &like.table)?;
            effects.catalog.push(source.catalog_key());
            source.fill_names();

            let owned_seqs = if like.options.identity {
                let ids = HashSet::from([source.id]);
                self.with_view(|v| sequences_owned_by(v, &ids))?
            } else {
                Vec::new()
            };

            for src_col in &source.columns {
                let (identity, auto_increment, default_expr, sequence_options) =
                    if let Some(id_kind) = src_col.identity {
                        if like.options.identity {
                            let src_seq = owned_seqs.iter().find(|s| {
                                s.owner.as_ref().is_some_and(|(tid, cname)| {
                                    *tid == source.id && cname.eq_ignore_ascii_case(&src_col.name)
                                })
                            });
                            let seq_opts = src_seq.map(|s| {
                                Box::new(SequenceOptions {
                                    data_type: Some(s.data_type.clone()),
                                    start: Some(s.start),
                                    restart: None,
                                    increment: Some(s.increment),
                                    min_value: Some(Some(s.min_value)),
                                    max_value: Some(Some(s.max_value)),
                                    cycle: Some(s.cycle),
                                    cache: Some(s.cache),
                                    owned_by: None,
                                    name: None,
                                })
                            });
                            (Some(id_kind), true, None, seq_opts)
                        } else {
                            // Identity is not a DEFAULT; do not leak the source sequence's nextval.
                            (None, false, None, None)
                        }
                    } else if like.options.defaults && src_col.generated_expr.is_none() {
                        (None, false, src_col.default_expr.clone(), None)
                    } else {
                        (None, false, None, None)
                    };

                let generated_expr = if like.options.generated {
                    src_col.generated_expr.clone()
                } else {
                    None
                };

                columns.push(ColumnDef {
                    comment: None,
                    name: src_col.name.clone(),
                    data_type: src_col.data_type.clone(),
                    // NOT NULL is always copied in PostgreSQL.
                    nullable: src_col.nullable,
                    primary_key: false,
                    unique: false,
                    auto_increment,
                    default_expr,
                    check_expr: None,
                    references: None,
                    numeric_precision: src_col.numeric_precision,
                    numeric_scale: src_col.numeric_scale,
                    type_display: src_col.type_display.clone(),
                    is_domain: src_col.is_domain,
                    char_max_length: src_col.char_max_length,
                    generated_expr,
                    identity,
                    sequence_options,
                    missing: None,
                    missing_value: None,
                });
            }

            if like.options.constraints {
                let auto_prefix = format!("{}_", source.name).to_ascii_lowercase();
                for (i, expr) in source.check_constraints.iter().enumerate() {
                    let src_name = source.check_constraint_name(i);
                    let lower = src_name.to_ascii_lowercase();
                    let name = if lower.starts_with(&auto_prefix)
                        || used_constraint_names.contains(&lower)
                    {
                        None
                    } else {
                        used_constraint_names.insert(lower);
                        Some(src_name)
                    };
                    table_constraints.push(TableConstraint::Check {
                        name,
                        expr: expr.clone(),
                        not_valid: false,
                    });
                }
            }

            if like.options.indexes {
                if !source.primary_key.is_empty() {
                    let pk_cols = source
                        .primary_key
                        .iter()
                        .map(|&c| source.columns[c].name.clone())
                        .collect();
                    table_constraints.push(TableConstraint::PrimaryKey {
                        name: None,
                        columns: pk_cols,
                        include: source.pk_include.clone(),
                        deferrable: source.pk_deferrable,
                        initially_deferred: source.pk_initially_deferred,
                    });
                }
                for (i, ucols) in source.unique_constraints.iter().enumerate() {
                    let uname = source.unique_constraint_name(i);
                    let backing = source
                        .indexes
                        .iter()
                        .find(|idx| idx.name.eq_ignore_ascii_case(&uname));
                    let cols = ucols
                        .iter()
                        .map(|&c| source.columns[c].name.clone())
                        .collect();
                    table_constraints.push(TableConstraint::Unique {
                        name: None,
                        columns: cols,
                        include: backing
                            .map(|b| b.include_columns.clone())
                            .unwrap_or_default(),
                        nulls_not_distinct: backing.is_some_and(|b| b.nulls_not_distinct),
                        deferrable: backing.is_some_and(|b| b.deferrable),
                        initially_deferred: backing.is_some_and(|b| b.initially_deferred),
                    });
                }
                let src_col_names: Vec<String> =
                    source.columns.iter().map(|c| c.name.clone()).collect();
                for idx in &source.indexes {
                    let is_pk_backing = source.pk_index_id == Some(idx.id);
                    let is_unique_backing = (0..source.unique_constraints.len()).any(|i| {
                        source
                            .unique_constraint_name(i)
                            .eq_ignore_ascii_case(&idx.name)
                    });
                    if !is_pk_backing && !is_unique_backing {
                        extra_indexes.push((src_col_names.clone(), idx.clone()));
                    }
                }
            }
        }

        while regular_idx < regular_columns.len() {
            columns.push(regular_columns[regular_idx].clone());
            regular_idx += 1;
        }

        Ok((columns, table_constraints, extra_indexes))
    }

    pub(super) fn exec_create_table_as(
        &mut self,
        ctas: &CreateTableAsStmt,
        params: &[Value],
    ) -> SqlResult<QueryResult> {
        let mut effects = Effects::default();
        let in_schema = self.schema_for_new(ctas.schema.as_deref(), &mut effects)?;
        if self.relation_exists(&in_schema, &ctas.name)? {
            if ctas.if_not_exists {
                return Ok(affected_rows("SELECT", 0));
            }
            return Err(SqlError::duplicate_table(&ctas.name));
        }
        let message = format!("CREATE TABLE AS {in_schema}.{}", ctas.name);
        self.run_atomic_stmt(&message, |sess| {
            let mut effects = Effects::default();
            let in_schema = sess.schema_for_new(ctas.schema.as_deref(), &mut effects)?;
            if sess.relation_exists(&in_schema, &ctas.name)? {
                if ctas.if_not_exists {
                    return Ok(affected_rows("SELECT", 0));
                }
                return Err(SqlError::duplicate_table(&ctas.name));
            }
            let (mut col_specs, rows) = if ctas.with_data {
                let result = sess.exec_query(&ctas.query, params, None)?;
                let cols = sess.query_column_defs(&ctas.query, Some(&result.columns));
                (cols, result.rows)
            } else {
                let cols = sess.query_column_defs(&ctas.query, None);
                (cols, Vec::new())
            };
            if ctas.columns.len() > col_specs.len() {
                return Err(SqlError::syntax(
                    "CREATE TABLE specifies more column names than columns",
                ));
            }
            for ((col, _), explicit) in col_specs.iter_mut().zip(&ctas.columns) {
                col.name = explicit.clone();
            }
            let mut columns = Vec::with_capacity(col_specs.len());
            for (mut col, needs_resolve) in col_specs {
                if needs_resolve {
                    sess.resolve_column_type(&mut col)?;
                }
                if is_pseudo_record(&col.data_type) {
                    return Err(SqlError::Pg {
                        code: "42P16",
                        message: format!(
                            "column \"{}\" has pseudo-type {}",
                            col.name,
                            col.data_type.pg_display_name()
                        ),
                    });
                }
                columns.push(col);
            }
            let mut wb = WriteBatch::new(&sess.branch).with_message(&message);
            let schema = TableSchema::from_create_in_schema(
                sess.alloc_object_id(&mut wb, 1)?,
                in_schema,
                ctas.name.clone(),
                columns,
                Vec::new(),
            )?;
            save_table_to_batch(&mut wb, &schema)?;
            let count = rows.len() as u64;
            for mut row in rows {
                sess.interrupt.tick()?;
                for (cidx, col) in schema.columns.iter().enumerate() {
                    let val = std::mem::replace(&mut row[cidx], Value::Null);
                    row[cidx] = coerce_column_value(val, col)?;
                }
                let rid = sess.store.next_implicit_rowid();
                let rk = encode_row_key_i64_stack(schema.id, rid as i64).to_vec();
                wb.put(rk, sess.encode_version(&row));
            }
            sess.commit_or_stage(wb, effects)?;
            Ok(affected_rows("SELECT", count))
        })
    }

    pub(super) fn exec_create_materialized_view(
        &mut self,
        mv: &CreateMaterializedViewStmt,
        _params: &[Value],
    ) -> SqlResult<QueryResult> {
        if query_may_write(&mv.query) {
            return Err(SqlError::feature_not_supported(
                "materialized views cannot contain data-modifying statements in WITH",
            ));
        }
        if query_has_param(&mv.query) {
            return Err(SqlError::feature_not_supported(
                "materialized views may not be defined using bound parameters",
            ));
        }
        let mut effects = Effects::default();
        let in_schema = self.schema_for_new(mv.schema.as_deref(), &mut effects)?;
        if self.relation_exists(&in_schema, &mv.name)? {
            if mv.if_not_exists {
                return Ok(affected_rows("SELECT", 0));
            }
            return Err(SqlError::duplicate_table(&mv.name));
        }
        let message = format!("CREATE MATERIALIZED VIEW {in_schema}.{}", mv.name);
        let res = self.run_atomic_stmt(&message, |sess| {
            let mut effects = Effects::default();
            let in_schema = sess.schema_for_new(mv.schema.as_deref(), &mut effects)?;
            if sess.relation_exists(&in_schema, &mv.name)? {
                if mv.if_not_exists {
                    return Ok(affected_rows("SELECT", 0));
                }
                return Err(SqlError::duplicate_table(&mv.name));
            }
            sess.check_query(&mv.query)?;
            let mut bound = sess.bind_view(&mv.query, None)?;
            if let Some(problem) = bound.problem {
                return Err(problem);
            }
            sess.pin_times_in_query(&mut bound.query)?;
            effects.catalog.extend(bound.types);
            for source in &bound.reads {
                let (s, n) = (&source.schema, &source.name);
                effects.catalog.extend([
                    table_catalog_key_in_schema(s, n),
                    view_catalog_key_in_schema(s, n),
                    sequence_catalog_key(s, n),
                ]);
            }
            let (mut col_specs, rows) = if mv.with_data {
                let result = sess.exec_query(&bound.query, &[], None)?;
                let cols = sess.query_column_defs(&bound.query, Some(&result.columns));
                (cols, result.rows)
            } else {
                let cols = sess.query_column_defs(&bound.query, None);
                (cols, Vec::new())
            };
            if mv.columns.len() > col_specs.len() {
                return Err(SqlError::syntax(
                    "CREATE MATERIALIZED VIEW specifies more column names than columns",
                ));
            }
            for ((col, _), explicit) in col_specs.iter_mut().zip(&mv.columns) {
                col.name = explicit.clone();
            }
            let mut columns = Vec::with_capacity(col_specs.len());
            for (mut col, needs_resolve) in col_specs {
                if needs_resolve {
                    sess.resolve_column_type(&mut col)?;
                }
                if is_pseudo_record(&col.data_type) {
                    return Err(SqlError::Pg {
                        code: "42P16",
                        message: format!(
                            "column \"{}\" has pseudo-type {}",
                            col.name,
                            col.data_type.pg_display_name()
                        ),
                    });
                }
                columns.push(col);
            }
            let mut wb = WriteBatch::new(&sess.branch).with_message(&message);
            let mut schema = TableSchema::from_create_in_schema(
                sess.alloc_object_id(&mut wb, 1)?,
                in_schema,
                mv.name.clone(),
                columns,
                Vec::new(),
            )?;
            schema.matview_query = Some(format_matview_sql(&bound.query));
            schema.matview_populated = mv.with_data;
            schema.matview_reads = Some(bound.reads);
            save_table_to_batch(&mut wb, &schema)?;
            let count = rows.len() as u64;
            for mut row in rows {
                sess.interrupt.tick()?;
                for (cidx, col) in schema.columns.iter().enumerate() {
                    let val = std::mem::replace(&mut row[cidx], Value::Null);
                    row[cidx] = coerce_column_value(val, col)?;
                }
                let rid = sess.store.next_implicit_rowid();
                let rk = encode_row_key_i64_stack(schema.id, rid as i64).to_vec();
                wb.put(rk, sess.encode_version(&row));
            }
            sess.commit_or_stage(wb, effects)?;
            sess.schema_cache.get_mut().1.clear();
            Ok(affected_rows("SELECT", count))
        });
        if res.is_ok() {
            self.schema_cache.get_mut().1.clear();
        }
        res
    }

    fn require_matview(&self, schema: Option<&str>, name: &str) -> SqlResult<TableSchema> {
        match self.require_table(schema, name) {
            Ok(t) if t.is_matview() => Ok(t),
            Ok(_) => Err(SqlError::Pg {
                code: "42809",
                message: format!("\"{name}\" is not a materialized view"),
            }),
            Err(e) if e.sqlstate() == "42P01" => {
                for s in self.schemas_of(schema) {
                    if self.relation_kind_indexed(&s, name)?.is_some() {
                        return Err(SqlError::Pg {
                            code: "42809",
                            message: format!("\"{name}\" is not a materialized view"),
                        });
                    }
                }
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    fn check_refresh_concurrently(&self, table: &TableSchema, with_data: bool) -> SqlResult<()> {
        if !with_data {
            return Err(SqlError::feature_not_supported(
                "CONCURRENTLY and WITH NO DATA options cannot be used together",
            ));
        }
        if !table.matview_populated {
            return Err(SqlError::Pg {
                code: "55000",
                message: "CONCURRENTLY cannot be used when the materialized view is not populated"
                    .into(),
            });
        }
        let has_unique = table.indexes.iter().any(|idx| {
            idx.unique
                && idx.where_clause.is_none()
                && idx.expressions.is_empty()
                && !idx.columns.is_empty()
        });
        if !has_unique {
            return Err(SqlError::Pg {
                code: "55000",
                message: format!(
                    "cannot refresh materialized view \"{}\" concurrently",
                    self.shown_name(&table.schema, &table.name)
                ),
            }
            .with_hint(
                "Create a unique index with no WHERE clause on one or more columns of the materialized view.",
            ));
        }
        Ok(())
    }

    /// Run `f` with `search_path = "public"`, since non-`public` relations in stored matview SQL
    /// are schema-qualified while any unqualified name belongs to `public`.
    fn with_search_path_public<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> SqlResult<T>,
    ) -> SqlResult<T> {
        let path = self.search_path();
        if path.len() == 1 && path[0].eq_ignore_ascii_case("public") {
            return f(self);
        }
        let old = self.settings.get("search_path").cloned();
        self.settings.insert("search_path".into(), "public".into());
        self.schema_cache.get_mut().1.clear();
        let res = f(self);
        match old {
            Some(old) => self.settings.insert("search_path".into(), old),
            None => self.settings.remove("search_path"),
        };
        self.schema_cache.get_mut().1.clear();
        res
    }

    pub(super) fn exec_refresh_materialized_view(
        &mut self,
        schema: Option<&str>,
        name: &str,
        concurrently: bool,
        with_data: bool,
    ) -> SqlResult<QueryResult> {
        let initial = self.require_matview(schema, name)?;
        if concurrently {
            self.check_refresh_concurrently(&initial, with_data)?;
        }
        let message = format!(
            "REFRESH MATERIALIZED VIEW {}.{}",
            initial.schema, initial.name
        );
        let res = self.run_atomic_stmt(&message, |sess| {
            let mut table = sess.require_matview(schema, name)?;
            if concurrently {
                sess.check_refresh_concurrently(&table, with_data)?;
            }
            sess.keep_out_writers(table.id, false)?;
            if !with_data {
                let mut wb = WriteBatch::new(&sess.branch).with_message(&message);
                sess.delete_table_data(&mut wb, &table)?;
                if sess
                    .with_view(|v| crate::stats::load_table_stats(v, table.id))?
                    .is_some()
                {
                    let empty = crate::stats::TableStats::empty(sess.now_us() / 1_000);
                    crate::stats::save_table_stats_to_batch(&mut wb, table.id, &empty)?;
                }
                table.matview_populated = false;
                save_table_to_batch(&mut wb, &table)?;
                sess.commit_or_stage(wb, Effects::redefining(&table))?;
                sess.schema_cache.get_mut().1.clear();
                return Ok(QueryResult::empty("REFRESH MATERIALIZED VIEW"));
            }
            let query_sql = table
                .matview_query
                .as_deref()
                .ok_or_else(|| SqlError::internal("materialized view is missing defining query"))?;
            let Statement::Query(query) = crate::parse_one(query_sql)? else {
                return Err(SqlError::internal(
                    "materialized view defining query is invalid",
                ));
            };
            let result = sess.with_search_path_public(|s| s.exec_query(&query, &[], None))?;
            if result.columns.len() != table.columns.len() {
                return Err(SqlError::Pg {
                    code: "42P16",
                    message: format!(
                        "materialized view \"{}\" query returned {} columns, expected {}",
                        table.name,
                        result.columns.len(),
                        table.columns.len()
                    ),
                });
            }
            let mut wb = WriteBatch::new(&sess.branch).with_message(&message);
            sess.delete_table_data(&mut wb, &table)?;
            let mut new_rows: Vec<(Vec<u8>, Vec<Value>)> = Vec::with_capacity(result.rows.len());
            for mut row in result.rows {
                sess.interrupt.tick()?;
                for (cidx, col) in table.columns.iter().enumerate() {
                    let val = std::mem::replace(&mut row[cidx], Value::Null);
                    row[cidx] = coerce_column_value(val, col)?;
                }
                let rid = sess.store.next_implicit_rowid();
                let rk = encode_row_key_i64_stack(table.id, rid as i64).to_vec();
                wb.put(rk.clone(), sess.encode_version(&row));
                new_rows.push((rk, row));
            }
            if !table.indexes.is_empty() {
                sess.with_view(|v| {
                    let mut ov = OverlayView::new(v);
                    ov.apply_batch(&wb);
                    for idx in &table.indexes {
                        if idx.method == IndexMethod::Hnsw && !hnsw_force_row_by_row() {
                            let mut builder =
                                HnswBuilder::new((table.id, idx.id), idx.metric, &sess.interrupt);
                            let col = idx.columns.first().copied();
                            for (rk, row) in &new_rows {
                                sess.interrupt.tick()?;
                                if !index_matches_where(sess, &table, idx, row)? {
                                    continue;
                                }
                                if let Some(cidx) = col
                                    && let Value::Vector(vec) = &row[cidx]
                                {
                                    builder.insert(rk, vec)?;
                                }
                            }
                            builder.finish(&mut wb)?;
                            continue;
                        }
                        let mut seen = HashSet::new();
                        for (rk, row) in &new_rows {
                            sess.interrupt.tick()?;
                            let key =
                                unique_prefix(sess, &table, idx, &as_column_types(&table, row))?;
                            if key.is_some_and(|p| !seen.insert(p)) {
                                return Err(sess.duplicate_key(&table, idx, row)?);
                            }
                            let mut step = WriteBatch::new(&sess.branch);
                            insert_single_index_entry(
                                sess, &ov, &mut step, &table, idx, rk, row, None,
                            )?;
                            if idx.method == IndexMethod::Hnsw {
                                ov.apply_batch(&step);
                            }
                            copy_ops(&step, &mut wb);
                        }
                    }
                    Ok(())
                })?;
            }
            table.matview_populated = true;
            save_table_to_batch(&mut wb, &table)?;
            sess.commit_or_stage(wb, Effects::redefining(&table))?;
            sess.schema_cache.get_mut().1.clear();
            Ok(QueryResult::empty("REFRESH MATERIALIZED VIEW"))
        });
        if res.is_ok() {
            self.schema_cache.get_mut().1.clear();
        }
        res
    }

    pub(super) fn exec_drop_materialized_views(
        &mut self,
        names: &[ObjectName],
        if_exists: bool,
        cascade: bool,
    ) -> SqlResult<QueryResult> {
        let mut dropped: Vec<TableSchema> = Vec::new();
        for (schema, name) in names {
            match self.require_table(schema.as_deref(), name) {
                Ok(t) if !t.is_matview() => {
                    self.missing_relation("materialized view", schema.as_deref(), name, if_exists)?;
                }
                Ok(t) if dropped.iter().any(|d| d.id == t.id) => {}
                Ok(t) => dropped.push(t),
                Err(e) if e.sqlstate() == "42P01" => {
                    self.missing_relation("materialized view", schema.as_deref(), name, if_exists)?;
                }
                Err(e) => return Err(e),
            }
        }
        if dropped.is_empty() {
            return Ok(QueryResult::empty("DROP MATERIALIZED VIEW"));
        }
        let list: Vec<&str> = dropped.iter().map(|t| t.name.as_str()).collect();
        let mut wb = WriteBatch::new(&self.branch)
            .with_message(format!("DROP MATERIALIZED VIEW {}", list.join(", ")));
        let mut effects = Effects {
            scanned: dropped.iter().map(|t| t.id).collect(),
            rekeyed: dropped.iter().map(|t| t.id).collect(),
            ..Effects::default()
        };
        let needed: Vec<Needed<'_>> = (dropped.iter())
            .map(|t| self.needed_relation("materialized view", &t.schema, &t.name))
            .collect();
        let objects: Vec<String> = needed.iter().map(|n| n.what.clone()).collect();
        let functions = match cascade {
            true => self.functions_on(&needed)?,
            false => Vec::new(),
        };
        self.drop_views_on(&mut wb, &mut effects, needed, &objects, Vec::new(), cascade)?;
        for t in &dropped {
            wb.delete(t.catalog_key());
            self.delete_table_data(&mut wb, t)?;
            self.with_view(|v| crate::stats::delete_table_stats_if_present(v, &mut wb, t.id))?;
        }
        self.commit_and_drop(wb, effects, functions)?;
        self.schema_cache.get_mut().1.clear();
        Ok(QueryResult::empty("DROP MATERIALIZED VIEW"))
    }

    pub(super) fn exec_alter_materialized_view(
        &mut self,
        schema: Option<&str>,
        name: &str,
        if_exists: bool,
        action: &AlterMaterializedViewAction,
    ) -> SqlResult<QueryResult> {
        match self.require_matview(schema, name) {
            Ok(_) => {}
            Err(e) if if_exists && e.sqlstate() == "42P01" => {
                return Ok(QueryResult::empty("ALTER MATERIALIZED VIEW"));
            }
            Err(e) => return Err(e),
        }
        if matches!(action, AlterMaterializedViewAction::Nothing) {
            return Ok(QueryResult::empty("ALTER MATERIALIZED VIEW"));
        }
        let message = format!("ALTER MATERIALIZED VIEW {name}");
        let res = self.run_atomic_stmt(&message, |sess| {
            let mut table = sess.require_matview(schema, name)?;
            let mut wb = WriteBatch::new(&sess.branch).with_message(&message);
            let mut effects = Effects::redefining(&table);
            match action {
                AlterMaterializedViewAction::RenameTo(new) => {
                    sess.rename_table(&mut wb, &mut effects, &mut table, new)?;
                }
                AlterMaterializedViewAction::RenameColumn { old, new } => {
                    let c = table
                        .col_index(old)
                        .ok_or_else(|| SqlError::undefined_column_of(&table.name, old))?;
                    crate::ctid::reject_system_column_name(new)?;
                    if table.col_index(new).is_some_and(|i| i != c) {
                        return Err(SqlError::duplicate_column_of(&table.name, new));
                    }
                    sess.rename_column(&mut wb, &mut effects, &mut table, c, new)?;
                }
                AlterMaterializedViewAction::SetSchema(new_schema) => {
                    let target = new_schema.to_ascii_lowercase();
                    if sess.with_view(|v| Ok(load_schema(v, &target)?.is_none()))? {
                        return Err(undefined_schema(&target));
                    }
                    if !table.schema.eq_ignore_ascii_case(&target) {
                        if sess.relation_exists(&target, &table.name)? {
                            return Err(SqlError::duplicate_table(&table.name));
                        }
                        for idx in &table.indexes {
                            if sess.relation_exists(&target, &idx.name)? {
                                return Err(SqlError::duplicate_table(&idx.name));
                            }
                        }
                        let old_schema = table.schema.clone();
                        let rename = Rename::Relation {
                            old: (&old_schema, &table.name),
                            new: (&target, &table.name),
                        };
                        sess.rename_in_views(&mut wb, &mut effects, rename)?;
                        wb.delete(table.catalog_key());
                        table.schema = target.clone();
                        effects.catalog.push(table.catalog_key());
                        if target != "public" {
                            effects.catalog.push(schema_catalog_key(&target));
                        }
                    }
                }
                AlterMaterializedViewAction::Nothing => return Ok(()),
            }
            save_table_to_batch(&mut wb, &table)?;
            sess.commit_or_stage(wb, effects)?;
            sess.schema_cache.get_mut().1.clear();
            Ok(())
        });
        if res.is_ok() {
            self.schema_cache.get_mut().1.clear();
        }
        res?;
        Ok(QueryResult::empty("ALTER MATERIALIZED VIEW"))
    }

    /// Check what a new column says about its values.
    fn check_new_column(&self, schema: &mut TableSchema, c: usize) -> SqlResult<()> {
        let col = &schema.columns[c];
        let kinds = [
            (col.default_expr.is_some(), "default"),
            (col.auto_increment, "identity"),
            (col.generated_expr.is_some(), "generation expression"),
        ];
        let mut given = kinds
            .iter()
            .filter(|(given, _)| *given)
            .map(|(_, what)| what);
        if let (Some(a), Some(b)) = (given.next(), given.next()) {
            return Err(SqlError::syntax(format!(
                "both {a} and {b} specified for column \"{}\" of table \"{}\"",
                col.name, schema.name
            )));
        }
        self.check_default(schema, c)?;
        self.check_generated(schema, c)
    }

    fn check_default(&self, schema: &mut TableSchema, c: usize) -> SqlResult<()> {
        if let Some(expr) = &mut schema.columns[c].default_expr {
            self.qualify_sequences(expr)?;
        }
        if let Some(expr) = &mut schema.columns[c].default_expr {
            self.qualify_types(expr)?;
        }
        self.check_enum_value(&mut schema.columns[c])?;
        let col = &schema.columns[c];
        let Some(expr) = &col.default_expr else {
            return Ok(());
        };
        self.check_table_expr(expr, TableExpr::Default(col), schema)?;
        let mut pinned = expr.clone();
        let assigned = Some((&col.data_type, &col.name[..]));
        self.pin_times(&mut pinned, &Default::default(), assigned)?;
        schema.columns[c].default_expr = Some(pinned);
        Ok(())
    }

    fn check_generated(&self, schema: &TableSchema, c: usize) -> SqlResult<()> {
        let col = &schema.columns[c];
        let Some(expr) = &col.generated_expr else {
            return Ok(());
        };
        self.check_table_expr(expr, TableExpr::Generated(col), schema)?;
        let invalid = |message: String| SqlError::Pg {
            code: "42P17",
            message,
        };
        for other in schema.columns.iter().filter(|o| o.generated_expr.is_some()) {
            if uses_column(expr, &other.name) {
                return Err(invalid(format!(
                    "cannot use generated column \"{}\" in column generation expression",
                    other.name
                ))
                .with_detail("A generated column cannot reference another generated column."));
            }
        }
        if schema.col_index(&schema.name).is_none() && uses_column(expr, &schema.name) {
            return Err(invalid(
                "cannot use whole-row variable in column generation expression".into(),
            ));
        }
        if find_mutable_call(expr).is_some() {
            return Err(invalid("generation expression is not immutable".into()));
        }
        Ok(())
    }

    fn resolve_new_keys(
        &self,
        schema: &TableSchema,
        mut fks: Vec<ForeignKeyConstraint>,
        effects: &mut Effects,
    ) -> SqlResult<Vec<ForeignKeyConstraint>> {
        let search_path = self.search_path();
        for fk in &mut fks {
            let looked_up = self.with_view(|v| {
                let (looked_up, parent) = resolve_new_key(v, schema, &search_path, fk)?;
                self.check_key_types(schema, fk, parent.as_ref().unwrap_or(schema))?;
                Ok(looked_up)
            })?;
            let is_generated = |c: &usize| schema.columns[*c].generated_expr.is_some();
            if fk.columns.iter().any(is_generated) {
                use ForeignKeyAction::{Cascade, SetDefault, SetNull};
                let action = match (fk.on_update, fk.on_delete) {
                    (Cascade | SetNull | SetDefault, _) => Some("UPDATE"),
                    (_, SetNull | SetDefault) => Some("DELETE"),
                    _ => None,
                };
                if let Some(action) = action {
                    return Err(SqlError::syntax(format!(
                        "invalid ON {action} action for foreign key constraint containing generated column"
                    )));
                }
            }
            effects.catalog.extend(looked_up);
        }
        Ok(fks)
    }

    pub(super) fn exec_drop_tables(
        &mut self,
        names: &[ObjectName],
        if_exists: bool,
        cascade: bool,
    ) -> SqlResult<QueryResult> {
        let mut dropped: Vec<TableSchema> = Vec::new();
        for (schema, name) in names {
            match self.require_table(schema.as_deref(), name) {
                Ok(t) if t.is_matview() => {
                    self.missing_relation("table", schema.as_deref(), name, if_exists)?;
                }
                Ok(t) if dropped.iter().any(|d| d.id == t.id) => {}
                Ok(t) => dropped.push(t),
                Err(e) if e.sqlstate() == "42P01" => {
                    self.missing_relation("table", schema.as_deref(), name, if_exists)?;
                }
                Err(e) => return Err(e),
            }
        }
        // Looking for what depends on nothing would read the whole catalog.
        if dropped.is_empty() {
            return Ok(QueryResult::empty("DROP TABLE"));
        }
        for extension in self.with_view(|v| list_extensions(v))? {
            if let Some(t) = dropped.iter().find(|t| extension.tables.contains(&t.id)) {
                return Err(SqlError::Pg {
                    code: "2BP01",
                    message: format!(
                        "cannot drop table {} because extension {} requires it",
                        self.shown_name(&t.schema, &t.name),
                        extension.name
                    ),
                });
            }
        }
        let list: Vec<&str> = dropped.iter().map(|t| t.name.as_str()).collect();
        let mut wb =
            WriteBatch::new(&self.branch).with_message(format!("DROP TABLE {}", list.join(", ")));
        let ids: HashSet<u32> = dropped.iter().map(|t| t.id).collect();
        let mut effects = Effects {
            scanned: dropped.iter().map(|t| t.id).collect(),
            rekeyed: dropped.iter().map(|t| t.id).collect(),
            ..Effects::default()
        };
        let sequences = self.sequences_owned_by_indexed(&ids)?;
        let mut others = self.tables_dependent_on_drop_indexed(&dropped, &sequences, &ids)?;
        let mut changed = HashSet::new();

        let lower =
            |schema: &str, name: &str| (schema.to_ascii_lowercase(), name.to_ascii_lowercase());
        let names: HashSet<_> = dropped.iter().map(|t| lower(&t.schema, &t.name)).collect();
        let goes =
            |fk: &ForeignKeyConstraint| names.contains(&lower(&fk.ref_schema, &fk.ref_table));
        let mut detail = Vec::new();
        let mut dropped_fks: Vec<(u32, String)> = Vec::new();
        for other in &mut others {
            if !other.foreign_keys.iter().any(goes) {
                continue;
            }
            detail.extend(other.foreign_keys.iter().filter(|fk| goes(fk)).map(|fk| {
                format!(
                    "constraint {} on table {} depends on table {}",
                    pg_quote_ident(&fk.constraint_name(&other.name)),
                    self.shown_name(&other.schema, &other.name),
                    self.shown_name(&fk.ref_schema, &fk.ref_table),
                )
            }));
            if cascade {
                for fk in other.foreign_keys.iter().filter(|fk| goes(fk)) {
                    dropped_fks.push((other.id, fk.constraint_name(&other.name)));
                }
                other.foreign_keys.retain(|fk| !goes(fk));
                changed.insert(other.id);
            }
        }
        let needed: Vec<Needed<'_>> = (dropped.iter())
            .map(|t| self.needed_relation("table", &t.schema, &t.name))
            .collect();
        let objects: Vec<String> = needed.iter().map(|n| n.what.clone()).collect();
        let functions = match cascade {
            true => self.functions_on(&needed)?,
            false => Vec::new(),
        };
        self.drop_views_on(&mut wb, &mut effects, needed, &objects, detail, cascade)?;

        // One search for the views on all of the sequences. Only an error is about a single table.
        let needed = self.needed_sequences(&sequences);
        let mut has_views = false;
        if cascade && !sequences.is_empty() {
            self.drop_views_on(&mut wb, &mut effects, needed, &[], Vec::new(), true)?;
        } else if !sequences.is_empty() {
            effects.leave_unread(&needed);
            has_views = !self.views_on(needed)?.is_empty();
        }
        let mut owned: HashMap<u32, Vec<SequenceSchema>> = HashMap::new();
        for seq in &sequences {
            if let Some((table, _)) = &seq.owner {
                owned.entry(*table).or_default().push(seq.clone());
            }
        }
        for t in &dropped {
            let Some(sequences) = owned.get(&t.id) else {
                continue;
            };
            let what = format!("table {}", self.shown_name(&t.schema, &t.name));
            let mut detail = Vec::new();
            for other in &mut others {
                if self.clear_defaults(other, sequences, Some(&what), cascade, &mut detail)? {
                    changed.insert(other.id);
                }
            }
            // Only without `cascade`.
            if has_views || !detail.is_empty() {
                let needed = self.needed_sequences(sequences);
                self.drop_views_on(&mut wb, &mut effects, needed, &[what], detail, false)?;
            }
        }
        delete_sequences(&mut wb, &sequences);
        for other in others.iter().filter(|t| changed.contains(&t.id)) {
            save_table_to_batch(&mut wb, other)?;
        }
        for t in &dropped {
            wb.delete(t.catalog_key());
            self.delete_table_data(&mut wb, t)?;
            self.with_view(|v| crate::stats::delete_table_stats_if_present(v, &mut wb, t.id))?;
        }
        self.commit_and_drop(wb, effects, functions)?;
        for t in &dropped {
            self.drop_deferred_fks_for_table(t.id);
        }
        for (tid, fname) in dropped_fks {
            self.drop_deferred_fk_constraint(tid, &fname);
        }
        Ok(QueryResult::empty("DROP TABLE"))
    }

    /// Commit a `DROP`, and then drop what else depends on the same.
    pub(super) fn commit_and_drop(
        &mut self,
        wb: WriteBatch,
        effects: Effects,
        dependents: Dependents,
    ) -> SqlResult<()> {
        if dependents.is_empty() {
            return self.commit_or_stage(wb, effects);
        }
        let message = wb.message().to_string();
        self.run_atomic_stmt(&message, |sess| {
            sess.commit_or_stage(wb, effects)?;
            sess.drop_dependents(dependents)
        })
    }

    pub(super) fn exec_truncate(
        &mut self,
        names: &[ObjectName],
        cascade: bool,
        restart_identity: bool,
    ) -> SqlResult<QueryResult> {
        let has_triggers =
            |t: &TableSchema| t.triggers.iter().any(|t| t.enabled && t.events.truncate);
        let tables = self.tables_to_truncate(names, cascade)?;
        let ids: Vec<u32> = tables.iter().map(|t| t.id).collect();
        self.lock_target_tables(&ids)?;
        if !tables.iter().any(has_triggers) {
            self.truncate(&tables, restart_identity)?;
            return Ok(QueryResult::empty("TRUNCATE TABLE"));
        }
        self.run_atomic_stmt("TRUNCATE TABLE", |s| {
            let event: Event = (TriggerEvent::Truncate, Vec::new());
            let mut fired = Vec::new();
            for table in &tables {
                if let Some(triggers) = s.triggers_for(table, std::slice::from_ref(&event))? {
                    s.fire_statement(&triggers, TriggerTime::Before, &event)?;
                    fired.push(triggers);
                }
            }
            s.truncate(&tables, restart_identity)?;
            for triggers in fired {
                s.fire_statement(&triggers, TriggerTime::After, &event)?;
            }
            Ok(())
        })?;
        Ok(QueryResult::empty("TRUNCATE TABLE"))
    }

    fn truncate(&mut self, tables: &[TableSchema], restart_identity: bool) -> SqlResult<()> {
        let now_ms = self.now_us() / 1_000;
        let mut wb = WriteBatch::new(&self.branch).with_message("TRUNCATE TABLE");
        for t in tables {
            self.delete_table_data(&mut wb, t)?;
            if self
                .with_view(|v| crate::stats::load_table_stats(v, t.id))?
                .is_some()
            {
                let empty = crate::stats::TableStats::empty(now_ms);
                crate::stats::save_table_stats_to_batch(&mut wb, t.id, &empty)?;
            }
            if t.has_missing_defaults() {
                let mut cleared = t.clone();
                cleared.clear_missing_defaults();
                save_table_to_batch(&mut wb, &cleared)?;
            }
            if restart_identity {
                self.restart_owned_sequences(&mut wb, t)?;
            }
        }
        let effects = Effects {
            catalog: tables.iter().map(TableSchema::catalog_key).collect(),
            scanned: tables.iter().map(|t| t.id).collect(),
            rekeyed: tables.iter().map(|t| t.id).collect(),
            all_changes_distinct: !restart_identity && self.has_clean_tx(),
            ..Effects::default()
        };
        self.commit_or_stage(wb, effects)
    }

    /// Whether the session has no prior uncommitted writes in an open transaction.
    pub(super) fn has_clean_tx(&self) -> bool {
        self.tx
            .as_ref()
            .is_none_or(|tx| tx.overlay.is_empty() && tx.staged.is_empty())
    }

    /// Whether `expr` can run a subquery or a user function that writes or changes settings.
    fn expr_may_write(&self, expr: &Expr) -> SqlResult<bool> {
        match expr {
            Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => Ok(true),
            Expr::Function { name, args, .. } => {
                if self.function_name_may_write(name)? {
                    return Ok(true);
                }
                for a in args {
                    if self.expr_may_write(a)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Expr::Binary { left, right, .. } => {
                Ok(self.expr_may_write(left)? || self.expr_may_write(right)?)
            }
            Expr::AnyAll { expr, right, .. } => {
                Ok(self.expr_may_write(expr)? || self.expr_may_write(right)?)
            }
            Expr::Subscript { expr, index } => {
                Ok(self.expr_may_write(expr)? || self.expr_may_write(index)?)
            }
            Expr::Unary { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Field { expr, .. }
            | Expr::IsNull { expr, .. } => self.expr_may_write(expr),
            Expr::Between {
                expr, low, high, ..
            } => Ok(self.expr_may_write(expr)?
                || self.expr_may_write(low)?
                || self.expr_may_write(high)?),
            Expr::InList { expr, list, .. } => {
                if self.expr_may_write(expr)? {
                    return Ok(true);
                }
                for item in list {
                    if self.expr_may_write(item)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Expr::ArrayLiteral(items) => {
                for item in items {
                    if self.expr_may_write(item)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
            } => {
                if let Some(op) = operand
                    && self.expr_may_write(op)?
                {
                    return Ok(true);
                }
                for (w, t) in when_then {
                    if self.expr_may_write(w)? || self.expr_may_write(t)? {
                        return Ok(true);
                    }
                }
                else_expr
                    .as_deref()
                    .map_or(Ok(false), |e| self.expr_may_write(e))
            }
            _ => Ok(false),
        }
    }

    /// Whether executing `action` on `table` may evaluate a writing user function or subquery.
    fn action_may_write_via_expr(
        &self,
        table: &TableSchema,
        action: &AlterTableAction,
    ) -> SqlResult<bool> {
        let constraint_writes = |tc: &TableConstraint| -> SqlResult<bool> {
            match tc {
                TableConstraint::Check { expr, .. } => self.expr_may_write(expr),
                _ => Ok(false),
            }
        };
        let table_exprs_write = || -> SqlResult<bool> {
            for col in &table.columns {
                if let Some(e) = &col.generated_expr
                    && self.expr_may_write(e)?
                {
                    return Ok(true);
                }
            }
            for e in &table.check_constraints {
                if self.expr_may_write(e)? {
                    return Ok(true);
                }
            }
            Ok(false)
        };
        match action {
            AlterTableAction::AddColumn {
                col, constraints, ..
            } => {
                for e in [&col.default_expr, &col.generated_expr, &col.check_expr]
                    .into_iter()
                    .flatten()
                {
                    if self.expr_may_write(e)? {
                        return Ok(true);
                    }
                }
                for tc in constraints {
                    if constraint_writes(tc)? {
                        return Ok(true);
                    }
                }
                table_exprs_write()
            }
            AlterTableAction::AddConstraint(tc) => constraint_writes(tc),
            AlterTableAction::AlterColumnType { using, .. } => {
                if let Some(e) = using
                    && self.expr_may_write(e)?
                {
                    return Ok(true);
                }
                table_exprs_write()
            }
            AlterTableAction::AlterColumnSetExpression { expr, .. } => {
                Ok(self.expr_may_write(expr)? || table_exprs_write()?)
            }
            AlterTableAction::ValidateConstraint(_) => table_exprs_write(),
            _ => Ok(false),
        }
    }

    /// The named tables, plus the ones referencing them if `cascade` is set.
    fn tables_to_truncate(
        &self,
        names: &[ObjectName],
        cascade: bool,
    ) -> SqlResult<Vec<TableSchema>> {
        let mut out: Vec<TableSchema> = Vec::new();
        for (schema, name) in names {
            let t = self.require_table(schema.as_deref(), name)?;
            if t.is_matview() {
                return Err(SqlError::cannot_change_matview(&t.name));
            }
            if !out.iter().any(|o| o.id == t.id) {
                out.push(t);
            }
        }
        let entries = self.with_view(|v| v.kv_scan_prefix(PREFIX_CAT_TABLE))?;
        let mut children = Children::new(&entries);
        let mut ids: HashSet<u32> = out.iter().map(|t| t.id).collect();
        // Those that refer to a table in `out`, by id.
        let mut found = BTreeMap::new();
        let mut next = 0;
        loop {
            while let Some(parent) = out.get(next) {
                for t in children.of(parent)? {
                    if !ids.contains(&t.id) {
                        found.entry(t.id).or_insert_with(|| t.clone());
                    }
                }
                next += 1;
            }
            let Some((_, t)) = found.pop_first() else {
                return Ok(out);
            };
            if !cascade {
                let refers = |p: &&TableSchema| t.foreign_keys.iter().any(|fk| fk.references(p));
                let parent = out.iter().find(refers).map_or("", |p| p.name.as_str());
                return Err(SqlError::feature_not_supported(
                    "cannot truncate a table referenced in a foreign key constraint",
                )
                .with_detail(format!("Table \"{}\" references \"{parent}\".", t.name))
                .with_hint(format!(
                    "Truncate table \"{}\" at the same time, or use TRUNCATE ... CASCADE.",
                    t.name
                )));
            }
            ids.insert(t.id);
            out.push(t);
        }
    }

    pub(super) fn delete_table_data(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
    ) -> SqlResult<()> {
        self.with_view(|v| {
            delete_prefix(v, wb, &row_prefix(schema.id))?;
            for idx in &schema.indexes {
                delete_index_entries_for_method(v, wb, schema.id, idx)?;
            }
            Ok(())
        })
    }

    /// Delete existing row and index keys of `schema` one by one without emitting `DeleteRange`.
    /// Used by in-place row rewrites (`rekey == false`, e.g. `ALTER TYPE ... RENAME VALUE` /
    /// `DROP ATTRIBUTE`) that do not acquire a writer-excluding table lock and must not block on
    /// uncommitted inserts of other rows.
    pub(super) fn delete_table_data_per_key(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
    ) -> SqlResult<()> {
        self.with_view(|v| {
            for (k, _) in v.kv_scan_prefix(&row_prefix(schema.id))? {
                wb.delete(k);
            }
            for idx in &schema.indexes {
                delete_index_entries_per_key(v, wb, schema.id, idx.id)?;
            }
            Ok(())
        })
    }

    pub(super) fn table_rows(&self, schema: &TableSchema) -> SqlResult<Rows> {
        self.with_view(|v| {
            (v.kv_scan_prefix(&row_prefix(schema.id))?.into_iter())
                .map(|(rk, raw)| Ok((rk, schema.decode_row(&raw)?)))
                .collect()
        })
    }

    pub(super) fn table_has_rows(&self, table_id: u32) -> SqlResult<bool> {
        let prefix = row_prefix(table_id);
        let end = next_prefix(&prefix);
        self.with_view(|v| {
            Ok(!v
                .kv_range_limit(Some(&prefix), end.as_deref(), Some(1))?
                .is_empty())
        })
    }

    // ---- ALTER TABLE ----

    pub(super) fn exec_alter_table(
        &mut self,
        schema: Option<&str>,
        name: &str,
        if_exists: bool,
        actions: &[AlterTableAction],
        params: &[Value],
    ) -> SqlResult<QueryResult> {
        let mut table = match (self.require_table(schema, name), actions) {
            (Err(e), [AlterTableAction::RenameTable(new)]) if e.sqlstate() == "42P01" => {
                if if_exists
                    && self.find_view(schema, name)?.is_none()
                    && self.lookup_sequence(schema, name)?.is_none()
                {
                    return Ok(QueryResult::empty("ALTER TABLE"));
                }
                return self.rename_other(schema, name, new);
            }
            (Err(e), actions)
                if e.sqlstate() == "42P01"
                    && !actions.is_empty()
                    && actions
                        .iter()
                        .all(|a| matches!(a, AlterTableAction::SetTriggerEnabled { .. })) =>
            {
                if if_exists && self.find_view(schema, name)?.is_none() {
                    return Ok(QueryResult::empty("ALTER TABLE"));
                }
                return self.exec_alter_view_triggers(schema, name, actions);
            }
            (Err(e), _) if e.sqlstate() == "42P01" => {
                if self.find_view(schema, name)?.is_some()
                    || self.lookup_sequence(schema, name)?.is_some()
                {
                    return Err(SqlError::Pg {
                        code: "42809",
                        message: format!("\"{name}\" is not a table"),
                    });
                }
                if if_exists {
                    return Ok(QueryResult::empty("ALTER TABLE"));
                }
                return Err(e);
            }
            (table, _) => table?,
        };
        if table.is_matview()
            && !actions.iter().all(|a| {
                matches!(
                    a,
                    AlterTableAction::RenameTable(_)
                        | AlterTableAction::RenameColumn { .. }
                        | AlterTableAction::Nothing
                )
            })
        {
            return Err(SqlError::Pg {
                code: "42809",
                message: format!("\"{}\" is not a table", table.name),
            }
            .with_hint("Use ALTER MATERIALIZED VIEW to alter a materialized view."));
        }
        table.fill_names();
        let message = format!("ALTER TABLE {name}");
        let mut long = actions.iter().filter(|a| a.may_take_long()).peekable();
        let keep_out = long.peek().is_some();
        // PostgreSQL lets others write during this one.
        let concurrently =
            self.tx.is_none() && long.all(|a| matches!(a, AlterTableAction::ValidateConstraint(_)));
        // A single autocommit action commits one WriteBatch directly, avoiding a full-table
        // `tx.overlay` BTreeMap + `statement.replaced` copy inside `run_atomic_stmt`, unless an
        // expression can invoke a writing user function (which needs an enclosing transaction).
        let direct = actions.len() == 1
            && self.tx.is_none()
            && !self.function_may_write.get()
            && !self.action_may_write_via_expr(&table, &actions[0])?
            && !crate::commit::force_full_commit_checks();
        let mut run_actions = |sess: &mut Self| -> SqlResult<()> {
            if keep_out {
                sess.keep_out_writers(table.id, concurrently)?;
            }
            let mut retyped = Vec::new();
            let mut has_other_rows = false;
            for (i, action) in actions.iter().enumerate() {
                let mut wb = WriteBatch::new(&sess.branch).with_message(&message);
                let mut effects = Effects::redefining(&table);
                sess.adopt_implicit_sequences(&mut wb, &mut table)?;
                let before_has_pk_row_key = table.has_pk_row_key();
                let before_missing: Option<Vec<Option<String>>> = matches!(
                    action,
                    AlterTableAction::AlterColumnType { .. }
                        | AlterTableAction::AlterColumnSetExpression { .. }
                )
                .then(|| table.columns.iter().map(|c| c.missing.clone()).collect());
                let mut dropped_fks: Vec<(u32, String)> = Vec::new();
                sess.alter_table(
                    &mut wb,
                    &mut effects,
                    &mut table,
                    action,
                    params,
                    &mut dropped_fks,
                )?;
                let rekeyed_rows = table.has_pk_row_key() != before_has_pk_row_key
                    || (matches!(
                        action,
                        AlterTableAction::AddPrimaryKey(_)
                            | AlterTableAction::AddConstraint(TableConstraint::PrimaryKey { .. })
                            | AlterTableAction::DropConstraint { .. }
                            | AlterTableAction::AlterColumnType { .. }
                            | AlterTableAction::AlterColumnSetExpression { .. }
                    ) && batch_touches_table_rows(&wb, table.id));
                if let AlterTableAction::AlterColumnType { name, .. }
                | AlterTableAction::AlterColumnSetExpression { name, .. } = action
                {
                    retyped.push(name.as_str());
                    let missing_changed = before_missing.is_some_and(|before| {
                        before.len() != table.columns.len()
                            || before
                                .iter()
                                .zip(&table.columns)
                                .any(|(b, c)| b.as_deref() != c.missing.as_deref())
                    });
                    has_other_rows |= batch_touches_table_rows(&wb, table.id) || missing_changed;
                }
                save_table_to_batch(&mut wb, &table)?;
                // Several actions together may change both columns of a foreign key.
                if !retyped.is_empty() && i + 1 == actions.len() {
                    let changes = (&retyped[..], has_other_rows);
                    sess.recheck_foreign_keys(&wb, &mut effects, &table, changes)?;
                }
                sess.commit_or_stage(wb, effects)?;
                if rekeyed_rows {
                    sess.widen_deferred_fk_child_rows(table.id);
                }
                for (tid, fname) in dropped_fks {
                    sess.drop_deferred_fk_constraint(tid, &fname);
                }
                match action {
                    AlterTableAction::RenameConstraint { old, new } => {
                        sess.rename_deferred_fk_constraint(table.id, old, new);
                    }
                    AlterTableAction::DropConstraint { name, .. } => {
                        sess.drop_deferred_fk_constraint(table.id, name);
                    }
                    AlterTableAction::AlterConstraint {
                        name,
                        deferrable: false,
                        ..
                    } => {
                        sess.flush_deferred_fk_constraint(table.id, name)?;
                    }
                    _ => {}
                }
            }
            Ok(())
        };
        if direct {
            if self.is_as_of_pinned() {
                return Err(pinned_error());
            }
            if self.is_read_only_tx() {
                return Err(read_only_error());
            }
            run_actions(self)?;
        } else {
            self.run_atomic_stmt(&message, run_actions)?;
        }
        Ok(QueryResult::empty("ALTER TABLE"))
    }

    /// Apply one action to `schema` and the data of its table. The caller saves `schema`.
    fn alter_table(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        schema: &mut TableSchema,
        action: &AlterTableAction,
        params: &[Value],
        dropped_fks: &mut Vec<(u32, String)>,
    ) -> SqlResult<()> {
        let column = |schema: &TableSchema, name: &str| {
            schema
                .col_index(name)
                .ok_or_else(|| SqlError::undefined_column_of(&schema.name, name))
        };
        match action {
            AlterTableAction::Nothing => Ok(()),
            AlterTableAction::AddColumn {
                col,
                constraints,
                if_not_exists,
            } => {
                crate::ctid::reject_system_column_name(&col.name)?;
                if schema.col_index(&col.name).is_some() {
                    if *if_not_exists {
                        return Ok(());
                    }
                    return Err(SqlError::duplicate_column_of(&schema.name, &col.name));
                }
                self.add_column(wb, effects, schema, (col, constraints), params)
            }
            AlterTableAction::DropColumn {
                name,
                if_exists,
                cascade,
            } => match schema.col_index(name) {
                Some(c) => {
                    let name = schema.columns[c].name.clone();
                    let mut dependents = (schema.columns.iter())
                        .filter(|o| {
                            (o.generated_expr.as_ref()).is_some_and(|e| uses_column(e, &name))
                        })
                        .map(|o| o.name.clone())
                        .collect::<Vec<_>>();
                    let what = self.needed_column(schema, &name).what;
                    let detail = (dependents.iter())
                        .map(|d| {
                            format!("{} depends on {what}", self.needed_column(schema, d).what)
                        })
                        .collect();
                    dependents.push(name);
                    let needed = (dependents.iter())
                        .map(|c| self.needed_column(schema, c))
                        .collect();
                    self.drop_views_on(wb, effects, needed, &[what], detail, *cascade)?;
                    self.drop_columns(wb, effects, schema, &dependents, *cascade, dropped_fks)
                }
                None if *if_exists => Ok(()),
                None => Err(SqlError::undefined_column_of(&schema.name, name)),
            },
            AlterTableAction::RenameColumn { old, new } => {
                let c = schema
                    .col_index(old)
                    .ok_or_else(|| SqlError::undefined_column(old))?;
                crate::ctid::reject_system_column_name(new)?;
                if schema.col_index(new).is_some_and(|i| i != c) {
                    return Err(SqlError::duplicate_column_of(&schema.name, new));
                }
                self.rename_column(wb, effects, schema, c, new)
            }
            AlterTableAction::RenameTable(new) => self.rename_table(wb, effects, schema, new),
            AlterTableAction::AddPrimaryKey(columns) => {
                self.add_primary_key(wb, effects, schema, None, columns, &[], false, false)
            }
            AlterTableAction::AddConstraint(TableConstraint::PrimaryKey {
                name,
                columns,
                include,
                deferrable,
                initially_deferred,
            }) => self.add_primary_key(
                wb,
                effects,
                schema,
                name.clone(),
                columns,
                include,
                *deferrable,
                *initially_deferred,
            ),
            AlterTableAction::AddConstraint(tc) => {
                let mut new = NewConstraints::for_table(schema);
                new.add_table_constraint(&schema.columns, tc.clone())?;
                let needs_rows = (!new.unique.is_empty()
                    && (force_scan_on_ddl()
                        || unique_needs_rows(schema, &new.unique)
                        || !self.use_parallel_index(schema)?))
                    || (force_scan_on_ddl()
                        && (new.checks.iter().any(|c| c.validated)
                            || new.foreign_keys.iter().any(|fk| fk.validated)));
                let rows = needs_rows.then(|| self.table_rows(schema)).transpose()?;
                self.add_constraints(wb, effects, schema, new, rows.as_deref(), None)
            }
            AlterTableAction::DropConstraint {
                name,
                if_exists,
                cascade,
            } => {
                let found = self.drop_constraint(wb, schema, name, *cascade, dropped_fks)?;
                if found || *if_exists {
                    return Ok(());
                }
                Err(SqlError::Pg {
                    code: "42704",
                    message: format!(
                        "constraint \"{name}\" of relation \"{}\" does not exist",
                        schema.name
                    ),
                })
            }
            AlterTableAction::ValidateConstraint(name) => {
                self.validate_constraint(wb, effects, schema, name)
            }
            AlterTableAction::AlterConstraint {
                name,
                deferrable,
                initially_deferred,
            } => self.alter_constraint(schema, name, *deferrable, *initially_deferred),
            AlterTableAction::RenameConstraint { old, new } => {
                self.rename_constraint(schema, old, new)
            }
            AlterTableAction::SetTriggerEnabled { target, enabled } => {
                super::trigger_ddl::set_triggers_enabled(
                    &schema.name,
                    &mut schema.triggers,
                    target,
                    *enabled,
                )
            }
            AlterTableAction::EnableRowLevelSecurity => {
                schema.row_security_enabled = true;
                Ok(())
            }
            AlterTableAction::DisableRowLevelSecurity => {
                schema.row_security_enabled = false;
                Ok(())
            }
            AlterTableAction::ForceRowLevelSecurity => {
                schema.row_security_forced = true;
                Ok(())
            }
            AlterTableAction::NoForceRowLevelSecurity => {
                schema.row_security_forced = false;
                Ok(())
            }
            AlterTableAction::AlterColumnSetNotNull(name) => {
                let c = column(schema, name)?;
                if force_scan_on_ddl() {
                    if self.table_rows(schema)?.iter().any(|(_, r)| r[c].is_null()) {
                        return Err(SqlError::contains_nulls(schema, &schema.columns[c].name));
                    }
                } else {
                    self.check_column_not_null(schema, c)?;
                }
                schema.columns[c].nullable = false;
                Ok(())
            }
            AlterTableAction::AlterColumnDropNotNull(name) => {
                let c = column(schema, name)?;
                reject_identity(schema, c, "")?;
                if schema.primary_key.contains(&c) {
                    return Err(SqlError::Pg {
                        code: "42P16",
                        message: format!("column \"{name}\" is in a primary key"),
                    });
                }
                schema.columns[c].nullable = true;
                Ok(())
            }
            AlterTableAction::AlterColumnSetDefault { name, expr } => {
                let c = column(schema, name)?;
                reject_generated(schema, c, "SET")?;
                reject_identity(schema, c, "")?;
                schema.columns[c].default_expr = Some(expr.clone());
                self.check_default(schema, c)
            }
            AlterTableAction::AlterColumnDropDefault(name) => {
                let c = column(schema, name)?;
                reject_generated(schema, c, "DROP")?;
                reject_identity(
                    schema,
                    c,
                    "Use ALTER TABLE ... ALTER COLUMN ... DROP IDENTITY instead.",
                )?;
                schema.columns[c].default_expr = None;
                Ok(())
            }
            AlterTableAction::AlterColumnSetIdentity {
                name,
                identity,
                options,
            } => {
                let c = column(schema, name)?;
                if schema.columns[c].identity.is_none() {
                    return Err(not_identity(schema, c));
                }
                if identity.is_some() {
                    schema.columns[c].identity = *identity;
                }
                for mut seq in self.owned_sequences(schema.id, Some(name))? {
                    self.set_sequence_options(wb, &mut seq, options)?;
                    save_sequence(wb, &seq)?;
                }
                Ok(())
            }
            AlterTableAction::AlterColumnDropIdentity { name, if_exists } => {
                let c = column(schema, name)?;
                if schema.columns[c].identity.is_none() {
                    return match if_exists {
                        true => Ok(()),
                        false => Err(not_identity(schema, c)),
                    };
                }
                schema.columns[c].identity = None;
                schema.columns[c].default_expr = None;
                let sequences = self.owned_sequences(schema.id, Some(name))?;
                self.drop_sequences(wb, effects, &sequences, None, Some(schema), false)
            }
            AlterTableAction::AlterColumnAddIdentity {
                name,
                identity,
                options,
            } => {
                let c = column(schema, name)?;
                let col = &mut schema.columns[c];
                let problem = if col.identity.is_some() {
                    "is already an identity column"
                } else if col.nullable {
                    "must be declared NOT NULL before identity can be added"
                } else if col.default_expr.is_some() || col.generated_expr.is_some() {
                    "already has a default value"
                } else {
                    col.identity = Some(*identity);
                    col.sequence_options = Some(options.clone());
                    self.create_column_sequence(wb, schema, c, &mut Vec::new())?;
                    return Ok(());
                };
                Err(SqlError::Pg {
                    code: "55000",
                    message: format!(
                        "column \"{}\" of relation \"{}\" {problem}",
                        col.name, schema.name
                    ),
                })
            }
            AlterTableAction::AlterColumnSetExpression { name, expr } => {
                let c = column(schema, name)?;
                if schema.columns[c].generated_expr.is_none() {
                    return Err(not_generated(schema, c));
                }
                let mut col = schema.columns[c].clone();
                col.generated_expr = Some(expr.clone());
                self.change_column_type(wb, schema, c, col, None, params)
            }
            AlterTableAction::AlterColumnDropExpression { name, if_exists } => {
                let c = column(schema, name)?;
                if schema.columns[c].generated_expr.is_none() && !if_exists {
                    return Err(not_generated(schema, c));
                }
                schema.columns[c].generated_expr = None;
                Ok(())
            }
            AlterTableAction::AlterColumnType {
                name,
                data_type,
                numeric_precision,
                numeric_scale,
                type_display,
                char_max_length,
                using,
            } => {
                let c = column(schema, name)?;
                let mut col = schema.columns[c].clone();
                col.data_type = data_type.clone();
                col.numeric_precision = *numeric_precision;
                col.numeric_scale = *numeric_scale;
                col.type_display.clone_from(type_display);
                col.char_max_length = *char_max_length;
                self.resolve_column_type(&mut col)?;
                if col.generated_expr.is_some() && using.is_some() {
                    return Err(SqlError::Pg {
                        code: "42611",
                        message: "cannot specify USING when altering type of generated column"
                            .into(),
                    }
                    .with_detail(format!("Column \"{}\" is a generated column.", col.name)));
                }
                let uses = |o: &&ColumnDef| {
                    (o.generated_expr.as_ref()).is_some_and(|e| uses_column(e, &col.name))
                };
                if let Some(user) = schema.columns.iter().find(uses) {
                    return Err(SqlError::feature_not_supported(
                        "cannot alter type of a column used by a generated column",
                    )
                    .with_detail(format!(
                        "Column \"{}\" is used by generated column \"{}\".",
                        col.name, user.name
                    )));
                }
                if let Some(trigger) = trigger_ddl::trigger_using(schema, &col.name) {
                    return Err(SqlError::feature_not_supported(
                        "cannot alter type of a column used in a trigger definition",
                    )
                    .with_detail(format!(
                        "trigger {} on table {} depends on column \"{}\"",
                        pg_quote_ident(&trigger.name),
                        pg_quote_ident(&schema.name),
                        col.name
                    )));
                }
                self.check_no_view_uses(effects, schema, &col.name)?;
                if col.identity.is_some() {
                    check_identity_type(&col.data_type)?;
                    let options = SequenceOptions {
                        data_type: Some(col.data_type.clone()),
                        ..SequenceOptions::default()
                    };
                    for mut seq in self.owned_sequences(schema.id, Some(&col.name))? {
                        self.set_sequence_options(wb, &mut seq, &options)?;
                        save_sequence(wb, &seq)?;
                    }
                }
                self.change_column_type(wb, schema, c, col, using.as_ref(), params)
            }
        }
    }

    fn add_column(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        schema: &mut TableSchema,
        (col, constraints): (&ColumnDef, &[TableConstraint]),
        params: &[Value],
    ) -> SqlResult<()> {
        if col.primary_key && !schema.primary_key.is_empty() {
            return Err(multiple_primary_keys(schema));
        }
        let mut new = NewConstraints::for_table(schema);
        let c = schema.columns.len();
        let mut col = col.clone();
        self.resolve_column_type(&mut col)?;
        let before = schema.clone();
        spell_out_rows(schema);
        schema.columns.push(col);
        self.check_new_column(schema, c)?;
        self.settle_exprs_in(schema)?;
        new.add_column(c, &schema.columns[c])?;

        let sequence = match schema.columns[c].auto_increment {
            true => Some(self.create_column_sequence(wb, schema, c, &mut Vec::new())?),
            false => self.default_sequence(schema, c)?,
        };
        let col = &schema.columns[c];
        let domain = match col.type_display.as_deref() {
            Some(disp) => self.find_domain(disp)?,
            None => None,
        };
        let is_null_only = domain.is_none()
            && sequence.is_none()
            && col.identity.is_none()
            && col.generated_expr.is_none()
            && col.default_expr.as_ref().is_none_or(is_null_default);

        // Missing trailing columns read as NULL, so fail fast on NOT NULL without scanning the table.
        if is_null_only
            && !col.nullable
            && !force_rewrite_on_add()
            && self.table_has_rows(schema.id)?
        {
            return Err(SqlError::contains_nulls(schema, &col.name));
        }

        let has_pk_constraint = constraints
            .iter()
            .any(|tc| matches!(tc, TableConstraint::PrimaryKey { .. }));
        if is_null_only && !col.primary_key && !has_pk_constraint && !force_rewrite_on_add() {
            for tc in constraints {
                new.add_table_constraint(&schema.columns, tc.clone())?;
            }
            let fks_are_null = new.foreign_keys.iter().all(|fk| fk.columns.contains(&c));
            let needs_rows = (!new.unique.is_empty()
                && (force_scan_on_ddl()
                    || unique_needs_rows(schema, &new.unique)
                    || !self.use_parallel_index(schema)?))
                || (force_scan_on_ddl()
                    && (!fks_are_null || new.checks.iter().any(|chk| chk.validated)));
            let rows = if needs_rows {
                let mut rows = self.table_rows(&before)?;
                for (_, row) in &mut rows {
                    row.push(Value::Null);
                }
                Some(rows)
            } else {
                None
            };
            return self.add_constraints(wb, effects, schema, new, rows.as_deref(), Some(c));
        }

        let has_unique_constraint = !new.unique.is_empty()
            || constraints
                .iter()
                .any(|tc| matches!(tc, TableConstraint::Unique { .. }));
        let can_use_catalog_default = !force_rewrite_on_add()
            && sequence.is_none()
            && col.identity.is_none()
            && col.generated_expr.is_none()
            && !col.primary_key
            && !has_pk_constraint
            && !has_unique_constraint
            && col.type_display.is_none()
            && col.data_type.composite().is_none()
            && col
                .default_expr
                .as_ref()
                .is_some_and(|e| !super::exists::is_volatile(e) && !contains_subquery(e));
        if can_use_catalog_default {
            if !self.table_has_rows(schema.id)? {
                for tc in constraints {
                    new.add_table_constraint(&schema.columns, tc.clone())?;
                }
                return self.add_constraints(wb, effects, schema, new, Some(&[]), Some(c));
            }
            let val = self.default_value(&schema.columns[c], params)?;
            if !schema.columns[c].nullable && val.is_null() {
                return Err(SqlError::contains_nulls(schema, &schema.columns[c].name));
            }
            let fits = val.is_null()
                || crate::types::encode_missing_value(&val).len() <= MAX_MISSING_BYTES * 2;
            if fits {
                if !val.is_null() {
                    schema.columns[c].set_missing(val.clone());
                }
                for tc in constraints {
                    new.add_table_constraint(&schema.columns, tc.clone())?;
                }
                let col_name = schema.columns[c].name.as_str();
                let has_multi_col_fk = new
                    .foreign_keys
                    .iter()
                    .any(|fk| fk.validated && fk.columns != [c]);
                let has_single_col_fk = !val.is_null()
                    && new
                        .foreign_keys
                        .iter()
                        .any(|fk| fk.validated && fk.columns == [c]);
                let has_multi_col_check = new
                    .checks
                    .iter()
                    .any(|chk| chk.validated && !only_uses_column(&chk.expr, col_name));
                let needs_all_rows = has_multi_col_fk
                    || (has_single_col_fk && has_multi_col_check)
                    || (force_scan_on_ddl() && new.checks.iter().any(|chk| chk.validated));
                if needs_all_rows {
                    let rows = self.table_rows(schema)?;
                    return self.add_constraints(wb, effects, schema, new, Some(&rows), Some(c));
                }
                if has_single_col_fk {
                    let mut synthetic = vec![Value::Null; schema.columns.len()];
                    synthetic[c] = val;
                    return self.add_constraints(
                        wb,
                        effects,
                        schema,
                        new,
                        Some(&[(Vec::new(), synthetic)]),
                        Some(c),
                    );
                }
                return self.add_constraints(wb, effects, schema, new, None, Some(c));
            }
        }

        let mut rows = self.table_rows(&before)?;
        for (_, row) in &mut rows {
            // Per row: the default may be random.
            row.push(match &sequence {
                Some(seq) => coerce_column_value(Value::Int64(self.next_value(seq)?), col)?,
                None => self.default_value(col, params)?,
            });
        }
        compute_generated(self, schema, rows.iter_mut().map(|(_, r)| r))?;
        let is_primary = col.primary_key;
        let is_domain_array = domain.as_ref().is_some_and(|dom| {
            matches!(col.data_type, DataType::Array(_))
                && !matches!(dom.base_type, DataType::Array(_))
        });
        for (_, row) in &mut rows {
            if let Some(dom) = &domain {
                row[c] = self.check_domain_value(row[c].clone(), dom, is_domain_array)?;
            }
            if !col.nullable && row[c].is_null() {
                return Err(SqlError::contains_nulls(schema, &col.name));
            }
        }
        schema.clear_missing_defaults();
        if is_primary {
            schema.primary_key = vec![c];
            rows = self.rewrite_rows(wb, schema, rows, true)?;
        } else {
            for (rk, row) in &rows {
                wb.put(rk.clone(), self.encode_version(row));
            }
            if !has_pk_constraint
                && constraints.is_empty()
                && new.unique.is_empty()
                && new.foreign_keys.is_empty()
                && self.has_clean_tx()
            {
                effects.all_changes_distinct = true;
            }
        }
        for tc in constraints {
            if let TableConstraint::PrimaryKey {
                name,
                columns,
                include,
                deferrable,
                initially_deferred,
            } = tc
            {
                save_table_to_batch(wb, schema)?;
                let name = name.clone();
                self.add_primary_key_to(
                    wb,
                    schema,
                    name,
                    columns,
                    include,
                    *deferrable,
                    *initially_deferred,
                    &mut rows,
                )?;
            } else {
                new.add_table_constraint(&schema.columns, tc.clone())?;
            }
        }
        self.add_constraints(wb, effects, schema, new, Some(&rows), None)
    }

    /// Check that column `c` has no NULL in any row, streaming in parallel without decoding values.
    fn check_column_not_null(&self, schema: &TableSchema, c: usize) -> SqlResult<()> {
        if !schema.columns[c].nullable {
            self.record_table_range(schema.id);
            return Ok(());
        }
        let mut wanted = vec![false; schema.columns.len()];
        wanted[c] = true;
        let columns = wanted
            .contains(&false)
            .then(|| Columns::new(schema.id, wanted));
        let decoder = RowDecoder::new(schema);
        let found_null = std::sync::atomic::AtomicBool::new(false);
        let start = row_prefix(schema.id);
        let end = next_prefix(&start);
        self.fold_keyed_range_until(
            (Some(start), end),
            None,
            columns.as_ref(),
            1,
            || (),
            |_, _, raw| {
                if found_null.load(std::sync::atomic::Ordering::Relaxed) {
                    return Ok(false);
                }
                if decoder.is_null(raw, c)? {
                    found_null.store(true, std::sync::atomic::Ordering::Relaxed);
                    return Ok(false);
                }
                Ok(true)
            },
        )?;
        self.interrupt.check()?;
        if found_null.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(SqlError::contains_nulls(schema, &schema.columns[c].name));
        }
        Ok(())
    }

    /// Validate `checks` against existing rows without materializing the table.
    /// `added_null_col` names a newly added column whose value is NULL in all existing rows.
    fn validate_checks(
        &self,
        schema: &TableSchema,
        checks: &[(String, Expr)],
        added_null_col: Option<usize>,
    ) -> SqlResult<()> {
        if checks.is_empty() {
            return Ok(());
        }
        let names = column_bindings(schema, &schema.name);
        let types = column_types(schema);
        let mut used = vec![false; schema.columns.len()];
        for (_, expr) in checks {
            super::stream::mark_columns(expr, &names, &mut used);
        }
        let parallel = checks
            .iter()
            .all(|(_, e)| super::parallel_filter::is_row_condition(e, &names));

        // Pure checks touching only a newly-added column with a uniform value (NULL or catalog
        // `missing` default) or no columns give the same answer for every existing row.
        let only_added =
            parallel && (used.iter().enumerate()).all(|(i, &u)| !u || Some(i) == added_null_col);
        if only_added {
            self.record_table_range(schema.id);
            if !self.table_has_rows(schema.id)? {
                return Ok(());
            }
            let mut row = vec![Value::Null; schema.columns.len()];
            if let Some(c) = added_null_col
                && let Some(val) = &schema.columns[c].missing_value
            {
                row[c] = val.clone();
            }
            let env = RowEnv {
                col_names: &names,
                values: &row,
                types: &types,
                params: &[],
                active_branch: &self.branch,
                outer: &[],
            };
            for (cname, expr) in checks {
                if eval_expr(expr, &env)?.as_bool()? == Some(false) {
                    return Err(check_violated_error(schema, cname));
                }
            }
            return Ok(());
        }

        let end = used.iter().rposition(|&u| u).map_or(0, |i| i + 1);
        let columns = used
            .contains(&false)
            .then(|| Columns::new(schema.id, used.clone()));
        let decoder = RowDecoder::new(schema);

        if parallel {
            let compiled: Vec<Option<CompiledExpr>> = checks
                .iter()
                .map(|(_, e)| compile_expr(e, &names, &[]))
                .collect();
            let first_err = FirstError::new();
            let branch = self.branch.as_str();
            let start = row_prefix(schema.id);
            let end_key = next_prefix(&start);
            self.fold_keyed_range_until(
                (Some(start), end_key),
                None,
                columns.as_ref(),
                5,
                || row_not_loaded(schema.id, schema.columns.len()),
                |row, key, raw| {
                    if first_err.has_earlier(key) {
                        return Ok(false);
                    }
                    decoder.decode_into_mask(raw, &used, end, row)?;
                    let env = RowEnv {
                        col_names: &names,
                        values: row,
                        types: &types,
                        params: &[],
                        active_branch: branch,
                        outer: &[],
                    };
                    for ((cname, expr), comp) in checks.iter().zip(&compiled) {
                        let val = match comp {
                            Some(c) => c.eval_val(row),
                            None => eval_expr(expr, &env),
                        };
                        match val.and_then(|v| v.as_bool()) {
                            Ok(Some(false)) => {
                                first_err.record(key, check_violated_error(schema, cname));
                                return Ok(false);
                            }
                            Ok(Some(true) | None) => {}
                            Err(e) => {
                                first_err.record(key, e);
                                return Ok(false);
                            }
                        }
                    }
                    Ok(true)
                },
            )?;
            self.interrupt.check()?;
            return first_err.into_result();
        }

        // Volatile or user-function checks run on the session thread, still streaming row by row.
        let exprs: Vec<Expr> = checks.iter().map(|(_, e)| e.clone()).collect();
        let mut row = row_not_loaded(schema.id, schema.columns.len());
        let mut failed = None;
        self.stream_table_rows(schema, columns.as_ref(), |raw| {
            decoder.decode_into_mask(raw, &used, end, &mut row)?;
            if let Some(pos) = failed_check(self, schema, &exprs, &row, &[])? {
                failed = Some(check_violated_error(schema, &checks[pos].0));
                return Ok(false);
            }
            Ok(true)
        })?;
        self.interrupt.check()?;
        match failed {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Validate `fks` against existing rows without materializing the child table when safe.
    /// Falls back to `table_rows` + `check_references` for self-referencing FKs, non-default
    /// databases, SERIALIZABLE / tracked reads, or parents modified in the current transaction.
    fn validate_foreign_keys(
        &self,
        wb: &WriteBatch,
        effects: &mut Effects,
        schema: &TableSchema,
        fks: &[ForeignKeyConstraint],
        added_null_col: Option<usize>,
    ) -> SqlResult<()> {
        if fks.is_empty() {
            return Ok(());
        }
        let is_int = |dt: &DataType| {
            matches!(
                dt,
                DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid
            )
        };
        let is_wide_int = |from: &DataType, to: &DataType| {
            from == to
                || matches!(
                    (from, to),
                    (DataType::Int2, DataType::Int4 | DataType::Int8)
                        | (DataType::Int4, DataType::Int8)
                        | (DataType::Oid, DataType::Int8)
                )
        };
        let can_stream_session = self.db_prefix.is_empty()
            && !self.track_reads
            && self
                .tx
                .as_ref()
                .is_none_or(|tx| tx.isolation != IsolationLevel::Serializable && !tx.track_reads);

        struct GeneralFkWorker {
            row: Vec<Value>,
            seen: HashSet<Vec<u8>>,
            seen_odd: HashSet<Vec<u8>>,
            odd_parents: Vec<Vec<u8>>,
            odd: crate::old_keys::OddKeys,
        }

        for fk in fks {
            let parent = self.with_view(|v| {
                let mut ov = OverlayView::new(v);
                ov.apply_batch(wb);
                load_table_in_schema(&ov, &fk.ref_schema, &fk.ref_table)?
                    .ok_or_else(|| SqlError::undefined_table(&fk.ref_table))
            })?;
            // Every existing row has NULL in a freshly-added column without a default.
            if added_null_col.is_some_and(|c| {
                schema.columns[c].missing_value.is_none() && fk.columns.contains(&c)
            }) {
                effects.catalog.push(parent.catalog_key());
                continue;
            }
            let ref_cols = referenced_columns(fk, &parent)?;
            let parent_range = parent_lookup_range(&parent, &ref_cols);
            let parent_clean = can_stream_session
                && parent.id != schema.id
                && parent_range.as_ref().is_some_and(|(lo, hi)| {
                    self.tx.as_ref().is_none_or(|tx| {
                        let before = self.overlay_before();
                        let ov = before.as_deref().unwrap_or(&tx.overlay);
                        let p_lo = self.scope_physical_key(lo);
                        let p_hi = hi.as_deref().map(|k| self.scope_physical_key(k));
                        let row_lo = row_prefix(parent.id);
                        let row_hi = next_prefix(&row_lo).map(|k| self.scope_physical_key(&k));
                        let row_lo = self.scope_physical_key(&row_lo);
                        !ov.has_changes_in(Some(&p_lo), p_hi.as_deref())
                            && !ov.has_changes_in(Some(&row_lo), row_hi.as_deref())
                    })
                });

            if !parent_clean {
                let rows = self.table_rows(schema)?;
                let mut single = schema.clone();
                single.foreign_keys = vec![fk.clone()];
                self.with_view(|v| {
                    let mut ov = OverlayView::new(v);
                    ov.apply_batch(wb);
                    check_references(
                        &ov,
                        effects,
                        &single,
                        rows.iter().map(|(_, r)| r),
                        &self.interrupt,
                    )
                })?;
                continue;
            }

            let snap = match &self.tx {
                Some(tx) => Arc::clone(&tx.snapshot),
                None => self.statement_snapshot()?.0,
            };
            let mut wanted = vec![false; schema.columns.len()];
            for &c in &fk.columns {
                wanted[c] = true;
            }
            let end_col = wanted.iter().rposition(|&w| w).map_or(0, |i| i + 1);
            let columns = wanted
                .contains(&false)
                .then(|| Columns::new(schema.id, wanted.clone()));
            let decoder = RowDecoder::new(schema);
            let first_err = FirstError::new();
            let start = row_prefix(schema.id);
            let end_key = next_prefix(&start);

            let single_int_pk = fk.columns.len() == 1
                && parent.has_pk_row_key()
                && parent.primary_key == ref_cols
                && is_int(&parent.columns[ref_cols[0]].data_type)
                && is_int(&schema.columns[fk.columns[0]].data_type);

            if single_int_pk {
                let child_col = fk.columns[0];
                let child_dt = &schema.columns[child_col].data_type;
                let parent_dt = &parent.columns[ref_cols[0]].data_type;
                let direct = is_wide_int(child_dt, parent_dt);
                let workers = self.fold_keyed_range_until(
                    (Some(start), end_key),
                    None,
                    columns.as_ref(),
                    5,
                    || {
                        (
                            row_not_loaded(schema.id, schema.columns.len()),
                            HashSet::<i64>::new(),
                        )
                    },
                    |(row, seen), key, raw| {
                        if first_err.has_earlier(key) {
                            return Ok(false);
                        }
                        decoder.decode_into_mask(raw, &wanted, end_col, row)?;
                        let val = &row[child_col];
                        if val.is_null() {
                            return Ok(true);
                        }
                        let pk = match (direct, val) {
                            (true, Value::Int64(id)) => *id,
                            _ => match val.cast_to(parent_dt) {
                                Ok(Value::Int64(id)) if Value::Int64(id) == *val => id,
                                Ok(_) => {
                                    first_err.record(key, fk_violation(schema, fk, &parent, row));
                                    return Ok(false);
                                }
                                Err(e) => {
                                    first_err.record(key, e);
                                    return Ok(false);
                                }
                            },
                        };
                        if seen.contains(&pk) {
                            return Ok(true);
                        }
                        if snap_has_int_pk(&snap, parent.id, pk)? {
                            seen.insert(pk);
                            Ok(true)
                        } else {
                            first_err.record(key, fk_violation(schema, fk, &parent, row));
                            Ok(false)
                        }
                    },
                )?;
                self.interrupt.check()?;
                first_err.into_result()?;

                let mut merged = HashSet::<i64>::new();
                for (_, set) in workers {
                    if set.len() > merged.len() {
                        let old = std::mem::replace(&mut merged, set);
                        merged.extend(old);
                    } else {
                        merged.extend(set);
                    }
                }
                effects.parents.reserve(merged.len());
                for id in merged {
                    effects
                        .parents
                        .push(encode_row_key_i64_stack(parent.id, id).to_vec());
                }
            } else {
                let workers = self.fold_keyed_range_until(
                    (Some(start), end_key),
                    None,
                    columns.as_ref(),
                    5,
                    || GeneralFkWorker {
                        row: row_not_loaded(schema.id, schema.columns.len()),
                        seen: HashSet::new(),
                        seen_odd: HashSet::new(),
                        odd_parents: Vec::new(),
                        odd: crate::old_keys::OddKeys::default(),
                    },
                    |w, key, raw| {
                        if first_err.has_earlier(key) {
                            return Ok(false);
                        }
                        decoder.decode_into_mask(raw, &wanted, end_col, &mut w.row)?;
                        let mut vals = Vec::with_capacity(fk.columns.len());
                        for &c in &fk.columns {
                            if w.row[c].is_null() {
                                return Ok(true);
                            }
                            vals.push(w.row[c].clone());
                        }
                        let mut cast = Vec::with_capacity(ref_cols.len());
                        for (v, &rc) in vals.iter().zip(&ref_cols) {
                            match v.cast_to(&parent.columns[rc].data_type) {
                                Ok(cv) => cast.push(cv),
                                Err(e) => {
                                    first_err.record(key, e);
                                    return Ok(false);
                                }
                            }
                        }
                        if vals != cast {
                            first_err.record(key, fk_violation(schema, fk, &parent, &w.row));
                            return Ok(false);
                        }
                        let prefix = lookup_prefix(&parent, &ref_cols, &cast)
                            .expect("parent_lookup_range guaranteed prefix");
                        if w.seen.contains(&prefix) || w.seen_odd.contains(&prefix) {
                            return Ok(true);
                        }
                        if snap_has_prefix(&snap, &prefix)? {
                            w.seen.insert(prefix);
                            return Ok(true);
                        }
                        if let Some(found) =
                            find_odd_key(&*snap, &parent, (&ref_cols, &cast), &prefix, &mut w.odd)?
                        {
                            w.seen_odd.insert(prefix);
                            if !found.is_empty() {
                                w.odd_parents.push(found);
                            }
                            return Ok(true);
                        }
                        first_err.record(key, fk_violation(schema, fk, &parent, &w.row));
                        Ok(false)
                    },
                )?;
                self.interrupt.check()?;
                first_err.into_result()?;

                let mut merged = HashSet::<Vec<u8>>::new();
                for w in workers {
                    if w.seen.len() > merged.len() {
                        let old = std::mem::replace(&mut merged, w.seen);
                        merged.extend(old);
                    } else {
                        merged.extend(w.seen);
                    }
                    effects.parents.extend(w.odd_parents);
                }
                effects.parents.extend(merged);
            }
            effects.catalog.push(parent.catalog_key());
        }
        Ok(())
    }

    /// Add constraints to a table. If `rows` is `None`, simple unique indexes, check constraints,
    /// and foreign keys are built/validated by streaming the table instead of reading all rows into
    /// memory.
    fn add_constraints(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        schema: &mut TableSchema,
        new: NewConstraints,
        rows: Option<&[(Vec<u8>, Vec<Value>)]>,
        added_null_col: Option<usize>,
    ) -> SqlResult<()> {
        let single_simple_unique = rows.is_none() && new.unique.len() == 1;
        let mut all_forgotten_empty = true;
        for constraint in new.unique {
            let id = self.alloc_object_id(wb, schema.next_index_id())?;
            let idx = IndexSchema::of_constraint(id, &constraint);
            match rows {
                None if index_entries::is_simple(schema, &idx) => {
                    let forgotten = self.start_index(wb, schema, &idx)?;
                    all_forgotten_empty &= forgotten.is_empty();
                    self.add_index_entries(wb, schema, &idx)?;
                    schema.indexes.push(idx);
                }
                Some(rows) => self.build_index(wb, schema, idx, rows)?,
                None => return Err(SqlError::internal("missing rows for unique constraint")),
            }
            schema.unique_constraints.push(constraint.columns);
            schema.unique_names.push(constraint.name);
        }
        let mut names = Vec::with_capacity(new.checks.len());
        let mut checks = Vec::with_capacity(new.checks.len());
        let mut validated = Vec::with_capacity(new.checks.len());
        for check in new.checks {
            names.push(check.name);
            checks.push(check.expr);
            validated.push(check.validated);
        }
        for check in &mut checks {
            self.check_table_expr(check, TableExpr::Check, schema)?;
            self.settle_expr(schema, check)?;
        }
        let to_validate: Vec<usize> = validated
            .iter()
            .enumerate()
            .filter_map(|(i, &v)| v.then_some(i))
            .collect();
        if !to_validate.is_empty() {
            if let Some(rows) = rows {
                let checked: Vec<Expr> = to_validate.iter().map(|&i| checks[i].clone()).collect();
                for (_, row) in rows {
                    if let Some(pos) = failed_check(self, schema, &checked, row, &[])? {
                        let i = to_validate[pos];
                        return Err(check_violated_error(schema, &names[i]));
                    }
                }
            } else {
                let checked: Vec<(String, Expr)> = to_validate
                    .iter()
                    .map(|&i| (names[i].clone(), checks[i].clone()))
                    .collect();
                self.validate_checks(schema, &checked, added_null_col)?;
            }
        }
        schema
            .check_validated
            .resize(schema.check_constraints.len(), true);
        schema.check_constraints.extend(checks);
        schema.check_names.extend(names);
        schema.check_validated.extend(validated);

        let fks = self.resolve_new_keys(schema, new.foreign_keys, effects)?;
        schema.foreign_keys.extend(fks.iter().cloned());
        let validated_fks: Vec<ForeignKeyConstraint> =
            fks.into_iter().filter(|fk| fk.validated).collect();
        if validated_fks.is_empty() {
            if single_simple_unique && all_forgotten_empty && self.has_clean_tx() {
                effects.all_changes_distinct = true;
            }
            return Ok(());
        }
        save_table_to_batch(wb, schema)?;
        if let Some(rows) = rows {
            let mut added = schema.clone();
            added.foreign_keys = validated_fks;
            self.with_view(|v| {
                let mut ov = OverlayView::new(v);
                ov.apply_batch(wb);
                check_references(
                    &ov,
                    effects,
                    &added,
                    rows.iter().map(|(_, r)| r),
                    &self.interrupt,
                )
            })
        } else {
            self.validate_foreign_keys(wb, effects, schema, &validated_fks, added_null_col)
        }
    }

    /// Check the name of a new index, and delete what is in its place. Returns those deletes.
    fn start_index(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
        idx: &IndexSchema,
    ) -> SqlResult<WriteBatch> {
        if self.relation_exists(&schema.schema, &idx.name)? || has_index(&schema.indexes, &idx.name)
        {
            return Err(SqlError::duplicate_table(&idx.name));
        }
        // An index that older versions forgot may have had the same id.
        let mut forgotten = WriteBatch::new(&self.branch);
        self.with_view(|v| delete_index_entries_if_any(v, &mut forgotten, schema.id, idx.id))?;
        copy_ops(&forgotten, wb);
        Ok(forgotten)
    }

    /// Fill a new index with `rows` and add it to `schema`.
    fn build_index(
        &self,
        wb: &mut WriteBatch,
        schema: &mut TableSchema,
        idx: IndexSchema,
        rows: &[(Vec<u8>, Vec<Value>)],
    ) -> SqlResult<()> {
        let forgotten = self.start_index(wb, schema, &idx)?;
        self.populate_index_entries(wb, &forgotten, schema, &idx, rows)?;
        schema.indexes.push(idx);
        Ok(())
    }

    /// Populate all entries for `idx` on `schema` from `rows` into `wb`, after `cleared` wiped
    /// any previous entries for `idx`.
    fn populate_index_entries(
        &self,
        wb: &mut WriteBatch,
        cleared: &WriteBatch,
        schema: &TableSchema,
        idx: &IndexSchema,
        rows: &[(Vec<u8>, Vec<Value>)],
    ) -> SqlResult<()> {
        let reject_nulls = schema.pk_index_id == Some(idx.id);
        self.with_view(|v| {
            // HNSW nodes link to nodes added before them.
            let mut ov = OverlayView::new(v);
            ov.apply_batch(cleared);
            let mut seen = HashSet::new();
            for (rk, row) in rows {
                self.interrupt.tick()?;
                if reject_nulls && let Some(&c) = idx.columns.iter().find(|&&c| row[c].is_null()) {
                    return Err(SqlError::contains_nulls(schema, &schema.columns[c].name));
                }
                let key = unique_prefix(self, schema, idx, &as_column_types(schema, row))?;
                if key.is_some_and(|p| !seen.insert(p)) {
                    return Err(self.duplicate_key(schema, idx, row)?);
                }
                let mut step = WriteBatch::new(&self.branch);
                insert_single_index_entry(self, &ov, &mut step, schema, idx, rk, row, None)?;
                if idx.method == IndexMethod::Hnsw {
                    ov.apply_batch(&step);
                }
                copy_ops(&step, wb);
            }
            Ok(())
        })
    }

    /// Build a fresh HNSW index by streaming only the needed columns into one in-memory graph,
    /// then writing the header and each node once into `wb`.
    fn build_hnsw_index(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
        idx: &IndexSchema,
    ) -> SqlResult<()> {
        let mut used = vec![false; schema.columns.len()];
        let col = idx.columns.first().copied();
        if let Some(cidx) = col {
            used[cidx] = true;
        }
        if let Some(pred) = &idx.where_clause {
            let names = column_bindings(schema, &schema.name);
            super::stream::mark_columns(pred, &names, &mut used);
        }
        let end = used.iter().rposition(|&u| u).map_or(0, |i| i + 1);
        let columns = used
            .contains(&false)
            .then(|| Columns::new(schema.id, used.clone()));
        let decoder = RowDecoder::new(schema);
        let mut row = row_not_loaded(schema.id, schema.columns.len());
        let mut builder = HnswBuilder::new((schema.id, idx.id), idx.metric, &self.interrupt);
        self.stream_table_keyed_rows(schema, columns.as_ref(), |rk, raw| {
            decoder.decode_into_mask(raw, &used, end, &mut row)?;
            if !index_matches_where(self, schema, idx, &row)? {
                return Ok(true);
            }
            if let Some(cidx) = col
                && let Value::Vector(vec) = &row[cidx]
            {
                builder.insert(rk, vec)?;
            }
            Ok(true)
        })?;
        builder.finish(wb)
    }

    /// Replace all rows and index entries of a table, for example because its primary key changed.
    /// `rows` holds the current keys, or with `rekey` those of rows that get a new key even
    /// without a primary key. Returns the rows with their new keys.
    pub(super) fn rewrite_rows(
        &self,
        wb: &mut WriteBatch,
        schema: &TableSchema,
        rows: Rows,
        rekey: bool,
    ) -> SqlResult<Rows> {
        if rekey {
            self.delete_table_data(wb, schema)?;
        } else {
            self.delete_table_data_per_key(wb, schema)?;
        }
        self.with_view(|v| {
            let mut ov = OverlayView::new(v);
            ov.apply_batch(wb);
            // The table is locked as a whole, so there is nothing to record.
            let mut effects = Effects::default();
            let mut out = Vec::with_capacity(rows.len());
            for (old_rk, row) in rows {
                self.interrupt.tick()?;
                if let Some(&c) = schema.primary_key.iter().find(|&&c| row[c].is_null()) {
                    return Err(SqlError::contains_nulls(schema, &schema.columns[c].name));
                }
                let encoded = Self::rewrite_version(v, &old_rk, &row)?;
                let rk = match primary_key_of(schema, &row) {
                    Some(rk) => rk,
                    None if rekey => {
                        encode_implicit_row_key(schema.id, self.store.next_implicit_rowid())
                    }
                    None => old_rk,
                };
                if schema.has_pk_row_key() && ov.kv_get(&rk)?.is_some() {
                    let name = schema.primary_key_constraint_name();
                    let key = describe_key(schema, &schema.primary_key, &row, true);
                    return Err(SqlError::Pg {
                        code: "23505",
                        message: format!("could not create unique index \"{name}\""),
                    }
                    .with_detail(format!("Key {key} is duplicated."))
                    .on_constraint(schema, &name));
                }
                reject_conflict(self, &ov, schema, &rk, &row, &mut effects, None)
                    .map_err(SqlError::of_new_index)?;
                let mut step = WriteBatch::new(&self.branch);
                step.put(rk.clone(), encoded);
                insert_all_indexes(self, &ov, &mut step, schema, &rk, &row, None)?;
                ov.apply_batch(&step);
                copy_ops(&step, wb);
                out.push((rk, row));
            }
            Ok(out)
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn add_primary_key(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        schema: &mut TableSchema,
        name: Option<String>,
        columns: &[String],
        include: &[String],
        deferrable: bool,
        initially_deferred: bool,
    ) -> SqlResult<()> {
        if !schema.primary_key.is_empty() {
            return Err(multiple_primary_keys(schema));
        }
        let pk_cols = column_positions(&schema.columns, columns, undefined_key_column)?;
        let pk_include =
            included_columns(&schema.columns, &pk_cols, include, undefined_key_column)?;
        let use_fast = (deferrable || schema.indexes.is_empty())
            && index_entries::pk_is_simple(schema, &pk_cols)
            && self.use_parallel_index(schema)?;
        if !use_fast {
            let mut rows = self.table_rows(schema)?;
            return self.add_primary_key_to(
                wb,
                schema,
                name,
                columns,
                include,
                deferrable,
                initially_deferred,
                &mut rows,
            );
        }
        schema.primary_key = pk_cols;
        schema.pk_include = pk_include;
        for &c in &schema.primary_key {
            schema.columns[c].primary_key = true;
            schema.columns[c].nullable = false;
        }
        schema.pk_name = name;
        schema.pk_deferrable = deferrable;
        schema.pk_initially_deferred = initially_deferred;
        if deferrable {
            let idx_name = schema.primary_key_constraint_name();
            let id = self.alloc_object_id(wb, schema.next_index_id())?;
            schema.pk_index_id = Some(id);
            let idx = IndexSchema::of_primary_key(
                id,
                idx_name,
                schema.primary_key.clone(),
                schema.pk_include.clone(),
                initially_deferred,
            );
            let forgotten = self.start_index(wb, schema, &idx)?;
            self.add_index_entries_checked(wb, schema, &idx, true)?;
            schema.indexes.push(idx);
            effects.all_changes_distinct = forgotten.is_empty() && self.has_clean_tx();
        } else {
            schema.pk_index_id = None;
            let disjoint = self.rekey_primary_key(wb, schema)?;
            effects.all_changes_distinct = disjoint && self.has_clean_tx();
        }
        Ok(())
    }

    /// `rows` get the new keys.
    #[allow(clippy::too_many_arguments)]
    fn add_primary_key_to(
        &self,
        wb: &mut WriteBatch,
        schema: &mut TableSchema,
        name: Option<String>,
        columns: &[String],
        include: &[String],
        deferrable: bool,
        initially_deferred: bool,
        rows: &mut Rows,
    ) -> SqlResult<()> {
        if !schema.primary_key.is_empty() {
            return Err(multiple_primary_keys(schema));
        }
        schema.primary_key = column_positions(&schema.columns, columns, undefined_key_column)?;
        schema.pk_include = included_columns(
            &schema.columns,
            &schema.primary_key,
            include,
            undefined_key_column,
        )?;
        for &c in &schema.primary_key {
            schema.columns[c].primary_key = true;
            schema.columns[c].nullable = false;
        }
        schema.pk_name = name;
        schema.pk_deferrable = deferrable;
        schema.pk_initially_deferred = initially_deferred;
        if deferrable {
            let idx_name = schema.primary_key_constraint_name();
            if self.relation_exists(&schema.schema, &idx_name)?
                || has_index(&schema.indexes, &idx_name)
            {
                return Err(SqlError::duplicate_table(&idx_name));
            }
            let id = self.alloc_object_id(wb, schema.next_index_id())?;
            schema.pk_index_id = Some(id);
            schema.indexes.push(IndexSchema::of_primary_key(
                id,
                idx_name,
                schema.primary_key.clone(),
                schema.pk_include.clone(),
                initially_deferred,
            ));
        } else {
            schema.pk_index_id = None;
        }
        schema.clear_missing_defaults();
        *rows = self.rewrite_rows(wb, schema, std::mem::take(rows), true)?;
        Ok(())
    }

    /// Forget the primary key. The rows need new keys afterwards.
    fn remove_primary_key(schema: &mut TableSchema) {
        schema.primary_key.clear();
        schema.pk_comment = None;
        schema.pk_name = None;
        schema.pk_include.clear();
        schema.pk_deferrable = false;
        schema.pk_initially_deferred = false;
        schema.pk_index_id = None;
        for c in &mut schema.columns {
            c.primary_key = false;
        }
    }

    fn drop_columns(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        schema: &mut TableSchema,
        names: &[String],
        cascade: bool,
        dropped_fks: &mut Vec<(u32, String)>,
    ) -> SqlResult<()> {
        let mut rows = self.table_rows(schema)?;
        for name in names {
            if let Some(c) = schema.col_index(name) {
                let sequences = self.owned_sequences(schema.id, Some(name))?;
                let (column, table) = (pg_quote_ident(name), pg_quote_ident(&schema.name));
                rows = self.drop_column(wb, schema, c, rows, cascade, dropped_fks)?;
                let what = format!("column {column} of table {table}");
                self.drop_sequences(wb, effects, &sequences, Some(&what), Some(schema), cascade)?;
            }
        }
        Ok(())
    }

    /// Returns the rows as they are without the column.
    fn drop_column(
        &self,
        wb: &mut WriteBatch,
        schema: &mut TableSchema,
        c: usize,
        mut rows: Rows,
        cascade: bool,
        dropped_fks: &mut Vec<(u32, String)>,
    ) -> SqlResult<Rows> {
        let before = schema.clone();
        let name = before.columns[c].name.as_str();

        // Constraints and indexes on the column go with it, as in PostgreSQL.
        let in_primary_key = schema.primary_key.contains(&c)
            || schema
                .pk_include
                .iter()
                .any(|i| i.eq_ignore_ascii_case(name));
        if in_primary_key {
            Self::remove_primary_key(schema);
        }
        let (gone, kept): (Vec<_>, Vec<_>) = std::mem::take(&mut schema.indexes)
            .into_iter()
            .partition(|i| {
                i.columns.contains(&c)
                    || i.includes(name)
                    || (i.expressions.iter().chain(&i.where_clause)).any(|e| uses_column(e, name))
            });
        schema.indexes = kept;
        for idx in &gone {
            self.with_view(|v| delete_index_entries_for_method(v, wb, schema.id, idx))?;
        }
        // By name, as the column can also be in the `INCLUDE` of the index.
        retain_named(
            &mut schema.unique_names,
            &mut schema.unique_constraints,
            |name| !has_index(&gone, name),
        );
        retain_named(
            &mut schema.unique_constraints,
            &mut schema.unique_names,
            |cols| !cols.contains(&c),
        );
        schema
            .check_validated
            .resize(schema.check_constraints.len(), true);
        let kept_checks: Vec<bool> = schema
            .check_constraints
            .iter()
            .map(|e| !uses_column(e, name))
            .collect();
        retain_by(&mut schema.check_constraints, &kept_checks);
        retain_by(&mut schema.check_names, &kept_checks);
        retain_by(&mut schema.check_validated, &kept_checks);
        for fk in schema
            .foreign_keys
            .iter()
            .filter(|fk| fk.columns.contains(&c))
        {
            dropped_fks.push((schema.id, fk.constraint_name(&before.name)));
        }
        schema.foreign_keys.retain(|fk| !fk.columns.contains(&c));
        let table = pg_quote_ident(&before.name);
        let what = format!("column {} of table {table}", pg_quote_ident(name));
        trigger_ddl::drop_triggers_using(schema, name, cascade, &what)?;
        super::rls::drop_policies_using(schema, name, cascade, &what)?;
        self.drop_stale_references(wb, &before, schema, cascade, &what, &what, dropped_fks)?;

        // Everything else refers to columns by position.
        self.drop_column_stats(wb, schema.id, name)?;
        schema.columns.remove(c);
        for i in (schema.primary_key.iter_mut())
            .chain(schema.unique_constraints.iter_mut().flatten())
            .chain(
                (schema.foreign_keys.iter_mut())
                    .flat_map(|f| f.columns.iter_mut().chain(&mut f.on_delete_columns)),
            )
            .chain(schema.indexes.iter_mut().flat_map(|i| &mut i.columns))
        {
            if *i > c {
                *i -= 1;
            }
        }
        for (_, row) in &mut rows {
            row.remove(c);
        }
        schema.clear_missing_defaults();
        if in_primary_key {
            return self.rewrite_rows(wb, schema, rows, true);
        }
        for (rk, row) in &rows {
            wb.put(rk.clone(), self.encode_version(row));
        }
        Ok(rows)
    }

    /// Drop foreign keys to `after` that lost the unique key they referenced in `before`. Without
    /// `cascade` they make the statement fail, as they depend on `what` it drops.
    #[allow(clippy::too_many_arguments)]
    fn drop_stale_references(
        &self,
        wb: &mut WriteBatch,
        before: &TableSchema,
        after: &mut TableSchema,
        cascade: bool,
        what: &str,
        needed: &str,
        dropped_fks: &mut Vec<(u32, String)>,
    ) -> SqlResult<()> {
        let is_valid = |fk: &ForeignKeyConstraint, t: &TableSchema| {
            referenced_columns(fk, t).is_ok_and(|cols| has_unique_key(t, &cols))
        };
        let unchanged = after.clone();
        let is_stale = |fk: &ForeignKeyConstraint| {
            fk.references(before) && is_valid(fk, before) && !is_valid(fk, &unchanged)
        };
        let mut tables = self.tables_referencing_indexed(before)?;
        use_pending(wb, &mut tables)?;
        for (t, is_self) in with_altered(&mut tables, Some(after)) {
            if !t.foreign_keys.iter().any(is_stale) {
                continue;
            }
            if !cascade {
                let fk = t.foreign_keys.iter().find(|fk| is_stale(fk));
                let fk = fk.map_or(String::new(), |fk| fk.constraint_name(&t.name));
                let detail = format!(
                    "constraint {} on table {} depends on {needed}",
                    pg_quote_ident(&fk),
                    pg_quote_ident(&t.name),
                );
                return Err(SqlError::still_needed(what, detail));
            }
            for fk in t.foreign_keys.iter().filter(|fk| is_stale(fk)) {
                dropped_fks.push((t.id, fk.constraint_name(&t.name)));
            }
            t.foreign_keys.retain(|fk| !is_stale(fk));
            if !is_self {
                save_table_to_batch(wb, t)?;
            }
        }
        Ok(())
    }

    fn drop_constraint(
        &self,
        wb: &mut WriteBatch,
        schema: &mut TableSchema,
        name: &str,
        cascade: bool,
        dropped_fks: &mut Vec<(u32, String)>,
    ) -> SqlResult<bool> {
        let before = schema.clone();
        let is_named = |n: &String| n.eq_ignore_ascii_case(name);
        let table = pg_quote_ident(&before.name);
        let what = format!("constraint {} on table {table}", pg_quote_ident(name));
        let index = format!("index {}", pg_quote_ident(name));
        if !schema.primary_key.is_empty() && is_named(&schema.primary_key_constraint_name()) {
            let pk_idx = schema.pk_index_id;
            Self::remove_primary_key(schema);
            if let Some(id) = pk_idx
                && let Some(pos) = schema.indexes.iter().position(|i| i.id == id)
            {
                let idx = schema.indexes.remove(pos);
                self.with_view(|v| delete_index_entries_for_method(v, wb, schema.id, &idx))?;
            }
            self.drop_stale_references(wb, &before, schema, cascade, &what, &index, dropped_fks)?;
            let rows = self.table_rows(schema)?;
            schema.clear_missing_defaults();
            self.rewrite_rows(wb, schema, rows, true)?;
            return Ok(true);
        }
        if let Some(i) = schema.unique_names.iter().position(is_named) {
            schema.unique_names.remove(i);
            schema.unique_constraints.remove(i);
            if let Some(i) = schema.indexes.iter().position(|i| is_named(&i.name)) {
                let idx = schema.indexes.remove(i);
                self.with_view(|v| delete_index_entries_for_method(v, wb, schema.id, &idx))?;
            }
            self.drop_stale_references(wb, &before, schema, cascade, &what, &index, dropped_fks)?;
            return Ok(true);
        }
        if let Some(i) = schema.check_names.iter().position(is_named) {
            schema.check_names.remove(i);
            schema.check_constraints.remove(i);
            if i < schema.check_validated.len() {
                schema.check_validated.remove(i);
            }
            return Ok(true);
        }
        let found = schema.foreign_keys.iter().position(|fk| match &fk.name {
            Some(n) => is_named(n),
            // Created by an older version.
            None => is_named(&format!("{}_{}_fkey", before.name, fk.ref_table)),
        });
        if let Some(i) = found {
            schema.foreign_keys.remove(i);
        }
        Ok(found.is_some())
    }

    fn validate_constraint(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        schema: &mut TableSchema,
        name: &str,
    ) -> SqlResult<()> {
        let is_named = |n: &str| n.eq_ignore_ascii_case(name);
        if (!schema.primary_key.is_empty() && is_named(&schema.primary_key_constraint_name()))
            || schema.unique_names.iter().any(|n| is_named(n))
        {
            return Err(SqlError::Pg {
                code: "42809",
                message: format!(
                    "constraint \"{name}\" of relation \"{}\" is not a foreign key or check constraint",
                    schema.name
                ),
            });
        }
        if let Some(i) = schema.check_names.iter().position(|n| is_named(n)) {
            if schema.check_is_validated(i) {
                return Ok(());
            }
            if force_scan_on_ddl() {
                let rows = self.table_rows(schema)?;
                let check = std::slice::from_ref(&schema.check_constraints[i]);
                for (_, row) in &rows {
                    self.interrupt.tick()?;
                    if failed_check(self, schema, check, row, &[])?.is_some() {
                        let cname = schema.check_constraint_name(i);
                        return Err(check_violated_error(schema, &cname));
                    }
                }
            } else {
                let cname = schema.check_constraint_name(i);
                let check = schema.check_constraints[i].clone();
                self.validate_checks(schema, &[(cname, check)], None)?;
            }
            schema
                .check_validated
                .resize(schema.check_constraints.len(), true);
            schema.check_validated[i] = true;
            return Ok(());
        }
        if let Some(i) = schema
            .foreign_keys
            .iter()
            .position(|fk| is_named(&fk.constraint_name(&schema.name)))
        {
            if schema.foreign_keys[i].validated {
                return Ok(());
            }
            if force_scan_on_ddl() {
                let rows = self.table_rows(schema)?;
                let mut single = schema.clone();
                single.foreign_keys = vec![schema.foreign_keys[i].clone()];
                self.with_view(|v| {
                    let mut ov = OverlayView::new(v);
                    ov.apply_batch(wb);
                    check_references(
                        &ov,
                        effects,
                        &single,
                        rows.iter().map(|(_, r)| r),
                        &self.interrupt,
                    )
                })?;
            } else {
                let fk = schema.foreign_keys[i].clone();
                self.validate_foreign_keys(wb, effects, schema, std::slice::from_ref(&fk), None)?;
            }
            schema.foreign_keys[i].validated = true;
            return Ok(());
        }
        Err(SqlError::Pg {
            code: "42704",
            message: format!(
                "constraint \"{name}\" of relation \"{}\" does not exist",
                schema.name
            ),
        })
    }

    fn alter_constraint(
        &self,
        schema: &mut TableSchema,
        name: &str,
        deferrable: bool,
        initially_deferred: bool,
    ) -> SqlResult<()> {
        let is_named = |n: &str| n.eq_ignore_ascii_case(name);
        if let Some(fk) = schema
            .foreign_keys
            .iter_mut()
            .find(|fk| is_named(&fk.constraint_name(&schema.name)))
        {
            fk.deferrable = deferrable;
            fk.initially_deferred = initially_deferred;
            return Ok(());
        }
        if !schema.primary_key.is_empty() && is_named(&schema.primary_key_constraint_name())
            || (0..schema.unique_constraints.len())
                .any(|i| is_named(&schema.unique_constraint_name(i)))
            || (0..schema.check_constraints.len())
                .any(|i| is_named(&schema.check_constraint_name(i)))
        {
            return Err(SqlError::Pg {
                code: "42809",
                message: format!(
                    "constraint \"{name}\" of relation \"{}\" is not a foreign key constraint",
                    schema.name
                ),
            });
        }
        Err(SqlError::Pg {
            code: "42704",
            message: format!(
                "constraint \"{name}\" of relation \"{}\" does not exist",
                schema.name
            ),
        })
    }

    fn rename_constraint(&self, schema: &mut TableSchema, old: &str, new: &str) -> SqlResult<()> {
        enum Found {
            PrimaryKey(String),
            Unique(usize, String),
            Check(usize, String),
            ForeignKey(usize, String),
        }
        let is_old = |n: &str| n.eq_ignore_ascii_case(old);
        let found =
            if !schema.primary_key.is_empty() && is_old(&schema.primary_key_constraint_name()) {
                Found::PrimaryKey(schema.primary_key_constraint_name())
            } else if let Some(i) = schema.unique_names.iter().position(|n| is_old(n)) {
                Found::Unique(i, schema.unique_names[i].clone())
            } else if let Some(i) = schema.check_names.iter().position(|n| is_old(n)) {
                Found::Check(i, schema.check_names[i].clone())
            } else if let Some(i) = schema
                .foreign_keys
                .iter()
                .position(|fk| is_old(&fk.constraint_name(&schema.name)))
            {
                Found::ForeignKey(i, schema.foreign_keys[i].constraint_name(&schema.name))
            } else {
                return Err(SqlError::Pg {
                    code: "42704",
                    message: format!(
                        "constraint \"{old}\" for table \"{}\" does not exist",
                        schema.name
                    ),
                });
            };

        let old_exact = match &found {
            Found::PrimaryKey(n)
            | Found::Unique(_, n)
            | Found::Check(_, n)
            | Found::ForeignKey(_, n) => n.as_str(),
        };
        let is_case_only_rename = old_exact.eq_ignore_ascii_case(new) && old_exact != new;
        let all_constraints = (!schema.primary_key.is_empty())
            .then(|| schema.primary_key_constraint_name())
            .into_iter()
            .chain(schema.unique_names.iter().cloned())
            .chain(schema.check_names.iter().cloned())
            .chain(
                schema
                    .foreign_keys
                    .iter()
                    .map(|fk| fk.constraint_name(&schema.name)),
            );
        if !is_case_only_rename
            && all_constraints
                .into_iter()
                .any(|n| n.eq_ignore_ascii_case(new))
        {
            return Err(SqlError::duplicate_constraint(new, &schema.name));
        }

        match found {
            Found::PrimaryKey(_) => {
                if !is_case_only_rename {
                    let users = self.with_view(|v| tables_with_index_or_key(v, new))?;
                    if (users.iter()).any(|t| t.schema.eq_ignore_ascii_case(&schema.schema))
                        || self.relation_exists(&schema.schema, new)?
                    {
                        return Err(SqlError::duplicate_table(new));
                    }
                }
                schema.pk_name = Some(new.to_string());
                if let Some(id) = schema.pk_index_id
                    && let Some(idx) = schema.indexes.iter_mut().find(|i| i.id == id)
                {
                    idx.name = new.to_string();
                }
            }
            Found::Unique(i, old_name) => {
                if !is_case_only_rename {
                    let users = self.with_view(|v| tables_with_index_or_key(v, new))?;
                    if (users.iter()).any(|t| t.schema.eq_ignore_ascii_case(&schema.schema))
                        || self.relation_exists(&schema.schema, new)?
                    {
                        return Err(SqlError::duplicate_table(new));
                    }
                }
                schema.unique_names[i] = new.to_string();
                if let Some(idx) = schema.indexes.iter_mut().find(|idx| {
                    schema.pk_index_id != Some(idx.id)
                        && idx.unique
                        && idx.name.eq_ignore_ascii_case(&old_name)
                }) {
                    idx.name = new.to_string();
                }
            }
            Found::Check(i, _) => {
                schema.check_names[i] = new.to_string();
            }
            Found::ForeignKey(i, _) => {
                schema.foreign_keys[i].name = Some(new.to_string());
            }
        }
        Ok(())
    }

    fn rename_column(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        schema: &mut TableSchema,
        c: usize,
        new: &str,
    ) -> SqlResult<()> {
        let old = schema.columns[c].name.clone();
        let rename = Rename::Column {
            of: (&schema.schema, &schema.name),
            old: &old,
            new,
        };
        self.rename_in_views(wb, effects, rename)?;
        spell_out_rows(schema);
        schema.columns[c].name = new.to_string();
        rename_in_triggers(schema, &old, new)?;
        super::rls::rename_column_in_policies(schema, &old, new);
        let included = schema.indexes.iter_mut().map(|i| &mut i.include_columns);
        for column in included.chain([&mut schema.pk_include]).flatten() {
            if column.eq_ignore_ascii_case(&old) {
                *column = new.to_string();
            }
        }
        for mut seq in self.owned_sequences(schema.id, Some(&old))? {
            seq.owner = Some((schema.id, new.to_string()));
            save_sequence(wb, &seq)?;
        }
        for_each_table_expr(schema, |parts| {
            if let Some(Json::String(column)) = parts.last_mut()
                && column.eq_ignore_ascii_case(&old)
            {
                *column = new.to_string();
            }
        })?;
        if let Some(mut stats) = self.load_stats_with_batch(wb, schema.id)? {
            let mut renamed = false;
            for col in &mut stats.columns {
                if col.column_name.eq_ignore_ascii_case(&old) {
                    col.column_name = new.to_string();
                    renamed = true;
                }
            }
            if renamed {
                crate::stats::save_table_stats_to_batch(wb, schema.id, &stats)?;
            }
        }
        self.update_references(wb, schema, |fk| {
            for c in &mut fk.ref_columns {
                if c.eq_ignore_ascii_case(&old) {
                    *c = new.to_string();
                }
            }
        })
    }

    fn rename_table(
        &self,
        wb: &mut WriteBatch,
        effects: &mut Effects,
        schema: &mut TableSchema,
        new: &str,
    ) -> SqlResult<()> {
        if self.relation_exists(&schema.schema, new)? {
            return Err(SqlError::duplicate_table(new));
        }
        let rename = Rename::Relation {
            old: (&schema.schema, &schema.name),
            new: (&schema.schema, new),
        };
        self.rename_in_views(wb, effects, rename)?;
        wb.delete(schema.catalog_key());
        // The generated name includes the old table name.
        if !schema.primary_key.is_empty() {
            schema.pk_name = Some(schema.primary_key_constraint_name());
        }
        let old_name = schema.name.clone();
        for fk in &mut schema.foreign_keys {
            if fk.name.is_none() {
                fk.name = Some(fk.constraint_name(&old_name));
            }
        }
        self.rename_rows_in_functions(wb, schema, new)?;
        spell_out_rows(schema);
        let old = schema.name.clone();
        super::rls::rename_table_in_policies(schema, &old, new);
        for_each_table_expr(schema, |parts| {
            if let [.., Json::String(table), _] = parts
                && table.eq_ignore_ascii_case(&old)
            {
                *table = new.to_string();
            }
        })?;
        self.update_references(wb, schema, |fk| fk.ref_table = new.to_string())?;
        schema.name = new.to_string();
        Ok(())
    }

    /// Apply `f` to every foreign key that references `schema`, saving the other tables.
    fn update_references(
        &self,
        wb: &mut WriteBatch,
        schema: &mut TableSchema,
        f: impl Fn(&mut ForeignKeyConstraint),
    ) -> SqlResult<()> {
        for mut other in self.tables_referencing_indexed(schema)? {
            let mut fks = (other.foreign_keys.iter_mut())
                .filter(|fk| fk.references(schema))
                .peekable();
            if other.id != schema.id && fks.peek().is_some() {
                fks.for_each(&f);
                save_table_to_batch(wb, &other)?;
            }
        }
        let (in_schema, name) = (schema.schema.clone(), schema.name.clone());
        for fk in &mut schema.foreign_keys {
            if fk.ref_schema.eq_ignore_ascii_case(&in_schema)
                && fk.ref_table.eq_ignore_ascii_case(&name)
            {
                f(fk);
            }
        }
        Ok(())
    }

    /// Check the expressions and the predicate of an index. Returns the types of the expressions, but
    /// not for those like `now()` whose entries may be out of date: nothing must look them up.
    fn check_index_exprs(
        &self,
        schema: &TableSchema,
        idx: &IndexSchema,
    ) -> SqlResult<Vec<Option<DataType>>> {
        if let Some(e) = &idx.where_clause {
            self.check_table_expr(e, TableExpr::IndexPredicate, schema)?;
        }
        (idx.expressions.iter())
            .map(|e| {
                let ty = self.check_table_expr(e, TableExpr::Index(idx.method), schema)?;
                Ok(ty.filter(|_| find_mutable_call(e).is_none()))
            })
            .collect()
    }

    /// Spell out what an expression of a table must not depend on later: which functions it means,
    /// the order of enums, and the time zone of times.
    fn settle_expr(&self, schema: &TableSchema, expr: &mut Expr) -> SqlResult<()> {
        self.order_enums(schema, expr)?;
        let rows = (column_bindings(schema, &schema.name), column_types(schema));
        self.pin_times(expr, &rows, None)?;
        match self.qualify_functions((schema, &schema.name), expr) {
            // Only in a GIN index, which is not used then.
            Err(e) if e.sqlstate() == "42883" => Ok(()),
            result => result,
        }
    }

    /// The same for the constraints, indexes and generated columns of a table.
    fn settle_exprs_in(&self, schema: &mut TableSchema) -> SqlResult<()> {
        let of_table = schema.clone();
        row_exprs(schema).try_for_each(|e| self.settle_expr(&of_table, e))
    }

    /// Trigram classes only take texts, and other GiST indexes only spatial types.
    fn check_index_types(&self, schema: &TableSchema, idx: &IndexSchema) -> SqlResult<()> {
        let method = idx.method_name();
        // `gist_trgm_ops` makes a `gin` index, which checks its class below.
        if idx.method == IndexMethod::Gist || method == "brin" {
            for e in &idx.expressions {
                let ty = self.check_table_expr(e, TableExpr::Index(idx.method), schema)?;
                check_default_class(&ty.unwrap_or(DataType::Text), method)?;
            }
            for &c in &idx.columns {
                check_default_class(&schema.columns[c].data_type, method)?;
            }
        }
        for (i, class) in idx.operator_classes.iter().enumerate() {
            if !is_trigram_class(class) {
                continue;
            }
            let ty = match (idx.expressions.get(i), idx.columns.get(i)) {
                (Some(e), _) => self.check_table_expr(e, TableExpr::Index(idx.method), schema)?,
                (None, Some(&c)) => Some(schema.columns[c].data_type.clone()),
                (None, None) => None,
            };
            if let Some(ty) = ty.filter(|t| *t != DataType::Text) {
                let ty = ty.pg_display_name();
                return Err(SqlError::Pg {
                    code: "42804",
                    message: format!("operator class \"{class}\" does not accept data type {ty}"),
                });
            }
        }
        Ok(())
    }

    /// Update column `c` in `schema` and re-check defaults, generated expressions, checks, and
    /// indexes. Returns `(changed_by_schema, rules)`.
    fn apply_column_type_metadata(
        &self,
        schema: &mut TableSchema,
        c: usize,
        col: ColumnDef,
        is_other_type: bool,
    ) -> SqlResult<(bool, super::columns::RowRules)> {
        let old_name = schema.columns[c].name.clone();
        let table_schema = schema.schema.clone();
        let table_name = schema.name.clone();
        let has_table_col = schema.col_index(&table_name).is_some();
        schema.columns[c] = col;
        // Expressions that use the altered column may bind to another overload for its new type.
        for expr in row_exprs(schema) {
            if expr_uses_column_or_row(expr, &table_schema, &table_name, has_table_col, &old_name) {
                functions::unbind_functions(expr);
            }
        }
        self.check_default(schema, c)?;
        self.check_generated(schema, c)?;
        let mut changed = false;
        for (i, check) in schema.check_constraints.iter().enumerate() {
            self.check_table_expr(check, TableExpr::Check, schema)?;
            if is_other_type
                && schema.check_is_validated(i)
                && expr_uses_column_or_row(
                    check,
                    &table_schema,
                    &table_name,
                    has_table_col,
                    &old_name,
                )
                && (functions::has_user_call(check) || expr_calls_pg_typeof(check))
            {
                changed = true;
            }
        }
        for i in 0..schema.indexes.len() {
            let idx = &schema.indexes[i];
            self.check_index_types(schema, idx)?;
            let types = self.check_index_exprs(schema, idx)?;
            // Other rows may match now.
            changed |= is_other_type
                && (idx.where_clause.as_ref()).is_some_and(|e| {
                    expr_uses_column_or_row(e, &table_schema, &table_name, has_table_col, &old_name)
                });
            if !idx.expression_types.is_empty() {
                schema.indexes[i].expression_types = types;
            }
            // Other functions may be meant for the new type.
            let idx = &schema.indexes[i];
            changed |=
                (idx.expressions.iter().chain(&idx.where_clause)).any(functions::has_user_call);
        }
        self.settle_exprs_in(schema)?;
        let rules = self.row_rules(schema)?;
        Ok((changed, rules))
    }

    /// Stream-validate column `c` under `col` without loading all rows. Returns `true` if any row
    /// changed its encoded value (requiring a rewrite).
    fn stream_validate_column_type(
        &self,
        schema: &TableSchema,
        c: usize,
        col: &ColumnDef,
    ) -> SqlResult<bool> {
        let mut wanted = vec![false; schema.columns.len()];
        wanted[c] = true;
        let columns = wanted
            .contains(&false)
            .then(|| Columns::new(schema.id, wanted.clone()));
        let decoder = RowDecoder::new(schema);
        let first_err = FirstError::new();
        let any_changed = std::sync::atomic::AtomicBool::new(false);
        let start = row_prefix(schema.id);
        let end_key = next_prefix(&start);
        self.fold_keyed_range_until(
            (Some(start), end_key),
            None,
            columns.as_ref(),
            5,
            || {
                (
                    row_not_loaded(schema.id, schema.columns.len()),
                    Vec::new(),
                    Vec::new(),
                )
            },
            |(row, old_buf, new_buf), key, raw| {
                if any_changed.load(std::sync::atomic::Ordering::Relaxed)
                    || first_err.has_earlier(key)
                {
                    return Ok(false);
                }
                decoder.decode_into_mask(raw, &wanted, c + 1, row)?;
                match coerce_column_value(row[c].clone(), col) {
                    Ok(new_val) => {
                        if !encoded_value_eq(&row[c], &new_val, old_buf, new_buf) {
                            any_changed.store(true, std::sync::atomic::Ordering::Relaxed);
                            return Ok(false);
                        }
                    }
                    Err(e) => {
                        first_err.record(key, e);
                        return Ok(false);
                    }
                }
                Ok(true)
            },
        )?;
        self.interrupt.check()?;
        if any_changed.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(true);
        }
        first_err.into_result()?;
        Ok(false)
    }

    #[allow(clippy::too_many_arguments)]
    fn change_column_type(
        &self,
        wb: &mut WriteBatch,
        schema: &mut TableSchema,
        c: usize,
        mut col: ColumnDef,
        using: Option<&Expr>,
        params: &[Value],
    ) -> SqlResult<()> {
        let relation = (column_bindings(schema, &schema.name), column_types(schema));
        if let Some(expr) = using {
            self.check_names(expr, &relation)?;
        }
        let (names, types) = relation;
        let none = CteMap::new();
        let using = using
            .map(|expr| self.resolve_expr(expr, &names, &types, &none))
            .transpose()?;
        // Its values may have another order.
        let is_other_enum = col.type_display != schema.columns[c].type_display;
        let is_other_type = is_other_enum || col.data_type != schema.columns[c].data_type;
        let old_name = schema.columns[c].name.clone();
        let has_table_col = schema.col_index(&schema.name).is_some();
        let expr_idx_uses_col = is_other_type
            && schema.indexes.iter().any(|idx| {
                idx.expressions.iter().any(|e| {
                    expr_uses_column_or_row(
                        e,
                        &schema.schema,
                        &schema.name,
                        has_table_col,
                        &old_name,
                    )
                })
            });

        if !force_scan_on_ddl()
            && using.is_none()
            && col.generated_expr.is_none()
            && schema.columns[c].generated_expr.is_none()
            && !expr_idx_uses_col
        {
            if is_identity_widening(&schema.columns[c], &col) {
                let mut next_col = col.clone();
                if !coerce_missing_for_type(&mut next_col, false) {
                    let mut next = schema.clone();
                    let (schema_changed, rules) =
                        self.apply_column_type_metadata(&mut next, c, next_col, is_other_type)?;
                    if !schema_changed && !rules.affects_column(&next, c, &old_name) {
                        if is_other_type {
                            self.drop_column_stats(wb, schema.id, &old_name)?;
                        }
                        self.record_table_range(schema.id);
                        *schema = next;
                        return Ok(());
                    }
                }
            } else if can_stream_validate_type(&schema.columns[c], &col) {
                let mut next_col = col.clone();
                if !coerce_missing_for_type(&mut next_col, false) {
                    let rows_changed = self.stream_validate_column_type(schema, c, &next_col)?;
                    if !rows_changed {
                        let mut next = schema.clone();
                        let (schema_changed, rules) =
                            self.apply_column_type_metadata(&mut next, c, next_col, is_other_type)?;
                        if !schema_changed && !rules.affects_column(&next, c, &old_name) {
                            if is_other_type {
                                self.drop_column_stats(wb, schema.id, &old_name)?;
                            }
                            *schema = next;
                            return Ok(());
                        }
                    }
                }
            }
        }

        let mut rows = self.table_rows(schema)?;
        let mut changed = false;
        for (_, row) in &mut rows {
            let new = match using.as_deref() {
                Some(expr) => {
                    let env = RowEnv {
                        col_names: &names,
                        values: row,
                        types: &types,
                        params,
                        active_branch: &self.branch,
                        outer: &[],
                    };
                    if contains_subquery(expr) {
                        self.eval_expr_full(expr, &env, &none)?
                    } else {
                        eval_expr(expr, &env)?
                    }
                }
                None => row[c].clone(),
            };
            let new = [coerce_column_value(new, &col)?];
            changed |= is_other_enum || encode_row(&new) != encode_row(&row[c..=c]);
            let [new] = new;
            row[c] = new;
        }
        changed |= coerce_missing_for_type(&mut col, using.is_some());
        let is_generated = col.generated_expr.is_some();
        let (schema_changed, rules) =
            self.apply_column_type_metadata(schema, c, col, is_other_type)?;
        if rows.is_empty() {
            schema.clear_missing_defaults();
        }
        changed |= schema_changed;
        let invalidate_stats = is_other_type || using.is_some() || is_generated;
        if !changed && !rules.affects_column(schema, c, &old_name) {
            if invalidate_stats {
                self.drop_column_stats(wb, schema.id, &old_name)?;
            }
            return Ok(());
        }
        for (_, row) in &mut rows {
            rules.apply(self, schema, None, row)?;
        }
        if !changed && !is_generated {
            if invalidate_stats {
                self.drop_column_stats(wb, schema.id, &old_name)?;
            }
            return Ok(());
        }
        let validated_checks: Vec<(usize, Expr)> = schema
            .check_constraints
            .iter()
            .enumerate()
            .filter(|&(i, _)| schema.check_is_validated(i))
            .map(|(i, e)| (i, e.clone()))
            .collect();
        let validated_exprs: Vec<Expr> = validated_checks.iter().map(|(_, e)| e.clone()).collect();
        for (_, row) in &rows {
            for (i, col) in schema.columns.iter().enumerate() {
                if !col.nullable && row[i].is_null() {
                    return Err(SqlError::not_null_violation(schema, &col.name, row));
                }
            }
            if let Some(first) = failed_check(self, schema, &validated_exprs, row, params)? {
                let mut name = schema.check_constraint_name(validated_checks[first].0);
                for (orig_idx, check) in validated_checks.iter().skip(first + 1) {
                    let other = schema.check_constraint_name(*orig_idx);
                    if other < name
                        && failed_check(self, schema, std::slice::from_ref(check), row, params)?
                            .is_some()
                    {
                        name = other;
                    }
                }
                return Err(SqlError::check_violation(schema, &name, row));
            }
        }
        schema.clear_missing_defaults();
        if invalidate_stats {
            self.drop_column_stats(wb, schema.id, &old_name)?;
        }
        self.rewrite_rows(wb, schema, rows, false).map(drop)
    }

    pub(super) fn load_stats_with_batch(
        &self,
        wb: &WriteBatch,
        table_id: u32,
    ) -> SqlResult<Option<crate::stats::TableStats>> {
        let key = crate::catalog::table_stats_key(table_id);
        for op in wb.ops().iter().rev() {
            match op {
                KvOp::Put { key: k, value } if *k == key => {
                    return Ok(Some(crate::catalog::from_json(value)?));
                }
                KvOp::Delete { key: k } if *k == key => return Ok(None),
                KvOp::DeleteRange { start, end }
                    if key.as_slice() >= start.as_slice() && key.as_slice() < end.as_slice() =>
                {
                    return Ok(None);
                }
                _ => {}
            }
        }
        self.with_view(|v| crate::stats::load_table_stats(v, table_id))
    }

    fn drop_column_stats(
        &self,
        wb: &mut WriteBatch,
        table_id: u32,
        col_name: &str,
    ) -> SqlResult<()> {
        if let Some(mut stats) = self.load_stats_with_batch(wb, table_id)? {
            let before_len = stats.columns.len();
            stats
                .columns
                .retain(|col| !col.column_name.eq_ignore_ascii_case(col_name));
            if stats.columns.len() != before_len {
                crate::stats::save_table_stats_to_batch(wb, table_id, &stats)?;
            }
        }
        Ok(())
    }

    /// The foreign keys from and to the columns `retyped` must still fit their types, and all of
    /// the table must fit its rows if those changed. `wb` is not committed yet.
    fn recheck_foreign_keys(
        &self,
        wb: &WriteBatch,
        effects: &mut Effects,
        schema: &TableSchema,
        (retyped, has_other_rows): (&[&str], bool),
    ) -> SqlResult<()> {
        let is_retyped = |c: &str| retyped.iter().any(|name| name.eq_ignore_ascii_case(c));
        self.with_view(|v| {
            let mut ov = OverlayView::new(v);
            ov.apply_batch(wb);
            let mut children = tables_referencing(&ov, schema)?;
            if children.iter().all(|t| t.id != schema.id) {
                children.push(schema.clone());
            }
            for child in children {
                let is_own = child.id == schema.id;
                for fk in &child.foreign_keys {
                    let is_here = fk.references(schema);
                    let is_from =
                        is_own && (fk.columns.iter()).any(|&c| is_retyped(&child.columns[c].name));
                    let is_to = is_here
                        && match fk.ref_columns.is_empty() {
                            true => (schema.primary_key.iter())
                                .any(|&c| is_retyped(&schema.columns[c].name)),
                            false => fk.ref_columns.iter().any(|c| is_retyped(c)),
                        };
                    if !is_from && !is_to {
                        continue;
                    }
                    if is_own && !is_here {
                        let parent = load_table_in_schema(&ov, &fk.ref_schema, &fk.ref_table)?
                            .ok_or_else(|| SqlError::undefined_table(&fk.ref_table))?;
                        self.check_key_types(&child, fk, &parent)?;
                    } else {
                        self.check_key_types(&child, fk, schema)?;
                    }
                }
                if has_other_rows {
                    let mut validated_child = child;
                    validated_child.foreign_keys.retain(|fk| fk.validated);
                    if !validated_child.foreign_keys.is_empty() {
                        let rows = (ov.kv_scan_prefix(&row_prefix(validated_child.id))?.iter())
                            .map(|(_, raw)| validated_child.decode_row(raw))
                            .collect::<Result<Vec<_>, _>>()?;
                        check_references(&ov, effects, &validated_child, &rows, &self.interrupt)?;
                        if !is_own {
                            effects.scanned.push(validated_child.id);
                        }
                    }
                }
            }
            Ok(())
        })
    }

    /// Whether the columns of a foreign key can be compared with those that it references.
    fn check_key_types(
        &self,
        child: &TableSchema,
        fk: &ForeignKeyConstraint,
        parent: &TableSchema,
    ) -> SqlResult<()> {
        let ref_columns = referenced_columns(fk, parent)?;
        for (&c, &r) in fk.columns.iter().zip(&ref_columns) {
            let (from, to) = (&child.columns[c], &parent.columns[r]);
            let custom =
                |col: &ColumnDef| self.enum_type(col.type_display.as_ref(), &col.data_type);
            let types = (custom(from)?, custom(to)?);
            let fits = match &types {
                (None, None) => crate::typing::can_reference(&from.data_type, &to.data_type),
                (Some(from), Some(to)) => from.is_same(to),
                _ => false,
            };
            if fits {
                continue;
            }
            let shown = |ty: Option<EnumType>, col: &ColumnDef| {
                ty.map_or_else(|| col.data_type.pg_display_name(), |ty| ty.display_name())
            };
            return Err(SqlError::Pg {
                code: "42804",
                message: format!(
                    "foreign key constraint \"{}\" cannot be implemented",
                    fk.constraint_name(&child.name)
                ),
            }
            .with_detail(format!(
                "Key columns \"{}\" of the referencing table and \"{}\" of the referenced table are \
                 of incompatible types: {} and {}.",
                from.name,
                to.name,
                shown(types.0, from),
                shown(types.1, to)
            )));
        }
        Ok(())
    }

    // ---- Indexes ----

    pub(super) fn exec_create_index(&mut self, ci: &CreateIndexStmt) -> SqlResult<QueryResult> {
        let mut schema = self.require_table(ci.schema.as_deref(), &ci.table)?;
        let name = if ci.name.is_empty() {
            let mut columns = match ci.columns.as_slice() {
                [] => vec!["expr".to_string()],
                cols => cols.to_vec(),
            };
            columns.extend_from_slice(&ci.include);
            let base = format!("{}_{}_idx", schema.name, columns.join("_"));
            let mut name = base.clone();
            let mut n = 0;
            while self.relation_exists(&schema.schema, &name)? {
                n += 1;
                name = format!("{base}{n}");
            }
            name
        } else {
            ci.name.clone()
        };
        if ci.if_not_exists && self.relation_exists(&schema.schema, &name)? {
            return Ok(QueryResult::empty("CREATE INDEX"));
        }
        self.keep_out_writers(schema.id, ci.concurrently && self.tx.is_none())?;
        let columns = column_positions(&schema.columns, &ci.columns, SqlError::undefined_column)?;
        if ci.method == IndexMethod::Bm25
            && (columns.iter()).any(|&c| schema.columns[c].data_type == DataType::TsVector)
        {
            return Err(SqlError::feature_not_supported(
                "bm25 indexes cover text columns; use a gin index for tsvector",
            ));
        }
        if ci.unique && ci.method_name() != "btree" {
            return Err(SqlError::feature_not_supported(format!(
                "access method \"{}\" does not support unique indexes",
                ci.method_name()
            )));
        }
        // Between expressions, a column is one, too.
        let plain = ci.expressions.iter().filter_map(|e| match e {
            Expr::Identifier(name) => schema.col_index(name),
            _ => None,
        });
        let key: Vec<usize> = columns.iter().copied().chain(plain).collect();
        let include_columns = included_columns(
            &schema.columns,
            &key,
            &ci.include,
            SqlError::undefined_column,
        )?;
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("CREATE INDEX {name}"));
        let mut idx = IndexSchema {
            comment: None,
            id: self.alloc_object_id(&mut wb, schema.next_index_id())?,
            name,
            columns,
            unique: ci.unique,
            method: ci.method,
            expressions: ci.expressions.clone(),
            expression_types: Vec::new(),
            where_clause: ci.where_clause.clone(),
            finds_rows: ci.where_clause.is_some(),
            metric: ci.metric,
            text_expression: ci.method == IndexMethod::Gin
                && ci.expressions.first().is_some_and(gives_text_vector),
            access_method: ci.access_method.clone(),
            operator_classes: ci.operator_classes.clone(),
            trigram_keys: Vec::new(),
            include_columns,
            nulls_not_distinct: ci.nulls_not_distinct,
            deferrable: false,
            initially_deferred: false,
        };
        for e in idx.expressions.iter_mut().chain(&mut idx.where_clause) {
            self.qualify_query_types(e, true)?;
        }
        let types = self.check_index_exprs(&schema, &idx)?;
        if idx.method == IndexMethod::Gin {
            idx.text_expression |= types.first() == Some(&Some(DataType::TsVector));
        }
        idx.expression_types = types;
        for e in idx.expressions.iter_mut().chain(&mut idx.where_clause) {
            self.settle_expr(&schema, e)?;
        }
        self.check_index_types(&schema, &idx)?;
        idx.trigram_keys = self.trigram_positions(&schema, &idx);
        if idx.method_name() == "rum" && !schema.is_text_index(&idx) {
            let column = idx
                .columns
                .first()
                .map(|&c| schema.columns[c].data_type.clone());
            return Err(match column {
                Some(ty) => no_operator_class(&ty, "rum"),
                None => SqlError::feature_not_supported("rum indexes only cover tsvector values"),
            });
        }
        let mut effects = Effects::redefining(&schema);
        if index_entries::is_simple(&schema, &idx) && self.use_parallel_index(&schema)? {
            let forgotten = self.start_index(&mut wb, &schema, &idx)?;
            self.add_index_entries(&mut wb, &schema, &idx)?;
            schema.indexes.push(idx);
            effects.all_changes_distinct = forgotten.is_empty() && self.has_clean_tx();
        } else if idx.method == IndexMethod::Hnsw && !hnsw_force_row_by_row() {
            let forgotten = self.start_index(&mut wb, &schema, &idx)?;
            self.build_hnsw_index(&mut wb, &schema, &idx)?;
            schema.indexes.push(idx);
            effects.all_changes_distinct = forgotten.is_empty() && self.has_clean_tx();
        } else {
            let rows = self.table_rows(&schema)?;
            self.build_index(&mut wb, &mut schema, idx, &rows)?;
        }
        save_table_to_batch(&mut wb, &schema)?;
        self.commit_or_stage(wb, effects)?;
        Ok(QueryResult::empty("CREATE INDEX"))
    }

    pub(super) fn exec_drop_index(
        &mut self,
        schema: Option<&str>,
        name: &str,
        if_exists: bool,
        concurrently: bool,
    ) -> SqlResult<QueryResult> {
        let tables = self.tables_with_index_indexed(name)?;
        let found = (self.schemas_of(schema).into_iter())
            .find_map(|s| (tables.iter()).find(|t| t.schema.eq_ignore_ascii_case(&s)));
        let Some(before) = found else {
            self.missing_relation("index", schema, name, if_exists)?;
            return Ok(QueryResult::empty("DROP INDEX"));
        };
        let constraints = before.unique_constraints.len();
        let is_pk = !before.primary_key.is_empty()
            && before
                .primary_key_constraint_name()
                .eq_ignore_ascii_case(name);
        if is_pk
            || (0..constraints).any(|i| before.unique_constraint_name(i).eq_ignore_ascii_case(name))
        {
            return Err(SqlError::Pg {
                code: "2BP01",
                message: format!(
                    "cannot drop index \"{name}\" because constraint \"{name}\" on table \"{}\" requires it (use ALTER TABLE ... DROP CONSTRAINT)",
                    before.name
                ),
            });
        }
        self.keep_out_writers(before.id, concurrently && self.tx.is_none())?;
        let mut schema = before.clone();
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("DROP INDEX {name}"));
        let (gone, kept) = (std::mem::take(&mut schema.indexes).into_iter())
            .partition(|i| i.name.eq_ignore_ascii_case(name));
        let gone: Vec<IndexSchema> = gone;
        schema.indexes = kept;
        for idx in gone {
            self.with_view(|v| delete_index_entries_for_method(v, &mut wb, schema.id, &idx))?;
        }
        let what = format!("index {}", pg_quote_ident(name));
        let mut dropped_fks = Vec::new();
        self.drop_stale_references(
            &mut wb,
            before,
            &mut schema,
            false,
            &what,
            &what,
            &mut dropped_fks,
        )?;
        save_table_to_batch(&mut wb, &schema)?;
        self.commit_or_stage(wb, Effects::redefining(&schema))?;
        Ok(QueryResult::empty("DROP INDEX"))
    }

    /// `ALTER TABLE ... RENAME TO` also renames sequences and indexes.
    fn rename_other(
        &mut self,
        schema: Option<&str>,
        name: &str,
        new: &str,
    ) -> SqlResult<QueryResult> {
        if self.lookup_sequence(schema, name)?.is_some() {
            let action = AlterSequenceAction::Rename(new.to_string());
            self.exec_alter_sequence(schema, name, false, &action)?;
        } else if !self.rename_index(schema, name, new)? {
            return Err(SqlError::undefined_table(name));
        }
        Ok(QueryResult::empty("ALTER TABLE"))
    }

    pub(super) fn exec_rename_index(
        &mut self,
        schema: Option<&str>,
        name: &str,
        if_exists: bool,
        new: &str,
    ) -> SqlResult<QueryResult> {
        if !self.rename_index(schema, name, new)? {
            for s in self.schemas_of(schema) {
                if self.relation_exists(&s, name)? {
                    return Err(SqlError::Pg {
                        code: "42809",
                        message: format!("\"{name}\" is not an index"),
                    });
                }
            }
            if !if_exists {
                return Err(SqlError::undefined_table(name));
            }
        }
        Ok(QueryResult::empty("ALTER INDEX"))
    }

    /// Rename an index, and with it the primary key or unique constraint that it belongs to. `false`
    /// if there is none with this name.
    fn rename_index(&mut self, schema: Option<&str>, name: &str, new: &str) -> SqlResult<bool> {
        let tables = self.with_view(|v| tables_with_index_or_key(v, name))?;
        let found = (self.schemas_of(schema).iter())
            .find_map(|s| (tables.iter()).find(|t| t.schema.eq_ignore_ascii_case(s)));
        let Some(mut table) = found.cloned() else {
            return Ok(false);
        };
        table.fill_names();
        let is_it = |n: &str| n.eq_ignore_ascii_case(name);
        let is_key = table.is_primary_key_named(name);
        let is_constraint = is_key || table.unique_names.iter().any(|n| is_it(n));
        // Only its case may change.
        let is_same = is_it(new) && !table.constraint_names().iter().any(|n| n == new);
        if !is_same {
            let users = self.with_view(|v| tables_with_index_or_key(v, new))?;
            if (users.iter()).any(|t| t.schema.eq_ignore_ascii_case(&table.schema))
                || self.relation_exists(&table.schema, new)?
            {
                return Err(SqlError::duplicate_table(new));
            }
            let mut names = table.constraint_names().into_iter();
            if is_constraint && names.any(|n| n.eq_ignore_ascii_case(new)) {
                return Err(SqlError::duplicate_constraint(new, &table.name));
            }
        }
        if is_key {
            table.pk_name = Some(new.to_string());
        }
        let indexes = table.indexes.iter_mut().map(|i| &mut i.name);
        for n in indexes.chain(&mut table.unique_names).filter(|n| is_it(n)) {
            *n = new.to_string();
        }
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("ALTER INDEX {name}"));
        save_table_to_batch(&mut wb, &table)?;
        self.commit_or_stage(wb, Effects::redefining(&table))?;
        Ok(true)
    }

    pub(super) fn exec_reindex(
        &mut self,
        target: &ReindexTarget,
        concurrently: bool,
        verbose: bool,
    ) -> SqlResult<QueryResult> {
        if concurrently {
            self.reject_in_transaction("REINDEX CONCURRENTLY")?;
        }
        match target {
            ReindexTarget::Index { schema, name } => {
                let tables = self.with_view(|v| tables_with_index_or_key(v, name))?;
                let mut found = None;
                for s in self.schemas_of(schema.as_deref()) {
                    if let Some(t) = tables.iter().find(|t| t.schema.eq_ignore_ascii_case(&s)) {
                        found = Some(t.clone());
                        break;
                    }
                    if self.relation_kind_indexed(&s, name)?.is_some() {
                        return Err(SqlError::Pg {
                            code: "42809",
                            message: format!("\"{name}\" is not an index"),
                        });
                    }
                }
                let Some(table) = found else {
                    return Err(undefined_object("42704", "index", name));
                };
                self.check_reindex_owner("index", name)?;
                self.keep_out_writers(table.id, concurrently)?;
                if let Some(idx) = table
                    .indexes
                    .iter()
                    .find(|i| i.name.eq_ignore_ascii_case(name))
                {
                    let mut wb = WriteBatch::new(&self.branch)
                        .with_message(format!("REINDEX INDEX {}", idx.name));
                    let effects = Effects {
                        scanned: vec![table.id],
                        catalog: vec![table.catalog_key()],
                        ..Effects::default()
                    };
                    self.reindex_table_indexes(&mut wb, &table, &[idx])?;
                    if !wb.is_empty() {
                        self.commit_or_stage(wb, effects)?;
                    }
                    if verbose {
                        self.emit_reindex_verbose(&table.schema, &idx.name);
                    }
                } else if verbose {
                    self.emit_reindex_verbose(&table.schema, &table.primary_key_constraint_name());
                }
                Ok(QueryResult::empty("REINDEX"))
            }
            ReindexTarget::Table { schema, name } => {
                let mut found = None;
                for s in self.schemas_of(schema.as_deref()) {
                    if let Some(t) = self.with_view(|v| load_table_in_schema(v, &s, name))? {
                        found = Some(t);
                        break;
                    }
                    let is_other = self.with_view(|v| {
                        if relation_kind(v, &s, name)?.is_some() {
                            return Ok(true);
                        }
                        Ok(tables_with_index_or_key(v, name)?
                            .iter()
                            .any(|t| t.schema.eq_ignore_ascii_case(&s)))
                    })?;
                    if is_other {
                        return Err(SqlError::Pg {
                            code: "42809",
                            message: format!("\"{name}\" is not a table or materialized view"),
                        });
                    }
                }
                let Some(table) = found else {
                    return Err(SqlError::undefined_table(name));
                };
                let kind = if table.is_matview() {
                    "materialized view"
                } else {
                    "table"
                };
                self.check_reindex_owner(kind, &table.name)?;
                let mut tables = vec![table];
                let msg = format!("REINDEX TABLE {}", tables[0].name);
                self.reindex_tables(&mut tables, &msg, concurrently, verbose)?;
                Ok(QueryResult::empty("REINDEX"))
            }
            ReindexTarget::Schema(schema_name) => {
                let schema = schema_name.to_ascii_lowercase();
                let is_builtin = schema == "pg_catalog" || schema == "information_schema";
                if !is_builtin && self.with_view(|v| Ok(load_schema(v, &schema)?.is_none()))? {
                    return Err(undefined_schema(&schema));
                }
                self.check_reindex_owner("schema", schema_name)?;
                let mut tables = self.with_view(|v| tables_in_schema(v, &schema))?;
                let msg = format!("REINDEX SCHEMA {schema}");
                self.reindex_tables(&mut tables, &msg, concurrently, verbose)?;
                Ok(QueryResult::empty("REINDEX"))
            }
            ReindexTarget::Database(db_name) => {
                if !db_name.eq_ignore_ascii_case(&self.database) {
                    let lower = db_name.to_ascii_lowercase();
                    let exists =
                        self.with_root_view(|rv| Ok(load_database(rv, &lower)?.is_some()))?;
                    if exists {
                        return Err(SqlError::feature_not_supported(
                            "can only reindex the currently open database",
                        ));
                    }
                    return Err(SqlError::Pg {
                        code: "3D000",
                        message: format!("database \"{db_name}\" does not exist"),
                    });
                }
                self.check_reindex_owner("database", db_name)?;
                let mut tables = self.with_view(|v| list_tables(v))?;
                let msg = format!("REINDEX DATABASE {}", self.database);
                self.reindex_tables(&mut tables, &msg, concurrently, verbose)?;
                Ok(QueryResult::empty("REINDEX"))
            }
        }
    }

    fn check_reindex_owner(&self, kind: &str, name: &str) -> SqlResult<()> {
        if self.is_superuser() {
            return Ok(());
        }
        Err(SqlError::Pg {
            code: "42501",
            message: format!("must be owner of {kind} \"{name}\""),
        })
    }

    fn emit_reindex_verbose(&self, schema: &str, index_name: &str) {
        self.add_notice(Notice {
            severity: Severity::Info,
            code: "00000",
            message: format!("index \"{schema}.{index_name}\" was reindexed"),
            fields: ErrorFields::default(),
        });
    }

    fn reindex_tables(
        &mut self,
        tables: &mut [TableSchema],
        message: &str,
        concurrently: bool,
        verbose: bool,
    ) -> SqlResult<()> {
        tables.sort_by_key(|t| t.id);
        for table in tables.iter() {
            self.keep_out_writers(table.id, concurrently)?;
        }
        let mut wb = WriteBatch::new(&self.branch).with_message(message);
        let mut effects = Effects::default();
        for table in tables.iter() {
            if table.indexes.is_empty() {
                continue;
            }
            effects.scanned.push(table.id);
            effects.catalog.push(table.catalog_key());
            let refs: Vec<&IndexSchema> = table.indexes.iter().collect();
            self.reindex_table_indexes(&mut wb, table, &refs)?;
        }
        if !wb.is_empty() {
            self.commit_or_stage(wb, effects)?;
        }
        if verbose {
            for table in tables.iter() {
                if table.has_pk_row_key() {
                    self.emit_reindex_verbose(&table.schema, &table.primary_key_constraint_name());
                }
                for idx in &table.indexes {
                    self.emit_reindex_verbose(&table.schema, &idx.name);
                }
            }
        }
        Ok(())
    }

    /// Clear and rebuild the given indexes of `table` into `wb`.
    fn reindex_table_indexes(
        &self,
        wb: &mut WriteBatch,
        table: &TableSchema,
        indexes: &[&IndexSchema],
    ) -> SqlResult<()> {
        if indexes.is_empty() {
            return Ok(());
        }
        let use_parallel = self.use_parallel_index(table)?;
        let mut fallback: Vec<&IndexSchema> = Vec::new();
        for &idx in indexes {
            if index_entries::is_simple(table, idx) && use_parallel {
                self.with_view(|v| delete_index_entries_for_method(v, wb, table.id, idx))?;
                let reject_nulls = table.pk_index_id == Some(idx.id);
                self.add_index_entries_checked(wb, table, idx, reject_nulls)?;
            } else if idx.method == IndexMethod::Hnsw && !hnsw_force_row_by_row() {
                self.with_view(|v| delete_index_entries_for_method(v, wb, table.id, idx))?;
                self.build_hnsw_index(wb, table, idx)?;
            } else {
                fallback.push(idx);
            }
        }
        if !fallback.is_empty() {
            let rows = self.table_rows(table)?;
            for idx in fallback {
                let mut cleared = WriteBatch::new(&self.branch);
                self.with_view(|v| {
                    delete_index_entries_for_method(v, &mut cleared, table.id, idx)
                })?;
                copy_ops(&cleared, wb);
                self.populate_index_entries(wb, &cleared, table, idx, &rows)?;
            }
        }
        Ok(())
    }

    // ---- Views and types ----

    /// Fails if a new view would read itself, maybe through other views. PostgreSQL does so when
    /// the view is used, with the same error.
    pub(super) fn check_view_cycle(
        &self,
        schema: &str,
        name: &str,
        query: &Query,
    ) -> SqlResult<()> {
        let new = view_catalog_key_in_schema(schema, name);
        let mut seen = HashSet::new();
        let mut names = relations_in(query);
        while let Some((s, n)) = names.pop() {
            self.interrupt.check()?;
            let s = s.as_deref();
            if self.resolve_table_cached(s, &n)?.is_some() || self.catalog_columns(s, &n)?.is_some()
            {
                continue;
            }
            let is_new = match self.find_view(s, &n)? {
                Some(view) => {
                    let key = view_catalog_key_in_schema(&view.schema, &view.name);
                    let is_new = key == new;
                    if !is_new && seen.insert(key) {
                        names.extend(relations_in(&view.query));
                    }
                    is_new
                }
                None if self.lookup_sequence(s, &n)?.is_some() => false,
                // Another view can still have the name of one that was dropped.
                None => {
                    let schemas = self.schemas_of(s);
                    (schemas.iter()).any(|s| view_catalog_key_in_schema(s, &n) == new)
                }
            };
            if is_new {
                return Err(SqlError::Pg {
                    code: "42P17",
                    message: format!(
                        "infinite recursion detected in rules for relation \"{name}\""
                    ),
                });
            }
        }
        Ok(())
    }

    pub(super) fn exec_alter_enum(
        &mut self,
        schema: Option<&str>,
        name: &str,
        action: &AlterEnumAction,
    ) -> SqlResult<QueryResult> {
        let Some(mut ty) = self.lookup_enum(schema, name)? else {
            return Err(match self.lookup_composite(schema, name)? {
                Some(ty) if let AlterEnumAction::Rename(new) = action => {
                    self.run_atomic_stmt("ALTER TYPE", |sess| sess.rename_composite(&ty, new))?;
                    return Ok(QueryResult::empty("ALTER TYPE"));
                }
                Some(_) => SqlError::feature_not_supported("ALTER TYPE of a composite type"),
                None => undefined_type(name),
            });
        };
        let key = enum_catalog_key_in_schema(&ty.schema, &ty.name);
        let message = format!("ALTER TYPE {name}");
        let duplicate = |label: &str| SqlError::Pg {
            code: "42710",
            message: format!("enum label \"{label}\" already exists"),
        };
        let position = |ty: &EnumSchema, label: &String| {
            (ty.variants.iter().position(|v| v == label)).ok_or_else(|| SqlError::Pg {
                code: "22023",
                message: format!("\"{label}\" is not an existing enum label"),
            })
        };
        match action {
            AlterEnumAction::Nothing => {}
            AlterEnumAction::AddValue {
                value,
                if_not_exists,
                position: at,
            } => {
                check_new_label(value)?;
                if ty.variants.contains(value) {
                    if !if_not_exists {
                        return Err(duplicate(value));
                    }
                } else {
                    let at = match at {
                        None => ty.variants.len(),
                        Some(EnumPosition::Before(label)) => position(&ty, label)?,
                        Some(EnumPosition::After(label)) => position(&ty, label)? + 1,
                    };
                    ty.variants.insert(at, value.clone());
                    self.run_atomic_stmt(&message, |sess| {
                        let mut wb = WriteBatch::new(&sess.branch).with_message(&message);
                        wb.put(key.clone(), to_json(&ty)?);
                        sess.commit_or_stage(wb, Effects::changing_type())?;
                        sess.refresh_enum_order(&ty)
                    })?;
                }
            }
            AlterEnumAction::RenameValue { from, to } => {
                check_new_label(to)?;
                position(&ty, from)?;
                if ty.variants.contains(to) {
                    return Err(duplicate(to));
                }
                self.run_atomic_stmt(&message, |sess| sess.rename_enum_label(&ty, from, to))?;
            }
            AlterEnumAction::Rename(name) => {
                self.run_atomic_stmt(&message, |sess| sess.rename_enum(&ty, name))?;
            }
        }
        Ok(QueryResult::empty("ALTER TYPE"))
    }

    /// Bring the order of a changed enum to the expressions that tables have about it.
    fn refresh_enum_order(&mut self, ty: &EnumSchema) -> SqlResult<()> {
        for mut table in self.tables_with_type(&TypePart::Enum(ty))? {
            let before = to_json(&table)?;
            self.order_enums_in(&mut table)?;
            if to_json(&table)? != before {
                let mut wb = WriteBatch::new(&self.branch).with_message("ALTER TYPE");
                save_table_to_batch(&mut wb, &table)?;
                self.commit_or_stage(wb, Effects::redefining(&table))?;
            }
        }
        Ok(())
    }

    fn rename_enum_label(&mut self, ty: &EnumSchema, from: &str, to: &str) -> SqlResult<()> {
        let task = Task::RenameLabel { ty, from, to };
        let mut renamed = ty.clone();
        for label in renamed.variants.iter_mut().filter(|l| *l == from) {
            *label = to.to_string();
        }
        renamed.renames += 1;
        let mut wb = WriteBatch::new(&self.branch).with_message("ALTER TYPE");
        let key = enum_catalog_key_in_schema(&ty.schema, &ty.name);
        wb.put(key, to_json(&renamed)?);
        for mut view in self.with_view(|v| list_views(v))? {
            let before = to_json(&view)?;
            self.walk_query(&mut view.query, task)?;
            let after = to_json(&view)?;
            if after != before {
                wb.put(view_catalog_key_in_schema(&view.schema, &view.name), after);
            }
        }
        for f in self.with_view(|v| list_functions(v))? {
            let mut changed = f.clone();
            self.walk_function(&mut changed, task)?;
            replace_function(&mut wb, &f, &changed)?;
        }
        self.commit_or_stage(wb, Effects::changing_type())?;

        for table in self.tables_with_type(&TypePart::Enum(ty))? {
            let mut changed = table.clone();
            self.walk_table(&mut changed, task)?;
            self.order_enums_in(&mut changed)?;
            let mut wb = WriteBatch::new(&self.branch).with_message("ALTER TYPE");
            let types = self.enums_of_table(&table)?;
            if types.iter().flatten().any(|t| t.has_enum(ty)) {
                // Rows hold the labels as text.
                let mut rows = self.table_rows(&table)?;
                for (_, row) in &mut rows {
                    for (value, t) in row.iter_mut().zip(&types) {
                        if let Some(t) = t {
                            t.rename(value, ty, from, to);
                        }
                    }
                }
                changed.clear_missing_defaults();
                self.rewrite_rows(&mut wb, &changed, rows, false)?;
            } else if to_json(&table)? == to_json(&changed)? {
                continue;
            }
            save_table_to_batch(&mut wb, &changed)?;
            self.commit_or_stage(wb, Effects::redefining(&changed))?;
        }
        Ok(())
    }

    fn rename_enum(&mut self, ty: &EnumSchema, name: &str) -> SqlResult<()> {
        self.check_new_type(&ty.schema, name)?;
        let renamed = EnumSchema {
            name: name.to_string(),
            ..ty.clone()
        };
        let key = |ty: &EnumSchema| enum_catalog_key_in_schema(&ty.schema, &ty.name);
        let mut wb = WriteBatch::new(&self.branch).with_message("ALTER TYPE");
        wb.put(key(&renamed), to_json(&renamed)?);
        self.commit_or_stage(wb, Effects::changing_type())?;
        // Until this is done, both names are there.
        self.change_type(&TypeChange {
            ty: TypePart::Enum(ty),
            name: Some(enum_name(&renamed)),
            composite: None,
            dropped: None,
        })?;
        self.drop_type_entry(key(ty), "ALTER TYPE".into())
    }

    pub(super) fn exec_create_enum(
        &mut self,
        schema: Option<&str>,
        name: &str,
        variants: &[String],
    ) -> SqlResult<QueryResult> {
        let mut effects = Effects::default();
        let schema = self.schema_for_new(schema, &mut effects)?;
        self.check_new_type(&schema, name)?;
        for (i, label) in variants.iter().enumerate() {
            check_new_label(label)?;
            if variants[..i].contains(label) {
                return Err(SqlError::Pg {
                    code: "23505",
                    message: "duplicate key value violates unique constraint \"pg_enum_typid_label_index\""
                        .into(),
                });
            }
        }
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("CREATE TYPE {name}"));
        let ty = EnumSchema {
            comment: None,
            schema: schema.clone(),
            name: name.to_string(),
            variants: variants.to_vec(),
            renames: 0,
        };
        wb.put(enum_catalog_key_in_schema(&schema, name), to_json(&ty)?);
        self.commit_or_stage(wb, effects)?;
        Ok(QueryResult::empty("CREATE TYPE"))
    }

    pub(super) fn exec_drop_type(
        &mut self,
        schema: Option<&str>,
        name: &str,
        if_exists: bool,
        cascade: bool,
    ) -> SqlResult<QueryResult> {
        let done = || Ok(QueryResult::empty("DROP TYPE"));
        let Some(ty) = self.lookup_enum(schema, name)? else {
            if let Some(ty) = self.lookup_composite(schema, name)? {
                self.drop_composite(&ty, cascade)?;
                return done();
            }
            if let Some(dom) = self.lookup_domain(schema, name)? {
                self.drop_domain(&dom, cascade)?;
                return done();
            }
            if if_exists {
                return done();
            }
            return Err(undefined_type(name));
        };
        let key = enum_catalog_key_in_schema(&ty.schema, &ty.name);
        self.drop_type(TypePart::Enum(&ty), key, cascade)?;
        done()
    }

    /// The columns or expressions of a new index that it holds the trigrams of.
    fn trigram_positions(&self, schema: &TableSchema, idx: &IndexSchema) -> Vec<u8> {
        // Nothing can search for an unknown function either.
        let is_unknown = |i: usize| {
            let scope = (schema, schema.name.as_str());
            (idx.expressions.get(i))
                .is_some_and(|e| self.qualify_functions(scope, &mut e.clone()).is_err())
        };
        (idx.operator_classes.iter().enumerate())
            .filter(|(i, class)| is_trigram_class(class) && !is_unknown(*i))
            .filter_map(|(i, _)| u8::try_from(i).ok())
            .collect()
    }

    pub(super) fn drop_type_entry(&mut self, key: Vec<u8>, message: String) -> SqlResult<()> {
        let mut wb = WriteBatch::new(&self.branch).with_message(message);
        wb.delete(key);
        self.commit_or_stage(wb, Effects::changing_type())
    }
}

/// Fails if `method`, which is `gist` or `brin`, can't index values of type `ty`.
fn check_default_class(ty: &DataType, method: &str) -> SqlResult<()> {
    let is_known = match method {
        "gist" => matches!(ty, DataType::Spatial(_)),
        _ => !matches!(
            ty,
            DataType::Bool
                | DataType::Jsonb
                | DataType::Array(_)
                | DataType::Vector(_)
                | DataType::TsVector
                | DataType::TsQuery
                | DataType::Composite(_)
        ),
    };
    match is_known {
        true => Ok(()),
        false => Err(no_operator_class(ty, method)),
    }
}

fn no_operator_class(ty: &DataType, method: &str) -> SqlError {
    let ty = ty.pg_display_name();
    SqlError::Pg {
        code: "42704",
        message: format!(
            "data type {ty} has no default operator class for access method \"{method}\""
        ),
    }
    .with_hint(
        "You must specify an operator class for the index or define a default operator class for \
         the data type.",
    )
}

fn next_id(view: &dyn KvView, counter: &[u8]) -> SqlResult<u32> {
    Ok(view.kv_get(counter)?.map_or(1, |b| decode_u64(&b) as u32))
}

pub(super) fn json_error(e: serde_json::Error) -> SqlError {
    SqlError::internal(e.to_string())
}

/// For `DROP`.
pub(super) fn undefined_object(code: &'static str, kind: &str, name: &str) -> SqlError {
    SqlError::Pg {
        code,
        message: format!("{kind} \"{name}\" does not exist"),
    }
}

fn check_new_label(label: &str) -> SqlResult<()> {
    if label.len() <= 63 {
        return Ok(());
    }
    Err(SqlError::Pg {
        code: "42602",
        message: format!("invalid enum label \"{label}\""),
    }
    .with_detail("Labels must be 63 bytes or less."))
}

fn not_generated(schema: &TableSchema, c: usize) -> SqlError {
    SqlError::Pg {
        code: "55000",
        message: format!(
            "column \"{}\" of relation \"{}\" is not a generated column",
            schema.columns[c].name, schema.name
        ),
    }
}

fn not_identity(schema: &TableSchema, c: usize) -> SqlError {
    SqlError::Pg {
        code: "55000",
        message: format!(
            "column \"{}\" of relation \"{}\" is not an identity column",
            schema.columns[c].name, schema.name
        ),
    }
}

/// Some changes are not for identity columns.
fn reject_identity(schema: &TableSchema, c: usize, hint: &str) -> SqlResult<()> {
    if schema.columns[c].identity.is_none() {
        return Ok(());
    }
    let error = SqlError::syntax(format!(
        "column \"{}\" of relation \"{}\" is an identity column",
        schema.columns[c].name, schema.name
    ));
    Err(match hint {
        "" => error,
        hint => error.with_hint(hint),
    })
}

/// `SET DEFAULT` and `DROP DEFAULT` are not for generated columns.
fn reject_generated(schema: &TableSchema, c: usize, what: &str) -> SqlResult<()> {
    if schema.columns[c].generated_expr.is_none() {
        return Ok(());
    }
    Err(SqlError::syntax(format!(
        "column \"{}\" of relation \"{}\" is a generated column",
        schema.columns[c].name, schema.name
    ))
    .with_hint(format!(
        "Use ALTER TABLE ... ALTER COLUMN ... {what} EXPRESSION instead."
    )))
}

/// The elements of a `CREATE SCHEMA`, with those first that others may need.
fn elements_in_order<'a>(name: &str, elements: &'a [Statement]) -> SqlResult<Vec<&'a Statement>> {
    let mut out = Vec::with_capacity(elements.len());
    for element in elements {
        let (order, schema) = match element {
            Statement::CreateSequence { schema, .. } => (0, schema),
            Statement::CreateTable(ct) => (1, &ct.schema),
            Statement::CreateView { schema, .. } => (2, schema),
            Statement::CreateIndex(ci) => (3, &ci.schema),
            Statement::CreateTrigger(ct) => (4, &ct.schema),
            _ => return Err(SqlError::internal("not an element of a schema")),
        };
        if let Some(other) = schema.as_ref().filter(|s| !s.eq_ignore_ascii_case(name)) {
            return Err(SqlError::Pg {
                code: "42P15",
                message: format!(
                    "CREATE specifies a schema ({other}) different from the one being created ({name})"
                ),
            });
        }
        out.push((order, element));
    }
    out.sort_by_key(|(order, _)| *order);
    Ok(out.into_iter().map(|(_, element)| element).collect())
}

fn is_pseudo_record(ty: &DataType) -> bool {
    match ty {
        DataType::Composite(r) => r.is_record(),
        DataType::Array(inner) => is_pseudo_record(inner),
        _ => false,
    }
}

fn undefined_schema(name: &str) -> SqlError {
    SqlError::Pg {
        code: "3F000",
        message: format!("schema \"{name}\" does not exist"),
    }
}

fn multiple_primary_keys(schema: &TableSchema) -> SqlError {
    SqlError::Pg {
        code: "42P16",
        message: format!(
            "multiple primary keys for table \"{}\" are not allowed",
            schema.name
        ),
    }
}

/// `Vec::retain` that keeps the list of names in step.
fn retain_named<T, N>(items: &mut Vec<T>, names: &mut Vec<N>, keep: impl Fn(&T) -> bool) {
    let kept: Vec<bool> = items.iter().map(keep).collect();
    retain_by(items, &kept);
    retain_by(names, &kept);
}

fn retain_by<T>(items: &mut Vec<T>, kept: &[bool]) {
    let mut flags = kept.iter();
    items.retain(|_| flags.next() == Some(&true));
}

/// Call `f` with the parts of every (qualified) identifier in a serialized expression.
pub(super) fn visit_identifiers(node: &mut Json, f: &mut impl FnMut(&mut [Json])) {
    match node {
        Json::Object(map) => {
            for (tag, inner) in map {
                match (tag.as_str(), inner) {
                    ("Identifier", name @ Json::String(_)) => f(std::slice::from_mut(name)),
                    ("CompoundIdent", Json::Array(parts)) => f(parts),
                    (_, inner) => visit_identifiers(inner, f),
                }
            }
        }
        Json::Array(items) => items.iter_mut().for_each(|i| visit_identifiers(i, f)),
        _ => {}
    }
}

pub(super) fn uses_column(expr: &Expr, column: &str) -> bool {
    let mut found = false;
    if let Ok(mut json) = serde_json::to_value(expr) {
        visit_identifiers(&mut json, &mut |parts| {
            let name = parts.last().and_then(Json::as_str);
            found |= name.is_some_and(|c| c.eq_ignore_ascii_case(column));
        });
    }
    found
}

/// Whether `expr` mentions `column` or may depend on it via a whole-row reference or subquery.
pub(super) fn expr_uses_column_or_row(
    expr: &Expr,
    table_schema: &str,
    table_name: &str,
    has_table_col: bool,
    column: &str,
) -> bool {
    match expr {
        Expr::Wildcard | Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
            return true;
        }
        Expr::Identifier(name) => {
            if name.eq_ignore_ascii_case(column)
                || (!has_table_col && name.eq_ignore_ascii_case(table_name))
            {
                return true;
            }
        }
        Expr::CompoundIdent(parts) => {
            if parts
                .last()
                .is_some_and(|n| n.eq_ignore_ascii_case(column) || n == "*")
            {
                return true;
            }
            if parts.len() == 2
                && parts[0].eq_ignore_ascii_case(table_schema)
                && parts[1].eq_ignore_ascii_case(table_name)
            {
                return true;
            }
        }
        _ => {}
    }
    let mut found = false;
    for_each_child(expr, &mut |child| {
        if !found {
            found = expr_uses_column_or_row(child, table_schema, table_name, has_table_col, column);
        }
    });
    found
}

fn expr_calls_pg_typeof(expr: &Expr) -> bool {
    if let Expr::Function { name, .. } = expr
        && name.eq_ignore_ascii_case("pg_typeof")
    {
        return true;
    }
    let mut found = false;
    for_each_child(expr, &mut |child| {
        if !found {
            found = expr_calls_pg_typeof(child);
        }
    });
    found
}

/// Whether `wb` writes or deletes any row key of `table_id` (ignoring catalog/stats entries).
fn batch_touches_table_rows(wb: &WriteBatch, table_id: u32) -> bool {
    let pfx = row_prefix(table_id);
    let pfx_end = next_prefix(&pfx);
    wb.ops().iter().any(|op| match op {
        KvOp::Put { key, .. } | KvOp::Delete { key } => key.starts_with(&pfx),
        KvOp::DeleteRange { start, end } => {
            let starts_before_end = pfx_end.as_deref().is_none_or(|pe| start.as_slice() < pe);
            let ends_after_start = end.as_slice() > pfx.as_slice();
            starts_before_end && ends_after_start
        }
    })
}

/// Follow a new name of a column.
fn rename_in_triggers(schema: &mut TableSchema, old: &str, new: &str) -> SqlResult<()> {
    for trigger in &mut schema.triggers {
        for column in &mut trigger.events.columns {
            if column.eq_ignore_ascii_case(old) {
                *column = new.to_string();
            }
        }
        if let Some(condition) = &mut trigger.condition {
            *condition = with_stack(JSON_STACK, || {
                let mut json = serde_json::to_value(&*condition).map_err(json_error)?;
                visit_identifiers(&mut json, &mut |parts| {
                    if let Some(Json::String(column)) = parts.last_mut()
                        && column.eq_ignore_ascii_case(old)
                    {
                        *column = new.to_string();
                    }
                });
                serde_json::from_value(json).map_err(json_error)
            })??;
        }
    }
    Ok(())
}

/// Change identifiers in the check constraints, index definitions and generated columns of a table.
fn for_each_table_expr(
    schema: &mut TableSchema,
    f: impl FnMut(&mut [Json]) + Send,
) -> SqlResult<()> {
    with_stack(JSON_STACK, || change_table_exprs(schema, f))?
}

fn change_table_exprs(schema: &mut TableSchema, mut f: impl FnMut(&mut [Json])) -> SqlResult<()> {
    let in_indexes = (schema.indexes.iter_mut())
        .flat_map(|i| i.expressions.iter_mut().chain(&mut i.where_clause));
    let generated = (schema.columns.iter_mut()).filter_map(|c| c.generated_expr.as_mut());
    for expr in (schema.check_constraints.iter_mut())
        .chain(in_indexes)
        .chain(generated)
    {
        let mut json = serde_json::to_value(&*expr).map_err(json_error)?;
        visit_identifiers(&mut json, &mut f);
        *expr = serde_json::from_value(json).map_err(json_error)?;
    }
    Ok(())
}

/// Write `table.*` for whole rows in the expressions of a table. Its name alone would mean a column
/// if there is going to be one that is called so.
fn spell_out_rows(schema: &mut TableSchema) {
    fn spell_out(expr: &mut Expr, table: &str) {
        if let Expr::Identifier(name) = expr
            && name.eq_ignore_ascii_case(table)
        {
            *expr = Expr::CompoundIdent(vec![table.to_string(), "*".into()]);
        }
        for_each_child_mut(expr, &mut |e| spell_out(e, table));
    }
    let table = schema.name.clone();
    if schema.col_index(&table).is_none() {
        row_exprs(schema).for_each(|e| spell_out(e, &table));
    }
}
