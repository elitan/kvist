//! `CREATE TYPE name AS (...)`, and what depends on such a type.

use super::columns::enum_name;
use super::ddl::ObjectName;
use super::*;
use crate::composite::{CompositeSchema, RowField, composite_type};
use crate::entry_search::{Ids, tables_where};
use crate::eval::pg_quote_ident;
use crate::pg_catalog::{composite_array_type_oid, composite_type_oid};

/// What uses a composite type.
#[derive(Default)]
struct Users {
    /// Tables with their columns of the type, or of another one that has it in it.
    columns: Vec<(TableSchema, usize)>,
    types: Vec<CompositeSchema>,
    functions: Vec<FunctionSchema>,
    views: Vec<ViewSchema>,
}

impl Session {
    pub(super) fn lookup_composite(
        &self,
        schema: Option<&str>,
        name: &str,
    ) -> SqlResult<Option<CompositeSchema>> {
        self.with_view(|v| {
            for s in self.schemas_of(schema) {
                if let Some(found) = load_composite(v, &s, name)? {
                    return Ok(Some(found));
                }
            }
            Ok(None)
        })
    }

    /// The composite type with a name that may include its schema.
    pub(super) fn find_composite(&self, name: &str) -> SqlResult<Option<RowType>> {
        let found = match name.split_once('.') {
            Some((schema, name)) => self.lookup_composite(Some(schema), name)?,
            None => self.lookup_composite(None, name)?,
        };
        Ok(found.map(RowType::named))
    }

    /// The composite type, or array of one, that has this OID.
    pub fn composite_with_oid(&self, oid: i64) -> SqlResult<Option<DataType>> {
        if !crate::pg_catalog::may_be_composite(oid) {
            return Ok(None);
        }
        let types = self.with_view(|v| list_composites(v))?;
        Ok(types.into_iter().map(RowType::named).find_map(|ty| {
            let is_array = oid == composite_array_type_oid(&ty);
            (is_array || oid == composite_type_oid(&ty)).then(|| composite_type(ty, is_array))
        }))
    }

    /// Find the type that a column or field has, if it is not a built-in one, and write out its
    /// schema.
    pub(super) fn resolve_named_type(
        &self,
        name: &mut Option<String>,
        data_type: &mut DataType,
    ) -> SqlResult<()> {
        let Some(given) = name else { return Ok(()) };
        let (schema, base) = match given.split_once('.') {
            Some((schema, base)) => (Some(schema), base),
            None => (None, given.as_str()),
        };
        if let Some(found) = self.lookup_enum(schema, base)? {
            *name = Some(enum_name(&found));
            return Ok(());
        }
        let Some(found) = self.lookup_composite(schema, base)? else {
            return Err(undefined_type(given));
        };
        *name = Some(found.column_type_name());
        *data_type = composite_type(
            RowType::named(found),
            matches!(data_type, DataType::Array(_)),
        );
        Ok(())
    }

    pub(super) fn exec_create_composite(
        &mut self,
        schema: Option<&str>,
        name: &str,
        fields: &[RowField],
    ) -> SqlResult<QueryResult> {
        let mut effects = Effects::default();
        let schema = self.schema_for_new(schema, &mut effects)?;
        self.check_new_type(&schema, name)?;
        if self.relation_exists(&schema, name)? {
            return Err(SqlError::duplicate_table(name));
        }
        let mut fields = fields.to_vec();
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
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("CREATE TYPE {name}"));
        let ty = CompositeSchema {
            id: self.alloc_object_id(&mut wb, 1)?,
            schema,
            name: name.to_string(),
            fields,
        };
        let key = composite_catalog_key(&ty.schema, name);
        wb.put(key.clone(), to_json(&ty)?);
        effects.catalog.push(key);
        self.commit_or_stage(wb, effects)?;
        Ok(QueryResult::empty("CREATE TYPE"))
    }

    /// Fails if a schema has a type with this name.
    pub(super) fn check_new_type(&self, schema: &str, name: &str) -> SqlResult<()> {
        let is_taken = self.with_view(|v| {
            Ok(load_enum_in_schema(v, schema, name)?.is_some()
                || load_composite(v, schema, name)?.is_some())
        })?;
        match is_taken {
            false => Ok(()),
            true => Err(SqlError::Pg {
                code: "42710",
                message: format!("type \"{name}\" already exists"),
            }),
        }
    }

    pub(super) fn drop_composite(&mut self, ty: &CompositeSchema, cascade: bool) -> SqlResult<()> {
        let users = self.users_of_composite(ty)?;
        let what = format!("type {}", pg_quote_ident(&ty.name));
        let detail = users.describe(&what);
        if !cascade && !detail.is_empty() {
            return Err(SqlError::still_needed(what, detail.join("\n")));
        }
        if let Some(outer) = users.types.first() {
            let message = format!(
                "DROP TYPE ... CASCADE of a type that \"{}\" has",
                outer.name
            );
            return Err(SqlError::feature_not_supported(message)
                .with_hint(format!("Drop the type \"{}\" first.", outer.name)));
        }
        let message = format!("DROP TYPE {}", ty.name);
        self.run_atomic_stmt(&message, |sess| {
            for f in &users.functions {
                sess.drop_function(f, true)?;
            }
            let views: Vec<ObjectName> = (users.views.iter())
                .map(|v| (Some(v.schema.clone()), v.name.clone()))
                .collect();
            sess.exec_drop_views(&views, true, true)?;
            for (t, c) in &users.columns {
                let drop = AlterTableAction::DropColumn {
                    name: t.columns[*c].name.clone(),
                    if_exists: true,
                    cascade: true,
                };
                sess.exec_alter_table(Some(&t.schema), &t.name, &[drop], &[])?;
            }
            sess.drop_catalog_entry(composite_catalog_key(&ty.schema, &ty.name), message.clone())
        })
    }

    fn users_of_composite(&self, ty: &CompositeSchema) -> SqlResult<Users> {
        let uses = |t: &DataType| t.composite().is_some_and(|t| t.is(ty) || t.contains(ty));
        // Columns have the whole definition of their type, with those of its fields.
        let ids = Ids {
            field: "\"id\":",
            ids: &HashSet::from([ty.id]),
        };
        let (tables, types, mut functions, views) = self.with_view(|v| {
            Ok((
                tables_where(v, |raw| ids.are_in(raw))?,
                list_composites(v)?,
                list_functions(v)?,
                list_views(v)?,
            ))
        })?;
        let mut users = Users::default();
        for t in tables {
            for c in (0..t.columns.len()).filter(|c| uses(&t.columns[*c].data_type)) {
                users.columns.push((t.clone(), c));
            }
        }
        users.types = (types.into_iter())
            .filter(|t| t.fields.iter().any(|f| uses(&f.data_type)))
            .collect();
        functions.retain(|f| {
            uses(&f.returns.ty().data_type) || f.args.iter().any(|a| uses(&a.ty.data_type))
        });
        users.functions = functions;
        for v in views {
            let query = serde_json::to_value(&v.query).unwrap_or_default();
            if self.casts_to(&query, ty)? {
                users.views.push(v);
            }
        }
        Ok(users)
    }

    /// Whether a serialized query has a cast to `ty`.
    fn casts_to(&self, node: &serde_json::Value, ty: &CompositeSchema) -> SqlResult<bool> {
        use serde_json::Value as Json;
        match node {
            Json::Array(items) => {
                for item in items {
                    if self.casts_to(item, ty)? {
                        return Ok(true);
                    }
                }
            }
            Json::Object(fields) => {
                if let Some(name) = fields.get("type_name").and_then(Json::as_str)
                    && self.find_composite(name)?.is_some_and(|t| t.is(ty))
                {
                    return Ok(true);
                }
                for field in fields.values() {
                    if self.casts_to(field, ty)? {
                        return Ok(true);
                    }
                }
            }
            _ => {}
        }
        Ok(false)
    }
}

impl Users {
    fn describe(&self, what: &str) -> Vec<String> {
        let columns = self.columns.iter().map(|(t, c)| {
            let (column, table) = (pg_quote_ident(&t.columns[*c].name), pg_quote_ident(&t.name));
            format!("column {column} of table {table} depends on {what}")
        });
        let types = self.types.iter().map(|t| {
            let name = pg_quote_ident(&t.name);
            format!("composite type {name} depends on {what}")
        });
        let functions = (self.functions.iter())
            .map(|f| format!("function {} depends on {what}", f.signature()));
        let views = (self.views.iter())
            .map(|v| format!("view {} depends on {what}", pg_quote_ident(&v.name)));
        columns.chain(types).chain(functions).chain(views).collect()
    }
}

pub(super) fn undefined_type(name: &str) -> SqlError {
    SqlError::Pg {
        code: "42704",
        message: format!("type \"{name}\" does not exist"),
    }
}
