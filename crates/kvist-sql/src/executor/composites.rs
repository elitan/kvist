//! `CREATE TYPE name AS (...)`, and what depends on such a type.

use serde_json::Value as Json;

use super::columns::enum_name;
use super::ddl::json_error;
use super::enums::{Task, TypePart, row_exprs};
use super::functions::replace_function;
use super::*;
use crate::composite::{CompositeSchema, RowField, composite_type, drop_field, restore_type};
use crate::pg_catalog::{composite_array_type_oid, composite_type_oid};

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
        if crate::typing::is_jsonpath_name(given) {
            return Err(SqlError::feature_not_supported(
                "type jsonpath is not supported in table or composite definitions",
            ));
        }
        let (schema, base) = match given.split_once('.') {
            Some((schema, base)) => (Some(schema), base),
            None => (None, given.as_str()),
        };
        if let Some(found) = self.lookup_enum(schema, base)? {
            *name = Some(enum_name(&found));
            return Ok(());
        }
        if let Some(found) = self.lookup_domain(schema, base)? {
            *name = Some(found.column_type_name());
            *data_type = if matches!(data_type, DataType::Array(_))
                && !matches!(found.base_type, DataType::Array(_))
            {
                DataType::Array(Box::new(found.base_type))
            } else {
                found.base_type
            };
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
            if let Some(ty) = self.enum_type(field.type_name.as_ref(), &field.data_type)? {
                ty.add_keys(&mut effects.catalog);
            }
        }
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("CREATE TYPE {name}"));
        let ty = CompositeSchema {
            comment: None,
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
                || load_composite(v, schema, name)?.is_some()
                || load_domain(v, schema, name)?.is_some())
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
        let key = composite_catalog_key(&ty.schema, &ty.name);
        self.drop_type(TypePart::Composite(ty), key, cascade)
    }

    /// Drop an enum or composite type, whose catalog entry has the given key.
    pub(super) fn drop_type(
        &mut self,
        ty: TypePart<'_>,
        key: Vec<u8>,
        cascade: bool,
    ) -> SqlResult<()> {
        let what = self.describe_part(&ty);
        let users = self.users_of_type(ty)?;
        if !cascade {
            self.reject_dependents(&what, users)?;
            return self.drop_type_entry(key, format!("DROP {what}"));
        }
        let message = format!("DROP {what}");
        self.run_atomic_stmt(&message, |sess| {
            sess.drop_dependents(users)?;
            sess.drop_type_entry(key, message.clone())
        })
    }

    /// Take a field out of a composite type, and out of all its values.
    pub(super) fn drop_field(&mut self, id: u32, name: &str) -> SqlResult<()> {
        let types = self.with_view(|v| list_composites(v))?;
        let Some(ty) = types.into_iter().find(|t| t.id == id) else {
            return Ok(());
        };
        let Some(position) = ty.fields.iter().position(|f| f.name == name) else {
            return Ok(());
        };
        let mut changed = ty.clone();
        changed.fields.remove(position);
        self.change_type(&TypeChange {
            ty: TypePart::Composite(&ty),
            name: None,
            composite: Some(&changed),
            dropped: Some((&ty, position)),
        })
    }

    pub(super) fn rename_composite(&mut self, ty: &CompositeSchema, name: &str) -> SqlResult<()> {
        self.check_new_type(&ty.schema, name)?;
        if self.relation_exists(&ty.schema, name)? {
            return Err(SqlError::duplicate_table(name));
        }
        let renamed = CompositeSchema {
            name: name.to_string(),
            ..ty.clone()
        };
        let mut wb = WriteBatch::new(&self.branch).with_message("ALTER TYPE");
        wb.delete(composite_catalog_key(&ty.schema, &ty.name));
        self.commit_or_stage(wb, Effects::changing_type())?;
        self.change_type(&TypeChange {
            ty: TypePart::Composite(ty),
            name: Some(renamed.column_type_name()),
            composite: Some(&renamed),
            dropped: None,
        })
    }

    /// Bring a change of a type to everything that has its name or its definition. The caller has not
    /// changed the entry of an enum yet, and changes nothing else for a composite type.
    pub(super) fn change_type(&mut self, change: &TypeChange<'_>) -> SqlResult<()> {
        let names = self.names_of_type(&change.ty)?;
        let definition = (change.composite)
            .map(|ty| Ok::<_, SqlError>((ty.id, serde_json::to_value(ty).map_err(json_error)?)))
            .transpose()?;
        let edit = Edit {
            names: change.name.as_ref().map(|new| (names, new.clone())),
            definition,
        };
        // All constants are found with the old definition.
        let mut tables = Vec::new();
        for table in self.tables_with_type(&change.ty)? {
            let mut changed = table.clone();
            if let Some((of, position)) = change.dropped {
                self.walk_table(&mut changed, Task::DropField { of, position })?;
            }
            changed = edit.apply(&changed)?.unwrap_or(changed);
            tables.push((table, changed));
        }
        let mut wb = WriteBatch::new(&self.branch).with_message("ALTER TYPE");
        for mut view in self.with_view(|v| list_views(v))? {
            let before = to_json(&view)?;
            if let Some((of, position)) = change.dropped {
                self.walk_query(&mut view.query, Task::DropField { of, position })?;
            }
            view = edit.apply(&view)?.unwrap_or(view);
            let after = to_json(&view)?;
            if after != before {
                wb.put(view_catalog_key_in_schema(&view.schema, &view.name), after);
            }
        }
        for f in self.with_view(|v| list_functions(v))? {
            let mut changed = f.clone();
            if let Some((of, position)) = change.dropped {
                self.walk_function(&mut changed, Task::DropField { of, position })?;
            }
            if let Some(new) = &change.name {
                for ty in changed.types_mut() {
                    if (self.type_of_argument(ty)?).is_some_and(|t| t.is(&change.ty)) {
                        ty.name = Some(new.clone());
                    }
                }
            }
            changed = edit.apply(&changed)?.unwrap_or(changed);
            replace_function(&mut wb, &f, &changed)?;
        }
        for ty in self.with_view(|v| list_composites(v))? {
            let is_it = change.composite.is_some_and(|c| c.id == ty.id);
            if let Some(changed) = edit.apply(&ty)?.filter(|_| !is_it) {
                let key = composite_catalog_key(&changed.schema, &changed.name);
                wb.put(key, to_json(&changed)?);
            }
        }
        for mut dom in self.with_view(|v| list_domains(v))? {
            let before = to_json(&dom)?;
            if let Some((old_names, new_name)) = &edit.names
                && let Some(base) = &mut dom.base_type_name
                && old_names.iter().any(|o| o.eq_ignore_ascii_case(base))
            {
                *base = new_name.clone();
            }
            dom = edit.apply(&dom)?.unwrap_or(dom);
            let after = to_json(&dom)?;
            if after != before {
                wb.put(domain_catalog_key(&dom.schema, &dom.name), after);
            }
        }
        if let Some(ty) = change.composite {
            wb.put(composite_catalog_key(&ty.schema, &ty.name), to_json(ty)?);
        }
        self.commit_or_stage(wb, Effects::changing_type())?;

        for (table, mut changed) in tables {
            row_exprs(&mut changed).try_for_each(|e| self.qualify_types(e))?;
            self.order_enums_in(&mut changed)?;
            if to_json(&table)? == to_json(&changed)? {
                continue;
            }
            let mut wb = WriteBatch::new(&self.branch).with_message("ALTER TYPE");
            if let Some((of, position)) = change.dropped {
                self.drop_field_in_rows(&mut wb, &table, &mut changed, (of, position))?;
            }
            save_table_to_batch(&mut wb, &changed)?;
            self.commit_or_stage(wb, Effects::redefining(&changed))?;
        }
        Ok(())
    }

    fn drop_field_in_rows(
        &self,
        wb: &mut WriteBatch,
        table: &TableSchema,
        changed: &mut TableSchema,
        (of, position): (&CompositeSchema, usize),
    ) -> SqlResult<()> {
        let has_it = |ty: &DataType| ty.composite().is_some_and(|t| t.is(of) || t.contains(of));
        let columns: Vec<usize> = (0..table.columns.len())
            .filter(|&c| has_it(&table.columns[c].data_type))
            .collect();
        if columns.is_empty() {
            return Ok(());
        }
        let mut rows = self.table_rows(table)?;
        for (_, row) in &mut rows {
            for &c in &columns {
                drop_field(&mut row[c], &table.columns[c].data_type, of, position);
                restore_type(&mut row[c], &changed.columns[c].data_type);
            }
        }
        changed.clear_missing_defaults();
        match self.rewrite_rows(wb, changed, rows, false) {
            // PostgreSQL keeps them, and only stops new ones.
            Err(e) if e.sqlstate() == "23505" => Err(SqlError::feature_not_supported(format!(
                "dropping column \"{}\" of type \"{}\", as rows of table \"{}\" with a unique \
                 key only differ in it",
                of.fields[position].name, of.name, table.name
            ))),
            result => result.map(drop),
        }
    }

    /// The names that columns, casts and so on can have for a type. Older versions could leave out the
    /// schema.
    pub(super) fn names_of_type(&self, ty: &TypePart<'_>) -> SqlResult<Vec<String>> {
        let (full, name) = match ty {
            TypePart::Enum(ty) => (enum_name(ty), &ty.name),
            TypePart::Composite(ty) | TypePart::Field(ty, _) => (ty.column_type_name(), &ty.name),
        };
        let mut names = vec![full];
        let public = Some("public");
        if names[0] != *name
            && self.lookup_enum(public, name)?.is_none()
            && self.lookup_composite(public, name)?.is_none()
            && self.type_named(name, false)?.is_some_and(|t| t.is(ty))
        {
            names.push(name.clone());
        }
        Ok(names)
    }
}

/// A new name or definition for a type.
pub(super) struct TypeChange<'a> {
    /// The type as it was.
    pub(super) ty: TypePart<'a>,
    /// The name that columns and so on have for it from now on.
    pub(super) name: Option<String>,
    /// What a composite type becomes.
    pub(super) composite: Option<&'a CompositeSchema>,
    /// The field that it loses, by its position.
    pub(super) dropped: Option<(&'a CompositeSchema, usize)>,
}

/// Changes the name and the definition of a type in entries of the catalog.
struct Edit {
    /// The old names, and the new one.
    names: Option<(Vec<String>, String)>,
    /// The id of a composite type, and what it becomes.
    definition: Option<(u32, Json)>,
}

impl Edit {
    /// The entry with the change, or `None` if there is nothing to change in it.
    fn apply<T>(&self, entry: &T) -> SqlResult<Option<T>>
    where
        T: serde::Serialize + serde::de::DeserializeOwned + Send + Sync,
    {
        with_stack(JSON_STACK, || {
            let mut json = serde_json::to_value(entry).map_err(json_error)?;
            let changed = self.apply_to(&mut json);
            changed
                .then(|| serde_json::from_value(json).map_err(json_error))
                .transpose()
        })?
    }

    fn apply_to(&self, json: &mut Json) -> bool {
        match json {
            Json::Object(entries) => (entries.iter_mut()).fold(false, |found, (key, value)| {
                self.apply_to_entry(key, value) | found
            }),
            Json::Array(items) => {
                (items.iter_mut()).fold(false, |found, item| self.apply_to(item) | found)
            }
            _ => false,
        }
    }

    fn apply_to_entry(&self, key: &str, value: &mut Json) -> bool {
        match (key, value) {
            // A value of the user.
            ("Jsonb", _) => false,
            ("type_name" | "type_display", Json::String(name)) => {
                let Some((old, new)) = &self.names else {
                    return false;
                };
                let is_it = old.iter().any(|o| o.eq_ignore_ascii_case(name));
                if is_it {
                    name.clone_from(new);
                }
                is_it
            }
            ("Composite" | "ty", value @ Json::Object(_)) => match &self.definition {
                Some((id, new)) if value["id"] == *id && value["fields"].is_array() => {
                    value.clone_from(new);
                    true
                }
                _ => self.apply_to(value),
            },
            (_, value) => self.apply_to(value),
        }
    }
}

pub(super) fn undefined_type(name: &str) -> SqlError {
    SqlError::Pg {
        code: "42704",
        message: format!("type \"{name}\" does not exist"),
    }
}
