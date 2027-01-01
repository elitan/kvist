//! `CREATE EXTENSION` and `DROP EXTENSION`.

use super::ddl::{ObjectName, undefined_object};
use super::*;
use crate::eval::pg_quote_ident;
use crate::extensions::{
    InstalledExtension, exists_by_default, extension_catalog_key, find, list_extensions,
    unavailable,
};
use crate::parser::parse_one;

/// The table that `postgis` comes with, for reference systems of your own. PostGIS fills it with
/// thousands of them, but no function here reads it.
const SPATIAL_REF_SYS: &str = "spatial_ref_sys";
const CREATE_SPATIAL_REF_SYS: &str = "CREATE TABLE spatial_ref_sys (
    srid INTEGER NOT NULL PRIMARY KEY CHECK (srid > 0 AND srid <= 998999),
    auth_name VARCHAR(256),
    auth_srid INTEGER,
    srtext VARCHAR(2048),
    proj4text VARCHAR(2048)
)";

/// Something that `DROP EXTENSION` takes along.
enum Dependent {
    Index {
        schema: String,
        name: String,
    },
    Column {
        schema: String,
        table: String,
        name: String,
    },
}

impl Session {
    pub(super) fn exec_create_extensions(
        &mut self,
        names: &[String],
        if_not_exists: bool,
        schema: Option<&str>,
        version: Option<&str>,
    ) -> SqlResult<QueryResult> {
        self.run_atomic_stmt("CREATE EXTENSION", |sess| {
            for name in names {
                sess.create_extension(name, if_not_exists, schema, version)?;
            }
            Ok(())
        })?;
        Ok(QueryResult::empty("CREATE EXTENSION"))
    }

    fn create_extension(
        &mut self,
        name: &str,
        if_not_exists: bool,
        schema: Option<&str>,
        version: Option<&str>,
    ) -> SqlResult<()> {
        let installed = self.with_view(|v| list_extensions(v))?;
        if let Some(installed) = installed.into_iter().find(|e| e.name == name) {
            if if_not_exists {
                return self.add_missing_table(installed);
            }
            return Err(SqlError::Pg {
                code: "42710",
                message: format!("extension \"{name}\" already exists"),
            });
        }
        let known = find(name).ok_or_else(|| unavailable(name))?;
        let mut effects = Effects::default();
        let schema = match known.schema {
            Some(fixed) if schema.is_some_and(|s| !s.eq_ignore_ascii_case(fixed)) => {
                return Err(SqlError::feature_not_supported(format!(
                    "extension \"{name}\" must be installed in schema \"{fixed}\""
                )));
            }
            Some(fixed) => fixed.to_string(),
            None => self.schema_for_new(schema, &mut effects)?,
        };
        let mut entry = InstalledExtension {
            name: name.into(),
            schema,
            version: version.unwrap_or(known.version).into(),
            dropped: false,
            tables: Vec::new(),
        };
        if name == "postgis" {
            entry
                .tables
                .push(self.create_spatial_ref_sys(&entry.schema)?);
        }
        let mut wb = WriteBatch::new(&self.branch).with_message(format!("CREATE EXTENSION {name}"));
        wb.put(extension_catalog_key(name), to_json(&entry)?);
        self.commit_or_stage(wb, effects)
    }

    /// The id of the new table.
    fn create_spatial_ref_sys(&mut self, schema: &str) -> SqlResult<u32> {
        let Statement::CreateTable(mut create) = parse_one(CREATE_SPATIAL_REF_SYS)? else {
            return Err(SqlError::internal("not a CREATE TABLE"));
        };
        create.schema = Some(schema.into());
        self.exec_create_table(&create)?;
        Ok(self.require_table(Some(schema), SPATIAL_REF_SYS)?.id)
    }

    /// `postgis` that was installed by an older version has no table yet. One of that name which
    /// someone made themselves stays theirs.
    fn add_missing_table(&mut self, mut entry: InstalledExtension) -> SqlResult<()> {
        let schema = entry.schema.clone();
        if entry.name != "postgis"
            || !entry.tables.is_empty()
            || self.with_view(|v| Ok(load_schema(v, &schema)?.is_none()))?
            || self.relation_exists(&schema, SPATIAL_REF_SYS)?
        {
            return Ok(());
        }
        entry.tables.push(self.create_spatial_ref_sys(&schema)?);
        let message = format!("CREATE EXTENSION {}", entry.name);
        let mut wb = WriteBatch::new(&self.branch).with_message(message);
        wb.put(extension_catalog_key(&entry.name), to_json(&entry)?);
        self.commit_or_stage(wb, Effects::default())
    }

    pub(super) fn exec_drop_extensions(
        &mut self,
        names: &[String],
        if_exists: bool,
        cascade: bool,
    ) -> SqlResult<QueryResult> {
        self.run_atomic_stmt("DROP EXTENSION", |sess| {
            for name in names {
                let mut installed = sess.with_view(|v| list_extensions(v))?;
                installed.retain(|e| e.name == *name);
                match installed.pop() {
                    Some(entry) => sess.drop_extension(entry, cascade)?,
                    None if if_exists => {}
                    None => return Err(undefined_object("42704", "extension", name)),
                }
            }
            Ok(())
        })?;
        Ok(QueryResult::empty("DROP EXTENSION"))
    }

    /// Runs as a part of another statement.
    pub(super) fn drop_extension(
        &mut self,
        mut entry: InstalledExtension,
        cascade: bool,
    ) -> SqlResult<()> {
        let dependents = self.dependents_of_extension(&entry.name)?;
        if !cascade && !dependents.is_empty() {
            let what = format!("extension {}", pg_quote_ident(&entry.name));
            let detail: Vec<String> = dependents.iter().map(|(_, why)| why.clone()).collect();
            return Err(SqlError::still_needed(what, detail.join("\n")));
        }
        for (dependent, _) in dependents {
            match dependent {
                Dependent::Index { schema, name } => {
                    self.exec_drop_index(Some(&schema), &name, true, false)?;
                }
                Dependent::Column {
                    schema,
                    table,
                    name,
                } => {
                    let drop = AlterTableAction::DropColumn {
                        name,
                        if_exists: true,
                        cascade: true,
                    };
                    self.exec_alter_table(Some(&schema), &table, false, &[drop], &[])?;
                }
            }
        }
        let owned = std::mem::take(&mut entry.tables);
        let message = format!("DROP EXTENSION {}", entry.name);
        let mut wb = WriteBatch::new(&self.branch).with_message(message);
        let key = extension_catalog_key(&entry.name);
        if exists_by_default(&entry.name) {
            entry.dropped = true;
            wb.put(key, to_json(&entry)?);
        } else {
            wb.delete(key);
        }
        // Its tables can only be dropped once it no longer needs them.
        self.commit_or_stage(wb, Effects::default())?;
        if owned.is_empty() {
            return Ok(());
        }
        let tables = self.with_view(|v| list_tables(v))?;
        let names: Vec<ObjectName> = (tables.into_iter())
            .filter(|t| owned.contains(&t.id))
            .map(|t| (Some(t.schema), t.name))
            .collect();
        self.exec_drop_tables(&names, false, cascade)?;
        Ok(())
    }

    /// Indexes and columns that need an extension, and why.
    fn dependents_of_extension(&self, name: &str) -> SqlResult<Vec<(Dependent, String)>> {
        let mut found = Vec::new();
        for t in self.with_view(|v| list_tables(v))? {
            if matches!(name, "vector" | "postgis") {
                let type_of = |ty: &DataType| {
                    let item = match ty {
                        DataType::Array(item) => item,
                        ty => ty,
                    };
                    match item {
                        DataType::Vector(_) if name == "vector" => Some("vector"),
                        DataType::Spatial(t) if name == "postgis" => Some(t.kind.name()),
                        _ => None,
                    }
                };
                for c in &t.columns {
                    let Some(ty) = type_of(&c.data_type) else {
                        continue;
                    };
                    let why = format!(
                        "column {} of table {} depends on type {ty}",
                        pg_quote_ident(&c.name),
                        pg_quote_ident(&t.name)
                    );
                    let column = Dependent::Column {
                        schema: t.schema.clone(),
                        table: t.name.clone(),
                        name: c.name.clone(),
                    };
                    found.push((column, why));
                }
                continue;
            }
            for idx in &t.indexes {
                let method = idx.method_name();
                let class = idx.operator_classes.iter().find(|c| is_trigram_class(c));
                let on = match (name, class) {
                    ("pg_trgm", Some(class)) => {
                        format!("operator class {class} for access method {method}")
                    }
                    ("rum", _) if method == "rum" => "access method rum".into(),
                    _ => continue,
                };
                let why = format!("index {} depends on {on}", pg_quote_ident(&idx.name));
                let index = Dependent::Index {
                    schema: t.schema.clone(),
                    name: idx.name.clone(),
                };
                found.push((index, why));
            }
        }
        Ok(found)
    }
}
