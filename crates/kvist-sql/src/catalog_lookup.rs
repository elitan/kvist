//! Catalog lookups by oid or name for SQL functions that run once per row.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError, Weak};

use crate::ast::ColumnDef;
use crate::catalog::{
    EnumSchema, KvView, SequenceSchema, TableHead, TableSchema, ViewSchema, format_expr_sql,
    list_composites, list_domains, list_enums, list_sequences_with, list_table_heads, list_tables,
    list_views, load_table_in_schema,
};
use crate::deparse::format_view_sql;
use crate::error::SqlResult;
use crate::eval::pg_quote_ident;
use crate::pg_catalog::{
    DOMAIN_CONSTRAINT_OID_BASE, FIRST_CONSTRAINT_OID, ResolvedConstraint, domain_constraint_oid,
    format_index_def, format_index_expr, format_pk_index_def, pk_index_oid, resolve_constraints,
    sec_index_oid, table_key, table_oid, view_oid,
};

/// (object OID, column number or zero, catalog OID) to comment.
type Descriptions = BTreeMap<(i64, i64, i64), String>;

/// The catalog behind the tables of `pg_catalog` and `information_schema`, and behind functions such
/// as `pg_get_indexdef` that are called once per row. Each part is decoded on first use.
#[derive(Default)]
pub(crate) struct CatalogLookup {
    directory: Arc<Directory>,
    descriptions: OnceLock<Descriptions>,
    tables: OnceLock<Vec<Arc<TableSchema>>>,
    /// Single tables by id, from before `tables` was needed.
    decoded: Mutex<HashMap<u32, Arc<TableSchema>>>,
    enums: OnceLock<Vec<EnumSchema>>,
    domains: OnceLock<Vec<crate::catalog::DomainSchema>>,
    /// By schema and name of the view.
    view_columns: Mutex<HashMap<(String, String), Vec<ColumnDef>>>,
}

/// The part of [`CatalogLookup`] that is small enough to keep for as long as the catalog does not
/// change. See [`Directory::shared`].
#[derive(Default)]
pub(crate) struct Directory {
    heads: OnceLock<Heads>,
    relations: OnceLock<Relations>,
    sequences: OnceLock<Vec<SequenceSchema>>,
    views: OnceLock<Vec<ViewSchema>>,
}

struct Heads {
    /// By id.
    tables: Vec<TableHead>,
    /// The oid of the first constraint of each table.
    constraints: Vec<i64>,
    /// Table position, and id of the index or `None` for the primary key.
    index_by_oid: HashMap<i64, (usize, Option<u32>)>,
    implicit_sequences: Vec<SequenceSchema>,
}

/// Schema and name of all tables, indexes, views and sequences. The first use of an oid or of a
/// name wins.
#[derive(Default)]
struct Relations {
    /// Position of a table by lowercase schema and name.
    tables: HashMap<(String, String), usize>,
    by_oid: HashMap<i64, (String, String)>,
    /// By schema and name in lower case.
    by_name: HashMap<(String, String), i64>,
}

impl Relations {
    fn add(&mut self, oid: i64, schema: &str, name: &str) {
        let key = (schema.to_ascii_lowercase(), name.to_ascii_lowercase());
        self.by_name.entry(key).or_insert(oid);
        self.by_oid
            .entry(oid)
            .or_insert_with(|| (schema.to_string(), name.to_string()));
    }
}

/// `OnceLock::get_or_init` for a loader that can fail.
/// Never stores into the shared `OnceLock` if an inline attempt already triggered offload.
fn get_or_load<T>(cell: &OnceLock<T>, load: impl FnOnce() -> SqlResult<T>) -> SqlResult<&T> {
    if let Some(v) = cell.get() {
        return Ok(v);
    }
    let v = load()?;
    if kvist_store::offload_triggered() {
        return Err(crate::SqlError::needs_offload());
    }
    Ok(cell.get_or_init(|| v))
}

/// The directories in use, by catalog version and database prefix.
type Shared = HashMap<(u64, Vec<u8>), Weak<Directory>>;

static SHARED: LazyLock<Mutex<Shared>> = LazyLock::new(Mutex::default);

impl Directory {
    /// The one of all sessions that see this version of a database. It is gone with the last one.
    ///
    /// No two branches or stores have the same version. Each part is still loaded by the first
    /// session that needs it, without a lock.
    pub(crate) fn shared(version: u64, db_prefix: &[u8]) -> Arc<Self> {
        let mut shared = SHARED.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (version, db_prefix.to_vec());
        if let Some(directory) = shared.get(&key).and_then(Weak::upgrade) {
            return directory;
        }
        shared.retain(|_, directory| directory.strong_count() > 0);
        let directory = Arc::default();
        shared.insert(key, Arc::downgrade(&directory));
        directory
    }

    /// How many tables there are, if they were read.
    pub(crate) fn known_tables(&self) -> usize {
        self.heads.get().map_or(0, |h| h.tables.len())
    }

    fn heads(&self, view: &dyn KvView) -> SqlResult<&Heads> {
        get_or_load(&self.heads, || {
            let (tables, implicit_sequences) = list_table_heads(view)?;
            let mut index_by_oid = HashMap::new();
            let mut constraints = Vec::with_capacity(tables.len());
            let mut next = FIRST_CONSTRAINT_OID;
            for (ti, t) in tables.iter().enumerate() {
                constraints.push(next);
                next += t.constraints() as i64;
                if t.primary_key > 0 {
                    index_by_oid.entry(pk_index_oid(t.id)).or_insert((ti, None));
                }
                for idx in &t.indexes {
                    let oid = sec_index_oid(t.id, idx.id);
                    index_by_oid.entry(oid).or_insert((ti, Some(idx.id)));
                }
            }
            Ok(Heads {
                tables,
                constraints,
                index_by_oid,
                implicit_sequences,
            })
        })
    }

    fn sequences(&self, view: &dyn KvView) -> SqlResult<&[SequenceSchema]> {
        Ok(get_or_load(&self.sequences, || {
            let implicit = self.heads(view)?.implicit_sequences.iter().cloned();
            list_sequences_with(view, implicit)
        })?)
    }

    fn views(&self, view: &dyn KvView) -> SqlResult<&[ViewSchema]> {
        Ok(get_or_load(&self.views, || list_views(view))?)
    }

    fn relations(&self, view: &dyn KvView) -> SqlResult<&Relations> {
        get_or_load(&self.relations, || {
            let mut all = Relations::default();
            for (i, t) in self.heads(view)?.tables.iter().enumerate() {
                (all.tables.entry(table_key(&t.schema, &t.name))).or_insert(i);
                all.add(table_oid(t.id), &t.schema, &t.name);
                if let Some(name) = t.primary_key_name() {
                    all.add(pk_index_oid(t.id), &t.schema, &name);
                }
                for i in &t.indexes {
                    all.add(sec_index_oid(t.id, i.id), &t.schema, &i.name);
                }
            }
            for (i, v) in self.views(view)?.iter().enumerate() {
                all.add(view_oid(i), &v.schema, &v.name);
            }
            for s in self.sequences(view)? {
                all.add(table_oid(s.id), &s.schema, &s.name);
            }
            for c in list_composites(view)? {
                all.add(table_oid(c.id), &c.schema, &c.name);
            }
            Ok(all)
        })
    }
}

impl CatalogLookup {
    pub(crate) fn with_directory(directory: Arc<Directory>) -> Self {
        Self {
            directory,
            ..Self::default()
        }
    }

    /// The heads of all tables, by id.
    pub(crate) fn heads(&self, view: &dyn KvView) -> SqlResult<&[TableHead]> {
        Ok(&self.directory.heads(view)?.tables)
    }

    /// All tables, by id.
    pub(crate) fn tables(&self, view: &dyn KvView) -> SqlResult<&[Arc<TableSchema>]> {
        Ok(get_or_load(&self.tables, || {
            Ok(list_tables(view)?.into_iter().map(Arc::new).collect())
        })?)
    }

    /// The tables that `keep` wants, by id. Decodes no others if they are few.
    pub(crate) fn tables_where(
        &self,
        view: &dyn KvView,
        mut keep: impl FnMut(&TableHead) -> bool,
    ) -> SqlResult<Vec<Arc<TableSchema>>> {
        let heads = self.heads(view)?;
        let mut wanted = Vec::new();
        for (i, head) in heads.iter().enumerate() {
            if keep(head) {
                wanted.push(i);
            }
        }
        if wanted.len() > heads.len() / 4 {
            let all = self.tables(view)?;
            return Ok(wanted.iter().map(|i| Arc::clone(&all[*i])).collect());
        }
        (wanted.into_iter())
            .map(|i| self.table(view, &heads[i]))
            .collect()
    }

    /// All of the table with this head.
    pub(crate) fn table(&self, view: &dyn KvView, head: &TableHead) -> SqlResult<Arc<TableSchema>> {
        let find = |all: &[Arc<TableSchema>]| {
            let at = all.binary_search_by_key(&head.id, |t| t.id).ok()?;
            Some(Arc::clone(&all[at]))
        };
        if let Some(table) = self.tables.get().and_then(|all| find(all)) {
            return Ok(table);
        }
        let mut decoded = self.decoded.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(table) = decoded.get(&head.id) {
            return Ok(Arc::clone(table));
        }
        let table = match load_table_in_schema(view, &head.schema, &head.name)? {
            Some(table) if table.id == head.id => Arc::new(table),
            // `CREATE TABLE "a.b"` and `CREATE TABLE a.b` have the same key.
            _ => match find(self.tables(view)?) {
                Some(table) => table,
                None => {
                    let message = format!("table \"{}\" has changed", head.name);
                    return Err(crate::error::SqlError::internal(message));
                }
            },
        };
        decoded.insert(head.id, Arc::clone(&table));
        Ok(table)
    }

    /// The table with this name in this schema, for foreign keys.
    pub(crate) fn table_named(
        &self,
        view: &dyn KvView,
        schema: &str,
        name: &str,
    ) -> SqlResult<Option<Arc<TableSchema>>> {
        let relations = self.directory.relations(view)?;
        let Some(&at) = relations.tables.get(&table_key(schema, name)) else {
            return Ok(None);
        };
        Ok(Some(self.table(view, &self.heads(view)?[at])?))
    }

    /// The constraints of a table.
    pub(crate) fn constraints(
        &self,
        view: &dyn KvView,
        table: &TableSchema,
    ) -> SqlResult<Vec<ResolvedConstraint>> {
        let heads = self.directory.heads(view)?;
        let at = (heads.tables).binary_search_by_key(&table.id, |t| t.id);
        let first = at.map_or(FIRST_CONSTRAINT_OID, |at| heads.constraints[at]);
        let find = |schema: &str, name: &str| self.table_named(view, schema, name);
        resolve_constraints(view, table, first, &find)
    }

    /// All sequences by schema and name.
    pub(crate) fn sequences(&self, view: &dyn KvView) -> SqlResult<&[SequenceSchema]> {
        self.directory.sequences(view)
    }

    pub(crate) fn views(&self, view: &dyn KvView) -> SqlResult<&[ViewSchema]> {
        self.directory.views(view)
    }

    /// The columns of a view, which take a look at its whole query to find.
    pub(crate) fn view_columns(
        &self,
        view: &ViewSchema,
        find: impl FnOnce() -> Vec<ColumnDef>,
    ) -> Vec<ColumnDef> {
        let known = || (self.view_columns.lock()).unwrap_or_else(PoisonError::into_inner);
        let key = (view.schema.clone(), view.name.clone());
        if let Some(columns) = known().get(&key) {
            return columns.clone();
        }
        let columns = find();
        known().insert(key, columns.clone());
        columns
    }

    /// Look up `pg_get_viewdef(oid)`.
    pub(crate) fn viewdef(&self, view: &dyn KvView, oid: i64) -> SqlResult<Option<String>> {
        // The position of a view gives its oid.
        if let Ok(position) = usize::try_from(oid - view_oid(0))
            && let Some(found) = self.views(view)?.get(position)
        {
            return Ok(Some(format_view_sql(&found.query)));
        }
        for head in self.heads(view)? {
            if head.is_matview() && table_oid(head.id) == oid {
                return Ok(head.matview_query.clone());
            }
        }
        Ok(None)
    }

    fn relations(&self, view: &dyn KvView) -> SqlResult<&Relations> {
        self.directory.relations(view)
    }

    /// Schema and name of a table, index, view or sequence.
    pub(crate) fn relation(
        &self,
        view: &dyn KvView,
        oid: i64,
    ) -> SqlResult<Option<&(String, String)>> {
        Ok(self.relations(view)?.by_oid.get(&oid))
    }

    /// Both pg_description and the SQL lookup functions use this snapshot.
    pub(crate) fn descriptions(&self, view: &dyn KvView) -> SqlResult<&Descriptions> {
        use crate::{catalog, extensions, pg_catalog};
        get_or_load(&self.descriptions, || {
            let mut rows = Descriptions::new();
            let mut add = |oid, sub, class, text: Option<&str>| {
                if let Some(text) = text {
                    rows.insert((oid, sub, class), text.to_owned());
                }
            };
            for t in self.tables(view)? {
                let oid = table_oid(t.id);
                add(oid, 0, 1259, t.comment.as_deref());
                for (i, col) in t.columns.iter().enumerate() {
                    add(oid, i as i64 + 1, 1259, col.comment.as_deref());
                }
                add(pk_index_oid(t.id), 0, 1259, t.pk_comment.as_deref());
                for idx in &t.indexes {
                    add(sec_index_oid(t.id, idx.id), 0, 1259, idx.comment.as_deref());
                }
            }
            for (i, v) in self.views(view)?.iter().enumerate() {
                add(view_oid(i), 0, 1259, v.comment.as_deref());
                for (&column, text) in &v.column_comments {
                    add(view_oid(i), column as i64 + 1, 1259, Some(text));
                }
            }
            for seq in self.sequences(view)? {
                add(table_oid(seq.id), 0, 1259, seq.comment.as_deref());
            }
            for (i, e) in self.enums(view)?.iter().enumerate() {
                add(pg_catalog::enum_type_oid(i), 0, 1247, e.comment.as_deref());
            }
            for d in self.domains(view)? {
                add(
                    pg_catalog::domain_type_oid(d.id),
                    0,
                    1247,
                    d.comment.as_deref(),
                );
            }
            for t in list_composites(view)? {
                add(table_oid(t.id), 0, 1247, t.comment.as_deref());
            }
            for f in catalog::list_functions(view)? {
                add(
                    pg_catalog::function_oid(f.id),
                    0,
                    1255,
                    f.comment.as_deref(),
                );
            }
            for s in catalog::list_schemas(view)? {
                add(
                    catalog::schema_oid(view, &s.name),
                    0,
                    2615,
                    s.comment.as_deref(),
                );
            }
            for e in extensions::list_extensions(view)? {
                if let Some(e) = extensions::find(&e.name) {
                    add(e.oid, 0, 3079, Some(e.comment));
                }
            }
            Ok(rows)
        })
    }

    /// The oid of the first relation called `name` in one of `schemas`.
    pub(crate) fn relation_oid(
        &self,
        view: &dyn KvView,
        schemas: &[String],
        name: &str,
    ) -> SqlResult<Option<i64>> {
        let by_name = &self.relations(view)?.by_name;
        let mut key = (String::new(), name.to_ascii_lowercase());
        Ok(schemas.iter().find_map(|schema| {
            key.0 = schema.to_ascii_lowercase();
            by_name.get(&key).copied()
        }))
    }

    /// The first sequence that belongs to a column.
    pub(crate) fn owned_sequence(
        &self,
        view: &dyn KvView,
        table: u32,
        column: &str,
    ) -> SqlResult<Option<&SequenceSchema>> {
        Ok(self.sequences(view)?.iter().find(|s| {
            (s.owner.as_ref()).is_some_and(|(t, c)| *t == table && c.eq_ignore_ascii_case(column))
        }))
    }

    /// All enums; the position of an enum gives its oid.
    pub(crate) fn enums(&self, view: &dyn KvView) -> SqlResult<&[EnumSchema]> {
        Ok(get_or_load(&self.enums, || list_enums(view))?)
    }

    /// All domains in the active database.
    pub(crate) fn domains(&self, view: &dyn KvView) -> SqlResult<&[crate::catalog::DomainSchema]> {
        Ok(get_or_load(&self.domains, || list_domains(view))?)
    }

    /// Look up `pg_get_indexdef(index_oid [, colno])` across all tables in the active database.
    pub(crate) fn indexdef(
        &self,
        view: &dyn KvView,
        index_oid: i64,
        colno: Option<usize>,
    ) -> SqlResult<Option<String>> {
        let heads = self.directory.heads(view)?;
        let Some(&(ti, id)) = heads.index_by_oid.get(&index_oid) else {
            return Ok(None);
        };
        let t = self.table(view, &heads.tables[ti])?;
        let column = |ci: &usize| t.columns.get(*ci).map(|c| pg_quote_ident(&c.name));
        let included = |pos: usize, key: usize, include: &[String]| {
            include
                .get(pos.checked_sub(key)?)
                .map(|c| pg_quote_ident(c))
        };
        let pos = colno.map(|n| n.saturating_sub(1));
        let index = id.and_then(|id| t.indexes.iter().find(|i| i.id == id));
        Ok(match (index, pos) {
            (None, None) => Some(format_pk_index_def(&t)),
            (None, Some(pos)) => (t.primary_key.get(pos).and_then(column))
                .or_else(|| included(pos, t.primary_key.len(), &t.pk_include)),
            (Some(idx), None) => Some(format_index_def(&t, idx)),
            (Some(idx), Some(pos)) => (idx.expressions.get(pos).map(format_index_expr))
                .or_else(|| idx.columns.get(pos).and_then(column))
                .or_else(|| included(pos, idx.key_len(), &idx.include_columns)),
        })
    }

    /// Look up `pg_get_constraintdef(oid)`.
    pub(crate) fn constraintdef(&self, view: &dyn KvView, oid: i64) -> SqlResult<Option<String>> {
        if oid >= DOMAIN_CONSTRAINT_OID_BASE {
            for d in self.domains(view)? {
                for (ci, c) in d.constraints.iter().enumerate() {
                    if domain_constraint_oid(d.id, ci) == oid {
                        let suffix = if c.validated { "" } else { " NOT VALID" };
                        return Ok(Some(format!(
                            "CHECK ({}){suffix}",
                            format_expr_sql(&c.expr)
                        )));
                    }
                }
            }
            return Ok(None);
        }
        let heads = self.directory.heads(view)?;
        let after = heads.constraints.partition_point(|first| *first <= oid);
        // Tables without constraints have the same first oid as the next one, which comes last.
        let Some(head) = after.checked_sub(1).map(|at| &heads.tables[at]) else {
            return Ok(None);
        };
        let table = self.table(view, head)?;
        let found = (self.constraints(view, &table)?.into_iter()).find(|c| c.oid == oid);
        Ok(found.map(|c| c.definition))
    }
}
