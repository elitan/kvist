//! What a branch changed compared to another one: changed definitions as line diffs, and changed rows
//! as counts with a few samples.

#![deny(clippy::wildcard_enum_match_arm)]
#![deny(clippy::unreachable)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use kvist_store::{
    CommitId, DiffEntry, DiffRange, DiffValue, KvistStore, ReadSnapshot, next_prefix,
};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use ts_rs::TS;

use crate::ast::{
    ColumnDef, Expr, FunctionArg, FunctionArgMode, FunctionKind, FunctionReturns, FunctionType,
    Identity, ParallelSafety, Query, SelectItem, SetExpr, Volatility,
};
use crate::catalog::*;
use crate::composite::CompositeSchema;
use crate::deparse::{format_view_sql, has_default};
use crate::error::{SqlError, SqlResult};
use crate::eval::{RowEnv, eval_expr, pg_quote_ident};
use crate::executor::{
    coerce_column_value, default_expr_name, find_mutable_call, function_definition,
    trigger_definition,
};
use crate::extensions::{
    InstalledExtension, PREFIX_CAT_EXTENSION, extension_table_ids, implicit_extension,
};
use crate::pg_catalog::{col_default_sql, format_index_def, resolve_constraints, shown_expr};
use crate::types::{DataType, Value};

/// The most rows of each table that a caller can ask to see.
pub const MAX_SAMPLES: usize = 100;
/// Longer values are cut off in samples.
const MAX_CELL: usize = 100;
/// The most text of changed definitions in all, in bytes.
const MAX_SCHEMA_TEXT: usize = 1 << 20;
/// The most work to find the smallest line diff of a definition.
const MAX_LINE_PAIRS: usize = 4_000_000;

#[derive(Debug, Clone, Copy)]
pub struct DiffOptions {
    /// Rows to show of each table, at most [`MAX_SAMPLES`].
    pub samples: usize,
    /// Stop counting the changed rows of a table here.
    pub max_row_changes: u64,
    /// Cut off the changed definitions after this many bytes in all.
    pub max_schema_text: usize,
}

impl Default for DiffOptions {
    fn default() -> Self {
        Self {
            samples: 3,
            max_row_changes: 2_000_000,
            max_schema_text: MAX_SCHEMA_TEXT,
        }
    }
}

impl DiffOptions {
    /// The default without a number, and an error if it is too high.
    pub fn with_samples(samples: Option<usize>) -> SqlResult<Self> {
        let default = Self::default();
        let samples = samples.unwrap_or(default.samples);
        if samples > MAX_SAMPLES {
            return Err(SqlError::invalid_value(format!(
                "samples can be {MAX_SAMPLES} at most"
            )));
        }
        Ok(Self { samples, ..default })
    }
}

/// What `branch` changed compared to `base`, in all of their databases.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct BranchDiff {
    pub branch: String,
    pub base: String,
    /// The commits that were compared.
    pub branch_commit: u64,
    pub base_commit: u64,
    /// Both have the same schema and rows. The positions of sequences are not compared.
    pub identical: bool,
    /// Something is left out: rows of a table that were not counted, or the end of a definition.
    pub truncated: bool,
    pub schema: Vec<SchemaChange>,
    /// Tables with changed rows. Rows that only follow a changed definition do not count, like
    /// those that `ADD COLUMN` gave the default that the column has.
    pub tables: Vec<TableDiff>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Added,
    Removed,
    Modified,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct SchemaChange {
    pub database: String,
    /// `table`, `view`, `function`, `procedure`, `enum`, `composite type`, `sequence`, `schema`,
    /// `extension` or `database`. Constraints, indexes and triggers are part of their table or view.
    pub kind: String,
    pub name: String,
    pub change: Change,
    /// All lines of the definition: `-` before those that are gone, `+` before new ones, and a
    /// space before the others.
    pub diff: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct TableDiff {
    pub database: String,
    pub name: String,
    pub added: u64,
    pub removed: u64,
    pub modified: u64,
    /// There are more changes than those counted.
    pub truncated: bool,
    /// New columns that got another value in each row or at each time, like from `now()`. Whether
    /// one was changed after that is not known, so these do not count.
    pub not_compared: Vec<String>,
    /// A few of the changed rows.
    pub samples: Vec<RowSample>,
}

/// A changed row, by its primary key: with another key it is another row. Values are the text of
/// PostgreSQL, and long ones are cut off.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct RowSample {
    pub change: Change,
    /// By column. Of a modified row only the primary key and what differs, if there is a key. A
    /// renamed column has its new name in both.
    pub before: Option<BTreeMap<String, Option<String>>>,
    pub after: Option<BTreeMap<String, Option<String>>>,
}

/// Compare two branches. Reads only what differs, and holds little of the rows in memory.
pub fn branch_diff(
    store: &KvistStore,
    base: &str,
    branch: &str,
    options: DiffOptions,
) -> SqlResult<BranchDiff> {
    // Definitions can have deeply nested expressions.
    with_stack(JSON_STACK, || compare(store, base, branch, options))?
}

fn compare(
    store: &KvistStore,
    base: &str,
    branch: &str,
    options: DiffOptions,
) -> SqlResult<BranchDiff> {
    let snapshots = (store.read_branch(base)?, store.read_branch(branch)?);
    let (old, new) = (&snapshots.0, &snapshots.1);
    let mut schema = Vec::new();
    let mut tables = Vec::new();
    if old.root_page() != new.root_page() {
        // The default database has no prefix.
        let mut prefixes = BTreeSet::from([Vec::new()]);
        database_prefixes(old, &mut prefixes)?;
        database_prefixes(new, &mut prefixes)?;
        for prefix in &prefixes {
            let database = Database {
                store,
                name: database_name(prefix),
                prefix,
                old: Side::new(old, prefix)?,
                new: Side::new(new, prefix)?,
            };
            schema.extend(database.schema_changes()?);
            tables.extend(database.table_diffs(options)?);
        }
    }
    let is_cut = cut_schema(&mut schema, options.max_schema_text);
    Ok(BranchDiff {
        branch: branch.into(),
        base: base.into(),
        branch_commit: new.commit_id().0,
        base_commit: old.commit_id().0,
        identical: schema.is_empty() && tables.is_empty(),
        truncated: is_cut || tables.iter().any(|t| t.truncated),
        schema,
        tables,
    })
}

/// Keep `max` bytes of the definitions, in whole lines. All changes stay in the list.
fn cut_schema(schema: &mut [SchemaChange], max: usize) -> bool {
    let mut left = max;
    let mut is_cut = false;
    for change in schema {
        let text = &mut change.diff;
        if text.len() > left {
            let end = text.as_bytes()[..left].iter().rposition(|&b| b == b'\n');
            text.truncate(end.map_or(0, |end| end + 1));
            left = text.len();
            text.push_str(" -- the rest is left out");
            is_cut = true;
        }
        left = left.saturating_sub(text.len());
    }
    is_cut
}

/// Add the key prefix of every database but the default one, by skipping from one to the next.
fn database_prefixes(snap: &ReadSnapshot, found: &mut BTreeSet<Vec<u8>>) -> SqlResult<()> {
    let end = next_prefix(&[PREFIX_DB_NS]);
    let mut from = Some(vec![PREFIX_DB_NS]);
    while let Some(start) = from
        && let Some((key, _)) = (snap.range_limit(Some(&start), end.as_deref(), Some(1))?).pop()
    {
        let (prefix, _) = split_db_namespace(&key);
        from = if prefix.is_empty() {
            Some([&key[..], &[0]].concat())
        } else {
            found.insert(prefix.to_vec());
            next_prefix(prefix)
        };
    }
    Ok(())
}

/// The database with this key prefix.
fn database_name(prefix: &[u8]) -> String {
    match prefix {
        [_, name @ .., _] => String::from_utf8_lossy(name).into_owned(),
        _ => "postgres".into(),
    }
}

/// `name` with its schema, unless that is `public`.
fn label(schema: &str, name: &str) -> String {
    match schema.eq_ignore_ascii_case("public") {
        true => name.into(),
        false => format!("{schema}.{name}"),
    }
}

/// A database on both branches.
struct Database<'a> {
    store: &'a KvistStore,
    name: String,
    prefix: &'a [u8],
    old: Side<'a>,
    new: Side<'a>,
}

/// A database on one of the branches.
struct Side<'a> {
    view: DbScopedView<'a, ReadSnapshot>,
    /// By id.
    tables: BTreeMap<u32, TableSchema>,
}

impl<'a> Side<'a> {
    fn new(inner: &'a ReadSnapshot, prefix: &'a [u8]) -> SqlResult<Self> {
        let view = DbScopedView { inner, prefix };
        // A damaged entry shows in the schema.
        let tables = view.kv_scan_prefix(PREFIX_CAT_TABLE)?.into_iter();
        let tables = tables.filter_map(|(_, raw)| read_table(&raw).ok());
        let tables = tables.map(|t| (t.id, t)).collect();
        Ok(Self { view, tables })
    }
}

// ---- Schema

/// Every catalog key prefix under `\x01cat/`. Exhaustive dispatch here ensures any new catalog
/// prefix added to the engine is explicitly classified as a diffed schema object or ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CatalogPrefix {
    Object(CatalogKind),
    Meta,
    SeqCounter,
    Stats,
}

/// Every schema object kind included in branch diffs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CatalogKind {
    Table,
    View,
    Function,
    Enum,
    Composite,
    Domain,
    Sequence,
    Schema,
    Extension,
    Database,
}

impl CatalogKind {
    const fn prefix(self) -> &'static [u8] {
        match self {
            Self::Table => PREFIX_CAT_TABLE,
            Self::View => PREFIX_CAT_VIEW,
            Self::Function => PREFIX_CAT_FUNCTION,
            Self::Enum => PREFIX_CAT_ENUM,
            Self::Composite => PREFIX_CAT_COMPOSITE,
            Self::Domain => PREFIX_CAT_DOMAIN,
            Self::Sequence => PREFIX_CAT_SEQUENCE,
            Self::Schema => PREFIX_CAT_SCHEMA,
            Self::Extension => PREFIX_CAT_EXTENSION,
            Self::Database => PREFIX_CAT_DB,
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::View => "view",
            Self::Function => "function",
            Self::Enum => "enum",
            Self::Composite => "composite type",
            Self::Domain => "domain",
            Self::Sequence => "sequence",
            Self::Schema => "schema",
            Self::Extension => "extension",
            Self::Database => "database",
        }
    }

    const fn is_list(self) -> bool {
        match self {
            Self::View | Self::Function => false,
            Self::Table
            | Self::Enum
            | Self::Composite
            | Self::Domain
            | Self::Sequence
            | Self::Schema
            | Self::Extension
            | Self::Database => true,
        }
    }
}

impl CatalogPrefix {
    const ALL: [Self; 13] = [
        Self::Object(CatalogKind::Table),
        Self::Object(CatalogKind::View),
        Self::Object(CatalogKind::Function),
        Self::Object(CatalogKind::Enum),
        Self::Object(CatalogKind::Composite),
        Self::Object(CatalogKind::Domain),
        Self::Object(CatalogKind::Sequence),
        Self::Object(CatalogKind::Schema),
        Self::Object(CatalogKind::Extension),
        Self::Object(CatalogKind::Database),
        Self::Meta,
        Self::SeqCounter,
        Self::Stats,
    ];

    const fn prefix(self) -> &'static [u8] {
        match self {
            Self::Object(kind) => kind.prefix(),
            Self::Meta => PREFIX_CAT_META,
            Self::SeqCounter => PREFIX_CAT_SEQ,
            Self::Stats => PREFIX_CAT_STAT,
        }
    }

    fn classify(key: &[u8]) -> Option<(Self, &[u8])> {
        Self::ALL
            .into_iter()
            .find_map(|entry| key.strip_prefix(entry.prefix()).map(|rest| (entry, rest)))
    }
}

/// Catalog prefixes tracked by `branch_diff` and `schema_differs`.
pub const CATALOG_DIFF_KINDS: &[(&[u8], &str)] = &[
    (CatalogKind::Table.prefix(), CatalogKind::Table.label()),
    (CatalogKind::View.prefix(), CatalogKind::View.label()),
    (
        CatalogKind::Function.prefix(),
        CatalogKind::Function.label(),
    ),
    (CatalogKind::Enum.prefix(), CatalogKind::Enum.label()),
    (
        CatalogKind::Composite.prefix(),
        CatalogKind::Composite.label(),
    ),
    (CatalogKind::Domain.prefix(), CatalogKind::Domain.label()),
    (
        CatalogKind::Sequence.prefix(),
        CatalogKind::Sequence.label(),
    ),
    (CatalogKind::Schema.prefix(), CatalogKind::Schema.label()),
    (
        CatalogKind::Extension.prefix(),
        CatalogKind::Extension.label(),
    ),
    (
        CatalogKind::Database.prefix(),
        CatalogKind::Database.label(),
    ),
];

/// Catalog prefixes intentionally omitted from `branch_diff` (internal counters, sequence states, and stats).
pub const CATALOG_DIFF_IGNORED: &[&[u8]] = &[
    CatalogPrefix::Meta.prefix(),
    CatalogPrefix::SeqCounter.prefix(),
    CatalogPrefix::Stats.prefix(),
];

/// Whether two commits differ in the definition of anything, in any database. Reads only the
/// catalogs, so the cost does not depend on how far the commits or their rows are apart.
pub fn schema_differs(store: &KvistStore, a: CommitId, b: CommitId) -> SqlResult<bool> {
    let (a, b) = (store.read_commit(a)?, store.read_commit(b)?);
    let mut prefixes = BTreeSet::from([Vec::new()]);
    database_prefixes(&a, &mut prefixes)?;
    database_prefixes(&b, &mut prefixes)?;
    for prefix in &prefixes {
        // Not the whole catalog: metadata and sequence counters move with writes.
        for entry in CatalogPrefix::ALL {
            let kind = match entry {
                CatalogPrefix::Object(kind) => kind.prefix(),
                CatalogPrefix::Meta | CatalogPrefix::SeqCounter | CatalogPrefix::Stats => continue,
            };
            let start = [prefix, kind].concat();
            let end = next_prefix(&start);
            let range = DiffRange {
                start: Some(&start),
                end: end.as_deref(),
            };
            let mut differs = false;
            store.for_each_difference(&a, &b, range, |_| {
                differs = true;
                Ok::<_, SqlError>(false)
            })?;
            if differs {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Parts of a catalog entry that say nothing about the definition, or repeat another part.
const INTERNAL: [&str; 16] = [
    "id",
    // Of extensions: the ids of their tables.
    "tables",
    "function_id",
    "pk_index_id",
    "expression_types",
    "renames",
    "reads",
    "owner",
    "state_id",
    "state_column",
    "first",
    "first_is_called",
    // Of columns, where they are only what the statement said. The constraints are in lists.
    "primary_key",
    "unique",
    "check_expr",
    "references",
];

/// A line of a definition. Whether a comma follows depends on the lines after it, so it is not part of
/// what is compared. A value in it can have line breaks.
struct Line {
    text: String,
    has_comma: bool,
}

impl PartialEq for Line {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

/// An entry of the catalog.
struct Object {
    kind: &'static str,
    name: String,
    /// What stays when it gets another name.
    id: Option<u32>,
    lines: Vec<Line>,
    /// The lines are parts that say all there is, not a text like the body of a function.
    is_list: bool,
    /// For what the lines do not tell.
    stored: Json,
}

impl Database<'_> {
    fn schema_changes(&self) -> SqlResult<Vec<SchemaChange>> {
        let start = [self.prefix, b"\x01cat/"].concat();
        let end = next_prefix(&start);
        let range = DiffRange {
            start: Some(&start),
            end: end.as_deref(),
        };
        let (old, new) = (self.old.view.inner, self.new.view.inner);
        let mut pairs = Vec::new();
        for entry in self.store.diff_snapshots(old, new, range)?.0 {
            let (key, old, new) = match entry {
                DiffEntry::Added { key, value } => (key, None, Some(value)),
                DiffEntry::Removed { key, old_value } => (key, Some(old_value), None),
                DiffEntry::Modified {
                    key,
                    old_value,
                    new_value,
                } => (key, Some(old_value), Some(new_value)),
            };
            let key = &key[self.prefix.len()..];
            if let Some((
                CatalogPrefix::Meta | CatalogPrefix::SeqCounter | CatalogPrefix::Stats,
                _,
            )) = CatalogPrefix::classify(key)
            {
                continue;
            }
            let old = read_object(key, old.as_deref(), &self.old);
            let new = read_object(key, new.as_deref(), &self.new);
            pairs.push((old, new));
        }
        join_renamed(&mut pairs);
        Ok((pairs.iter())
            .filter_map(|(old, new)| self.schema_change(old.as_ref(), new.as_ref()))
            .collect())
    }

    fn schema_change(&self, old: Option<&Object>, new: Option<&Object>) -> Option<SchemaChange> {
        let object = new.or(old)?;
        fn lines(o: Option<&Object>) -> &[Line] {
            o.map_or(&[], |o| &o.lines)
        }
        let mut diff = String::new();
        let mut is_changed = false;
        let changes = line_diff(lines(old), lines(new));
        for (sign, line) in &changes {
            is_changed |= *sign != ' ';
            write_line(&mut diff, *sign, line);
            // Columns can only move by making them again, at the end.
            if *sign == '+' && object.is_list && changes.contains(&('-', line)) {
                diff.pop();
                diff.push_str(" -- moved\n");
            }
        }
        if !is_changed {
            // The same text may stand for something else, like a literal of another type.
            let (path, old, new) = first_difference(&old?.stored, &new?.stored)?;
            for (sign, value) in [('-', old), ('+', new)] {
                let text = format!("-- {path}: {value}");
                write_line(&mut diff, sign, &Line::from(text));
            }
        }
        diff.pop();
        Some(SchemaChange {
            database: self.name.clone(),
            kind: object.kind.into(),
            name: object.name.clone(),
            change: change_of(old.is_some(), new.is_some()),
            diff,
        })
    }
}

fn change_of(is_in_old: bool, is_in_new: bool) -> Change {
    match (is_in_old, is_in_new) {
        (false, _) => Change::Added,
        (_, false) => Change::Removed,
        _ => Change::Modified,
    }
}

/// Entries have the name in their key. Turn what was removed and added under another one into a change.
fn join_renamed(pairs: &mut Vec<(Option<Object>, Option<Object>)>) {
    let id = |o: &Object| Some((o.kind, o.id?));
    let mut removed: HashMap<_, _> = (pairs.iter().enumerate())
        .filter(|(_, (_, new))| new.is_none())
        .filter_map(|(i, (old, _))| Some((id(old.as_ref()?)?, i)))
        .collect();
    for i in 0..pairs.len() {
        if let (None, Some(new)) = &pairs[i]
            && let Some(from) = id(new).and_then(|id| removed.remove(&id))
        {
            pairs[i].0 = pairs[from].0.take();
        }
    }
    pairs.retain(|(old, new)| old.is_some() || new.is_some());
}

/// The entry at `key`, or `None` if there is no such object.
fn read_object(key: &[u8], raw: Option<&[u8]>, side: &Side<'_>) -> Option<Object> {
    let Some((CatalogPrefix::Object(kind), suffix)) = CatalogPrefix::classify(key) else {
        let raw = raw?;
        let suffix = key.strip_prefix(b"\x01cat/").unwrap_or(key);
        let key = String::from_utf8_lossy(suffix);
        return Some(Object {
            kind: "object",
            name: key.replace('\0', " ").trim_end().into(),
            id: None,
            lines: text_lines(&String::from_utf8_lossy(raw)),
            is_list: false,
            stored: Json::Null,
        });
    };
    let key = String::from_utf8_lossy(suffix);
    if kind == CatalogKind::Extension {
        // One of them is there without an entry, and dropping it adds one.
        let extension = match raw {
            Some(raw) => from_json(raw),
            None => implicit_extension(&key).ok_or_else(|| SqlError::internal("no entry")),
        };
        if raw.is_none() || extension.is_ok() {
            return extension.ok().filter(|e| !e.dropped).map(|e| Object {
                kind: kind.label(),
                name: e.name.clone(),
                id: None,
                lines: extension_lines(&e),
                is_list: kind.is_list(),
                stored: json(&e),
            });
        }
    }
    let raw = raw?;
    // A damaged entry is no reason to hide the others, nor is it one to hide that it changed.
    let object = object_of(kind, raw, side).unwrap_or_else(|_| Object {
        kind: kind.label(),
        name: key.replace('\0', " ").trim_end().into(),
        id: None,
        lines: text_lines(&String::from_utf8_lossy(raw)),
        is_list: false,
        stored: Json::Null,
    });
    Some(object)
}

fn object_of(kind: CatalogKind, raw: &[u8], side: &Side<'_>) -> SqlResult<Object> {
    let mut object = Object {
        kind: kind.label(),
        name: String::new(),
        id: None,
        lines: Vec::new(),
        is_list: kind.is_list(),
        stored: Json::Null,
    };
    match kind {
        CatalogKind::Table => {
            let mut t = read_table(raw)?;
            t.fill_names();
            sort_parts(&mut t);
            object.name = label(&t.schema, &t.name);
            object.id = Some(t.id);
            if t.is_matview() {
                object.kind = "materialized view";
                object.is_list = false;
                object.lines = matview_lines(&t);
            } else {
                object.lines = table_lines(&t, side)?;
            }
            // `'x'` and `'x'::text` are the same default, and so are NULL and none.
            // `missing` and `min_version` describe how rows are stored, not the schema.
            t.min_version = None;
            for c in &mut t.columns {
                let default = c.default_expr.as_ref().filter(|_| has_default(c));
                c.default_expr = default.map(|e| shown_expr(e, c));
                c.missing = None;
                c.missing_value = None;
            }
            object.stored = json(&t);
        }
        CatalogKind::View => {
            let mut v = read_view(raw)?;
            v.triggers.sort_by(|a, b| a.name.cmp(&b.name));
            let name = relation(&v.schema, &v.name);
            object.name = label(&v.schema, &v.name);
            object.lines = vec![format!("CREATE VIEW {name} AS").into()];
            let query = format_view_sql(&v.query);
            object.lines.extend(query.split('\n').map(|line| {
                let item = line.strip_suffix(',');
                Line {
                    text: item.unwrap_or(line).into(),
                    has_comma: item.is_some(),
                }
            }));
            object
                .lines
                .extend(trigger_lines(&v.triggers, &v.schema, &v.name));
            object.stored = json(&v);
        }
        CatalogKind::Function => {
            let f: FunctionSchema = from_json(raw)?;
            object.kind = f.kind.name();
            object.name = label(&f.schema, &f.signature());
            object.lines = text_lines(function_definition(&f).trim_end_matches('\n'));
            object.stored = json(&f);
        }
        CatalogKind::Enum => {
            let e: EnumSchema = from_json(raw)?;
            let name = relation(&e.schema, &e.name);
            let labels = e.variants.iter().map(|v| quote(v)).collect();
            object.name = label(&e.schema, &e.name);
            object.lines = block(format!("CREATE TYPE {name} AS ENUM ("), labels, ");");
            object.stored = json(&e);
        }
        CatalogKind::Composite => {
            let c: CompositeSchema = from_json(raw)?;
            let name = relation(&c.schema, &c.name);
            let fields = c.fields.iter().map(|f| {
                let ty = type_sql(&f.column());
                format!("{} {ty}", pg_quote_ident(&f.name))
            });
            object.name = label(&c.schema, &c.name);
            object.id = Some(c.id);
            object.lines = block(format!("CREATE TYPE {name} AS ("), fields.collect(), ");");
            object.stored = json(&c);
        }
        CatalogKind::Domain => {
            let d: DomainSchema = from_json(raw)?;
            object.name = label(&d.schema, &d.name);
            object.id = Some(d.id);
            object.lines = domain_create_statements(&d)
                .into_iter()
                .map(Into::into)
                .collect();
            object.stored = json(&d);
        }
        CatalogKind::Sequence => {
            let s: SequenceSchema = from_json(raw)?;
            object.name = label(&s.schema, &s.name);
            object.id = Some(s.id);
            object.lines = sequence_lines(&s, side);
            object.stored = json(&s);
        }
        CatalogKind::Schema => {
            let s: SchemaMeta = from_json(raw)?;
            object.lines = vec![format!("CREATE SCHEMA {};", pg_quote_ident(&s.name)).into()];
            object.name = s.name;
        }
        CatalogKind::Extension => {
            let e: InstalledExtension = from_json(raw)?;
            object.name = e.name.clone();
            object.lines = extension_lines(&e);
            object.stored = json(&e);
        }
        CatalogKind::Database => {
            let d: DatabaseMeta = from_json(raw)?;
            object.lines = vec![format!("CREATE DATABASE {};", pg_quote_ident(&d.name)).into()];
            object.name = d.name;
        }
    }
    Ok(object)
}

/// Write out the names that follow from the one of the table, and put the parts in the order of their
/// names. Making one again puts it last, which changes nothing.
fn sort_parts(t: &mut TableSchema) {
    fn sort<T>(names: &mut Vec<String>, parts: &mut Vec<T>) {
        let mut pairs: Vec<_> = names.drain(..).zip(parts.drain(..)).collect();
        pairs.sort_by(|a, b| a.0.cmp(&b.0));
        (*names, *parts) = pairs.into_iter().unzip();
    }
    sort(&mut t.unique_names, &mut t.unique_constraints);
    t.check_validated.resize(t.check_constraints.len(), true);
    let mut checks: Vec<_> = t
        .check_names
        .drain(..)
        .zip(t.check_constraints.drain(..))
        .zip(t.check_validated.drain(..))
        .map(|((name, expr), validated)| (name, expr, validated))
        .collect();
    checks.sort_by(|a, b| a.0.cmp(&b.0));
    for (name, expr, validated) in checks {
        t.check_names.push(name);
        t.check_constraints.push(expr);
        t.check_validated.push(validated);
    }
    t.pk_name = (!t.primary_key.is_empty()).then(|| t.primary_key_constraint_name());
    for fk in &mut t.foreign_keys {
        fk.name = Some(fk.constraint_name(&t.name));
    }
    t.foreign_keys.sort_by(|a, b| a.name.cmp(&b.name));
    t.indexes.sort_by(|a, b| a.name.cmp(&b.name));
    t.triggers.sort_by(|a, b| a.name.cmp(&b.name));
    t.policies.sort_by(|a, b| a.name.cmp(&b.name));
}

fn json(entry: &impl Serialize) -> Json {
    serde_json::to_value(entry).unwrap_or_default()
}

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The name with its schema, also if that is `public`.
fn relation(schema: &str, name: &str) -> String {
    format!("{}.{}", pg_quote_ident(schema), pg_quote_ident(name))
}

fn type_sql(c: &ColumnDef) -> String {
    let precision = c.char_max_length.or(c.numeric_precision.map(u32::from));
    let name = c.type_display.as_deref();
    format_type_sql(&c.data_type, precision, c.numeric_scale, name)
}

fn matview_lines(t: &TableSchema) -> Vec<Line> {
    let name = relation(&t.schema, &t.name);
    let mut lines = vec![format!("CREATE MATERIALIZED VIEW {name} AS").into()];
    if let Some(query) = &t.matview_query {
        lines.extend(query.split('\n').map(|line| {
            let item = line.strip_suffix(',');
            Line {
                text: item.unwrap_or(line).into(),
                has_comma: item.is_some(),
            }
        }));
    }
    lines.extend(
        t.indexes
            .iter()
            .map(|i| format!("{};", format_index_def(t, i)).into()),
    );
    lines
}

fn type_sql_in_view(c: &ColumnDef, view: &dyn KvView) -> String {
    if let (DataType::Array(_), Some(disp)) = (&c.data_type, c.type_display.as_deref()) {
        let (schema, name) = disp.split_once('.').unwrap_or(("public", disp));
        if let Ok(Some(dom)) = load_domain(view, schema, name)
            && matches!(dom.base_type, DataType::Array(_))
        {
            return match disp.split_once('.') {
                Some((s, n)) => relation(s, n),
                None => pg_quote_ident(disp),
            };
        }
    }
    type_sql(c)
}

fn table_lines(t: &TableSchema, side: &Side<'_>) -> SqlResult<Vec<Line>> {
    let mut items: Vec<String> = Vec::new();
    for (i, c) in t.columns.iter().enumerate() {
        let mut item = format!(
            "{} {}",
            pg_quote_ident(&c.name),
            type_sql_in_view(c, &side.view)
        );
        if !c.nullable {
            item.push_str(" NOT NULL");
        }
        match (col_default_sql(t, i), c.identity) {
            (_, Some(Identity::Always)) => item.push_str(" GENERATED ALWAYS AS IDENTITY"),
            (_, Some(Identity::ByDefault)) => item.push_str(" GENERATED BY DEFAULT AS IDENTITY"),
            (Some(e), None) if c.generated_expr.is_some() => {
                item.push_str(&format!(" GENERATED ALWAYS AS ({e}) STORED"));
            }
            (Some(e), None) => item.push_str(&format!(" DEFAULT {e}")),
            (None, None) => {}
        }
        items.push(item);
    }
    let find = |schema: &str, name: &str| {
        Ok(load_table_in_schema(&side.view, schema, name)?.map(Arc::new))
    };
    let constraints = resolve_constraints(&side.view, t, 0, &find)?;
    items.extend((constraints.iter()).map(|c| {
        let name = pg_quote_ident(&c.conname);
        format!("CONSTRAINT {name} {}", c.definition)
    }));
    let head = format!("CREATE TABLE {} (", relation(&t.schema, &t.name));
    let mut lines = block(head, items, ");");
    let of_constraint = |name: &str| {
        let mut backed = constraints
            .iter()
            .filter(|c| matches!(&*c.contype, "p" | "u"));
        backed.any(|c| c.conname.eq_ignore_ascii_case(name))
    };
    let indexes = t.indexes.iter().filter(|i| !of_constraint(&i.name));
    lines.extend(indexes.map(|i| format!("{};", format_index_def(t, i)).into()));
    lines.extend(trigger_lines(&t.triggers, &t.schema, &t.name));
    let rel = relation(&t.schema, &t.name);
    if t.row_security_enabled {
        lines.push(format!("ALTER TABLE {rel} ENABLE ROW LEVEL SECURITY;").into());
    }
    if t.row_security_forced {
        lines.push(format!("ALTER TABLE {rel} FORCE ROW LEVEL SECURITY;").into());
    }
    for p in &t.policies {
        lines.push(format!("{};", p.to_create_sql(&t.schema, &t.name)).into());
    }
    Ok(lines)
}

fn trigger_lines<'a>(
    triggers: &'a [TriggerSchema],
    schema: &'a str,
    name: &'a str,
) -> impl Iterator<Item = Line> + 'a {
    let text = move |t| trigger_definition(t, (schema, name), &[], false);
    triggers.iter().map(move |t| format!("{};", text(t)).into())
}

fn sequence_lines(s: &SequenceSchema, side: &Side<'_>) -> Vec<Line> {
    let name = relation(&s.schema, &s.name);
    let mut lines = vec![
        format!(
            "CREATE SEQUENCE {name} AS {}",
            s.data_type.pg_display_name()
        ),
        format!("    START WITH {}", s.start),
        format!("    INCREMENT BY {}", s.increment),
        format!("    MINVALUE {}", s.min_value),
        format!("    MAXVALUE {}", s.max_value),
        format!("    CACHE {}", s.cache),
    ];
    if s.cycle {
        lines.push("    CYCLE".into());
    }
    lines.push(";".into());
    if let Some((table, column)) = &s.owner {
        let table = match side.tables.get(table) {
            Some(t) => relation(&t.schema, &t.name),
            None => "?".into(),
        };
        let column = pg_quote_ident(column);
        lines.push(format!("ALTER SEQUENCE {name} OWNED BY {table}.{column};"));
    }
    lines.into_iter().map(Line::from).collect()
}

fn extension_lines(e: &InstalledExtension) -> Vec<Line> {
    let (name, schema) = (pg_quote_ident(&e.name), pg_quote_ident(&e.schema));
    let version = quote(&e.version);
    vec![format!("CREATE EXTENSION {name} WITH SCHEMA {schema} VERSION {version};").into()]
}

impl From<String> for Line {
    fn from(text: String) -> Self {
        Self {
            text,
            has_comma: false,
        }
    }
}

fn text_lines(text: &str) -> Vec<Line> {
    text.split('\n').map(|l| l.to_string().into()).collect()
}

/// A list in brackets, with a line for each of the `items`.
fn block(head: String, items: Vec<String>, end: &str) -> Vec<Line> {
    let count = items.len();
    let items = items.into_iter().enumerate().map(|(i, item)| Line {
        text: format!("    {item}"),
        has_comma: i + 1 < count,
    });
    let mut lines = vec![head.into()];
    lines.extend(items);
    lines.push(end.to_string().into());
    lines
}

fn write_line(out: &mut String, sign: char, line: &Line) {
    let comma = if line.has_comma { "," } else { "" };
    for part in format!("{}{comma}", line.text).split('\n') {
        out.push(sign);
        out.push_str(part);
        out.push('\n');
    }
}

/// The lines of both, with `-` for those only in `old` and `+` for those only in `new`.
fn line_diff<'a>(mut old: &'a [Line], mut new: &'a [Line]) -> Vec<(char, &'a Line)> {
    let mut out = Vec::new();
    while let ([_, old_rest @ ..], [line, new_rest @ ..]) = (old, new)
        && old[0] == *line
    {
        out.push((' ', line));
        (old, new) = (old_rest, new_rest);
    }
    let same_end = (old.iter().rev().zip(new.iter().rev()))
        .take_while(|(a, b)| a == b)
        .count();
    let end = &new[new.len() - same_end..];
    old = &old[..old.len() - same_end];
    new = &new[..new.len() - same_end];

    // `common[i * width + j]` is how many lines `old[i..]` and `new[j..]` can share.
    let width = new.len() + 1;
    let is_small = old.len().saturating_mul(new.len()) <= MAX_LINE_PAIRS;
    if is_small {
        let mut common = vec![0u32; (old.len() + 1) * width];
        for i in (0..old.len()).rev() {
            for j in (0..new.len()).rev() {
                common[i * width + j] = match old[i] == new[j] {
                    true => common[(i + 1) * width + j + 1] + 1,
                    false => common[(i + 1) * width + j].max(common[i * width + j + 1]),
                };
            }
        }
        let (mut i, mut j) = (0, 0);
        while i < old.len() && j < new.len() {
            if old[i] == new[j] {
                out.push((' ', &new[j]));
                (i, j) = (i + 1, j + 1);
            } else if common[(i + 1) * width + j] >= common[i * width + j + 1] {
                out.push(('-', &old[i]));
                i += 1;
            } else {
                out.push(('+', &new[j]));
                j += 1;
            }
        }
        (old, new) = (&old[i..], &new[j..]);
    }
    out.extend(old.iter().map(|l| ('-', l)));
    out.extend(new.iter().map(|l| ('+', l)));
    out.extend(end.iter().map(|l| (' ', l)));
    out
}

/// Where two entries differ first, and what they have there.
#[allow(clippy::wildcard_enum_match_arm)] // Mismatched `serde_json::Value` pairs fall through to direct equality.
fn first_difference(old: &Json, new: &Json) -> Option<(String, String, String)> {
    let inside = |key: &str, old: &Json, new: &Json| {
        let (path, old, new) = first_difference(old, new)?;
        let dot = if path.is_empty() { "" } else { "." };
        Some((format!("{key}{dot}{path}"), old, new))
    };
    match (old, new) {
        (Json::Object(a), Json::Object(b)) => {
            let keys: BTreeSet<&String> = a.keys().chain(b.keys()).collect();
            let get = |map: &serde_json::Map<String, Json>, key: &str| {
                map.get(key).cloned().unwrap_or_default()
            };
            (keys.into_iter().filter(|k| !INTERNAL.contains(&k.as_str())))
                .find_map(|k| inside(k, &get(a, k), &get(b, k)))
        }
        (Json::Array(a), Json::Array(b)) if a.len() == b.len() => (a.iter().zip(b).enumerate())
            .find_map(|(i, (old, new))| inside(&i.to_string(), old, new)),
        _ => (old != new).then(|| (String::new(), old.to_string(), new.to_string())),
    }
}

// ---- Rows

/// A table before and after.
type TablePair<'a> = (Option<&'a TableSchema>, Option<&'a TableSchema>);

impl Database<'_> {
    fn table_diffs(&self, options: DiffOptions) -> SqlResult<Vec<TableDiff>> {
        let mut diffs = Vec::new();
        for (old, new) in self.table_pairs() {
            diffs.extend(self.table_diff(old, new, options)?);
        }
        Ok(diffs)
    }

    /// The tables with the same name, and then those with the same id, which were renamed.
    fn table_pairs(&self) -> Vec<TablePair<'_>> {
        let mut pairs = BTreeMap::<_, TablePair<'_>>::new();
        for t in self.old.tables.values().filter(|t| !t.is_matview()) {
            pairs.entry((&t.schema, &t.name)).or_default().0 = Some(t);
        }
        for t in self.new.tables.values().filter(|t| !t.is_matview()) {
            pairs.entry((&t.schema, &t.name)).or_default().1 = Some(t);
        }
        let gone = pairs.values().filter(|(_, new)| new.is_none());
        let mut gone: HashMap<u32, _> = gone
            .filter_map(|(old, _)| Some((old.as_ref()?.id, *old)))
            .collect();
        for (old, new) in pairs.values_mut() {
            if let (None, Some(new)) = (&old, new) {
                *old = gone.remove(&new.id).flatten();
            }
        }
        let is_left = |(old, new): &TablePair<'_>| {
            new.is_some() || old.is_some_and(|old| gone.contains_key(&old.id))
        };
        pairs.into_values().filter(is_left).collect()
    }

    fn table_diff(
        &self,
        old: Option<&TableSchema>,
        new: Option<&TableSchema>,
        options: DiffOptions,
    ) -> SqlResult<Option<TableDiff>> {
        let mut rows = RowDiff::new(old, new, options);
        let (a, b) = (self.old.view.inner, self.new.view.inner);
        let start_of = |t: &TableSchema| [self.prefix, &row_prefix(t.id)].concat();
        if let (Some(old), Some(new)) = (old, new)
            && old.id == new.id
        {
            let start = start_of(old);
            let end = next_prefix(&start);
            let range = DiffRange {
                start: Some(&start),
                end: end.as_deref(),
            };
            self.store.for_each_difference(a, b, range, |d| {
                rows.add(d.old.map(RawRow::Shared), d.new.map(RawRow::Shared))
            })?;
        } else {
            // Different tables: all rows of one are gone, and all of the other are new.
            for (table, snap) in [(old, a), (new, b)] {
                let Some(table) = table else { continue };
                let is_old = std::ptr::eq(snap, a);
                let read = snap.for_each_prefix(&start_of(table), |_, raw| {
                    let row = Some(RawRow::Bytes(raw));
                    match is_old {
                        true => rows.add(row, None),
                        false => rows.add(None, row),
                    }
                });
                read.map_err(|e| e.map_or_else(|e| e, SqlError::from))?;
            }
        }
        Ok(rows.finish(&self.name))
    }
}

/// The stored bytes of a row, which may not be read yet.
enum RawRow<'a> {
    Shared(DiffValue<'a>),
    Bytes(&'a [u8]),
}

impl RawRow<'_> {
    fn byte_len(&self) -> usize {
        match self {
            Self::Shared(value) => value.len(),
            Self::Bytes(raw) => raw.len(),
        }
    }

    fn read(&self) -> SqlResult<Vec<u8>> {
        match self {
            Self::Shared(value) => Ok(value.read()?),
            Self::Bytes(raw) => Ok(raw.to_vec()),
        }
    }

    fn decode(&self, table: &Option<(&TableSchema, RowDecoder)>) -> SqlResult<Vec<Value>> {
        Ok(decode_raw(self.read()?, table))
    }
}

fn decode_raw(raw: Vec<u8>, table: &Option<(&TableSchema, RowDecoder)>) -> Vec<Value> {
    let row = table
        .as_ref()
        .and_then(|(_, decoder)| decoder.decode(&raw).ok());
    // Show what is there if a row is damaged.
    row.unwrap_or_else(|| vec![Value::Bytea(raw)])
}

/// Counts the changed rows of a table.
struct RowDiff<'a> {
    old: Option<(&'a TableSchema, RowDecoder)>,
    new: Option<(&'a TableSchema, RowDecoder)>,
    /// If the table is on both sides.
    columns: Option<Columns>,
    /// If rows may have other keys and still be the same.
    moved: Option<Moved>,
    max_samples: usize,
    max_changes: u64,
    /// Including those that turned out to be no change.
    seen: u64,
    /// By [`Change`].
    counts: [u64; 3],
    samples: [Vec<RowSample>; 3],
    truncated: bool,
}

impl<'a> RowDiff<'a> {
    fn new(
        old: Option<&'a TableSchema>,
        new: Option<&'a TableSchema>,
        options: DiffOptions,
    ) -> Self {
        let both = old.zip(new);
        let columns = both.map(|(old, new)| Columns::new(old, new));
        let has_other_key = columns.as_ref().is_some_and(|c| c.has_other_key)
            || both.is_some_and(|(old, new)| old.id != new.id);
        let decoder = |t: &'a TableSchema| (t, RowDecoder::new(t));
        Self {
            old: old.map(decoder),
            new: new.map(decoder),
            columns,
            moved: has_other_key.then(Moved::default),
            max_samples: options.samples.min(MAX_SAMPLES),
            max_changes: options.max_row_changes,
            seen: 0,
            counts: [0; 3],
            samples: Default::default(),
            truncated: false,
        }
    }

    /// Returns whether to go on.
    fn add(&mut self, old: Option<RawRow<'_>>, new: Option<RawRow<'_>>) -> SqlResult<bool> {
        if self.seen == self.max_changes {
            self.truncated = true;
            return Ok(false);
        }
        let change = change_of(old.is_some(), new.is_some());
        let wants_sample = self.samples[change as usize].len() < self.max_samples;
        let is_reshaped = self.columns.as_ref().is_some_and(|c| !c.are_same);
        // Trailing xmin bytes are version metadata, not row data. Skip rows whose column payloads
        // are byte-for-byte identical.
        let (old_bytes, new_bytes) = if let (Some(o), Some(n)) = (&old, &new)
            && o.byte_len().abs_diff(n.byte_len()) <= 4
        {
            let ob = o.read()?;
            let nb = n.read()?;
            if crate::types::row_payloads_equal(&ob, &nb) {
                return Ok(true);
            }
            (Some(ob), Some(nb))
        } else {
            (None, None)
        };
        self.seen += 1;
        if !wants_sample && self.moved.is_none() && !(is_reshaped && change == Change::Modified) {
            self.counts[change as usize] += 1;
            return Ok(true);
        }
        let old = match (old_bytes, old) {
            (Some(raw), _) => Some(decode_raw(raw, &self.old)),
            (None, Some(raw)) => Some(raw.decode(&self.old)?),
            (None, None) => None,
        };
        let new = match (new_bytes, new) {
            (Some(raw), _) => Some(decode_raw(raw, &self.new)),
            (None, Some(raw)) => Some(raw.decode(&self.new)?),
            (None, None) => None,
        };
        if let Some(columns) = &self.columns {
            if let (Some(old), Some(new)) = (&old, &new)
                && !columns.are_same
                && !columns.is_changed(old, new)
            {
                return Ok(true);
            }
            if let Some(moved) = &mut self.moved {
                moved.add(columns, old.as_deref(), new.as_deref());
            }
        }
        self.counts[change as usize] += 1;
        if wants_sample {
            let sample = self.sample(change, old, new);
            self.samples[change as usize].push(sample);
        }
        Ok(true)
    }

    /// `None` if there is nothing to tell.
    fn finish(mut self, database: &str) -> Option<TableDiff> {
        let (table, _) = self.new.as_ref().or(self.old.as_ref())?;
        if !self.truncated && self.moved.as_ref().is_some_and(Moved::is_same) {
            self.counts = [0; 3];
            self.samples = Default::default();
        }
        let not_compared = match &self.columns {
            Some(columns) if self.seen > 0 => columns.unknown.clone(),
            Some(_) | None => Vec::new(),
        };
        let [added, removed, modified] = self.counts;
        if added + removed + modified == 0 && !self.truncated && not_compared.is_empty() {
            return None;
        }
        // Some of each kind.
        let mut samples = Vec::new();
        let mut kinds = self.samples.map(Vec::into_iter);
        for _ in 0..self.max_samples {
            samples.extend(kinds.iter_mut().filter_map(Iterator::next));
        }
        samples.truncate(self.max_samples);
        Some(TableDiff {
            database: database.into(),
            name: label(&table.schema, &table.name),
            added,
            removed,
            modified,
            truncated: self.truncated,
            not_compared,
            samples,
        })
    }

    fn sample(
        &self,
        change: Change,
        old: Option<Vec<Value>>,
        new: Option<Vec<Value>>,
    ) -> RowSample {
        let cells =
            |table: &Option<(&TableSchema, RowDecoder)>, row: Option<Vec<Value>>| -> Cells {
                let columns = table.as_ref()?.0.columns.iter();
                let text = |v: &Value| (!v.is_null()).then(|| v.to_pg_text());
                Some((columns.zip(&row?).map(|(c, v)| (c.name.clone(), text(v)))).collect())
            };
        let (mut before, mut after) = (cells(&self.old, old), cells(&self.new, new));
        if let (Some(before), Some(after), Some((table, _))) = (&mut before, &mut after, &self.new)
        {
            for (from, to) in self.columns.iter().flat_map(|c| &c.renamed) {
                if let Some(value) = before.remove(from) {
                    before.insert(to.clone(), value);
                }
            }
            let is_key = |name: &str| {
                let mut key = table.primary_key.iter();
                table.primary_key.is_empty() || key.any(|&c| table.columns[c].name == name)
            };
            let was = before.clone();
            before.retain(|name, v| is_key(name) || after.get(name).is_some_and(|now| now != v));
            after.retain(|name, v| is_key(name) || was.get(name).unwrap_or(&None) != v);
        }
        let full = before.clone();
        shorten(&mut before, &after);
        shorten(&mut after, &full);
        RowSample {
            change,
            before,
            after,
        }
    }
}

/// How the columns of a table changed, to tell apart the rows whose data did too. Statements like
/// `ADD COLUMN` write all rows again.
struct Columns {
    /// No row had to be written again.
    are_same: bool,
    /// The rows have other keys, or could have.
    has_other_key: bool,
    /// Positions before and after, and whether the type is the same. Without generated columns.
    kept: Vec<(usize, usize, bool)>,
    /// The names before and after of those of `kept` with another one.
    renamed: Vec<(String, String)>,
    /// The position, and the value for the rows that were there. `None` if that is not known.
    added: Vec<(usize, Option<Value>)>,
    /// The names of those of `added` without a value.
    unknown: Vec<String>,
}

impl Columns {
    fn new(old: &TableSchema, new: &TableSchema) -> Self {
        let generated = |c: &ColumnDef| c.generated_expr.as_ref().map(format_expr_sql);
        let positions = |t: &TableSchema| -> HashMap<String, usize> {
            let names = t.columns.iter().enumerate();
            names.map(|(i, c)| (c.name.clone(), i)).collect()
        };
        let (in_old, in_new) = (positions(old), positions(new));
        // `ALTER TABLE` only adds columns at the end. So one with a new name that is between the same
        // others as one that is gone is that one. At the end, only the type can tell.
        let mut gone: HashMap<usize, Vec<usize>> = HashMap::new();
        let mut others = 0;
        for (i, c) in old.columns.iter().enumerate() {
            match in_new.contains_key(&c.name) {
                true => others += 1,
                false => gone.entry(others).or_default().push(i),
            }
        }
        let mut before = 0;
        let mut columns = Self {
            are_same: false,
            has_other_key: false,
            kept: Vec::new(),
            renamed: Vec::new(),
            added: Vec::new(),
            unknown: Vec::new(),
        };
        for (i, c) in new.columns.iter().enumerate() {
            let has_type_of = |o: usize| type_sql(&old.columns[o]) == type_sql(c);
            let from = match in_old.get(&c.name) {
                Some(&o) => {
                    before += 1;
                    Some(o)
                }
                None => gone.get_mut(&before).and_then(|gone| {
                    let same = gone.iter().position(|&o| has_type_of(o));
                    let is_between = before < others && !gone.is_empty();
                    let at = same.or(is_between.then_some(0))?;
                    let o = gone.remove(at);
                    let names = (old.columns[o].name.clone(), c.name.clone());
                    columns.renamed.push(names);
                    Some(o)
                }),
            };
            // The value of a generated column follows from the others.
            if c.generated_expr.is_some() {
                continue;
            }
            match from {
                Some(o) => columns.kept.push((o, i, has_type_of(o))),
                None => {
                    let value = first_value(c);
                    if value.is_none() {
                        columns.unknown.push(c.name.clone());
                    }
                    columns.added.push((i, value));
                }
            }
        }
        let same = |(a, b): (&ColumnDef, &ColumnDef)| {
            a.name == b.name && type_sql(a) == type_sql(b) && generated(a) == generated(b)
        };
        columns.are_same = old.columns.len() == new.columns.len()
            && old.columns.iter().zip(&new.columns).all(same);
        // The names in the new table.
        let key = |t: &TableSchema, is_old: bool| -> Option<Vec<String>> {
            let names = t.primary_key.iter().map(|&c| {
                let name = &t.columns[c].name;
                let renamed = columns
                    .renamed
                    .iter()
                    .find(|(from, _)| is_old && from == name);
                renamed.map_or(name, |(_, to)| to).clone()
            });
            t.has_pk_row_key().then(|| names.collect())
        };
        columns.has_other_key = key(old, true) != key(new, false);
        columns
    }

    fn is_changed(&self, old: &[Value], new: &[Value]) -> bool {
        !(self.kept.iter()).all(|&(o, n, same_type)| is_same(at(old, o), at(new, n), same_type))
            || (self.added.iter()).any(|(n, first)| !is_first(first, at(new, *n)))
    }
}

/// Whether an added column can have its first value.
fn is_first(first: &Option<Value>, value: &Value) -> bool {
    match first {
        Some(first) => first == value,
        // Whatever it was, functions like `now()` do not give NULL.
        None => !value.is_null(),
    }
}

fn at(row: &[Value], column: usize) -> &Value {
    row.get(column).unwrap_or(&Value::Null)
}

/// What `ADD COLUMN` gives the rows that are there already, unless it can differ between them.
fn first_value(c: &ColumnDef) -> Option<Value> {
    if let Some(missing) = &c.missing_value {
        return Some(missing.clone());
    }
    if c.auto_increment || c.identity.is_some() {
        return None;
    }
    let Some(default) = &c.default_expr else {
        return Some(Value::Null);
    };
    if find_mutable_call(default).is_some() {
        return None;
    }
    // Fails for calls of functions that need a session.
    let value = eval_expr(default, &RowEnv::empty(&[], "")).ok()?;
    coerce_column_value(value, c).ok()
}

/// Whether a column has the same data. `ALTER COLUMN TYPE` may write it in another way.
fn is_same(old: &Value, new: &Value, same_type: bool) -> bool {
    use Value::{Bool, Date, Int64, Null, Text, Timestamp, Uuid};
    // Equal values of the other types can look different, like `1.0` and `1.00`.
    old == new
        && (!same_type
            || matches!(old, Null | Bool(_) | Int64(_) | Text(_) | Uuid(_))
            || matches!(old, Date(_) | Timestamp(_))
            || old.to_pg_text() == new.to_pg_text())
}

/// Whether rows with new keys are still the same rows, as after `ADD PRIMARY KEY`.
#[derive(Default)]
struct Moved {
    /// Of the kept columns: those of all new rows minus those of all old ones.
    hashes: u64,
    has_new_data: bool,
}

impl Moved {
    fn add(&mut self, columns: &Columns, old: Option<&[Value]>, new: Option<&[Value]>) {
        let hash = |row: &[Value], position: fn(&(usize, usize, bool)) -> usize| {
            let mut hasher = DefaultHasher::new();
            for c in &columns.kept {
                let value = at(row, position(c));
                (!value.is_null())
                    .then(|| value.to_pg_text())
                    .hash(&mut hasher);
            }
            hasher.finish()
        };
        if let Some(old) = old {
            self.hashes = self.hashes.wrapping_sub(hash(old, |c| c.0));
        }
        if let Some(new) = new {
            self.hashes = self.hashes.wrapping_add(hash(new, |c| c.1));
            self.has_new_data |= (columns.added.iter()).any(|(n, v)| !is_first(v, at(new, *n)));
        }
    }

    fn is_same(&self) -> bool {
        self.hashes == 0 && !self.has_new_data
    }
}

type Cells = Option<BTreeMap<String, Option<String>>>;

/// Cut off long values, but keep where they differ from the `other` ones.
fn shorten(cells: &mut Cells, other: &Cells) {
    for (name, text) in cells.iter_mut().flatten() {
        let Some(text) = text else { continue };
        if text.chars().nth(MAX_CELL).is_none() {
            continue;
        }
        let other = other.as_ref().and_then(|o| o.get(name)?.as_ref());
        let same = other.map_or(0, |other| {
            let pairs = text.chars().zip(other.chars());
            pairs.take_while(|(a, b)| a == b).count()
        });
        let skip = if same < MAX_CELL / 2 { 0 } else { same - 20 };
        let mut short: String = if skip > 0 {
            "…".into()
        } else {
            String::new()
        };
        let mut rest = text.chars().skip(skip);
        short.extend(rest.by_ref().take(MAX_CELL));
        if rest.next().is_some() {
            short.push('…');
        }
        *text = short;
    }
}

// ---- Executable SQL Schema Diff (3-way merge_base + dependency-ordered DDL)

/// How [`branch_diff_sql`] selects the base snapshot to diff against.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "snake_case")]
pub enum DiffBaseMode {
    /// Diff `branch` against `merge_base(base, branch)` when a common ancestor exists,
    /// falling back to `base` head otherwise. Emits only what `branch` changed since forking.
    #[default]
    ThreeWay,
    /// Diff `branch` directly against `base` head.
    TwoWay,
}

/// Runnable PostgreSQL DDL generated from comparing two branch states.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, TS)]
#[serde(rename_all = "camelCase")]
pub struct SchemaDiffSql {
    pub branch: String,
    pub base: String,
    /// Commit on `branch` being diffed.
    pub branch_commit: u64,
    /// Commit used as the old side (`merge_base(base, branch)` in 3-way mode, or `base` head).
    pub base_commit: u64,
    /// True when `base_commit` came from `merge_base(base, branch)`.
    pub three_way: bool,
    /// True when no DDL statements need to be emitted.
    pub identical: bool,
    /// Ordered, standalone PostgreSQL DDL statements (each ending with `;`).
    pub statements: Vec<String>,
    /// All statements joined by `\n\n` (empty when `statements` is empty).
    pub sql: String,
    /// Non-fatal notes (for example, changes in non-default databases or fallback notices).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// A schema-qualified object name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QualifiedName {
    pub schema: String,
    pub name: String,
}

impl QualifiedName {
    pub fn new(schema: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            schema: schema.into(),
            name: name.into(),
        }
    }

    /// Format as SQL identifier, omitting `public.` and quoting when needed.
    pub fn to_sql(&self) -> String {
        qual_name(&self.schema, &self.name)
    }
}

/// Format `schema.name`, omitting `public.` and quoting identifiers when required.
fn qual_name(schema: &str, name: &str) -> String {
    if schema.is_empty() || schema.eq_ignore_ascii_case("public") {
        pg_quote_ident(name)
    } else {
        format!("{}.{}", pg_quote_ident(schema), pg_quote_ident(name))
    }
}

/// An extension to create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionDiff {
    pub name: String,
    pub schema: String,
}

/// An enum type to create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumDiff {
    pub name: QualifiedName,
    pub variants: Vec<String>,
}

/// One alteration step on an existing enum type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnumAlterOp {
    AddValue {
        value: String,
        before: Option<String>,
    },
    RenameValue {
        from: String,
        to: String,
    },
}

/// A live table column that temporarily casts to `text` while its enum type is recreated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumRecreateColumn {
    pub table: QualifiedName,
    pub column: String,
    pub is_array: bool,
    pub drop_old_default: bool,
    pub restore_type_sql: Option<String>,
    pub restore_default: Option<String>,
}

/// A modification to an existing enum type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnumModification {
    pub name: QualifiedName,
    pub ops: Vec<EnumAlterOp>,
    /// When the enum cannot be evolved with `ALTER TYPE` (e.g. labels removed/reordered),
    /// contains the full target variant list for drop+recreate.
    pub recreate_variants: Option<Vec<String>>,
    /// Existing columns that reference this enum and must be cast through `text` around recreation.
    pub recreate_columns: Vec<EnumRecreateColumn>,
}

/// A composite type field definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeFieldDiff {
    pub name: String,
    pub type_sql: String,
    /// Referenced composite type name (if any) for dependency sorting.
    pub referenced_type: Option<QualifiedName>,
}

/// A composite type to create or recreate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeDiff {
    pub name: QualifiedName,
    pub fields: Vec<CompositeFieldDiff>,
}

/// A sequence to create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceDiff {
    pub name: QualifiedName,
    pub data_type: String,
    pub start: i64,
    pub increment: i64,
    pub min_value: i64,
    pub max_value: i64,
    pub cache: i64,
    pub cycle: bool,
    pub owner: Option<(QualifiedName, String)>,
}

/// Ownership change for a sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SequenceOwnerChange {
    Unchanged,
    Detach,
    Attach {
        table: QualifiedName,
        column: String,
    },
}

/// A modification to an existing sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceModification {
    pub old_name: QualifiedName,
    pub new_name: QualifiedName,
    pub alter_clauses: Vec<String>,
    pub owner_change: SequenceOwnerChange,
}

/// A named table constraint (`p`, `u`, `c`, `f`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConstraintDiff {
    pub name: String,
    /// `"p"`, `"u"`, `"c"`, or `"f"`.
    pub kind: String,
    pub definition: String,
    /// For foreign keys: referenced table.
    pub ref_table: Option<QualifiedName>,
    pub validated: bool,
}

/// A non-constraint index definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexDiff {
    pub name: QualifiedName,
    pub create_sql: String,
}

/// A trigger definition attached to a table or view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerDiff {
    pub name: String,
    pub create_sql: String,
    pub enabled: bool,
    pub referenced_columns: Vec<String>,
}

/// A trigger enabled/disabled state toggle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerStateDiff {
    pub name: String,
    pub enabled: bool,
}

/// A row-level security policy definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyDiff {
    pub name: String,
    pub create_sql: String,
    pub referenced_columns: Vec<String>,
}

/// A new table to create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableCreateDiff {
    pub name: QualifiedName,
    pub columns: Vec<String>,
    pub inline_constraints: Vec<ConstraintDiff>,
    pub foreign_keys: Vec<ConstraintDiff>,
    pub indexes: Vec<IndexDiff>,
    pub triggers: Vec<TriggerDiff>,
    pub row_security_enabled: bool,
    pub row_security_forced: bool,
    pub policies: Vec<PolicyDiff>,
}

/// A column-level alteration on an existing table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnAlterDiff {
    pub name: String,
    pub drop_and_readd_sql: Option<String>,
    pub drop_expression: bool,
    pub drop_identity: bool,
    pub drop_default_before_type: bool,
    pub alter_type: Option<String>,
    pub set_expression: Option<String>,
    pub add_identity: Option<Identity>,
    pub add_identity_options: String,
    pub set_identity: Option<Identity>,
    pub set_default: Option<String>,
    pub drop_default: bool,
    pub set_not_null: Option<bool>,
}

/// Modifications to an existing table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableAlterDiff {
    pub old_name: QualifiedName,
    pub new_name: QualifiedName,
    pub drop_triggers: Vec<String>,
    pub drop_policies: Vec<String>,
    pub drop_foreign_keys: Vec<String>,
    pub drop_indexes: Vec<QualifiedName>,
    pub drop_constraints: Vec<String>,
    pub rename_columns: Vec<(String, String)>,
    pub drop_columns: Vec<String>,
    pub alter_columns: Vec<ColumnAlterDiff>,
    pub add_columns: Vec<String>,
    pub add_generated_columns: Vec<String>,
    pub add_constraints: Vec<ConstraintDiff>,
    pub validate_constraints: Vec<String>,
    pub add_foreign_keys: Vec<ConstraintDiff>,
    pub add_indexes: Vec<IndexDiff>,
    pub add_triggers: Vec<TriggerDiff>,
    pub trigger_states: Vec<TriggerStateDiff>,
    pub row_security_enabled: Option<bool>,
    pub row_security_forced: Option<bool>,
    pub add_policies: Vec<PolicyDiff>,
}

/// A table to drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDropDiff {
    pub name: QualifiedName,
    /// Tables this dropped table had foreign keys to (for child-before-parent drop order).
    pub fk_targets: Vec<QualifiedName>,
}

/// A view to create or replace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewDiff {
    pub name: QualifiedName,
    pub query_sql: String,
    pub reads: Vec<QualifiedName>,
    pub triggers: Vec<TriggerDiff>,
}

/// Modifications to an existing view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewModification {
    pub name: QualifiedName,
    pub query_changed: bool,
    pub must_drop_first: bool,
    pub query_sql: String,
    pub old_reads: Vec<QualifiedName>,
    pub new_reads: Vec<QualifiedName>,
    pub drop_triggers: Vec<String>,
    pub add_triggers: Vec<TriggerDiff>,
    pub trigger_states: Vec<TriggerStateDiff>,
}

/// A view to drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewDropDiff {
    pub name: QualifiedName,
    pub reads: Vec<QualifiedName>,
}

/// A function or procedure to create.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionDiff {
    pub name: QualifiedName,
    pub signature_key: String,
    pub create_sql: String,
    /// True when the function's parameter/return types reference a newly added table or view,
    /// so it must be created after tables rather than before tables/indexes.
    pub depends_on_new_relation: bool,
}

/// A function or procedure to drop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionDropDiff {
    pub kind: FunctionKind,
    pub name: QualifiedName,
    pub input_types: Vec<String>,
    /// True when the function's parameter/return types reference a dropped table/view/enum/composite
    /// and must be dropped before those objects are dropped.
    pub drop_before_relations: bool,
}

/// A modified function or procedure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionModification {
    pub drop_first: Option<FunctionDropDiff>,
    pub create_sql: String,
    pub signature_key: String,
}

/// Structured schema differences between two snapshots of a single database.
/// A domain `CHECK` constraint for schema diffing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainConstraintDiff {
    pub name: String,
    pub expr_sql: String,
    pub validated: bool,
}

/// A domain type definition for schema diffing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainDiff {
    pub name: QualifiedName,
    pub parent: Option<QualifiedName>,
    pub base_type_sql: String,
    pub create_sql: String,
    pub post_create_sql: Vec<String>,
}

/// Modifications to an existing domain type, rendered as `ALTER DOMAIN` statements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainModification {
    pub old_name: QualifiedName,
    pub new_name: QualifiedName,
    pub statements: Vec<String>,
}

/// Pass to [`render_schema_diff_sql`] to emit dependency-ordered PostgreSQL DDL.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchemaDiff {
    pub schemas_added: Vec<String>,
    pub schemas_removed: Vec<String>,
    pub extensions_added: Vec<ExtensionDiff>,
    pub extensions_removed: Vec<String>,
    pub enums_added: Vec<EnumDiff>,
    pub enums_modified: Vec<EnumModification>,
    pub enums_removed: Vec<QualifiedName>,
    pub composites_renamed: Vec<(QualifiedName, String)>,
    pub composites_added: Vec<CompositeDiff>,
    pub composites_modified: Vec<CompositeDiff>,
    pub composites_removed: Vec<CompositeDiff>,
    pub domains_added: Vec<DomainDiff>,
    pub domains_modified: Vec<DomainModification>,
    pub domains_removed: Vec<DomainDiff>,
    pub sequences_added: Vec<SequenceDiff>,
    pub sequences_modified: Vec<SequenceModification>,
    pub sequences_removed: Vec<QualifiedName>,
    pub tables_added: Vec<TableCreateDiff>,
    pub tables_modified: Vec<TableAlterDiff>,
    pub tables_removed: Vec<TableDropDiff>,
    pub views_added: Vec<ViewDiff>,
    pub views_modified: Vec<ViewModification>,
    pub views_removed: Vec<ViewDropDiff>,
    pub functions_added: Vec<FunctionDiff>,
    pub functions_modified: Vec<FunctionModification>,
    pub functions_removed: Vec<FunctionDropDiff>,
    pub warnings: Vec<String>,
}

impl SchemaDiff {
    pub fn is_empty(&self) -> bool {
        self.schemas_added.is_empty()
            && self.schemas_removed.is_empty()
            && self.extensions_added.is_empty()
            && self.extensions_removed.is_empty()
            && self.enums_added.is_empty()
            && self.enums_modified.is_empty()
            && self.enums_removed.is_empty()
            && self.composites_renamed.is_empty()
            && self.composites_added.is_empty()
            && self.composites_modified.is_empty()
            && self.composites_removed.is_empty()
            && self.domains_added.is_empty()
            && self.domains_modified.is_empty()
            && self.domains_removed.is_empty()
            && self.sequences_added.is_empty()
            && self.sequences_modified.is_empty()
            && self.sequences_removed.is_empty()
            && self.tables_added.is_empty()
            && self.tables_modified.is_empty()
            && self.tables_removed.is_empty()
            && self.views_added.is_empty()
            && self.views_modified.is_empty()
            && self.views_removed.is_empty()
            && self.functions_added.is_empty()
            && self.functions_modified.is_empty()
            && self.functions_removed.is_empty()
    }
}

/// Generate runnable, dependency-ordered PostgreSQL DDL for the schema changes on `branch`
/// compared to `base` (in the default `"postgres"` database).
///
/// With [`DiffBaseMode::ThreeWay`] (the default), compares `branch` against
/// `store.merge_base(base, branch)` when a common ancestor is available, falling back to `base`
/// head otherwise. This ensures newer migrations on `base` do not produce spurious `DROP`
/// statements.
pub fn branch_diff_sql(
    store: &KvistStore,
    base: &str,
    branch: &str,
    mode: DiffBaseMode,
) -> SqlResult<SchemaDiffSql> {
    with_stack(JSON_STACK, || {
        branch_diff_sql_in_database(store, base, branch, "postgres", mode)
    })?
}

/// Same as [`branch_diff_sql`], scoped to a specific database name.
pub fn branch_diff_sql_in_database(
    store: &KvistStore,
    base: &str,
    branch: &str,
    database: &str,
    mode: DiffBaseMode,
) -> SqlResult<SchemaDiffSql> {
    let base_snap = store.read_branch(base)?;
    let branch_snap = store.read_branch(branch)?;
    let mut warnings = Vec::new();
    let (old_snap, three_way) = match mode {
        DiffBaseMode::ThreeWay => match store.merge_base(base, branch) {
            Ok(lca) => match store.read_commit(lca) {
                Ok(snap) => (snap, true),
                Err(_) => {
                    warnings.push(format!(
                        "common ancestor commit {} is no longer retained; falling back to 2-way diff against {base}",
                        lca.0
                    ));
                    (base_snap, false)
                }
            },
            Err(_) => {
                warnings.push(format!(
                    "no common ancestor between {base} and {branch}; falling back to 2-way diff against {base}"
                ));
                (base_snap, false)
            }
        },
        DiffBaseMode::TwoWay => (base_snap, false),
    };

    let target_prefix = db_namespace_prefix(database);
    let mut diff = if old_snap.root_page() == branch_snap.root_page() {
        SchemaDiff::default()
    } else {
        // Warn if other databases also have schema changes not covered by single-database SQL.
        let mut all_prefixes = BTreeSet::from([Vec::new()]);
        database_prefixes(&old_snap, &mut all_prefixes)?;
        database_prefixes(&branch_snap, &mut all_prefixes)?;
        for prefix in &all_prefixes {
            if *prefix == target_prefix {
                continue;
            }
            if has_catalog_changes(store, &old_snap, &branch_snap, prefix)? {
                warnings.push(format!(
                    "schema changes in database '{}' are omitted from single-database SQL output",
                    database_name(prefix)
                ));
            }
        }
        compute_schema_diff(store, &old_snap, &branch_snap, &target_prefix)?
    };
    warnings.append(&mut diff.warnings);
    let statements = render_schema_diff_sql(&diff);
    let sql = statements.join("\n\n");
    Ok(SchemaDiffSql {
        branch: branch.into(),
        base: base.into(),
        branch_commit: branch_snap.commit_id().0,
        base_commit: old_snap.commit_id().0,
        three_way,
        identical: statements.is_empty(),
        statements,
        sql,
        warnings,
    })
}

fn has_catalog_changes(
    store: &KvistStore,
    old: &ReadSnapshot,
    new: &ReadSnapshot,
    prefix: &[u8],
) -> SqlResult<bool> {
    for entry in CatalogPrefix::ALL {
        let kind = match entry {
            CatalogPrefix::Object(CatalogKind::Database)
            | CatalogPrefix::Meta
            | CatalogPrefix::SeqCounter
            | CatalogPrefix::Stats => continue,
            CatalogPrefix::Object(kind) => kind.prefix(),
        };
        let start = [prefix, kind].concat();
        let end = next_prefix(&start);
        let range = DiffRange {
            start: Some(&start),
            end: end.as_deref(),
        };
        let mut differs = false;
        store.for_each_difference(old, new, range, |_| {
            differs = true;
            Ok::<_, SqlError>(false)
        })?;
        if differs {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Compute a structured [`SchemaDiff`] between `old` and `new` snapshots for the database at
/// `db_prefix` (empty slice for `"postgres"`).
pub fn compute_schema_diff(
    store: &KvistStore,
    old: &ReadSnapshot,
    new: &ReadSnapshot,
    db_prefix: &[u8],
) -> SqlResult<SchemaDiff> {
    let old_side = Side::new(old, db_prefix)?;
    let new_side = Side::new(new, db_prefix)?;
    let mut diff = SchemaDiff::default();

    let start = [db_prefix, b"\x01cat/"].concat();
    let end = next_prefix(&start);
    let range = DiffRange {
        start: Some(&start),
        end: end.as_deref(),
    };

    let mut raw_schemas: Vec<(Option<SchemaMeta>, Option<SchemaMeta>)> = Vec::new();
    let mut raw_extensions: Vec<(Option<InstalledExtension>, Option<InstalledExtension>)> =
        Vec::new();
    let mut raw_enums: Vec<(Option<EnumSchema>, Option<EnumSchema>)> = Vec::new();
    let mut raw_composites: Vec<(Option<CompositeSchema>, Option<CompositeSchema>)> = Vec::new();
    let mut raw_domains: Vec<(Option<DomainSchema>, Option<DomainSchema>)> = Vec::new();
    let mut raw_sequences: Vec<(Option<SequenceSchema>, Option<SequenceSchema>)> = Vec::new();
    let mut raw_tables: Vec<(Option<TableSchema>, Option<TableSchema>)> = Vec::new();
    let mut raw_views: Vec<(Option<ViewSchema>, Option<ViewSchema>)> = Vec::new();
    let mut raw_functions: Vec<(Option<FunctionSchema>, Option<FunctionSchema>)> = Vec::new();

    for entry in store.diff_snapshots(old, new, range)?.0 {
        let (key, old_raw, new_raw) = match entry {
            DiffEntry::Added { key, value } => (key, None, Some(value)),
            DiffEntry::Removed { key, old_value } => (key, Some(old_value), None),
            DiffEntry::Modified {
                key,
                old_value,
                new_value,
            } => (key, Some(old_value), Some(new_value)),
        };
        let key = &key[db_prefix.len()..];
        let Some((CatalogPrefix::Object(kind), suffix)) = CatalogPrefix::classify(key) else {
            continue;
        };
        match kind {
            CatalogKind::Database => continue,
            CatalogKind::Schema => {
                let o = old_raw
                    .as_deref()
                    .map(from_json::<SchemaMeta>)
                    .transpose()?;
                let n = new_raw
                    .as_deref()
                    .map(from_json::<SchemaMeta>)
                    .transpose()?;
                raw_schemas.push((o, n));
            }
            CatalogKind::Extension => {
                let name = String::from_utf8_lossy(suffix);
                let decode_ext = |raw: Option<&[u8]>| -> SqlResult<Option<InstalledExtension>> {
                    let ext = match raw {
                        Some(raw) => Some(from_json::<InstalledExtension>(raw)?),
                        None => implicit_extension(&name),
                    };
                    Ok(ext.filter(|e| !e.dropped))
                };
                raw_extensions.push((
                    decode_ext(old_raw.as_deref())?,
                    decode_ext(new_raw.as_deref())?,
                ));
            }
            CatalogKind::Enum => {
                let o = old_raw
                    .as_deref()
                    .map(from_json::<EnumSchema>)
                    .transpose()?;
                let n = new_raw
                    .as_deref()
                    .map(from_json::<EnumSchema>)
                    .transpose()?;
                raw_enums.push((o, n));
            }
            CatalogKind::Composite => {
                let o = old_raw
                    .as_deref()
                    .map(from_json::<CompositeSchema>)
                    .transpose()?;
                let n = new_raw
                    .as_deref()
                    .map(from_json::<CompositeSchema>)
                    .transpose()?;
                raw_composites.push((o, n));
            }
            CatalogKind::Domain => {
                let o = old_raw
                    .as_deref()
                    .map(from_json::<DomainSchema>)
                    .transpose()?;
                let n = new_raw
                    .as_deref()
                    .map(from_json::<DomainSchema>)
                    .transpose()?;
                raw_domains.push((o, n));
            }
            CatalogKind::Sequence => {
                let o = old_raw
                    .as_deref()
                    .map(from_json::<SequenceSchema>)
                    .transpose()?;
                let n = new_raw
                    .as_deref()
                    .map(from_json::<SequenceSchema>)
                    .transpose()?;
                raw_sequences.push((o, n));
            }
            CatalogKind::Table => {
                let decode_tbl = |raw: Option<&[u8]>| -> SqlResult<Option<TableSchema>> {
                    raw.map(|r| {
                        let mut t = read_table(r)?;
                        t.fill_names();
                        sort_parts(&mut t);
                        Ok(t)
                    })
                    .transpose()
                };
                raw_tables.push((
                    decode_tbl(old_raw.as_deref())?,
                    decode_tbl(new_raw.as_deref())?,
                ));
            }
            CatalogKind::View => {
                let decode_view = |raw: Option<&[u8]>| -> SqlResult<Option<ViewSchema>> {
                    raw.map(|r| {
                        let mut v: ViewSchema = from_json(r)?;
                        v.triggers.sort_by(|a, b| a.name.cmp(&b.name));
                        Ok(v)
                    })
                    .transpose()
                };
                raw_views.push((
                    decode_view(old_raw.as_deref())?,
                    decode_view(new_raw.as_deref())?,
                ));
            }
            CatalogKind::Function => {
                let o = old_raw
                    .as_deref()
                    .map(from_json::<FunctionSchema>)
                    .transpose()?;
                let n = new_raw
                    .as_deref()
                    .map(from_json::<FunctionSchema>)
                    .transpose()?;
                raw_functions.push((o, n));
            }
        }
    }

    // Join renamed tables and sequences by catalog id.
    join_by_id(&mut raw_tables, |t| t.id);
    join_by_id(&mut raw_sequences, |s| s.id);
    join_by_id(&mut raw_composites, |c| c.id);
    join_by_id(&mut raw_domains, |d| d.id);

    // 1. Schemas
    for (old_s, new_s) in raw_schemas {
        match (old_s, new_s) {
            (None, Some(s)) if !s.name.eq_ignore_ascii_case("public") => {
                diff.schemas_added.push(s.name);
            }
            (Some(s), None) if !s.name.eq_ignore_ascii_case("public") => {
                diff.schemas_removed.push(s.name);
            }
            (Some(_), Some(_)) | (None, None) | (None, Some(_)) | (Some(_), None) => {}
        }
    }
    diff.schemas_added.sort();
    diff.schemas_removed.sort();

    // 2. Extensions
    for (old_e, new_e) in raw_extensions {
        match (old_e, new_e) {
            (None, Some(e)) => diff.extensions_added.push(ExtensionDiff {
                name: e.name,
                schema: e.schema,
            }),
            (Some(e), None) => diff.extensions_removed.push(e.name),
            (Some(_), Some(_)) | (None, None) => {}
        }
    }
    diff.extensions_added.sort_by(|a, b| a.name.cmp(&b.name));
    diff.extensions_removed.sort();

    // 3. Enums
    for (old_e, new_e) in raw_enums {
        match (old_e, new_e) {
            (None, Some(e)) => diff.enums_added.push(EnumDiff {
                name: QualifiedName::new(e.schema, e.name),
                variants: e.variants,
            }),
            (Some(e), None) => diff
                .enums_removed
                .push(QualifiedName::new(e.schema, e.name)),
            (Some(o), Some(n)) if o.variants != n.variants => {
                diff.enums_modified.push(diff_enum(&o, &n));
            }
            (Some(_), Some(_)) | (None, None) => {}
        }
    }
    diff.enums_added.sort_by(|a, b| a.name.cmp(&b.name));
    diff.enums_modified.sort_by(|a, b| a.name.cmp(&b.name));
    diff.enums_removed.sort();

    // 4. Composite types
    for (old_c, new_c) in raw_composites {
        match (old_c, new_c) {
            (None, Some(c)) => diff.composites_added.push(composite_diff(&c)),
            (Some(c), None) => diff.composites_removed.push(composite_diff(&c)),
            (Some(o), Some(n)) => {
                let old_d = composite_diff(&o);
                let new_d = composite_diff(&n);
                if old_d.name != new_d.name {
                    if old_d.name.schema == new_d.name.schema && old_d.fields == new_d.fields {
                        diff.composites_renamed.push((old_d.name, new_d.name.name));
                    } else {
                        diff.composites_removed.push(old_d);
                        diff.composites_added.push(new_d);
                    }
                } else if old_d.fields != new_d.fields {
                    diff.composites_modified.push(new_d);
                }
            }
            (None, None) => {}
        }
    }
    diff.composites_renamed.sort();
    diff.composites_added.sort_by(|a, b| a.name.cmp(&b.name));
    diff.composites_modified.sort_by(|a, b| a.name.cmp(&b.name));
    diff.composites_removed.sort_by(|a, b| a.name.cmp(&b.name));

    // 4b. Domains
    for (old_d, new_d) in raw_domains {
        match (old_d, new_d) {
            (None, Some(d)) => diff.domains_added.push(domain_diff(&d)),
            (Some(d), None) => diff.domains_removed.push(domain_diff(&d)),
            (Some(o), Some(n)) => {
                if let Some(modification) = diff_domain(&o, &n) {
                    diff.domains_modified.push(modification);
                }
            }
            (None, None) => {}
        }
    }
    diff.domains_added.sort_by(|a, b| a.name.cmp(&b.name));
    diff.domains_modified
        .sort_by(|a, b| a.new_name.cmp(&b.new_name));
    diff.domains_removed.sort_by(|a, b| a.name.cmp(&b.name));

    // Index new-side sequences by (table_id, column_name) so identity columns can include custom options.
    let new_seqs_by_owner: HashMap<(u32, String), SequenceSchema> = new_side
        .view
        .kv_scan_prefix(PREFIX_CAT_SEQUENCE)?
        .into_iter()
        .filter_map(|(_, raw)| from_json::<SequenceSchema>(&raw).ok())
        .filter_map(|s| s.owner.clone().map(|owner| (owner, s)))
        .collect();

    // Track tables and columns being added/dropped/altered for sequence, FK, trigger & view dependencies.
    let mut dropped_table_ids: HashSet<u32> = HashSet::new();
    let mut dropped_table_names: HashSet<QualifiedName> = HashSet::new();
    let mut added_table_names: HashSet<QualifiedName> = HashSet::new();
    let mut dropped_columns: HashSet<(u32, String)> = HashSet::new();
    let mut dropped_identity_cols: HashSet<(u32, String)> = HashSet::new();
    let mut altered_or_dropped_table_cols: HashSet<(QualifiedName, String)> = HashSet::new();
    let mut type_changed_table_cols: HashSet<(QualifiedName, String)> = HashSet::new();
    let mut renamed_col_by_table: HashMap<u32, HashMap<String, String>> = HashMap::new();
    let mut created_identity_owners: HashSet<(u32, String)> = HashSet::new();

    // 5. Tables (mask materialized views per-side so structured SQL diff never emits CREATE TABLE
    //    for matviews, while still emitting DROP/CREATE TABLE if a name switches table <-> matview)
    //    `CREATE EXTENSION` and `DROP EXTENSION` take care of the tables of extensions.
    let old_owned = extension_table_ids(&old_side.view)?;
    let new_owned = extension_table_ids(&new_side.view)?;
    for (old_t, new_t) in &raw_tables {
        let old_t = old_t.as_ref().filter(|t| !t.is_matview());
        let new_t = new_t.as_ref().filter(|t| !t.is_matview());
        match (old_t, new_t) {
            (None, Some(t)) if new_owned.contains(&t.id) => {}
            (Some(t), None) if old_owned.contains(&t.id) => {}
            (None, Some(t)) => {
                added_table_names.insert(QualifiedName::new(&t.schema, &t.name));
                for c in &t.columns {
                    if c.identity.is_some() {
                        created_identity_owners.insert((t.id, c.name.clone()));
                    }
                }
                diff.tables_added
                    .push(build_table_create(t, &new_side, &new_seqs_by_owner)?);
            }
            (Some(t), None) => {
                dropped_table_ids.insert(t.id);
                let qn = QualifiedName::new(&t.schema, &t.name);
                dropped_table_names.insert(qn.clone());
                for c in &t.columns {
                    altered_or_dropped_table_cols.insert((qn.clone(), c.name.to_ascii_lowercase()));
                }
                let fk_targets = t
                    .foreign_keys
                    .iter()
                    .map(|fk| QualifiedName::new(&fk.ref_schema, &fk.ref_table))
                    .collect();
                diff.tables_removed.push(TableDropDiff {
                    name: qn,
                    fk_targets,
                });
            }
            (Some(o), Some(n)) => {
                if let Some(meta) =
                    build_table_alter(o, n, &old_side, &new_side, &new_seqs_by_owner)?
                {
                    let old_qn = QualifiedName::new(&o.schema, &o.name);
                    for col in meta.dropped_cols {
                        dropped_columns.insert((o.id, col.clone()));
                        altered_or_dropped_table_cols
                            .insert((old_qn.clone(), col.to_ascii_lowercase()));
                    }
                    for col in meta.changed_cols {
                        altered_or_dropped_table_cols
                            .insert((old_qn.clone(), col.to_ascii_lowercase()));
                    }
                    for col in meta.type_changed_cols {
                        type_changed_table_cols.insert((old_qn.clone(), col));
                    }
                    for col in meta.added_identity_cols {
                        created_identity_owners.insert((n.id, col));
                    }
                    for col in meta.dropped_identity_cols {
                        dropped_identity_cols.insert((o.id, col));
                    }
                    if !meta.alter.rename_columns.is_empty() {
                        let map: HashMap<String, String> =
                            meta.alter.rename_columns.iter().cloned().collect();
                        renamed_col_by_table.insert(o.id, map);
                    }
                    diff.tables_modified.push(meta.alter);
                }
            }
            (None, None) => {}
        }
    }

    // If a column's type changed on either side of a foreign key, drop and re-add that FK around
    // the type alteration even when the constraint definition text itself did not change.
    if !type_changed_table_cols.is_empty() {
        let mut mod_idx_by_old: HashMap<QualifiedName, usize> = diff
            .tables_modified
            .iter()
            .enumerate()
            .map(|(i, t)| (t.old_name.clone(), i))
            .collect();
        for old_t in old_side.tables.values() {
            if dropped_table_ids.contains(&old_t.id) {
                continue;
            }
            let Some(new_t) = new_side.tables.get(&old_t.id) else {
                continue;
            };
            let old_qn = QualifiedName::new(&old_t.schema, &old_t.name);
            let new_qn = QualifiedName::new(&new_t.schema, &new_t.name);
            let old_cons = resolve_table_constraints(old_t, &old_side)?;
            let new_cons = resolve_table_constraints(new_t, &new_side)?;
            for fk in &old_t.foreign_keys {
                let cname = fk.constraint_name(&old_t.name);
                let local_changed = fk.columns.iter().any(|&ci| {
                    old_t.columns.get(ci).is_some_and(|c| {
                        type_changed_table_cols
                            .contains(&(old_qn.clone(), c.name.to_ascii_lowercase()))
                    })
                });
                let ref_qn = QualifiedName::new(&fk.ref_schema, &fk.ref_table);
                let ref_cols: Vec<String> = if fk.ref_columns.is_empty() {
                    old_side
                        .tables
                        .values()
                        .find(|t| {
                            t.schema.eq_ignore_ascii_case(&fk.ref_schema)
                                && t.name.eq_ignore_ascii_case(&fk.ref_table)
                        })
                        .map(|rt| {
                            rt.primary_key
                                .iter()
                                .filter_map(|&ci| rt.columns.get(ci).map(|c| c.name.clone()))
                                .collect()
                        })
                        .unwrap_or_default()
                } else {
                    fk.ref_columns.clone()
                };
                let remote_changed = ref_cols.iter().any(|rc| {
                    type_changed_table_cols.contains(&(ref_qn.clone(), rc.to_ascii_lowercase()))
                });
                if !local_changed && !remote_changed {
                    continue;
                }
                let Some(new_fk) = new_cons
                    .iter()
                    .find(|c| c.kind == "f" && c.name == cname)
                    .cloned()
                else {
                    continue;
                };
                let _ = &old_cons;
                if let Some(&idx) = mod_idx_by_old.get(&old_qn) {
                    let entry = &mut diff.tables_modified[idx];
                    if !entry.drop_foreign_keys.contains(&cname) {
                        entry.drop_foreign_keys.push(cname);
                    }
                    if !entry.add_foreign_keys.iter().any(|c| c.name == new_fk.name) {
                        entry.add_foreign_keys.push(new_fk);
                    }
                } else {
                    let idx = diff.tables_modified.len();
                    mod_idx_by_old.insert(old_qn.clone(), idx);
                    diff.tables_modified.push(TableAlterDiff {
                        old_name: old_qn.clone(),
                        new_name: new_qn.clone(),
                        drop_triggers: Vec::new(),
                        drop_policies: Vec::new(),
                        drop_foreign_keys: vec![cname],
                        drop_indexes: Vec::new(),
                        drop_constraints: Vec::new(),
                        rename_columns: Vec::new(),
                        drop_columns: Vec::new(),
                        alter_columns: Vec::new(),
                        add_columns: Vec::new(),
                        add_generated_columns: Vec::new(),
                        add_constraints: Vec::new(),
                        validate_constraints: Vec::new(),
                        add_foreign_keys: vec![new_fk],
                        add_indexes: Vec::new(),
                        add_triggers: Vec::new(),
                        trigger_states: Vec::new(),
                        row_security_enabled: None,
                        row_security_forced: None,
                        add_policies: Vec::new(),
                    });
                }
            }
        }
    }

    diff.tables_added.sort_by(|a, b| a.name.cmp(&b.name));
    diff.tables_modified
        .sort_by(|a, b| a.old_name.cmp(&b.old_name));
    diff.tables_removed.sort_by(|a, b| a.name.cmp(&b.name));

    // Attach live columns that reference any recreated enum so `DROP TYPE` succeeds cleanly,
    // and mark those columns as altered for view & trigger dependency tracking.
    let mut recreated_enum_names: HashSet<QualifiedName> = HashSet::new();
    for e in &mut diff.enums_modified {
        if e.recreate_variants.is_none() {
            continue;
        }
        recreated_enum_names.insert(e.name.clone());
        let matches_enum = |c: &ColumnDef| -> Option<bool> {
            let raw = c.type_display.as_deref()?;
            let qn = match raw.split_once('.') {
                Some((s, n)) => QualifiedName::new(s, n),
                None => QualifiedName::new("public", raw),
            };
            if qn == e.name {
                Some(matches!(c.data_type, DataType::Array(_)))
            } else {
                None
            }
        };
        let mut cols = Vec::new();
        for old_t in old_side.tables.values() {
            if dropped_table_ids.contains(&old_t.id) {
                continue;
            }
            let old_qn = QualifiedName::new(&old_t.schema, &old_t.name);
            let new_t = new_side.tables.get(&old_t.id);
            let rename_map = renamed_col_by_table.get(&old_t.id);
            for (oi, oc) in old_t.columns.iter().enumerate() {
                let Some(is_array) = matches_enum(oc) else {
                    continue;
                };
                altered_or_dropped_table_cols
                    .insert((old_qn.clone(), oc.name.to_ascii_lowercase()));
                // Even if this column is dropped in Phase 3, cast it to `text` in Phase 2 so
                // `DROP TYPE` succeeds before Phase 3 drops the column.
                let is_dropped = dropped_columns.contains(&(old_t.id, oc.name.clone()));
                let target_col_name = rename_map
                    .and_then(|m| m.get(&oc.name))
                    .map(String::as_str)
                    .unwrap_or(oc.name.as_str());
                let (restore_type_sql, restore_default) = if is_dropped {
                    (None, None)
                } else {
                    match new_t.and_then(|nt| {
                        nt.columns
                            .iter()
                            .enumerate()
                            .find(|(_, nc)| nc.name == target_col_name)
                            .map(|(ni, nc)| (nt, ni, nc))
                    }) {
                        Some((nt, ni, nc)) if matches_enum(nc).is_some() => {
                            (Some(type_sql(nc)), col_default_sql(nt, ni))
                        }
                        _ => (None, None),
                    }
                };
                cols.push(EnumRecreateColumn {
                    table: old_qn.clone(),
                    column: oc.name.clone(),
                    is_array,
                    drop_old_default: col_default_sql(old_t, oi).is_some(),
                    restore_type_sql,
                    restore_default,
                });
            }
        }
        cols.sort_by(|a, b| (&a.table, &a.column).cmp(&(&b.table, &b.column)));
        e.recreate_columns = cols;
    }

    // Ensure any table trigger referencing a column whose enum is being recreated is dropped in
    // Phase 1 and recreated in Phase 4 so Phase 2's `ALTER COLUMN ... TYPE text` succeeds.
    if !recreated_enum_names.is_empty() {
        let mut recreated_cols_by_table: HashMap<QualifiedName, HashSet<String>> = HashMap::new();
        for e in &diff.enums_modified {
            for col in &e.recreate_columns {
                recreated_cols_by_table
                    .entry(col.table.clone())
                    .or_default()
                    .insert(col.column.to_ascii_lowercase());
            }
        }
        let mut mod_idx_by_old: HashMap<QualifiedName, usize> = diff
            .tables_modified
            .iter()
            .enumerate()
            .map(|(i, t)| (t.old_name.clone(), i))
            .collect();
        for (tbl_qn, col_set) in recreated_cols_by_table {
            let Some(old_t) = old_side
                .tables
                .values()
                .find(|t| QualifiedName::new(&t.schema, &t.name) == tbl_qn)
            else {
                continue;
            };
            let Some(new_t) = new_side.tables.get(&old_t.id) else {
                continue;
            };
            let new_trigs = table_triggers(new_t);
            for ot in table_triggers(old_t) {
                if !ot.referenced_columns.iter().any(|c| col_set.contains(c)) {
                    continue;
                }
                let matching_new = new_trigs.iter().find(|nt| nt.name == ot.name).cloned();
                if let Some(&idx) = mod_idx_by_old.get(&tbl_qn) {
                    let entry = &mut diff.tables_modified[idx];
                    if !entry.drop_triggers.contains(&ot.name) {
                        entry.drop_triggers.push(ot.name.clone());
                    }
                    if let Some(nt) = matching_new
                        && !entry.add_triggers.iter().any(|t| t.name == nt.name)
                    {
                        entry.add_triggers.push(nt);
                    }
                } else if let Some(nt) = matching_new {
                    let idx = diff.tables_modified.len();
                    mod_idx_by_old.insert(tbl_qn.clone(), idx);
                    diff.tables_modified.push(TableAlterDiff {
                        old_name: tbl_qn.clone(),
                        new_name: QualifiedName::new(&new_t.schema, &new_t.name),
                        drop_triggers: vec![ot.name],
                        drop_policies: Vec::new(),
                        drop_foreign_keys: Vec::new(),
                        drop_indexes: Vec::new(),
                        drop_constraints: Vec::new(),
                        rename_columns: Vec::new(),
                        drop_columns: Vec::new(),
                        alter_columns: Vec::new(),
                        add_columns: Vec::new(),
                        add_generated_columns: Vec::new(),
                        add_constraints: Vec::new(),
                        validate_constraints: Vec::new(),
                        add_foreign_keys: Vec::new(),
                        add_indexes: Vec::new(),
                        add_triggers: vec![nt],
                        trigger_states: Vec::new(),
                        row_security_enabled: None,
                        row_security_forced: None,
                        add_policies: Vec::new(),
                    });
                }
            }
        }
        diff.tables_modified
            .sort_by(|a, b| a.old_name.cmp(&b.old_name));
    }

    // 6. Sequences
    for (old_s, new_s) in raw_sequences {
        match (old_s, new_s) {
            (None, Some(s)) => {
                // Skip sequences automatically created by `GENERATED ... AS IDENTITY` on a new
                // table, newly added column, or existing column with `ADD GENERATED ... AS IDENTITY`.
                if let Some(owner) = &s.owner
                    && created_identity_owners.contains(owner)
                {
                    continue;
                }
                diff.sequences_added
                    .push(build_sequence_diff(&s, &new_side));
            }
            (Some(s), None) => {
                // Skip sequences automatically dropped with their owning table, column, or `DROP IDENTITY`.
                if let Some((tid, col)) = &s.owner
                    && (dropped_table_ids.contains(tid)
                        || dropped_columns.contains(&(*tid, col.clone()))
                        || dropped_identity_cols.contains(&(*tid, col.clone())))
                {
                    continue;
                }
                diff.sequences_removed
                    .push(QualifiedName::new(s.schema, s.name));
            }
            (Some(o), Some(n)) => {
                if let Some(m) = build_sequence_mod(&o, &n, &old_side, &new_side) {
                    diff.sequences_modified.push(m);
                }
            }
            (None, None) => {}
        }
    }
    diff.sequences_added.sort_by(|a, b| a.name.cmp(&b.name));
    diff.sequences_modified
        .sort_by(|a, b| a.old_name.cmp(&b.old_name));
    diff.sequences_removed.sort();

    // 7. Views
    let mut added_view_names: HashSet<QualifiedName> = HashSet::new();
    let mut dropped_view_names: HashSet<QualifiedName> = HashSet::new();
    for (old_v, new_v) in raw_views {
        match (old_v, new_v) {
            (None, Some(v)) => {
                added_view_names.insert(QualifiedName::new(&v.schema, &v.name));
                diff.views_added.push(build_view_diff(&v));
            }
            (Some(v), None) => {
                let qn = QualifiedName::new(&v.schema, &v.name);
                dropped_view_names.insert(qn.clone());
                diff.views_removed.push(ViewDropDiff {
                    name: qn,
                    reads: view_reads(&v),
                });
            }
            (Some(o), Some(n)) => {
                if let Some(m) =
                    build_view_mod(&o, &n, &dropped_table_names, &altered_or_dropped_table_cols)
                {
                    diff.views_modified.push(m);
                }
            }
            (None, None) => {}
        }
    }
    // Scan ALL views on `old_side` and `new_side` so that:
    // 1. Any unchanged view reading a dropped/altered table column or recreated-enum column is
    //    dropped in Phase 1 and recreated in Phase 4.
    // 2. Any view (modified OR unchanged) that transitively reads a dropped/recreated view is
    //    upgraded to `must_drop_first = true` so `DROP VIEW` never fails on dependents.
    let all_old_views: BTreeMap<QualifiedName, ViewSchema> = old_side
        .view
        .kv_scan_prefix(PREFIX_CAT_VIEW)?
        .into_iter()
        .filter_map(|(_, raw)| from_json::<ViewSchema>(&raw).ok())
        .map(|mut v| {
            v.triggers.sort_by(|a, b| a.name.cmp(&b.name));
            (QualifiedName::new(&v.schema, &v.name), v)
        })
        .collect();
    let all_new_views: BTreeMap<QualifiedName, ViewSchema> = new_side
        .view
        .kv_scan_prefix(PREFIX_CAT_VIEW)?
        .into_iter()
        .filter_map(|(_, raw)| from_json::<ViewSchema>(&raw).ok())
        .map(|mut v| {
            v.triggers.sort_by(|a, b| a.name.cmp(&b.name));
            (QualifiedName::new(&v.schema, &v.name), v)
        })
        .collect();

    let mut must_drop_views: HashSet<QualifiedName> = diff
        .views_removed
        .iter()
        .map(|v| v.name.clone())
        .chain(
            diff.views_modified
                .iter()
                .filter(|v| v.must_drop_first)
                .map(|v| v.name.clone()),
        )
        .collect();

    // Seed with any old view reading an altered/dropped column or dropped table.
    let mut mod_view_idx: HashMap<QualifiedName, usize> = diff
        .views_modified
        .iter()
        .enumerate()
        .map(|(i, v)| (v.name.clone(), i))
        .collect();
    for (qn, old_v) in &all_old_views {
        if must_drop_views.contains(qn) {
            continue;
        }
        let reads_broken = old_v.reads.as_deref().unwrap_or(&[]).iter().any(|src| {
            let src_qn = QualifiedName::new(&src.schema, &src.name);
            dropped_table_names.contains(&src_qn)
                || src.columns.iter().any(|c| {
                    altered_or_dropped_table_cols
                        .contains(&(src_qn.clone(), c.to_ascii_lowercase()))
                })
        });
        if reads_broken && let Some(new_v) = all_new_views.get(qn) {
            must_drop_views.insert(qn.clone());
            if let Some(&idx) = mod_view_idx.get(qn) {
                let entry = &mut diff.views_modified[idx];
                entry.query_changed = true;
                entry.must_drop_first = true;
                entry.drop_triggers.clear();
                entry.add_triggers = view_triggers(new_v);
                entry.trigger_states.clear();
            } else {
                let idx = diff.views_modified.len();
                mod_view_idx.insert(qn.clone(), idx);
                diff.views_modified.push(ViewModification {
                    name: qn.clone(),
                    query_changed: true,
                    must_drop_first: true,
                    query_sql: format_view_sql(&new_v.query),
                    old_reads: view_reads(old_v),
                    new_reads: view_reads(new_v),
                    drop_triggers: Vec::new(),
                    add_triggers: view_triggers(new_v),
                    trigger_states: Vec::new(),
                });
            }
        }
    }

    // Transitive closure over all views in `old_side` that also exist in `new_side`.
    if !must_drop_views.is_empty() {
        let mut changed = true;
        while changed {
            changed = false;
            for (qn, old_v) in &all_old_views {
                if must_drop_views.contains(qn) {
                    continue;
                }
                let Some(new_v) = all_new_views.get(qn) else {
                    continue;
                };
                let old_r = view_reads(old_v);
                if old_r.iter().any(|r| must_drop_views.contains(r)) {
                    must_drop_views.insert(qn.clone());
                    if let Some(&idx) = mod_view_idx.get(qn) {
                        let entry = &mut diff.views_modified[idx];
                        entry.query_changed = true;
                        entry.must_drop_first = true;
                        entry.drop_triggers.clear();
                        entry.add_triggers = view_triggers(new_v);
                        entry.trigger_states.clear();
                    } else {
                        let idx = diff.views_modified.len();
                        mod_view_idx.insert(qn.clone(), idx);
                        diff.views_modified.push(ViewModification {
                            name: qn.clone(),
                            query_changed: true,
                            must_drop_first: true,
                            query_sql: format_view_sql(&new_v.query),
                            old_reads: old_r,
                            new_reads: view_reads(new_v),
                            drop_triggers: Vec::new(),
                            add_triggers: view_triggers(new_v),
                            trigger_states: Vec::new(),
                        });
                    }
                    changed = true;
                }
            }
        }
    }
    diff.views_added.sort_by(|a, b| a.name.cmp(&b.name));
    diff.views_modified.sort_by(|a, b| a.name.cmp(&b.name));
    diff.views_removed.sort_by(|a, b| a.name.cmp(&b.name));

    // 8. Functions & Procedures
    let fn_references_any = |f: &FunctionSchema, targets: &HashSet<QualifiedName>| -> bool {
        f.types().any(|ty| {
            let Some(raw) = &ty.name else {
                return false;
            };
            let qn = match raw.split_once('.') {
                Some((s, n)) => QualifiedName::new(s, n),
                None => QualifiedName::new("public", raw),
            };
            targets.contains(&qn)
        })
    };
    let mut new_relations = added_table_names;
    new_relations.extend(added_view_names);
    let mut early_drop_targets = dropped_table_names;
    early_drop_targets.extend(dropped_view_names);
    early_drop_targets.extend(recreated_enum_names);
    early_drop_targets.extend(diff.composites_modified.iter().map(|c| c.name.clone()));

    for (old_f, new_f) in raw_functions {
        match (old_f, new_f) {
            (None, Some(f)) => diff.functions_added.push(FunctionDiff {
                name: QualifiedName::new(&f.schema, &f.name),
                signature_key: format!("{}.{}", f.schema, f.signature()),
                create_sql: format_function_sql(&f),
                depends_on_new_relation: fn_references_any(&f, &new_relations),
            }),
            (Some(f), None) => diff.functions_removed.push(function_drop_diff(
                &f,
                fn_references_any(&f, &early_drop_targets),
            )),
            (Some(o), Some(n)) => {
                let old_sql = format_function_sql(&o);
                let new_sql = format_function_sql(&n);
                if old_sql != new_sql {
                    let drop_early = fn_references_any(&o, &early_drop_targets);
                    let drop_first = (drop_early || function_needs_drop_before_replace(&o, &n))
                        .then(|| function_drop_diff(&o, drop_early));
                    diff.functions_modified.push(FunctionModification {
                        drop_first,
                        create_sql: new_sql,
                        signature_key: format!("{}.{}", n.schema, n.signature()),
                    });
                }
            }
            (None, None) => {}
        }
    }
    diff.functions_added
        .sort_by(|a, b| a.signature_key.cmp(&b.signature_key));
    diff.functions_modified
        .sort_by(|a, b| a.signature_key.cmp(&b.signature_key));
    diff.functions_removed
        .sort_by(|a, b| (&a.name, &a.input_types).cmp(&(&b.name, &b.input_types)));

    Ok(diff)
}

fn join_by_id<T>(pairs: &mut Vec<(Option<T>, Option<T>)>, id_of: impl Fn(&T) -> u32) {
    let mut removed: HashMap<u32, usize> = pairs
        .iter()
        .enumerate()
        .filter(|(_, (_, new))| new.is_none())
        .filter_map(|(i, (old, _))| Some((id_of(old.as_ref()?), i)))
        .collect();
    for i in 0..pairs.len() {
        if let (None, Some(new)) = &pairs[i]
            && let Some(from) = removed.remove(&id_of(new))
        {
            pairs[i].0 = pairs[from].0.take();
        }
    }
    pairs.retain(|(old, new)| old.is_some() || new.is_some());
}

fn diff_enum(old: &EnumSchema, new: &EnumSchema) -> EnumModification {
    let name = QualifiedName::new(&new.schema, &new.name);
    // Case 1: Pure value additions (every old variant appears in new in the exact same order).
    let mut old_idx = 0usize;
    for v in &new.variants {
        if old_idx < old.variants.len() && &old.variants[old_idx] == v {
            old_idx += 1;
        }
    }
    if old_idx == old.variants.len() {
        let mut cur = old.variants.clone();
        let mut ops = Vec::new();
        for (i, v) in new.variants.iter().enumerate() {
            if cur.contains(v) {
                continue;
            }
            let before = new.variants[i + 1..]
                .iter()
                .find(|later| cur.contains(*later))
                .cloned();
            if let Some(ref b) = before {
                if let Some(pos) = cur.iter().position(|x| x == b) {
                    cur.insert(pos, v.clone());
                }
            } else {
                cur.push(v.clone());
            }
            ops.push(EnumAlterOp::AddValue {
                value: v.clone(),
                before,
            });
        }
        if cur == new.variants {
            return EnumModification {
                name,
                ops,
                recreate_variants: None,
                recreate_columns: Vec::new(),
            };
        }
    }

    // Case 2: Pure in-place renames (same length, no target collides with a currently live label).
    if old.variants.len() == new.variants.len() {
        let mut cur = old.variants.clone();
        let mut ops = Vec::new();
        let mut ok = true;
        for (i, new_v) in new.variants.iter().enumerate() {
            if &cur[i] == new_v {
                continue;
            }
            if cur.contains(new_v) {
                ok = false;
                break;
            }
            ops.push(EnumAlterOp::RenameValue {
                from: cur[i].clone(),
                to: new_v.clone(),
            });
            cur[i] = new_v.clone();
        }
        if ok && cur == new.variants {
            return EnumModification {
                name,
                ops,
                recreate_variants: None,
                recreate_columns: Vec::new(),
            };
        }
    }

    // Fallback: incompatible change (labels removed or reordered) -> drop & recreate.
    EnumModification {
        name,
        ops: Vec::new(),
        recreate_variants: Some(new.variants.clone()),
        recreate_columns: Vec::new(),
    }
}

fn composite_diff(c: &CompositeSchema) -> CompositeDiff {
    let fields = c
        .fields
        .iter()
        .map(|f| {
            let referenced_type = f.type_name.as_deref().map(|raw| match raw.split_once('.') {
                Some((s, n)) => QualifiedName::new(s, n),
                None => QualifiedName::new("public", raw),
            });
            CompositeFieldDiff {
                name: f.name.clone(),
                type_sql: type_sql(&f.column()),
                referenced_type,
            }
        })
        .collect();
    CompositeDiff {
        name: QualifiedName::new(&c.schema, &c.name),
        fields,
    }
}

fn format_identity_options(seq: &SequenceSchema) -> String {
    let mut parts = Vec::new();
    if seq.increment != 1 {
        parts.push(format!("INCREMENT BY {}", seq.increment));
    }
    let (default_min, default_max) = if seq.data_type == DataType::Int2 {
        if seq.increment > 0 {
            (1i64, i64::from(i16::MAX))
        } else {
            (i64::from(i16::MIN), -1i64)
        }
    } else if seq.data_type == DataType::Int4 {
        if seq.increment > 0 {
            (1i64, i64::from(i32::MAX))
        } else {
            (i64::from(i32::MIN), -1i64)
        }
    } else if seq.increment > 0 {
        (1i64, i64::MAX)
    } else {
        (i64::MIN, -1i64)
    };
    if seq.min_value != default_min {
        parts.push(format!("MINVALUE {}", seq.min_value));
    }
    if seq.max_value != default_max {
        parts.push(format!("MAXVALUE {}", seq.max_value));
    }
    let default_start = if seq.increment > 0 {
        seq.min_value
    } else {
        seq.max_value
    };
    if seq.start != default_start {
        parts.push(format!("START WITH {}", seq.start));
    }
    if seq.cache != 1 {
        parts.push(format!("CACHE {}", seq.cache));
    }
    if seq.cycle {
        parts.push("CYCLE".into());
    }
    if parts.is_empty() {
        String::new()
    } else {
        format!(" ({})", parts.join(" "))
    }
}

fn format_column_def(
    t: &TableSchema,
    col_idx: usize,
    seqs_by_owner: &HashMap<(u32, String), SequenceSchema>,
    view: &dyn KvView,
) -> String {
    let c = &t.columns[col_idx];
    let mut item = format!("{} {}", pg_quote_ident(&c.name), type_sql_in_view(c, view));
    if !c.nullable {
        item.push_str(" NOT NULL");
    }
    let ident_opts = || {
        seqs_by_owner
            .get(&(t.id, c.name.clone()))
            .map(format_identity_options)
            .unwrap_or_default()
    };
    match (col_default_sql(t, col_idx), c.identity) {
        (_, Some(Identity::Always)) => {
            item.push_str(&format!(" GENERATED ALWAYS AS IDENTITY{}", ident_opts()));
        }
        (_, Some(Identity::ByDefault)) => {
            item.push_str(&format!(
                " GENERATED BY DEFAULT AS IDENTITY{}",
                ident_opts()
            ));
        }
        (Some(e), None) if c.generated_expr.is_some() => {
            item.push_str(&format!(" GENERATED ALWAYS AS ({e}) STORED"));
        }
        (Some(e), None) => item.push_str(&format!(" DEFAULT {e}")),
        (None, None) => {}
    }
    item
}

fn format_clean_index_def(t: &TableSchema, idx: &IndexSchema) -> String {
    let raw = format_index_def(t, idx);
    if t.schema.eq_ignore_ascii_case("public") {
        let unique = if idx.unique { "UNIQUE " } else { "" };
        let prefix = format!(
            "CREATE {unique}INDEX {} ON {}.{} USING ",
            pg_quote_ident(&idx.name),
            pg_quote_ident(&t.schema),
            pg_quote_ident(&t.name)
        );
        if let Some(rest) = raw.strip_prefix(&prefix) {
            return format!(
                "CREATE {unique}INDEX {} ON {} USING {rest}",
                pg_quote_ident(&idx.name),
                pg_quote_ident(&t.name)
            );
        }
    }
    raw
}

fn format_clean_trigger_def(trigger: &TriggerSchema, schema: &str, table: &str) -> String {
    let search_path = vec!["public".to_string()];
    trigger_definition(trigger, (schema, table), &search_path, true)
}

fn trigger_referenced_columns(trigger: &TriggerSchema) -> Vec<String> {
    let mut cols: BTreeSet<String> = trigger
        .events
        .columns
        .iter()
        .map(|c| c.to_ascii_lowercase())
        .collect();
    if let Some(cond) = &trigger.condition {
        collect_expr_idents(cond, &mut cols);
    }
    cols.into_iter().collect()
}

fn collect_expr_idents(expr: &Expr, out: &mut BTreeSet<String>) {
    if let Expr::Identifier(name) = expr {
        out.insert(name.to_ascii_lowercase());
    } else if let Expr::CompoundIdent(parts) = expr {
        if let Some(last) = parts.last() {
            out.insert(last.to_ascii_lowercase());
        }
    } else {
        crate::executor::for_each_child(expr, &mut |child| {
            collect_expr_idents(child, out);
        });
    }
}

fn resolve_table_constraints(t: &TableSchema, side: &Side<'_>) -> SqlResult<Vec<ConstraintDiff>> {
    let find = |schema: &str, name: &str| {
        Ok(load_table_in_schema(&side.view, schema, name)?.map(Arc::new))
    };
    let resolved = resolve_constraints(&side.view, t, 0, &find)?;
    let fk_by_name: HashMap<String, QualifiedName> = t
        .foreign_keys
        .iter()
        .map(|fk| {
            (
                fk.constraint_name(&t.name),
                QualifiedName::new(&fk.ref_schema, &fk.ref_table),
            )
        })
        .collect();
    Ok(resolved
        .into_iter()
        .map(|c| {
            let ref_table = (c.contype == "f")
                .then(|| fk_by_name.get(&c.conname).cloned())
                .flatten();
            ConstraintDiff {
                name: c.conname,
                kind: c.contype,
                definition: c.definition,
                ref_table,
                validated: c.convalidated,
            }
        })
        .collect())
}

fn non_constraint_indexes(t: &TableSchema, constraints: &[ConstraintDiff]) -> Vec<IndexDiff> {
    let of_constraint = |name: &str| {
        constraints
            .iter()
            .filter(|c| matches!(c.kind.as_str(), "p" | "u"))
            .any(|c| c.name.eq_ignore_ascii_case(name))
    };
    t.indexes
        .iter()
        .filter(|i| !of_constraint(&i.name))
        .map(|i| IndexDiff {
            name: QualifiedName::new(&t.schema, &i.name),
            create_sql: format_clean_index_def(t, i),
        })
        .collect()
}

fn table_triggers(t: &TableSchema) -> Vec<TriggerDiff> {
    t.triggers
        .iter()
        .map(|tr| TriggerDiff {
            name: tr.name.clone(),
            create_sql: format_clean_trigger_def(tr, &t.schema, &t.name),
            enabled: tr.enabled,
            referenced_columns: trigger_referenced_columns(tr),
        })
        .collect()
}

fn table_policies(t: &TableSchema) -> Vec<PolicyDiff> {
    t.policies
        .iter()
        .map(|p| {
            let mut cols = BTreeSet::new();
            if let Some(u) = &p.using_expr {
                collect_column_names(u, &mut cols);
            }
            if let Some(wc) = &p.with_check_expr {
                collect_column_names(wc, &mut cols);
            }
            PolicyDiff {
                name: p.name.clone(),
                create_sql: p.to_create_sql(&t.schema, &t.name),
                referenced_columns: cols.into_iter().collect(),
            }
        })
        .collect()
}

fn diff_policies(
    old_policies: &[PolicyDiff],
    new_policies: &[PolicyDiff],
    type_changed_cols: &HashSet<String>,
) -> (Vec<String>, Vec<PolicyDiff>) {
    let old_map: BTreeMap<&str, &PolicyDiff> =
        old_policies.iter().map(|p| (p.name.as_str(), p)).collect();
    let new_map: BTreeMap<&str, &PolicyDiff> =
        new_policies.iter().map(|p| (p.name.as_str(), p)).collect();

    let mut drop_policies = Vec::new();
    let mut add_policies = Vec::new();

    for (name, op) in &old_map {
        match new_map.get(name) {
            None => drop_policies.push((*name).to_string()),
            Some(np) => {
                let touches_changed_col = op
                    .referenced_columns
                    .iter()
                    .any(|c| type_changed_cols.contains(c));
                if op.create_sql != np.create_sql || touches_changed_col {
                    drop_policies.push((*name).to_string());
                    add_policies.push((*np).clone());
                }
            }
        }
    }
    for (name, np) in &new_map {
        if !old_map.contains_key(name) {
            add_policies.push((*np).clone());
        }
    }
    (drop_policies, add_policies)
}

fn build_table_create(
    t: &TableSchema,
    side: &Side<'_>,
    seqs_by_owner: &HashMap<(u32, String), SequenceSchema>,
) -> SqlResult<TableCreateDiff> {
    let columns = (0..t.columns.len())
        .map(|i| format_column_def(t, i, seqs_by_owner, &side.view))
        .collect();
    let constraints = resolve_table_constraints(t, side)?;
    let indexes = non_constraint_indexes(t, &constraints);
    let mut inline_constraints = Vec::new();
    let mut foreign_keys = Vec::new();
    for c in constraints {
        if c.kind == "f" {
            foreign_keys.push(c);
        } else {
            inline_constraints.push(c);
        }
    }
    Ok(TableCreateDiff {
        name: QualifiedName::new(&t.schema, &t.name),
        columns,
        inline_constraints,
        foreign_keys,
        indexes,
        triggers: table_triggers(t),
        row_security_enabled: t.row_security_enabled,
        row_security_forced: t.row_security_forced,
        policies: table_policies(t),
    })
}

struct TableAlterMeta {
    alter: TableAlterDiff,
    dropped_cols: Vec<String>,
    added_identity_cols: Vec<String>,
    dropped_identity_cols: Vec<String>,
    changed_cols: Vec<String>,
    type_changed_cols: Vec<String>,
}

fn build_table_alter(
    old: &TableSchema,
    new: &TableSchema,
    old_side: &Side<'_>,
    new_side: &Side<'_>,
    new_seqs_by_owner: &HashMap<(u32, String), SequenceSchema>,
) -> SqlResult<Option<TableAlterMeta>> {
    let old_name = QualifiedName::new(&old.schema, &old.name);
    let new_name = QualifiedName::new(&new.schema, &new.name);

    let old_constraints = resolve_table_constraints(old, old_side)?;
    let new_constraints = resolve_table_constraints(new, new_side)?;

    let mut drop_foreign_keys = Vec::new();
    let mut drop_constraints = Vec::new();
    let mut add_constraints = Vec::new();
    let mut add_foreign_keys = Vec::new();
    let mut validate_constraints = Vec::new();

    let old_cmap: BTreeMap<(String, String), &ConstraintDiff> = old_constraints
        .iter()
        .map(|c| ((c.kind.clone(), c.name.clone()), c))
        .collect();
    let new_cmap: BTreeMap<(String, String), &ConstraintDiff> = new_constraints
        .iter()
        .map(|c| ((c.kind.clone(), c.name.clone()), c))
        .collect();

    for (key, oc) in &old_cmap {
        match new_cmap.get(key) {
            None => {
                if oc.kind == "f" {
                    drop_foreign_keys.push(oc.name.clone());
                } else {
                    drop_constraints.push(oc.name.clone());
                }
            }
            Some(nc) if oc.definition != nc.definition => {
                // Only `NOT VALID` -> validated changed.
                if !oc.validated
                    && nc.validated
                    && oc.definition.strip_suffix(" NOT VALID") == Some(nc.definition.as_str())
                {
                    validate_constraints.push(nc.name.clone());
                } else if oc.kind == "f" {
                    drop_foreign_keys.push(oc.name.clone());
                    add_foreign_keys.push((*nc).clone());
                } else {
                    drop_constraints.push(oc.name.clone());
                    add_constraints.push((*nc).clone());
                }
            }
            Some(_) => {}
        }
    }
    for (key, nc) in &new_cmap {
        if !old_cmap.contains_key(key) {
            if nc.kind == "f" {
                add_foreign_keys.push((*nc).clone());
            } else {
                add_constraints.push((*nc).clone());
            }
        }
    }

    // Non-constraint indexes
    let old_indexes = non_constraint_indexes(old, &old_constraints);
    let new_indexes = non_constraint_indexes(new, &new_constraints);
    let old_imap: BTreeMap<String, &IndexDiff> = old_indexes
        .iter()
        .map(|i| (i.name.name.clone(), i))
        .collect();
    let new_imap: BTreeMap<String, &IndexDiff> = new_indexes
        .iter()
        .map(|i| (i.name.name.clone(), i))
        .collect();
    let mut drop_indexes = Vec::new();
    let mut add_indexes = Vec::new();
    for (iname, oi) in &old_imap {
        match new_imap.get(iname) {
            None => drop_indexes.push(oi.name.clone()),
            Some(ni) if oi.create_sql != ni.create_sql => {
                drop_indexes.push(oi.name.clone());
                add_indexes.push((*ni).clone());
            }
            Some(_) => {}
        }
    }
    for (iname, ni) in &new_imap {
        if !old_imap.contains_key(iname) {
            add_indexes.push((*ni).clone());
        }
    }

    // Columns: match by name first, then pure positional same-type renames.
    let old_pos: HashMap<&str, usize> = old
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| (c.name.as_str(), i))
        .collect();
    let new_pos: HashMap<&str, usize> = new
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| (c.name.as_str(), i))
        .collect();

    let mut gone_by_slot: HashMap<usize, Vec<usize>> = HashMap::new();
    let mut survived = 0usize;
    for (i, c) in old.columns.iter().enumerate() {
        if new_pos.contains_key(c.name.as_str()) {
            survived += 1;
        } else {
            gone_by_slot.entry(survived).or_default().push(i);
        }
    }

    let mut matched: Vec<(usize, usize)> = Vec::new();
    let mut matched_old: HashSet<usize> = HashSet::new();
    let mut rename_columns: Vec<(String, String)> = Vec::new();
    let mut add_columns: Vec<String> = Vec::new();
    let mut add_generated_columns: Vec<String> = Vec::new();
    let mut added_identity_cols: Vec<String> = Vec::new();
    let mut dropped_identity_cols: Vec<String> = Vec::new();
    let mut seen_before = 0usize;

    for (ni, nc) in new.columns.iter().enumerate() {
        if let Some(&oi) = old_pos.get(nc.name.as_str()) {
            seen_before += 1;
            matched.push((oi, ni));
            matched_old.insert(oi);
            continue;
        }
        // Check for unambiguous same-slot, same-type rename (non-generated).
        let renamed_from = gone_by_slot.get_mut(&seen_before).and_then(|gone| {
            let pos = gone.iter().position(|&oi| {
                let oc = &old.columns[oi];
                oc.generated_expr.is_none()
                    && nc.generated_expr.is_none()
                    && type_sql_in_view(oc, &old_side.view) == type_sql_in_view(nc, &new_side.view)
            })?;
            Some(gone.remove(pos))
        });
        if let Some(oi) = renamed_from {
            rename_columns.push((old.columns[oi].name.clone(), nc.name.clone()));
            matched.push((oi, ni));
            matched_old.insert(oi);
        } else {
            if nc.identity.is_some() {
                added_identity_cols.push(nc.name.clone());
            }
            let def = format_column_def(new, ni, new_seqs_by_owner, &new_side.view);
            if nc.generated_expr.is_some() {
                add_generated_columns.push(def);
            } else {
                add_columns.push(def);
            }
        }
    }

    // Drop generated columns before regular columns so dependent generated columns drop first.
    let mut drop_gen_cols = Vec::new();
    let mut drop_plain_cols = Vec::new();
    for (i, c) in old.columns.iter().enumerate() {
        if !matched_old.contains(&i) {
            if c.generated_expr.is_some() {
                drop_gen_cols.push(c.name.clone());
            } else {
                drop_plain_cols.push(c.name.clone());
            }
        }
    }
    let mut drop_columns = drop_gen_cols;
    drop_columns.extend(drop_plain_cols);

    let mut alter_columns = Vec::new();
    let mut type_changed_cols: HashSet<String> = HashSet::new();
    let mut changed_cols_for_views: Vec<String> = Vec::new();

    for (oi, ni) in matched {
        let oc = &old.columns[oi];
        let nc = &new.columns[ni];
        let old_type = type_sql_in_view(oc, &old_side.view);
        let new_type = type_sql_in_view(nc, &new_side.view);
        let old_gen = oc.generated_expr.as_ref().map(format_expr_sql);
        let new_gen = nc.generated_expr.as_ref().map(format_expr_sql);

        if oc.name != nc.name {
            changed_cols_for_views.push(oc.name.clone());
        }

        // Regular -> generated requires drop & re-add.
        if oc.generated_expr.is_none() && nc.generated_expr.is_some() {
            type_changed_cols.insert(oc.name.to_ascii_lowercase());
            type_changed_cols.insert(nc.name.to_ascii_lowercase());
            changed_cols_for_views.push(oc.name.clone());
            alter_columns.push(ColumnAlterDiff {
                name: nc.name.clone(),
                drop_and_readd_sql: Some(format_column_def(
                    new,
                    ni,
                    new_seqs_by_owner,
                    &new_side.view,
                )),
                drop_expression: false,
                drop_identity: false,
                drop_default_before_type: false,
                alter_type: None,
                set_expression: None,
                add_identity: None,
                add_identity_options: String::new(),
                set_identity: None,
                set_default: None,
                drop_default: false,
                set_not_null: None,
            });
            continue;
        }

        let old_def = col_default_sql(old, oi);
        let new_def = col_default_sql(new, ni);
        let type_changed = old_type != new_type;
        if type_changed {
            type_changed_cols.insert(oc.name.to_ascii_lowercase());
            type_changed_cols.insert(nc.name.to_ascii_lowercase());
            changed_cols_for_views.push(oc.name.clone());
        }

        let mut col_alter = ColumnAlterDiff {
            name: nc.name.clone(),
            drop_and_readd_sql: None,
            drop_expression: false,
            drop_identity: false,
            drop_default_before_type: false,
            alter_type: None,
            set_expression: None,
            add_identity: None,
            add_identity_options: String::new(),
            set_identity: None,
            set_default: None,
            drop_default: false,
            set_not_null: None,
        };

        if oc.generated_expr.is_some() && nc.generated_expr.is_some() {
            if type_changed {
                col_alter.alter_type = Some(new_type);
            }
            if old_gen != new_gen {
                col_alter.set_expression = new_gen;
            }
            if oc.nullable != nc.nullable {
                col_alter.set_not_null = Some(!nc.nullable);
            }
        } else {
            // Generated -> regular uses non-destructive `ALTER COLUMN ... DROP EXPRESSION`.
            let dropped_expr = oc.generated_expr.is_some() && nc.generated_expr.is_none();
            if dropped_expr {
                col_alter.drop_expression = true;
            }
            match (oc.identity, nc.identity) {
                (Some(_), None) => {
                    col_alter.drop_identity = true;
                    dropped_identity_cols.push(oc.name.clone());
                }
                (None, Some(id)) => {
                    if old_def.is_some() && !dropped_expr {
                        col_alter.drop_default_before_type = true;
                    }
                    col_alter.add_identity = Some(id);
                    col_alter.add_identity_options = new_seqs_by_owner
                        .get(&(new.id, nc.name.clone()))
                        .map(format_identity_options)
                        .unwrap_or_default();
                    added_identity_cols.push(nc.name.clone());
                }
                (Some(a), Some(b)) if a != b => col_alter.set_identity = Some(b),
                (Some(_), Some(_)) | (None, None) => {}
            }
            if type_changed {
                if old_def.is_some() && oc.identity.is_none() && !dropped_expr {
                    col_alter.drop_default_before_type = true;
                }
                col_alter.alter_type = Some(new_type);
            }
            if nc.identity.is_none() {
                if dropped_expr {
                    if let Some(d) = &new_def {
                        col_alter.set_default = Some(d.clone());
                    }
                } else {
                    match (&old_def, &new_def) {
                        (Some(_), None) => {
                            if !col_alter.drop_default_before_type {
                                col_alter.drop_default = true;
                            }
                        }
                        (None, Some(d)) => col_alter.set_default = Some(d.clone()),
                        (Some(od), Some(nd)) if od != nd || type_changed => {
                            col_alter.set_default = Some(nd.clone());
                        }
                        (Some(_), Some(_)) | (None, None) => {}
                    }
                }
            }
            if oc.nullable != nc.nullable {
                col_alter.set_not_null = Some(!nc.nullable);
            }
        }

        let any_change = col_alter.drop_expression
            || col_alter.drop_identity
            || col_alter.drop_default_before_type
            || col_alter.alter_type.is_some()
            || col_alter.set_expression.is_some()
            || col_alter.add_identity.is_some()
            || col_alter.set_identity.is_some()
            || col_alter.set_default.is_some()
            || col_alter.drop_default
            || col_alter.set_not_null.is_some();
        if any_change {
            alter_columns.push(col_alter);
        }
    }

    // Triggers on this table (also drop+recreate kept triggers referencing a type-changed column).
    let (drop_triggers, add_triggers, trigger_states) = diff_triggers(
        &table_triggers(old),
        &table_triggers(new),
        &type_changed_cols,
    );
    let (drop_policies, add_policies) = diff_policies(
        &table_policies(old),
        &table_policies(new),
        &type_changed_cols,
    );
    let row_security_enabled =
        (old.row_security_enabled != new.row_security_enabled).then_some(new.row_security_enabled);
    let row_security_forced =
        (old.row_security_forced != new.row_security_forced).then_some(new.row_security_forced);

    let renamed_table = old_name != new_name;
    let is_empty = !renamed_table
        && drop_triggers.is_empty()
        && drop_policies.is_empty()
        && drop_foreign_keys.is_empty()
        && drop_indexes.is_empty()
        && drop_constraints.is_empty()
        && rename_columns.is_empty()
        && drop_columns.is_empty()
        && alter_columns.is_empty()
        && add_columns.is_empty()
        && add_generated_columns.is_empty()
        && add_constraints.is_empty()
        && validate_constraints.is_empty()
        && add_foreign_keys.is_empty()
        && add_indexes.is_empty()
        && add_triggers.is_empty()
        && trigger_states.is_empty()
        && row_security_enabled.is_none()
        && row_security_forced.is_none()
        && add_policies.is_empty();

    if is_empty {
        return Ok(None);
    }

    let type_changed_list: Vec<String> = type_changed_cols.into_iter().collect();
    Ok(Some(TableAlterMeta {
        alter: TableAlterDiff {
            old_name,
            new_name,
            drop_triggers,
            drop_policies,
            drop_foreign_keys,
            drop_indexes,
            drop_constraints,
            rename_columns,
            drop_columns: drop_columns.clone(),
            alter_columns,
            add_columns,
            add_generated_columns,
            add_constraints,
            validate_constraints,
            add_foreign_keys,
            add_indexes,
            add_triggers,
            trigger_states,
            row_security_enabled,
            row_security_forced,
            add_policies,
        },
        dropped_cols: drop_columns,
        added_identity_cols,
        dropped_identity_cols,
        changed_cols: changed_cols_for_views,
        type_changed_cols: type_changed_list,
    }))
}

fn diff_triggers(
    old_triggers: &[TriggerDiff],
    new_triggers: &[TriggerDiff],
    type_changed_cols: &HashSet<String>,
) -> (Vec<String>, Vec<TriggerDiff>, Vec<TriggerStateDiff>) {
    let old_map: BTreeMap<&str, &TriggerDiff> =
        old_triggers.iter().map(|t| (t.name.as_str(), t)).collect();
    let new_map: BTreeMap<&str, &TriggerDiff> =
        new_triggers.iter().map(|t| (t.name.as_str(), t)).collect();

    let mut drop_triggers = Vec::new();
    let mut add_triggers = Vec::new();
    let mut trigger_states = Vec::new();

    for (name, ot) in &old_map {
        match new_map.get(name) {
            None => drop_triggers.push((*name).to_string()),
            Some(nt) => {
                let touches_changed_col = ot
                    .referenced_columns
                    .iter()
                    .any(|c| type_changed_cols.contains(c));
                if ot.create_sql != nt.create_sql || touches_changed_col {
                    drop_triggers.push((*name).to_string());
                    add_triggers.push((*nt).clone());
                } else if ot.enabled != nt.enabled {
                    trigger_states.push(TriggerStateDiff {
                        name: nt.name.clone(),
                        enabled: nt.enabled,
                    });
                }
            }
        }
    }
    for (name, nt) in &new_map {
        if !old_map.contains_key(name) {
            add_triggers.push((*nt).clone());
        }
    }
    (drop_triggers, add_triggers, trigger_states)
}

fn resolve_seq_owner(
    owner: &Option<(u32, String)>,
    side: &Side<'_>,
) -> Option<(QualifiedName, String)> {
    let (tid, col) = owner.as_ref()?;
    let table = side.tables.get(tid)?;
    Some((QualifiedName::new(&table.schema, &table.name), col.clone()))
}

fn build_sequence_diff(s: &SequenceSchema, side: &Side<'_>) -> SequenceDiff {
    SequenceDiff {
        name: QualifiedName::new(&s.schema, &s.name),
        data_type: s.data_type.pg_display_name(),
        start: s.start,
        increment: s.increment,
        min_value: s.min_value,
        max_value: s.max_value,
        cache: s.cache,
        cycle: s.cycle,
        owner: resolve_seq_owner(&s.owner, side),
    }
}

fn is_identity_owner(owner: &Option<(u32, String)>, side: &Side<'_>) -> bool {
    let Some((tid, col)) = owner.as_ref() else {
        return false;
    };
    let Some(table) = side.tables.get(tid) else {
        return false;
    };
    table
        .columns
        .iter()
        .any(|c| c.name == *col && c.identity.is_some())
}

fn build_sequence_mod(
    old: &SequenceSchema,
    new: &SequenceSchema,
    old_side: &Side<'_>,
    new_side: &Side<'_>,
) -> Option<SequenceModification> {
    let old_name = QualifiedName::new(&old.schema, &old.name);
    let new_name = QualifiedName::new(&new.schema, &new.name);
    let mut alter_clauses = Vec::new();
    if old.data_type != new.data_type {
        alter_clauses.push(format!("AS {}", new.data_type.pg_display_name()));
    }
    if old.increment != new.increment {
        alter_clauses.push(format!("INCREMENT BY {}", new.increment));
    }
    if old.min_value != new.min_value {
        alter_clauses.push(format!("MINVALUE {}", new.min_value));
    }
    if old.max_value != new.max_value {
        alter_clauses.push(format!("MAXVALUE {}", new.max_value));
    }
    if old.start != new.start {
        alter_clauses.push(format!("START WITH {}", new.start));
    }
    // Tightening MINVALUE/MAXVALUE fails if the sequence's current value falls outside the new
    // bounds unless RESTART is included.
    if new.min_value > old.min_value || new.max_value < old.max_value {
        alter_clauses.push(format!("RESTART WITH {}", new.start));
    }
    if old.cache != new.cache {
        alter_clauses.push(format!("CACHE {}", new.cache));
    }
    if old.cycle != new.cycle {
        alter_clauses.push(if new.cycle {
            "CYCLE".into()
        } else {
            "NO CYCLE".into()
        });
    }
    // PostgreSQL and Kvist maintain identity sequence ownership automatically and reject
    // `ALTER SEQUENCE ... OWNED BY` on identity sequences.
    let owner_change =
        if is_identity_owner(&old.owner, old_side) || is_identity_owner(&new.owner, new_side) {
            SequenceOwnerChange::Unchanged
        } else {
            let old_owner = resolve_seq_owner(&old.owner, old_side);
            let new_owner = resolve_seq_owner(&new.owner, new_side);
            match (&old_owner, &new_owner) {
                (a, b) if a == b => SequenceOwnerChange::Unchanged,
                (_, None) => SequenceOwnerChange::Detach,
                (_, Some((table, column))) => SequenceOwnerChange::Attach {
                    table: table.clone(),
                    column: column.clone(),
                },
            }
        };
    if old_name == new_name
        && alter_clauses.is_empty()
        && owner_change == SequenceOwnerChange::Unchanged
    {
        return None;
    }
    Some(SequenceModification {
        old_name,
        new_name,
        alter_clauses,
        owner_change,
    })
}

fn view_reads(v: &ViewSchema) -> Vec<QualifiedName> {
    v.reads
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|s| QualifiedName::new(&s.schema, &s.name))
        .collect()
}

fn view_triggers(v: &ViewSchema) -> Vec<TriggerDiff> {
    v.triggers
        .iter()
        .map(|tr| TriggerDiff {
            name: tr.name.clone(),
            create_sql: format_clean_trigger_def(tr, &v.schema, &v.name),
            enabled: tr.enabled,
            referenced_columns: trigger_referenced_columns(tr),
        })
        .collect()
}

fn build_view_diff(v: &ViewSchema) -> ViewDiff {
    ViewDiff {
        name: QualifiedName::new(&v.schema, &v.name),
        query_sql: format_view_sql(&v.query),
        reads: view_reads(v),
        triggers: view_triggers(v),
    }
}

/// Output `(column_name, formatted_expr)` pairs of a plain `SELECT` view query.
/// Comparing both name AND expression ensures `CREATE OR REPLACE VIEW` is only used when kept
/// columns keep their exact type (not just their alias).
fn view_output_columns(query: &Query) -> Option<Vec<(String, String)>> {
    let SetExpr::Select(select) = &query.body else {
        return None;
    };
    let mut cols = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        match item {
            SelectItem::Expr { expr, alias } => {
                let name = alias.clone().unwrap_or_else(|| default_expr_name(expr));
                cols.push((name, format_expr_sql(expr)));
            }
            SelectItem::Wildcard | SelectItem::QualifiedWildcard(_) => return None,
        }
    }
    Some(cols)
}

fn build_view_mod(
    old: &ViewSchema,
    new: &ViewSchema,
    dropped_tables: &HashSet<QualifiedName>,
    altered_or_dropped_cols: &HashSet<(QualifiedName, String)>,
) -> Option<ViewModification> {
    let old_sql = format_view_sql(&old.query);
    let new_sql = format_view_sql(&new.query);
    let query_changed = old_sql != new_sql;
    let empty_cols = HashSet::new();
    let (drop_triggers, add_triggers, trigger_states) =
        diff_triggers(&view_triggers(old), &view_triggers(new), &empty_cols);

    if !query_changed
        && drop_triggers.is_empty()
        && add_triggers.is_empty()
        && trigger_states.is_empty()
    {
        return None;
    }

    let reads_broken = old.reads.as_deref().unwrap_or(&[]).iter().any(|src| {
        let qn = QualifiedName::new(&src.schema, &src.name);
        dropped_tables.contains(&qn)
            || src
                .columns
                .iter()
                .any(|c| altered_or_dropped_cols.contains(&(qn.clone(), c.to_ascii_lowercase())))
    });

    // `CREATE OR REPLACE VIEW` can only append columns (never remove, rename, or reorder).
    let cols_compatible = if let (Some(oc), Some(nc)) = (
        view_output_columns(&old.query),
        view_output_columns(&new.query),
    ) {
        nc.len() >= oc.len() && nc[..oc.len()] == oc[..oc.len()]
    } else {
        false
    };
    let must_drop_first = query_changed && (reads_broken || !cols_compatible);
    let (drop_triggers, add_triggers, trigger_states) = if must_drop_first {
        // `DROP VIEW` removes all existing triggers on the view, so recreate every new trigger.
        (Vec::new(), view_triggers(new), Vec::new())
    } else {
        (drop_triggers, add_triggers, trigger_states)
    };

    Some(ViewModification {
        name: QualifiedName::new(&new.schema, &new.name),
        query_changed,
        must_drop_first,
        query_sql: new_sql,
        old_reads: view_reads(old),
        new_reads: view_reads(new),
        drop_triggers,
        add_triggers,
        trigger_states,
    })
}

/// Format a [`FunctionType`] as valid, properly quoted SQL (quoting user-defined schema/type names).
fn format_function_type_sql(ty: &FunctionType) -> String {
    match &ty.name {
        Some(raw) => {
            let q = match raw.split_once('.') {
                Some((s, n)) => qual_name(s, n),
                None => qual_name("public", raw),
            };
            if matches!(ty.data_type, DataType::Array(_)) {
                format!("{q}[]")
            } else {
                q
            }
        }
        None => ty.data_type.pg_display_name(),
    }
}

fn format_function_arg_sql(arg: &FunctionArg, include_default: bool) -> String {
    let mut out = String::from(match arg.mode {
        FunctionArgMode::Out => "OUT ",
        FunctionArgMode::InOut => "INOUT ",
        FunctionArgMode::Variadic => "VARIADIC ",
        FunctionArgMode::In | FunctionArgMode::Table => "",
    });
    if let Some(name) = &arg.name {
        out.push_str(&pg_quote_ident(name));
        out.push(' ');
    }
    let ty_sql = format_function_type_sql(&arg.ty);
    out.push_str(&ty_sql);
    if let Some(default) = arg.default.as_ref().filter(|_| include_default) {
        out.push_str(" DEFAULT ");
        out.push_str(&format_expr_sql(default));
        if matches!(default, Expr::Literal(Value::Text(_))) {
            out.push_str("::");
            out.push_str(&ty_sql);
        }
    }
    out
}

fn format_function_sql(f: &FunctionSchema) -> String {
    let args: Vec<String> = f
        .args
        .iter()
        .filter(|a| a.mode != FunctionArgMode::Table)
        .map(|a| format_function_arg_sql(a, true))
        .collect();
    let returns = match f.kind {
        FunctionKind::Function => {
            let table_cols: Vec<String> = f
                .args
                .iter()
                .filter(|a| a.mode == FunctionArgMode::Table)
                .map(|a| format_function_arg_sql(a, false))
                .collect();
            let ret_text = if !table_cols.is_empty() {
                format!("TABLE({})", table_cols.join(", "))
            } else {
                match &f.returns {
                    FunctionReturns::One(ty) => format_function_type_sql(ty),
                    FunctionReturns::SetOf(ty) => format!("SETOF {}", format_function_type_sql(ty)),
                }
            };
            format!(" RETURNS {ret_text}\n")
        }
        FunctionKind::Procedure => String::new(),
    };
    let mut out = format!(
        "CREATE OR REPLACE {} {}({})\n{returns} LANGUAGE {}\n",
        f.kind.name().to_ascii_uppercase(),
        qual_name(&f.schema, &f.name),
        args.join(", "),
        f.language
    );
    let options = &f.options;
    let words = [
        (options.volatility == Volatility::Immutable, "IMMUTABLE"),
        (options.volatility == Volatility::Stable, "STABLE"),
        (options.parallel == ParallelSafety::Safe, "PARALLEL SAFE"),
        (
            options.parallel == ParallelSafety::Restricted,
            "PARALLEL RESTRICTED",
        ),
        (options.strict, "STRICT"),
        (options.security_definer, "SECURITY DEFINER"),
        (options.leakproof, "LEAKPROOF"),
    ];
    let words: Vec<&str> = words
        .iter()
        .filter(|(is_set, _)| *is_set)
        .map(|(_, w)| *w)
        .collect();
    if !words.is_empty() {
        out.push_str(&format!(" {}\n", words.join(" ")));
    }
    for (name, value) in &options.settings {
        out.push_str(&format!(" SET {name} TO {}\n", quote(value)));
    }
    let mut tag = String::from(f.kind.name());
    while f.body.contains(&format!("${tag}$")) {
        tag.push('x');
    }
    out.push_str(&format!("AS ${tag}${}${tag}$;", f.body));
    out
}

fn function_drop_diff(f: &FunctionSchema, drop_before_relations: bool) -> FunctionDropDiff {
    let input_types = f
        .inputs()
        .map(|a| {
            let ty = format_function_type_sql(&a.ty);
            match a.mode {
                FunctionArgMode::Variadic => format!("VARIADIC {ty}"),
                FunctionArgMode::In
                | FunctionArgMode::InOut
                | FunctionArgMode::Out
                | FunctionArgMode::Table => ty,
            }
        })
        .collect();
    FunctionDropDiff {
        kind: f.kind,
        name: QualifiedName::new(&f.schema, &f.name),
        input_types,
        drop_before_relations,
    }
}

fn function_needs_drop_before_replace(old: &FunctionSchema, new: &FunctionSchema) -> bool {
    if old.kind != new.kind {
        return true;
    }
    if old.returns != new.returns {
        return true;
    }
    let old_outs: Vec<_> = old
        .args
        .iter()
        .filter(|a| a.is_output())
        .map(|a| (&a.name, &a.ty, a.mode))
        .collect();
    let new_outs: Vec<_> = new
        .args
        .iter()
        .filter(|a| a.is_output())
        .map(|a| (&a.name, &a.ty, a.mode))
        .collect();
    if old_outs != new_outs {
        return true;
    }
    for (oa, na) in old.inputs().zip(new.inputs()) {
        if oa.name.is_some() && oa.name != na.name {
            return true;
        }
        if oa.default.is_some() && na.default.is_none() {
            return true;
        }
    }
    false
}

/// Deterministic topological sort over `nodes` where `deps_of(node)` lists prerequisites that
/// should come BEFORE `node`. Cycles are broken deterministically in input order.
fn topo_sort<T, K: Eq + Hash + Clone>(
    items: &[T],
    key_of: impl Fn(&T) -> K,
    deps_of: impl Fn(&T) -> Vec<K>,
) -> Vec<usize> {
    let index_by_key: HashMap<K, usize> = items
        .iter()
        .enumerate()
        .map(|(i, item)| (key_of(item), i))
        .collect();
    let mut visited = vec![false; items.len()];
    let mut in_stack = vec![false; items.len()];
    let mut order = Vec::with_capacity(items.len());

    fn visit<T, K: Eq + Hash + Clone>(
        i: usize,
        items: &[T],
        index_by_key: &HashMap<K, usize>,
        deps_of: &impl Fn(&T) -> Vec<K>,
        visited: &mut [bool],
        in_stack: &mut [bool],
        order: &mut Vec<usize>,
    ) {
        if visited[i] {
            return;
        }
        visited[i] = true;
        in_stack[i] = true;
        for dep in deps_of(&items[i]) {
            if let Some(&d) = index_by_key.get(&dep)
                && d != i
                && !in_stack[d]
            {
                visit(d, items, index_by_key, deps_of, visited, in_stack, order);
            }
        }
        in_stack[i] = false;
        order.push(i);
    }

    for i in 0..items.len() {
        visit(
            i,
            items,
            &index_by_key,
            &deps_of,
            &mut visited,
            &mut in_stack,
            &mut order,
        );
    }
    order
}

/// Render a structured [`SchemaDiff`] into dependency-ordered, executable PostgreSQL DDL
/// statements (each ending with `;`).
pub fn render_schema_diff_sql(diff: &SchemaDiff) -> Vec<String> {
    let mut stmts = Vec::new();

    // ---- Phase 1: Drop dependent objects before altering/dropping tables

    // 1. Drop removed/recreated triggers and policies on modified tables and views
    for t in &diff.tables_modified {
        let rel = t.old_name.to_sql();
        for tr in &t.drop_triggers {
            stmts.push(format!("DROP TRIGGER {} ON {rel};", pg_quote_ident(tr)));
        }
        for pol in &t.drop_policies {
            stmts.push(format!("DROP POLICY {} ON {rel};", pg_quote_ident(pol)));
        }
    }
    for v in &diff.views_modified {
        let rel = v.name.to_sql();
        for tr in &v.drop_triggers {
            stmts.push(format!("DROP TRIGGER {} ON {rel};", pg_quote_ident(tr)));
        }
    }

    // 2. Drop removed views and views that must be dropped before recreation (dependents first)
    let mut views_to_drop: Vec<(&QualifiedName, &[QualifiedName])> = Vec::new();
    for v in &diff.views_removed {
        views_to_drop.push((&v.name, &v.reads));
    }
    for v in &diff.views_modified {
        if v.must_drop_first {
            views_to_drop.push((&v.name, &v.old_reads));
        }
    }
    let view_drop_order = topo_sort(
        &views_to_drop,
        |(name, _)| (*name).clone(),
        |(_, reads)| reads.to_vec(),
    );
    // Reverse topological order so a view reading another view is dropped first.
    for i in view_drop_order.into_iter().rev() {
        stmts.push(format!("DROP VIEW {};", views_to_drop[i].0.to_sql()));
    }

    // 2b. Drop removed/recreated functions that reference dropped tables/views/recreated types
    //     so subsequent DROP VIEW / DROP TABLE / DROP TYPE statements succeed cleanly.
    for f in &diff.functions_removed {
        if f.drop_before_relations {
            stmts.push(render_drop_function(f));
        }
    }
    for f in &diff.functions_modified {
        if let Some(drop) = &f.drop_first
            && drop.drop_before_relations
        {
            stmts.push(render_drop_function(drop));
        }
    }

    // 3. Drop removed/modified foreign keys on modified tables
    for t in &diff.tables_modified {
        let rel = t.old_name.to_sql();
        for fk in &t.drop_foreign_keys {
            stmts.push(format!(
                "ALTER TABLE {rel} DROP CONSTRAINT {};",
                pg_quote_ident(fk)
            ));
        }
    }

    // 4. Drop removed/modified non-constraint indexes on modified tables
    for t in &diff.tables_modified {
        for idx in &t.drop_indexes {
            stmts.push(format!("DROP INDEX {};", idx.to_sql()));
        }
    }

    // 5. Drop removed/modified PK/UNIQUE/CHECK constraints on modified tables
    for t in &diff.tables_modified {
        let rel = t.old_name.to_sql();
        for con in &t.drop_constraints {
            stmts.push(format!(
                "ALTER TABLE {rel} DROP CONSTRAINT {};",
                pg_quote_ident(con)
            ));
        }
    }

    // 6. Detach sequences whose owner is being removed (before dropping tables)
    for s in &diff.sequences_modified {
        if s.owner_change == SequenceOwnerChange::Detach {
            stmts.push(format!(
                "ALTER SEQUENCE {} OWNED BY NONE;",
                s.old_name.to_sql()
            ));
        }
    }

    // 7. Drop removed tables (children before parents via FK topological order)
    let table_drop_order = topo_sort(
        &diff.tables_removed,
        |t| t.name.clone(),
        |t| t.fk_targets.clone(),
    );
    for i in table_drop_order.into_iter().rev() {
        stmts.push(format!(
            "DROP TABLE {};",
            diff.tables_removed[i].name.to_sql()
        ));
    }

    // ---- Phase 2: Create schemas, extensions, types, and sequences

    // 8. Create schemas
    for schema in &diff.schemas_added {
        stmts.push(format!("CREATE SCHEMA {};", pg_quote_ident(schema)));
    }

    // 9. Create extensions
    for ext in &diff.extensions_added {
        if ext.schema.is_empty() || ext.schema.eq_ignore_ascii_case("public") {
            stmts.push(format!("CREATE EXTENSION {};", pg_quote_ident(&ext.name)));
        } else {
            stmts.push(format!(
                "CREATE EXTENSION {} WITH SCHEMA {};",
                pg_quote_ident(&ext.name),
                pg_quote_ident(&ext.schema)
            ));
        }
    }

    // 10. Create & alter enums
    for e in &diff.enums_added {
        let labels: Vec<String> = e.variants.iter().map(|v| quote(v)).collect();
        stmts.push(format!(
            "CREATE TYPE {} AS ENUM ({});",
            e.name.to_sql(),
            labels.join(", ")
        ));
    }
    for e in &diff.enums_modified {
        let name = e.name.to_sql();
        if let Some(variants) = &e.recreate_variants {
            for col in &e.recreate_columns {
                let rel = col.table.to_sql();
                let cid = pg_quote_ident(&col.column);
                if col.drop_old_default {
                    stmts.push(format!(
                        "ALTER TABLE {rel} ALTER COLUMN {cid} DROP DEFAULT;"
                    ));
                }
                let text_ty = if col.is_array { "text[]" } else { "text" };
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {cid} TYPE {text_ty};"
                ));
            }
            let labels: Vec<String> = variants.iter().map(|v| quote(v)).collect();
            stmts.push(format!("DROP TYPE {name};"));
            stmts.push(format!(
                "CREATE TYPE {name} AS ENUM ({});",
                labels.join(", ")
            ));
            for col in &e.recreate_columns {
                if let Some(target_ty) = &col.restore_type_sql {
                    let rel = col.table.to_sql();
                    let cid = pg_quote_ident(&col.column);
                    stmts.push(format!(
                        "ALTER TABLE {rel} ALTER COLUMN {cid} TYPE {target_ty} USING {cid}::{target_ty};"
                    ));
                    if let Some(def) = &col.restore_default {
                        stmts.push(format!(
                            "ALTER TABLE {rel} ALTER COLUMN {cid} SET DEFAULT {def};"
                        ));
                    }
                }
            }
        } else {
            for op in &e.ops {
                match op {
                    EnumAlterOp::AddValue { value, before } => match before {
                        Some(b) => stmts.push(format!(
                            "ALTER TYPE {name} ADD VALUE {} BEFORE {};",
                            quote(value),
                            quote(b)
                        )),
                        None => {
                            stmts.push(format!("ALTER TYPE {name} ADD VALUE {};", quote(value)))
                        }
                    },
                    EnumAlterOp::RenameValue { from, to } => stmts.push(format!(
                        "ALTER TYPE {name} RENAME VALUE {} TO {};",
                        quote(from),
                        quote(to)
                    )),
                }
            }
        }
    }

    // 11. Rename, recreate & create composite types (drops in reverse dependency order, creates in dependency order)
    for (old_name, new_ident) in &diff.composites_renamed {
        stmts.push(format!(
            "ALTER TYPE {} RENAME TO {};",
            old_name.to_sql(),
            pg_quote_ident(new_ident)
        ));
    }
    let comp_mod_drop_order = topo_sort(
        &diff.composites_modified,
        |c| c.name.clone(),
        |c| {
            c.fields
                .iter()
                .filter_map(|f| f.referenced_type.clone())
                .collect()
        },
    );
    for i in comp_mod_drop_order.into_iter().rev() {
        stmts.push(format!(
            "DROP TYPE {};",
            diff.composites_modified[i].name.to_sql()
        ));
    }
    let mut composites_to_create: Vec<&CompositeDiff> = Vec::new();
    for c in &diff.composites_modified {
        composites_to_create.push(c);
    }
    for c in &diff.composites_added {
        composites_to_create.push(c);
    }
    let comp_order = topo_sort(
        &composites_to_create,
        |c| c.name.clone(),
        |c| {
            c.fields
                .iter()
                .filter_map(|f| f.referenced_type.clone())
                .collect()
        },
    );
    for i in comp_order {
        let c = composites_to_create[i];
        let fields: Vec<String> = c
            .fields
            .iter()
            .map(|f| format!("{} {}", pg_quote_ident(&f.name), f.type_sql))
            .collect();
        stmts.push(format!(
            "CREATE TYPE {} AS ({});",
            c.name.to_sql(),
            fields.join(", ")
        ));
    }

    // 11b. Domains (modifications via ALTER DOMAIN, additions topologically sorted parents first)
    for m in &diff.domains_modified {
        stmts.extend(m.statements.iter().cloned());
    }
    let dom_add_order = topo_sort(
        &diff.domains_added,
        |d| d.name.clone(),
        |d| d.parent.iter().cloned().collect(),
    );
    for i in dom_add_order {
        let d = &diff.domains_added[i];
        stmts.push(d.create_sql.clone());
        stmts.extend(d.post_create_sql.iter().cloned());
    }

    // 12. Rename/alter existing sequences BEFORE creating new sequences (avoids rename+create name collisions)
    for s in &diff.sequences_modified {
        let mut cur_name = s.old_name.clone();
        if cur_name.schema != s.new_name.schema {
            stmts.push(format!(
                "ALTER SEQUENCE {} SET SCHEMA {};",
                cur_name.to_sql(),
                pg_quote_ident(&s.new_name.schema)
            ));
            cur_name.schema = s.new_name.schema.clone();
        }
        if cur_name.name != s.new_name.name {
            stmts.push(format!(
                "ALTER SEQUENCE {} RENAME TO {};",
                cur_name.to_sql(),
                pg_quote_ident(&s.new_name.name)
            ));
            cur_name.name = s.new_name.name.clone();
        }
        if !s.alter_clauses.is_empty() {
            stmts.push(format!(
                "ALTER SEQUENCE {} {};",
                cur_name.to_sql(),
                s.alter_clauses.join(" ")
            ));
        }
    }
    for s in &diff.sequences_added {
        let mut stmt = format!(
            "CREATE SEQUENCE {} AS {} START WITH {} INCREMENT BY {} MINVALUE {} MAXVALUE {} CACHE {}",
            s.name.to_sql(),
            s.data_type,
            s.start,
            s.increment,
            s.min_value,
            s.max_value,
            s.cache
        );
        if s.cycle {
            stmt.push_str(" CYCLE");
        }
        stmt.push(';');
        stmts.push(stmt);
    }

    // 12b. Create standalone functions/procedures that do NOT depend on newly added table/view row
    //      types before tables/indexes so table DEFAULT/CHECK/GENERATED/expression-index clauses
    //      can call them.
    for f in &diff.functions_added {
        if !f.depends_on_new_relation {
            stmts.push(f.create_sql.clone());
        }
    }

    // ---- Phase 3: Rename existing tables, create new tables, alter tables, then FKs, sequence owners, and indexes

    // 13a. Rename existing tables BEFORE creating new tables (handles `RENAME t TO t_old; CREATE TABLE t`).
    for t in &diff.tables_modified {
        if t.old_name.name != t.new_name.name {
            stmts.push(format!(
                "ALTER TABLE {} RENAME TO {};",
                t.old_name.to_sql(),
                pg_quote_ident(&t.new_name.name)
            ));
        }
    }

    // 13b. Create new tables (parents before children; cyclic or modified-parent FKs deferred)
    let modified_table_names: HashSet<QualifiedName> = diff
        .tables_modified
        .iter()
        .map(|t| t.new_name.clone())
        .collect();
    let table_create_order = topo_sort(
        &diff.tables_added,
        |t| t.name.clone(),
        |t| {
            t.foreign_keys
                .iter()
                .filter_map(|fk| fk.ref_table.clone())
                .collect()
        },
    );
    let mut created_so_far: HashSet<QualifiedName> = HashSet::new();
    let added_table_set: HashSet<QualifiedName> =
        diff.tables_added.iter().map(|t| t.name.clone()).collect();
    let mut deferred_fks: Vec<(&QualifiedName, &ConstraintDiff)> = Vec::new();

    for i in &table_create_order {
        let t = &diff.tables_added[*i];
        let mut items = t.columns.clone();
        for c in &t.inline_constraints {
            items.push(format!(
                "CONSTRAINT {} {}",
                pg_quote_ident(&c.name),
                c.definition
            ));
        }
        for fk in &t.foreign_keys {
            let can_inline = match &fk.ref_table {
                None => true,
                Some(target) if target == &t.name => true,
                Some(target) if modified_table_names.contains(target) => false,
                Some(target) if added_table_set.contains(target) => created_so_far.contains(target),
                Some(_) => true,
            };
            if can_inline {
                items.push(format!(
                    "CONSTRAINT {} {}",
                    pg_quote_ident(&fk.name),
                    fk.definition
                ));
            } else {
                deferred_fks.push((&t.name, fk));
            }
        }
        let body = items
            .into_iter()
            .map(|item| format!("    {item}"))
            .collect::<Vec<_>>()
            .join(",\n");
        stmts.push(format!("CREATE TABLE {} (\n{body}\n);", t.name.to_sql()));
        created_so_far.insert(t.name.clone());
    }

    // 14. Alter existing tables
    //     Order within a table: rename columns -> add plain columns -> alter columns (incl.
    //     DROP EXPRESSION / SET EXPRESSION) -> drop columns (generated first) -> add generated
    //     columns -> add/validate constraints.
    for t in &diff.tables_modified {
        let rel = t.new_name.to_sql();
        for (from, to) in &t.rename_columns {
            stmts.push(format!(
                "ALTER TABLE {rel} RENAME COLUMN {} TO {};",
                pg_quote_ident(from),
                pg_quote_ident(to)
            ));
        }
        for col_def in &t.add_columns {
            stmts.push(format!("ALTER TABLE {rel} ADD COLUMN {col_def};"));
        }
        for col in &t.alter_columns {
            let col_ident = pg_quote_ident(&col.name);
            if let Some(def) = &col.drop_and_readd_sql {
                stmts.push(format!("ALTER TABLE {rel} DROP COLUMN {col_ident};"));
                stmts.push(format!("ALTER TABLE {rel} ADD COLUMN {def};"));
                continue;
            }
            if col.drop_expression {
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} DROP EXPRESSION;"
                ));
            }
            if col.drop_identity {
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} DROP IDENTITY;"
                ));
            }
            if col.drop_default_before_type {
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} DROP DEFAULT;"
                ));
            }
            if let Some(ty) = &col.alter_type {
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} TYPE {ty};"
                ));
            }
            if let Some(expr) = &col.set_expression {
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} SET EXPRESSION AS ({expr});"
                ));
            }
            // `ADD GENERATED ... AS IDENTITY` requires the column to already be NOT NULL.
            if col.set_not_null == Some(true) {
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} SET NOT NULL;"
                ));
            }
            if let Some(id) = col.add_identity {
                let kind = match id {
                    Identity::Always => "ALWAYS",
                    Identity::ByDefault => "BY DEFAULT",
                };
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} ADD GENERATED {kind} AS IDENTITY{};",
                    col.add_identity_options
                ));
            }
            if let Some(id) = col.set_identity {
                let kind = match id {
                    Identity::Always => "ALWAYS",
                    Identity::ByDefault => "BY DEFAULT",
                };
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} SET GENERATED {kind};"
                ));
            }
            if col.drop_default {
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} DROP DEFAULT;"
                ));
            }
            if let Some(def) = &col.set_default {
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} SET DEFAULT {def};"
                ));
            }
            if col.set_not_null == Some(false) {
                stmts.push(format!(
                    "ALTER TABLE {rel} ALTER COLUMN {col_ident} DROP NOT NULL;"
                ));
            }
        }
        for col in &t.drop_columns {
            stmts.push(format!(
                "ALTER TABLE {rel} DROP COLUMN {};",
                pg_quote_ident(col)
            ));
        }
        for col_def in &t.add_generated_columns {
            stmts.push(format!("ALTER TABLE {rel} ADD COLUMN {col_def};"));
        }
        for c in &t.add_constraints {
            stmts.push(format!(
                "ALTER TABLE {rel} ADD CONSTRAINT {} {};",
                pg_quote_ident(&c.name),
                c.definition
            ));
        }
        for cname in &t.validate_constraints {
            stmts.push(format!(
                "ALTER TABLE {rel} VALIDATE CONSTRAINT {};",
                pg_quote_ident(cname)
            ));
        }
    }

    // 15. Add deferred foreign keys (cyclic/modified-parent on new tables + added/modified FKs)
    for (table, fk) in deferred_fks {
        stmts.push(format!(
            "ALTER TABLE {} ADD CONSTRAINT {} {};",
            table.to_sql(),
            pg_quote_ident(&fk.name),
            fk.definition
        ));
    }
    for t in &diff.tables_modified {
        let rel = t.new_name.to_sql();
        for fk in &t.add_foreign_keys {
            stmts.push(format!(
                "ALTER TABLE {rel} ADD CONSTRAINT {} {};",
                pg_quote_ident(&fk.name),
                fk.definition
            ));
        }
    }

    // 16. Attach sequence ownership
    for s in &diff.sequences_added {
        if let Some((table, col)) = &s.owner {
            stmts.push(format!(
                "ALTER SEQUENCE {} OWNED BY {}.{};",
                s.name.to_sql(),
                table.to_sql(),
                pg_quote_ident(col)
            ));
        }
    }
    for s in &diff.sequences_modified {
        if let SequenceOwnerChange::Attach { table, column } = &s.owner_change {
            stmts.push(format!(
                "ALTER SEQUENCE {} OWNED BY {}.{};",
                s.new_name.to_sql(),
                table.to_sql(),
                pg_quote_ident(column)
            ));
        }
    }

    // 17. Create indexes
    for i in &table_create_order {
        for idx in &diff.tables_added[*i].indexes {
            stmts.push(format!("{};", idx.create_sql));
        }
    }
    for t in &diff.tables_modified {
        for idx in &t.add_indexes {
            stmts.push(format!("{};", idx.create_sql));
        }
    }

    // ---- Phase 4: Functions, views, and triggers

    // 18. Create & replace functions and procedures (those depending on new tables/views, plus modified)
    for f in &diff.functions_added {
        if f.depends_on_new_relation {
            stmts.push(f.create_sql.clone());
        }
    }
    for f in &diff.functions_modified {
        if let Some(drop) = &f.drop_first
            && !drop.drop_before_relations
        {
            stmts.push(render_drop_function(drop));
        }
        stmts.push(f.create_sql.clone());
    }

    // 19. Create & replace views (topologically ordered by `reads`)
    let mut views_to_create: Vec<(&QualifiedName, &str, &[QualifiedName])> = Vec::new();
    for v in &diff.views_added {
        views_to_create.push((&v.name, &v.query_sql, &v.reads));
    }
    for v in &diff.views_modified {
        if v.query_changed {
            views_to_create.push((&v.name, &v.query_sql, &v.new_reads));
        }
    }
    let view_create_order = topo_sort(
        &views_to_create,
        |(name, _, _)| (*name).clone(),
        |(_, _, reads)| reads.to_vec(),
    );
    for i in view_create_order {
        let (name, query_sql, _) = views_to_create[i];
        stmts.push(format!(
            "CREATE OR REPLACE VIEW {} AS\n{query_sql}",
            name.to_sql()
        ));
    }

    // 20. Create triggers (on tables and views) and apply enabled/disabled state
    for i in &table_create_order {
        let t = &diff.tables_added[*i];
        let rel = t.name.to_sql();
        for tr in &t.triggers {
            stmts.push(format!("{};", tr.create_sql));
            if !tr.enabled {
                stmts.push(format!(
                    "ALTER TABLE {rel} DISABLE TRIGGER {};",
                    pg_quote_ident(&tr.name)
                ));
            }
        }
        if t.row_security_enabled {
            stmts.push(format!("ALTER TABLE {rel} ENABLE ROW LEVEL SECURITY;"));
        }
        if t.row_security_forced {
            stmts.push(format!("ALTER TABLE {rel} FORCE ROW LEVEL SECURITY;"));
        }
        for pol in &t.policies {
            stmts.push(format!("{};", pol.create_sql));
        }
    }
    for t in &diff.tables_modified {
        let rel = t.new_name.to_sql();
        for tr in &t.add_triggers {
            stmts.push(format!("{};", tr.create_sql));
            if !tr.enabled {
                stmts.push(format!(
                    "ALTER TABLE {rel} DISABLE TRIGGER {};",
                    pg_quote_ident(&tr.name)
                ));
            }
        }
        for st in &t.trigger_states {
            let action = if st.enabled { "ENABLE" } else { "DISABLE" };
            stmts.push(format!(
                "ALTER TABLE {rel} {action} TRIGGER {};",
                pg_quote_ident(&st.name)
            ));
        }
        if let Some(enabled) = t.row_security_enabled {
            let action = if enabled { "ENABLE" } else { "DISABLE" };
            stmts.push(format!("ALTER TABLE {rel} {action} ROW LEVEL SECURITY;"));
        }
        if let Some(forced) = t.row_security_forced {
            let action = if forced { "FORCE" } else { "NO FORCE" };
            stmts.push(format!("ALTER TABLE {rel} {action} ROW LEVEL SECURITY;"));
        }
        for pol in &t.add_policies {
            stmts.push(format!("{};", pol.create_sql));
        }
    }
    for v in &diff.views_added {
        let rel = v.name.to_sql();
        for tr in &v.triggers {
            stmts.push(format!("{};", tr.create_sql));
            if !tr.enabled {
                stmts.push(format!(
                    "ALTER TABLE {rel} DISABLE TRIGGER {};",
                    pg_quote_ident(&tr.name)
                ));
            }
        }
    }
    for v in &diff.views_modified {
        let rel = v.name.to_sql();
        for tr in &v.add_triggers {
            stmts.push(format!("{};", tr.create_sql));
            if !tr.enabled {
                stmts.push(format!(
                    "ALTER TABLE {rel} DISABLE TRIGGER {};",
                    pg_quote_ident(&tr.name)
                ));
            }
        }
        for st in &v.trigger_states {
            let action = if st.enabled { "ENABLE" } else { "DISABLE" };
            stmts.push(format!(
                "ALTER TABLE {rel} {action} TRIGGER {};",
                pg_quote_ident(&st.name)
            ));
        }
    }

    // ---- Phase 5: Cleanup drops (reverse dependency order)

    // 21a. Drop removed functions & procedures (those not already dropped before relations)
    for f in &diff.functions_removed {
        if !f.drop_before_relations {
            stmts.push(render_drop_function(f));
        }
    }

    // 21b. Drop removed sequences
    for seq in &diff.sequences_removed {
        stmts.push(format!("DROP SEQUENCE {};", seq.to_sql()));
    }

    // 21c. Drop removed composite types (dependents before dependencies)
    let comp_drop_order = topo_sort(
        &diff.composites_removed,
        |c| c.name.clone(),
        |c| {
            c.fields
                .iter()
                .filter_map(|f| f.referenced_type.clone())
                .collect()
        },
    );
    for i in comp_drop_order.into_iter().rev() {
        stmts.push(format!(
            "DROP TYPE {};",
            diff.composites_removed[i].name.to_sql()
        ));
    }

    // 21c2. Drop removed domains (children before parents)
    let dom_drop_order = topo_sort(
        &diff.domains_removed,
        |d| d.name.clone(),
        |d| d.parent.iter().cloned().collect(),
    );
    for i in dom_drop_order.into_iter().rev() {
        stmts.push(format!(
            "DROP DOMAIN {};",
            diff.domains_removed[i].name.to_sql()
        ));
    }

    // 21d. Drop removed enums
    for en in &diff.enums_removed {
        stmts.push(format!("DROP TYPE {};", en.to_sql()));
    }

    // 21e. Drop removed extensions
    for ext in &diff.extensions_removed {
        stmts.push(format!("DROP EXTENSION {};", pg_quote_ident(ext)));
    }

    // 21f. Drop removed schemas
    for schema in &diff.schemas_removed {
        stmts.push(format!("DROP SCHEMA {};", pg_quote_ident(schema)));
    }

    stmts
}

fn render_drop_function(f: &FunctionDropDiff) -> String {
    let kind = match f.kind {
        FunctionKind::Function => "FUNCTION",
        FunctionKind::Procedure => "PROCEDURE",
    };
    format!(
        "DROP {kind} {}({});",
        f.name.to_sql(),
        f.input_types.join(", ")
    )
}

fn domain_base_type_sql(d: &DomainSchema) -> String {
    if let Some(bname) = &d.base_type_name {
        let quoted = match bname.split_once('.') {
            Some((s, n)) => relation(s, n),
            None => pg_quote_ident(bname),
        };
        if d.base_is_array {
            format!("{quoted}[]")
        } else {
            quoted
        }
    } else {
        match (
            &d.base_type,
            d.char_max_length,
            d.numeric_precision,
            d.numeric_scale,
        ) {
            (DataType::Text, Some(n), _, _) => format!("character varying({n})"),
            (DataType::Numeric, _, Some(p), Some(s)) => format!("numeric({p},{s})"),
            (DataType::Numeric, _, Some(p), None) => format!("numeric({p})"),
            (dt, _, _, _) => dt.pg_display_name(),
        }
    }
}

fn domain_create_statements(d: &DomainSchema) -> Vec<String> {
    let mut sql = format!(
        "CREATE DOMAIN {} AS {}",
        relation(&d.schema, &d.name),
        domain_base_type_sql(d)
    );
    if let Some(def) = &d.default_expr {
        sql.push_str(&format!(" DEFAULT {}", format_expr_sql(def)));
    }
    if d.not_null {
        sql.push_str(" NOT NULL");
    }
    let mut post = Vec::new();
    for c in &d.constraints {
        if c.validated {
            sql.push_str(&format!(
                " CONSTRAINT {} CHECK ({})",
                pg_quote_ident(&c.name),
                format_expr_sql(&c.expr)
            ));
        } else {
            post.push(format!(
                "ALTER DOMAIN {} ADD CONSTRAINT {} CHECK ({}) NOT VALID;",
                relation(&d.schema, &d.name),
                pg_quote_ident(&c.name),
                format_expr_sql(&c.expr)
            ));
        }
    }
    sql.push(';');
    let mut out = vec![sql];
    out.extend(post);
    out
}

fn domain_parent_name(d: &DomainSchema) -> Option<QualifiedName> {
    let bname = d.base_type_name.as_deref()?;
    let (s, n) = bname.split_once('.').unwrap_or(("public", bname));
    Some(QualifiedName::new(s.to_string(), n.to_string()))
}

fn domain_diff(d: &DomainSchema) -> DomainDiff {
    let mut stmts = domain_create_statements(d);
    let create_sql = stmts.remove(0);
    DomainDiff {
        name: QualifiedName::new(d.schema.clone(), d.name.clone()),
        parent: domain_parent_name(d),
        base_type_sql: domain_base_type_sql(d),
        create_sql,
        post_create_sql: stmts,
    }
}

fn diff_domain(old: &DomainSchema, new: &DomainSchema) -> Option<DomainModification> {
    let old_name = QualifiedName::new(old.schema.clone(), old.name.clone());
    let new_name = QualifiedName::new(new.schema.clone(), new.name.clone());
    let mut stmts = Vec::new();
    let mut cur_name = old_name.clone();

    // Base type change requires recreate (cannot be altered in place).
    if domain_base_type_sql(old) != domain_base_type_sql(new) {
        stmts.push(format!("DROP DOMAIN {};", old_name.to_sql()));
        stmts.extend(domain_create_statements(new));
        return Some(DomainModification {
            old_name,
            new_name,
            statements: stmts,
        });
    }

    if cur_name.schema != new_name.schema {
        stmts.push(format!(
            "ALTER DOMAIN {} SET SCHEMA {};",
            cur_name.to_sql(),
            pg_quote_ident(&new_name.schema)
        ));
        cur_name.schema = new_name.schema.clone();
    }
    if cur_name.name != new_name.name {
        stmts.push(format!(
            "ALTER DOMAIN {} RENAME TO {};",
            cur_name.to_sql(),
            pg_quote_ident(&new_name.name)
        ));
        cur_name.name = new_name.name.clone();
    }

    let dom_sql = cur_name.to_sql();
    let old_def = old.default_expr.as_ref().map(format_expr_sql);
    let new_def = new.default_expr.as_ref().map(format_expr_sql);
    if old_def != new_def {
        match new_def {
            Some(expr) => stmts.push(format!("ALTER DOMAIN {dom_sql} SET DEFAULT {expr};")),
            None => stmts.push(format!("ALTER DOMAIN {dom_sql} DROP DEFAULT;")),
        }
    }

    if old.not_null != new.not_null {
        if new.not_null {
            stmts.push(format!("ALTER DOMAIN {dom_sql} SET NOT NULL;"));
        } else {
            stmts.push(format!("ALTER DOMAIN {dom_sql} DROP NOT NULL;"));
        }
    }

    let old_checks: HashMap<String, (String, bool)> = old
        .constraints
        .iter()
        .map(|c| (c.name.clone(), (format_expr_sql(&c.expr), c.validated)))
        .collect();
    let new_checks: HashMap<String, (String, bool)> = new
        .constraints
        .iter()
        .map(|c| (c.name.clone(), (format_expr_sql(&c.expr), c.validated)))
        .collect();

    // Drop removed or expression-changed constraints first.
    for c in &old.constraints {
        match new_checks.get(&c.name) {
            None => stmts.push(format!(
                "ALTER DOMAIN {dom_sql} DROP CONSTRAINT {};",
                pg_quote_ident(&c.name)
            )),
            Some((new_expr, _)) if *new_expr != format_expr_sql(&c.expr) => {
                stmts.push(format!(
                    "ALTER DOMAIN {dom_sql} DROP CONSTRAINT {};",
                    pg_quote_ident(&c.name)
                ));
            }
            Some(_) => {}
        }
    }

    // Add new/re-added constraints, or validate previously NOT VALID constraints.
    for c in &new.constraints {
        let new_expr = format_expr_sql(&c.expr);
        match old_checks.get(&c.name) {
            Some((old_expr, old_valid)) if *old_expr == new_expr => {
                if !old_valid && c.validated {
                    stmts.push(format!(
                        "ALTER DOMAIN {dom_sql} VALIDATE CONSTRAINT {};",
                        pg_quote_ident(&c.name)
                    ));
                } else if *old_valid && !c.validated {
                    stmts.push(format!(
                        "ALTER DOMAIN {dom_sql} DROP CONSTRAINT {};",
                        pg_quote_ident(&c.name)
                    ));
                    stmts.push(format!(
                        "ALTER DOMAIN {dom_sql} ADD CONSTRAINT {} CHECK ({new_expr}) NOT VALID;",
                        pg_quote_ident(&c.name)
                    ));
                }
            }
            _ => {
                let suffix = if c.validated { "" } else { " NOT VALID" };
                stmts.push(format!(
                    "ALTER DOMAIN {dom_sql} ADD CONSTRAINT {} CHECK ({new_expr}){suffix};",
                    pg_quote_ident(&c.name)
                ));
            }
        }
    }

    (!stmts.is_empty()).then_some(DomainModification {
        old_name,
        new_name,
        statements: stmts,
    })
}
