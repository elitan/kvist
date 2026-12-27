//! What a branch changed compared to another one: changed definitions as line diffs, and changed rows
//! as counts with a few samples.

#![deny(clippy::wildcard_enum_match_arm)]
#![deny(clippy::unreachable)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use kvist_store::{
    CommitId, DiffEntry, DiffRange, DiffValue, KvistStore, ReadSnapshot, next_prefix,
};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use ts_rs::TS;

use crate::ast::{ColumnDef, Identity};
use crate::catalog::*;
use crate::composite::CompositeSchema;
use crate::deparse::{format_view_sql, has_default};
use crate::error::{SqlError, SqlResult};
use crate::eval::{RowEnv, eval_expr, pg_quote_ident};
use crate::executor::{
    coerce_column_value, find_mutable_call, function_definition, trigger_definition,
};
use crate::extensions::{InstalledExtension, PREFIX_CAT_EXTENSION, implicit_extension};
use crate::pg_catalog::{col_default_sql, format_index_def, resolve_constraints, shown_expr};
use crate::types::Value;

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
}

/// Every schema object kind included in branch diffs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CatalogKind {
    Table,
    View,
    Function,
    Enum,
    Composite,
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
            | Self::Sequence
            | Self::Schema
            | Self::Extension
            | Self::Database => true,
        }
    }
}

impl CatalogPrefix {
    const ALL: [Self; 11] = [
        Self::Object(CatalogKind::Table),
        Self::Object(CatalogKind::View),
        Self::Object(CatalogKind::Function),
        Self::Object(CatalogKind::Enum),
        Self::Object(CatalogKind::Composite),
        Self::Object(CatalogKind::Sequence),
        Self::Object(CatalogKind::Schema),
        Self::Object(CatalogKind::Extension),
        Self::Object(CatalogKind::Database),
        Self::Meta,
        Self::SeqCounter,
    ];

    const fn prefix(self) -> &'static [u8] {
        match self {
            Self::Object(kind) => kind.prefix(),
            Self::Meta => PREFIX_CAT_META,
            Self::SeqCounter => PREFIX_CAT_SEQ,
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

/// Catalog prefixes intentionally omitted from `branch_diff` (internal counters and sequence states).
pub const CATALOG_DIFF_IGNORED: &[&[u8]] = &[
    CatalogPrefix::Meta.prefix(),
    CatalogPrefix::SeqCounter.prefix(),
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
                CatalogPrefix::Meta | CatalogPrefix::SeqCounter => continue,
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
const INTERNAL: [&str; 15] = [
    "id",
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
            if let Some((CatalogPrefix::Meta | CatalogPrefix::SeqCounter, _)) =
                CatalogPrefix::classify(key)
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
            object.lines = table_lines(&t, side)?;
            // `'x'` and `'x'::text` are the same default, and so are NULL and none.
            for c in &mut t.columns {
                let default = c.default_expr.as_ref().filter(|_| has_default(c));
                c.default_expr = default.map(|e| shown_expr(e, c));
            }
            object.stored = json(&t);
        }
        CatalogKind::View => {
            let mut v: ViewSchema = from_json(raw)?;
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

fn table_lines(t: &TableSchema, side: &Side<'_>) -> SqlResult<Vec<Line>> {
    let mut items: Vec<String> = Vec::new();
    for (i, c) in t.columns.iter().enumerate() {
        let mut item = format!("{} {}", pg_quote_ident(&c.name), type_sql(c));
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
        for t in self.old.tables.values() {
            pairs.entry((&t.schema, &t.name)).or_default().0 = Some(t);
        }
        for t in self.new.tables.values() {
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
    fn decode(&self, table: &Option<(&TableSchema, RowDecoder)>) -> SqlResult<Vec<Value>> {
        let raw = match self {
            Self::Shared(value) => value.read()?,
            Self::Bytes(raw) => raw.to_vec(),
        };
        let row = table
            .as_ref()
            .and_then(|(_, decoder)| decoder.decode(&raw).ok());
        // Show what is there if a row is damaged.
        Ok(row.unwrap_or_else(|| vec![Value::Bytea(raw)]))
    }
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
        self.seen += 1;
        let change = change_of(old.is_some(), new.is_some());
        let wants_sample = self.samples[change as usize].len() < self.max_samples;
        let is_reshaped = self.columns.as_ref().is_some_and(|c| !c.are_same);
        if !wants_sample && self.moved.is_none() && !(is_reshaped && change == Change::Modified) {
            self.counts[change as usize] += 1;
            return Ok(true);
        }
        let old = old.map(|raw| raw.decode(&self.old)).transpose()?;
        let new = new.map(|raw| raw.decode(&self.new)).transpose()?;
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
