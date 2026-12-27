//! Finds the entries of tables that may refer to something, without decoding the others.
//!
//! Statements like `DROP TABLE` must know what refers to a table, but the catalog has no index for
//! that. Decoding every table takes long if there are thousands, and searching their entries for a
//! name does not. A search may find too much, so callers look at the decoded tables again.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};

use kvist_store::{KvOp, WriteBatch};
use memchr::memmem;

use crate::catalog::{
    KvView, PREFIX_CAT_SEQUENCE, PREFIX_CAT_TABLE, SequenceSchema, TableSchema, from_json,
    implicit_sequences, read_table, strip_db_namespace, to_json,
};
use crate::error::SqlResult;

#[cfg(test)]
thread_local! {
    /// Decodes everything instead, to compare the results.
    pub(crate) static DECODE_ALL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn decode_all() -> bool {
    #[cfg(test)]
    return DECODE_ALL.get();
    #[cfg(not(test))]
    false
}

/// Entries of the catalog with their keys.
pub(crate) type Entries = [(Vec<u8>, Vec<u8>)];

/// The part of an entry after each `"field":`. Entries are written without spaces, and quotes
/// inside of texts have a backslash, so nothing else looks like that.
fn values<'a>(raw: &'a [u8], field: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
    memmem::find_iter(raw, field).map(move |at| &raw[at + field.len()..])
}

/// A text at the start of `raw` as it is written, without the quotes around it.
fn text(raw: &[u8]) -> Option<&[u8]> {
    let raw = raw.strip_prefix(b"\"")?;
    let mut escaped = false;
    let end = raw.iter().position(|b| match b {
        _ if escaped => {
            escaped = false;
            false
        }
        b'\\' => {
            escaped = true;
            false
        }
        b => *b == b'"',
    })?;
    Some(&raw[..end])
}

fn number(raw: &[u8]) -> Option<u32> {
    let digits = raw.iter().take_while(|b| b.is_ascii_digit()).count();
    std::str::from_utf8(&raw[..digits]).ok()?.parse().ok()
}

/// How a name is written in entries, in lower case.
fn written(name: &str) -> SqlResult<Vec<u8>> {
    let mut raw = to_json(&name)?;
    raw.make_ascii_lowercase();
    Ok(raw[1..raw.len() - 1].to_vec())
}

/// Names to search for in a field with a text, whatever their case.
pub(crate) struct Names {
    field: &'static [u8],
    names: HashSet<Vec<u8>>,
}

impl Names {
    /// `field` is written like `"name":`.
    pub fn new<'a>(
        field: &'static str,
        names: impl IntoIterator<Item = &'a str>,
    ) -> SqlResult<Self> {
        Ok(Self {
            field: field.as_bytes(),
            names: names.into_iter().map(written).collect::<SqlResult<_>>()?,
        })
    }

    /// Foreign keys to tables with these names, in any schema.
    pub fn of_parents<'a>(names: impl IntoIterator<Item = &'a str>) -> SqlResult<Self> {
        Self::new("\"ref_table\":", names)
    }

    /// Constant texts like the names in `nextval('public.a_id_seq')`.
    pub fn of_sequences(sequences: &[SequenceSchema]) -> SqlResult<Self> {
        let names: Vec<String> = (sequences.iter())
            .map(SequenceSchema::qualified_name)
            .collect();
        Self::new("\"Text\":", names.iter().map(String::as_str))
    }

    pub fn are_in(&self, raw: &[u8]) -> bool {
        if self.names.is_empty() {
            return false;
        }
        values(raw, self.field).filter_map(text).any(|v| {
            if self.names.len() < 4 {
                self.names.iter().any(|n| n.eq_ignore_ascii_case(v))
            } else {
                self.names.contains(&v.to_ascii_lowercase())
            }
        })
    }
}

/// Ids to search for in a field with a number, or with a list that starts with one.
pub(crate) struct Ids<'a> {
    pub field: &'static str,
    pub ids: &'a HashSet<u32>,
}

impl Ids<'_> {
    pub fn are_in(&self, raw: &[u8]) -> bool {
        !self.ids.is_empty()
            && (values(raw, self.field.as_bytes()).filter_map(number))
                .any(|id| self.ids.contains(&id))
    }
}

/// Says whether a column, a cast or a field may have the enum or composite type `name`. Their names for it can have
/// a schema in front. A name with a dot is also found as one in a schema, so only its last part counts.
pub(crate) fn may_use_type(name: &str) -> SqlResult<impl Fn(&[u8]) -> bool> {
    let name = written(name.rsplit('.').next().unwrap_or(name))?;
    let is_it = move |ty: &[u8]| {
        let start = ty.len().checked_sub(name.len());
        start.is_some_and(|start| ty[start..].eq_ignore_ascii_case(&name))
    };
    Ok(move |raw: &[u8]| {
        let columns = values(raw, b"\"type_display\":");
        let mut types = columns
            .chain(values(raw, b"\"type_name\":"))
            .filter_map(text);
        types.any(&is_it)
    })
}

fn has_implicit_sequence(raw: &[u8]) -> bool {
    memmem::find(raw, b"\"auto_increment\":true").is_some()
}

/// Decode only the tables that `may_match` says yes to for their entry. By id.
pub(crate) fn read_tables_where(
    tables: &Entries,
    may_match: impl Fn(&[u8]) -> bool,
) -> SqlResult<Vec<TableSchema>> {
    let mut found = (tables.iter())
        .filter(|(_, raw)| decode_all() || may_match(raw))
        .map(|(_, raw)| read_table(raw))
        .collect::<SqlResult<Vec<_>>>()?;
    found.sort_by_key(|t| t.id);
    Ok(found)
}

/// The same for all tables of `view`.
pub(crate) fn tables_where(
    view: &(impl KvView + ?Sized),
    may_match: impl Fn(&[u8]) -> bool,
) -> SqlResult<Vec<TableSchema>> {
    read_tables_where(&view.kv_scan_prefix(PREFIX_CAT_TABLE)?, may_match)
}

pub(crate) fn table_with_id(
    view: &(impl KvView + ?Sized),
    id: u32,
) -> SqlResult<Option<TableSchema>> {
    let ids = Ids {
        field: "\"id\":",
        ids: &HashSet::from([id]),
    };
    let found = tables_where(view, |raw| ids.are_in(raw))?;
    Ok(found.into_iter().find(|t| t.id == id))
}

/// The tables that have a foreign key to `parent`, which may be one of them.
pub(crate) fn tables_referencing(
    view: &(impl KvView + ?Sized),
    parent: &TableSchema,
) -> SqlResult<Vec<TableSchema>> {
    let parents = Names::of_parents([parent.name.as_str()])?;
    let mut found = tables_where(view, |raw| parents.are_in(raw))?;
    found.retain(|t| t.foreign_keys.iter().any(|fk| fk.references(parent)));
    Ok(found)
}

/// Replace those of `tables` that `batch` has a new version of. A statement can change a table for
/// several reasons, and each change must build on those before it.
pub(crate) fn use_pending(batch: &WriteBatch, tables: &mut [TableSchema]) -> SqlResult<()> {
    if tables.is_empty() {
        return Ok(());
    }
    for op in batch.ops() {
        if let KvOp::Put { key, value } = op
            && strip_db_namespace(key).starts_with(PREFIX_CAT_TABLE)
        {
            let pending = read_table(value)?;
            if let Some(table) = tables.iter_mut().find(|t| t.id == pending.id) {
                *table = pending;
            }
        }
    }
    Ok(())
}

/// Sequences by schema and name, without those that cannot match.
fn sequences_where(
    view: &(impl KvView + ?Sized),
    may_match: impl Fn(&[u8]) -> bool,
    may_have_implicit: impl Fn(&[u8]) -> bool,
) -> SqlResult<Vec<SequenceSchema>> {
    let mut found = (view.kv_scan_prefix(PREFIX_CAT_SEQUENCE)?.iter())
        .filter(|(_, raw)| decode_all() || may_match(raw))
        .map(|(_, raw)| from_json(raw))
        .collect::<SqlResult<Vec<SequenceSchema>>>()?;
    let tables = tables_where(view, |raw| {
        has_implicit_sequence(raw) && may_have_implicit(raw)
    })?;
    found.extend(tables.iter().flat_map(implicit_sequences));
    found.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
    Ok(found)
}

/// The sequences that belong to some tables.
pub(crate) fn sequences_owned_by(
    view: &(impl KvView + ?Sized),
    tables: &HashSet<u32>,
) -> SqlResult<Vec<SequenceSchema>> {
    let search = |field| {
        let ids = Ids { field, ids: tables };
        move |raw: &[u8]| ids.are_in(raw)
    };
    let mut found = sequences_where(view, search("\"owner\":["), search("\"id\":"))?;
    found.retain(|s| s.owner.as_ref().is_some_and(|(t, _)| tables.contains(t)));
    Ok(found)
}

pub(crate) fn sequences_in_schema(
    view: &(impl KvView + ?Sized),
    schema: &str,
) -> SqlResult<Vec<SequenceSchema>> {
    let names = Names::new("\"schema\":", [schema])?;
    let mut found = sequences_where(view, |raw| names.are_in(raw), |_| true)?;
    found.retain(|s| s.schema.eq_ignore_ascii_case(schema));
    Ok(found)
}

pub(crate) fn tables_in_schema(
    view: &(impl KvView + ?Sized),
    schema: &str,
) -> SqlResult<Vec<TableSchema>> {
    let names = Names::new("\"schema\":", [schema])?;
    // Tables from before there were schemas do not say that they are in `public`.
    let is_public = schema.eq_ignore_ascii_case("public");
    let mut found = tables_where(view, |raw| is_public || names.are_in(raw))?;
    found.retain(|t| t.schema.eq_ignore_ascii_case(schema));
    Ok(found)
}

pub(crate) fn implicit_sequence(
    tables: &Entries,
    schema: &str,
    name: &str,
) -> SqlResult<Option<SequenceSchema>> {
    let tables = read_tables_where(tables, has_implicit_sequence)?;
    let mut found = (tables.iter())
        .filter(|t| t.schema.eq_ignore_ascii_case(schema))
        .flat_map(implicit_sequences)
        .filter(|s| s.name.eq_ignore_ascii_case(name));
    Ok(found.next())
}

/// Which entries have foreign keys to a table with some name, for following them further.
pub(crate) struct Children<'a> {
    tables: &'a Entries,
    by_parent: HashMap<Vec<u8>, Vec<usize>>,
    /// A table can have many parents.
    decoded: HashMap<usize, TableSchema>,
}

impl<'a> Children<'a> {
    pub fn new(tables: &'a Entries) -> Self {
        let mut by_parent: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        for (i, (_, raw)) in tables.iter().enumerate() {
            for parent in values(raw, b"\"ref_table\":").filter_map(text) {
                let children = by_parent.entry(parent.to_ascii_lowercase()).or_default();
                if children.last() != Some(&i) {
                    children.push(i);
                }
            }
        }
        Self {
            tables,
            by_parent,
            decoded: HashMap::new(),
        }
    }

    pub fn of(&mut self, parent: &TableSchema) -> SqlResult<Vec<&TableSchema>> {
        let children: Vec<usize> = match decode_all() {
            true => (0..self.tables.len()).collect(),
            false => (self.by_parent.get(&written(&parent.name)?).cloned()).unwrap_or_default(),
        };
        for &i in &children {
            if let Entry::Vacant(entry) = self.decoded.entry(i) {
                entry.insert(read_table(&self.tables[i].1)?);
            }
        }
        Ok((children.iter().filter_map(|i| self.decoded.get(i)))
            .filter(|t| t.foreign_keys.iter().any(|fk| fk.references(parent)))
            .collect())
    }
}
