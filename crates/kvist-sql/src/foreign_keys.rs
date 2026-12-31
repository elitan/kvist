//! Foreign key checks. All of them run at the end of a statement, so rows may reference each other
//! in any order.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use foldhash::HashMap as FastHashMap;
use kvist_store::next_prefix;

use crate::ast::{ForeignKeyAction, IndexMethod};
use crate::catalog::*;
use crate::commit::{ChildRef, Effects};
use crate::error::{SqlError, SqlResult, describe_key};
use crate::interrupt::Interrupt;
use crate::old_keys::{OddKeys, common_key, is_other_type, may_be_left_over};
use crate::types::{Columns, DataType, Value, encode_sort_key, row_not_loaded, split_shortened};

/// Lookup count up to which indexed children always use direct index probes without estimating
/// child table size.
const MAX_LOOKUPS: usize = 64;
/// Upper bound on index probes for larger parent batches when the indexed child table is much
/// larger than the batch.
const MAX_INDEX_LOOKUPS: usize = 4096;

#[cfg(test)]
thread_local! {
    /// Force unindexed FK child scans onto the old `kv_scan_prefix` + `decode_row` path to
    /// compare both paths in differential tests.
    pub(crate) static FORCE_OLD_FK_SCAN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn force_old_fk_scan() -> bool {
    #[cfg(test)]
    {
        FORCE_OLD_FK_SCAN.get()
    }
    #[cfg(not(test))]
    {
        false
    }
}

type Row = Vec<Value>;
type CommonKeyMap<'a> = HashMap<Vec<u8>, Vec<&'a Vec<u8>>>;

/// A foreign key check deferred until `SET CONSTRAINTS ... IMMEDIATE` or `COMMIT`.
#[derive(Clone, Debug)]
pub(crate) enum DeferredFkCheck {
    /// A child row written while `constraint_name` was deferred. Re-read `row_key` at check
    /// time; if it still exists and its FK columns are non-NULL, verify the parent exists.
    ChildRow {
        child_id: u32,
        child_key: Arc<[u8]>,
        constraint_name: String,
        row_key: Vec<u8>,
    },
    /// Parent key(s) deleted or changed while `NO ACTION` FK `constraint_name` on `child` was
    /// deferred. For each old key value that still does not exist in `parent`, verify no row
    /// of `child` references it.
    ParentKeys {
        parent_id: u32,
        parent_key: Arc<[u8]>,
        child_id: u32,
        child_key: Arc<[u8]>,
        constraint_name: String,
        keys: Vec<Row>,
    },
    /// Fallback when a table with pending `ChildRow` checks had its row-key layout rewritten
    /// within the same transaction.
    FullChild {
        child_id: u32,
        child_key: Arc<[u8]>,
        constraint_name: String,
    },
}

impl DeferredFkCheck {
    pub(crate) fn child_id(&self) -> u32 {
        match self {
            Self::ChildRow { child_id, .. }
            | Self::ParentKeys { child_id, .. }
            | Self::FullChild { child_id, .. } => *child_id,
        }
    }

    pub(crate) fn constraint_name(&self) -> &str {
        match self {
            Self::ChildRow {
                constraint_name, ..
            }
            | Self::ParentKeys {
                constraint_name, ..
            }
            | Self::FullChild {
                constraint_name, ..
            } => constraint_name,
        }
    }

    pub(crate) fn matches_constraint(&self, table_id: u32, name_lower: &str) -> bool {
        self.child_id() == table_id && self.constraint_name().eq_ignore_ascii_case(name_lower)
    }

    pub(crate) fn rename_constraint(&mut self, table_id: u32, old_lower: &str, new_name: &str) {
        if self.matches_constraint(table_id, old_lower) {
            match self {
                Self::ChildRow {
                    constraint_name, ..
                }
                | Self::ParentKeys {
                    constraint_name, ..
                }
                | Self::FullChild {
                    constraint_name, ..
                } => {
                    *constraint_name = new_name.to_string();
                }
            }
        }
    }
}

/// A parent row that was updated or, if `new` is `None`, deleted.
pub(crate) struct ParentChange {
    pub old: Row,
    pub new: Option<Row>,
}

/// Positions of the referenced columns in the parent table.
pub(crate) fn referenced_columns(
    fk: &ForeignKeyConstraint,
    parent: &TableSchema,
) -> SqlResult<Vec<usize>> {
    if fk.ref_columns.is_empty() {
        return Ok(parent.primary_key.clone());
    }
    fk.ref_columns
        .iter()
        .map(|c| {
            parent
                .col_index(c)
                .ok_or_else(|| SqlError::undefined_column(c))
        })
        .collect()
}

/// Can a foreign key reference `cols`, in any order?
pub(crate) fn has_unique_key(table: &TableSchema, cols: &[usize]) -> bool {
    let same = |key: &[usize]| key.len() == cols.len() && cols.iter().all(|c| key.contains(c));
    !cols.is_empty()
        && ((table.has_pk_row_key() && same(&table.primary_key))
            || (table.indexes.iter())
                .any(|i| i.is_unique_key() && !i.deferrable && same(&i.columns)))
}

/// Check that a new foreign key references a unique key, resolve an unqualified reference via
/// `search_path`, and store the canonical schema, table, and column names.
/// Returns the catalog keys checked so concurrent DDL can be tracked, and the referenced table
/// unless that is `schema` itself.
pub(crate) fn resolve_new_key(
    view: &dyn KvView,
    schema: &TableSchema,
    search_path: &[String],
    fk: &mut ForeignKeyConstraint,
) -> SqlResult<(Vec<Vec<u8>>, Option<TableSchema>)> {
    let not_a_table = |name: &str| SqlError::Pg {
        code: "42809",
        message: format!("referenced relation \"{name}\" is not a table"),
    };
    let mut looked_up = Vec::new();
    let other = if !fk.ref_schema.is_empty() {
        if schema.is_named(&fk.ref_schema, &fk.ref_table) {
            None
        } else if let Some(tbl) = load_table_in_schema(view, &fk.ref_schema, &fk.ref_table)? {
            looked_up.push(tbl.catalog_key());
            Some(tbl)
        } else if load_view_in_schema(view, &fk.ref_schema, &fk.ref_table)?.is_some() {
            return Err(not_a_table(&fk.ref_table));
        } else {
            return Err(SqlError::undefined_table(&fk.ref_table));
        }
    } else {
        let mut found = None;
        let mut is_self = false;
        for sp in search_path {
            if schema.is_named(sp, &fk.ref_table) {
                is_self = true;
                break;
            }
            looked_up.push(table_catalog_key_in_schema(sp, &fk.ref_table));
            looked_up.push(view_catalog_key_in_schema(sp, &fk.ref_table));
            // A view in an earlier schema shadows a table of the same name in a later schema.
            if load_view_in_schema(view, sp, &fk.ref_table)?.is_some() {
                return Err(not_a_table(&fk.ref_table));
            }
            if let Some(tbl) = load_table_in_schema(view, sp, &fk.ref_table)? {
                found = Some(tbl);
                break;
            }
        }
        if !is_self && found.is_none() {
            return Err(SqlError::undefined_table(&fk.ref_table));
        }
        found
    };
    let parent = other.as_ref().unwrap_or(schema);
    if parent.is_matview() {
        return Err(not_a_table(&parent.name));
    }
    fk.ref_schema = parent.schema.clone();
    fk.ref_table = parent.name.clone();
    let cols = referenced_columns(fk, parent)?;
    if cols.len() != fk.columns.len() {
        return Err(SqlError::Pg {
            code: "42830",
            message: "number of referencing and referenced columns for foreign key disagree".into(),
        });
    }
    if !has_unique_key(parent, &cols) {
        return Err(SqlError::Pg {
            code: "42830",
            message: format!(
                "there is no unique constraint matching given keys for referenced table \"{}\"",
                parent.name
            ),
        });
    }
    fk.ref_columns = cols
        .iter()
        .map(|&i| parent.columns[i].name.clone())
        .collect();
    Ok((looked_up, other))
}

/// Whether `table` has a primary key or plain B-Tree index whose leading columns cover `cols`.
fn has_lookup_index(table: &TableSchema, cols: &[usize]) -> bool {
    let matches_lead = |key: &[usize]| {
        key.get(..cols.len())
            .is_some_and(|lead| lead.iter().all(|k| cols.contains(k)))
    };
    (table.has_pk_row_key() && matches_lead(&table.primary_key))
        || table.indexes.iter().any(|i| {
            i.method == IndexMethod::BTree
                && !i.is_expression_index()
                && i.where_clause.is_none()
                && matches_lead(&i.columns)
        })
}

/// Prefix of all row or index keys of rows with `cols = vals`, if the primary key or an index
/// starts with these columns.
pub(crate) fn lookup_prefix(
    table: &TableSchema,
    cols: &[usize],
    vals: &[Value],
) -> Option<Vec<u8>> {
    let ordered = |key: &[usize]| -> Option<Row> {
        let lead = key.get(..cols.len())?;
        (lead.iter())
            .map(|k| cols.iter().position(|c| c == k).map(|p| vals[p].clone()))
            .collect()
    };
    if table.has_pk_row_key()
        && let Some(v) = ordered(&table.primary_key)
    {
        return Some(encode_row_key(table.id, &v));
    }
    table
        .indexes
        .iter()
        .filter(|i| {
            i.method == IndexMethod::BTree && !i.is_expression_index() && i.where_clause.is_none()
        })
        .find_map(|i| ordered(&i.columns).map(|v| encode_index_lookup_prefix(table.id, i.id, &v)))
}

/// Key range `[start, end)` of the primary key or B-Tree index that [`lookup_prefix`] searches on
/// `table` for `cols`, or `None` if no key starts with `cols`.
pub(crate) fn parent_lookup_range(
    table: &TableSchema,
    cols: &[usize],
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    let matches_lead = |key: &[usize]| {
        key.get(..cols.len())
            .is_some_and(|lead| lead.iter().all(|k| cols.contains(k)))
    };
    let prefix = if table.has_pk_row_key() && matches_lead(&table.primary_key) {
        row_prefix(table.id)
    } else {
        let idx = table.indexes.iter().find(|i| {
            i.method == IndexMethod::BTree
                && !i.is_expression_index()
                && i.where_clause.is_none()
                && matches_lead(&i.columns)
        })?;
        index_prefix(table.id, idx.id)
    };
    let end = next_prefix(&prefix);
    Some((prefix, end))
}

/// Zero-allocation existence check for a single-column integer primary key directly on a snapshot,
/// without reading overflow pages or copying row values.
#[inline]
pub(crate) fn snap_has_int_pk(
    snap: &kvist_store::ReadSnapshot,
    table_id: u32,
    pk: i64,
) -> SqlResult<bool> {
    let key = encode_row_key_i64_stack(table_id, pk);
    let mut end = [0u8; 15];
    end[..14].copy_from_slice(&key);
    let skip = |_: &mut kvist_store::ValueReader<'_>| Ok(Some(Vec::new()));
    let mut found = false;
    snap.for_each_in_range(
        (Some(key.as_slice()), Some(end.as_slice())),
        false,
        Some(&skip),
        |_, _| {
            found = true;
            Ok::<bool, SqlError>(false)
        },
    )
    .map_err(|e| match e {
        Ok(e) => SqlError::from(e),
        Err(e) => e,
    })?;
    Ok(found)
}

/// Existence check for any key starting with `prefix` directly on a snapshot, without reading
/// overflow pages or copying row values.
#[inline]
pub(crate) fn snap_has_prefix(snap: &kvist_store::ReadSnapshot, prefix: &[u8]) -> SqlResult<bool> {
    let end = next_prefix(prefix);
    let skip = |_: &mut kvist_store::ValueReader<'_>| Ok(Some(Vec::new()));
    let mut found = false;
    snap.for_each_in_range(
        (Some(prefix), end.as_deref()),
        false,
        Some(&skip),
        |_, _| {
            found = true;
            Ok::<bool, SqlError>(false)
        },
    )
    .map_err(|e| match e {
        Ok(e) => SqlError::from(e),
        Err(e) => e,
    })?;
    Ok(found)
}

/// Search `odd` keys next to `prefix` for a matching parent row written by an older version.
pub(crate) fn find_odd_key(
    view: &dyn KvView,
    table: &TableSchema,
    (cols, vals): (&[usize], &[Value]),
    prefix: &[u8],
    odd: &mut OddKeys,
) -> SqlResult<Option<Vec<u8>>> {
    for (key, _) in odd.next_to(view, prefix, values_start(prefix))? {
        // The statement may have changed or deleted the row since.
        let Some(value) = view.kv_get(&key)? else {
            continue;
        };
        let row = row_of(view, table, (&key, &value))?;
        if row.is_some_and(|(_, row)| has_values(&row, cols, vals)) {
            return Ok(Some(key));
        }
    }
    Ok(None)
}

/// Standard `23503` violation for a row of `schema` missing its parent in `parent`.
pub(crate) fn fk_violation(
    schema: &TableSchema,
    fk: &ForeignKeyConstraint,
    parent: &TableSchema,
    row: &[Value],
) -> SqlError {
    let constraint = fk.constraint_name(&schema.name);
    let key = describe_key(schema, &fk.columns, row, false);
    SqlError::foreign_key_violation(
        format!(
            "insert or update on table \"{}\" violates foreign key constraint \"{constraint}\"",
            schema.name
        ),
        format!("Key {key} is not present in table \"{}\".", parent.name),
        schema,
        &constraint,
    )
}

fn has_prefix(view: &dyn KvView, prefix: &[u8]) -> SqlResult<bool> {
    let end = next_prefix(prefix);
    Ok(!view
        .kv_range_limit(Some(prefix), end.as_deref(), Some(1))?
        .is_empty())
}

/// The key and the row of a key that starts with a row prefix, or of an entry of a B-Tree index.
fn row_of(
    view: &dyn KvView,
    table: &TableSchema,
    (key, value): (&[u8], &[u8]),
) -> SqlResult<Option<(Vec<u8>, Row)>> {
    if key.first() == Some(&PREFIX_ROW) {
        return Ok(Some((key.to_vec(), table.decode_row(value)?)));
    }
    let index = u32::from_be_bytes(key[5..9].try_into().unwrap_or_default());
    let Some(idx) = table.indexes.iter().find(|i| i.id == index) else {
        return Ok(None);
    };
    let rk = index_entry_row_key(key, idx.key_len())?.to_vec();
    let row = (view.kv_get(&rk)?.map(|raw| table.decode_row(&raw))).transpose()?;
    Ok(row.map(|row| (rk, row)))
}

/// Where the values begin in a key that starts with a row prefix or an index prefix.
fn values_start(prefix: &[u8]) -> usize {
    match prefix.first() {
        Some(&PREFIX_ROW) => ROW_PREFIX_LEN,
        _ => INDEX_PREFIX_LEN,
    }
}

fn has_values(row: &[Value], cols: &[usize], vals: &[Value]) -> bool {
    cols.iter().zip(vals).all(|(&c, v)| row[c] == *v)
}

/// The key of a row with `cols = vals`, or what the key or that of an index entry starts with.
/// Empty if no key starts with these columns. `None` if there is no such row.
fn find_key(
    view: &dyn KvView,
    table: &TableSchema,
    (cols, vals): (&[usize], &[Value]),
    odd: &mut OddKeys,
    interrupt: &Interrupt,
) -> SqlResult<Option<Vec<u8>>> {
    if let Some(prefix) = lookup_prefix(table, cols, vals) {
        if has_prefix(view, &prefix)? {
            return Ok(Some(prefix));
        }
        return find_odd_key(view, table, (cols, vals), &prefix, odd);
    }
    for (_, raw) in view.kv_scan_prefix(&row_prefix(table.id))? {
        interrupt.tick()?;
        if has_values(&table.decode_row(&raw)?, cols, vals) {
            return Ok(Some(Vec::new()));
        }
    }
    Ok(None)
}

/// Values of `row` in `cols`, or `None` if any is `NULL` (such a key references nothing).
fn key_of(row: &[Value], cols: &[usize]) -> Option<Row> {
    let vals: Row = cols.iter().map(|&i| row[i].clone()).collect();
    (!vals.iter().any(Value::is_null)).then_some(vals)
}

fn check_single_fk<'a>(
    view: &dyn KvView,
    effects: &mut Effects,
    schema: &TableSchema,
    fk: &ForeignKeyConstraint,
    rows: impl IntoIterator<Item = &'a Row>,
    interrupt: &Interrupt,
) -> SqlResult<()> {
    let parent = load_table_in_schema(view, &fk.ref_schema, &fk.ref_table)?
        .ok_or_else(|| SqlError::undefined_table(&fk.ref_table))?;
    let ref_cols = referenced_columns(fk, &parent)?;
    let mut seen = HashSet::new();
    for row in rows {
        interrupt.tick()?;
        let Some(vals) = key_of(row, &fk.columns) else {
            continue;
        };
        // Compare in the parent's column types.
        let cast = (vals.iter().zip(&ref_cols))
            .map(|(v, &c)| v.cast_to(&parent.columns[c].data_type))
            .collect::<SqlResult<Row>>()?;
        // A value like 1.5 does not fit in an integer column, so no parent can have it.
        let is_exact = vals == cast;
        let vals = cast;
        if !seen.insert(encode_row_key(0, &vals)) && is_exact {
            continue;
        }
        let found = match is_exact {
            true => {
                let odd = &mut effects.old_keys;
                find_key(view, &parent, (&ref_cols, &vals), odd, interrupt)?
            }
            false => None,
        };
        let Some(found) = found else {
            return Err(fk_violation(schema, fk, &parent, row));
        };
        // The parent must not be deleted before this commits.
        effects
            .parents
            .extend(Some(found).filter(|k| !k.is_empty()));
    }
    effects.catalog.push(parent.catalog_key());
    Ok(())
}

/// Check that everything `rows` of `schema` reference exists.
pub(crate) fn check_references<'a>(
    view: &dyn KvView,
    effects: &mut Effects,
    schema: &TableSchema,
    rows: impl IntoIterator<Item = &'a Row> + Clone,
    interrupt: &Interrupt,
) -> SqlResult<()> {
    for fk in &schema.foreign_keys {
        check_single_fk(view, effects, schema, fk, rows.clone(), interrupt)?;
    }
    Ok(())
}

/// Check foreign key references for written `(row_key, row)` pairs, queueing deferred checks for
/// constraints that are currently `DEFERRED` in the active transaction.
pub(crate) fn check_references_or_defer(
    view: &dyn KvView,
    effects: &mut Effects,
    schema: &TableSchema,
    rows: &[(Vec<u8>, Row)],
    interrupt: &Interrupt,
    mut is_deferred: impl FnMut(&TableSchema, &ForeignKeyConstraint) -> bool,
    mut defer: impl FnMut(DeferredFkCheck),
) -> SqlResult<()> {
    if schema.foreign_keys.is_empty() || rows.is_empty() {
        return Ok(());
    }
    let mut child_key: Option<Arc<[u8]>> = None;
    for fk in &schema.foreign_keys {
        if is_deferred(schema, fk) {
            let ck = child_key.get_or_insert_with(|| Arc::from(schema.catalog_key()));
            let cname = fk.constraint_name(&schema.name);
            for (rk, row) in rows {
                interrupt.tick()?;
                if key_of(row, &fk.columns).is_some() {
                    defer(DeferredFkCheck::ChildRow {
                        child_id: schema.id,
                        child_key: Arc::clone(ck),
                        constraint_name: cname.clone(),
                        row_key: rk.clone(),
                    });
                }
            }
            continue;
        }
        check_single_fk(
            view,
            effects,
            schema,
            fk,
            rows.iter().map(|(_, r)| r),
            interrupt,
        )?;
    }
    Ok(())
}

/// What rows of a child table can reference, by `encode_row_key(0, ..)`.
struct Referenced<'a, V> {
    child: &'a TableSchema,
    cols: &'a [usize],
    keys: &'a HashMap<Vec<u8>, (Row, V)>,
    /// The keys by [`common_key`], for rows of older versions. Made for the first one.
    by_common_key: Option<CommonKeyMap<'a>>,
}

impl<V> Referenced<'_, V> {
    fn common_key(&self, vals: &[Value]) -> Vec<u8> {
        let types = self.cols.iter().map(|&c| &self.child.columns[c].data_type);
        common_key(vals.iter().zip(types))
    }

    /// The key that `row` references.
    fn find(&mut self, row: &[Value]) -> Option<Vec<u8>> {
        let vals = key_of(row, self.cols)?;
        let enc = encode_row_key(0, &vals);
        if self.keys.contains_key(&enc) {
            return Some(enc);
        }
        let mut values = vals.iter().zip(self.cols);
        if !values.any(|(v, &c)| is_other_type(v, &self.child.columns[c].data_type)) {
            return None;
        }
        if self.by_common_key.is_none() {
            let mut keys: HashMap<_, Vec<_>> = HashMap::with_capacity(self.keys.len());
            for (enc, (key, _)) in self.keys {
                keys.entry(self.common_key(key)).or_default().push(enc);
            }
            self.by_common_key = Some(keys);
        }
        let same = (self.by_common_key.as_ref()?).get(&self.common_key(&vals))?;
        let found = same.iter().find(|enc| self.keys[**enc].0 == vals);
        found.map(|enc| (*enc).clone())
    }
}

/// One matching child row from a streaming FK child scan.
pub(crate) struct ChildMatch {
    pub key: Vec<u8>,
    /// Full decoded row when `!only_one` and the raw entry was not shortened; `None` when
    /// `only_one` or when the matching row was shortened and needs a point `kv_get`.
    pub row: Option<Row>,
    pub enc: Vec<u8>,
}

/// Reusable per-worker buffers for [`ChildKeyMatcher::check`].
pub(crate) struct MatchScratch {
    row: Vec<Value>,
    key_buf: Vec<u8>,
}

/// Tracks the earliest matching row in key order across parallel scan workers for `only_one`
/// (`RESTRICT` / `NO ACTION`) scans.
pub(crate) struct FirstHit {
    found: AtomicBool,
    first: Mutex<Option<ChildMatch>>,
}

impl FirstHit {
    pub(crate) fn new() -> Self {
        Self {
            found: AtomicBool::new(false),
            first: Mutex::new(None),
        }
    }

    #[inline]
    pub(crate) fn has_earlier(&self, key: &[u8]) -> bool {
        if !self.found.load(Ordering::Relaxed) {
            return false;
        }
        let guard = self.first.lock().unwrap();
        guard.as_ref().is_some_and(|m| m.key.as_slice() < key)
    }

    pub(crate) fn record(&self, hit: ChildMatch) {
        let mut guard = self.first.lock().unwrap();
        if guard.as_ref().is_none_or(|m| hit.key < m.key) {
            *guard = Some(hit);
            self.found.store(true, Ordering::Relaxed);
        }
    }

    pub(crate) fn into_vec(self) -> Vec<ChildMatch> {
        self.first.into_inner().unwrap().into_iter().collect()
    }
}

/// Immutable, `Sync` matcher shared across parallel workers scanning an unindexed child table.
pub(crate) struct ChildKeyMatcher<'a> {
    child: &'a TableSchema,
    cols: &'a [usize],
    decoder: RowDecoder,
    wanted: Vec<bool>,
    max_col: usize,
    keys: &'a HashMap<Vec<u8>, (Row, Option<Row>)>,
    /// Fast path for single-column integer FKs: avoids `Vec<Value>` and key-buffer work per row.
    single_int: Option<(usize, FastHashMap<i64, &'a Vec<u8>>)>,
    /// Precomputed for `Float8`/`Numeric` FKs to match legacy mixed-type rows without locking.
    by_common_key: Option<CommonKeyMap<'a>>,
    only_one: bool,
}

impl<'a> ChildKeyMatcher<'a> {
    fn new(
        child: &'a TableSchema,
        cols: &'a [usize],
        keys: &'a HashMap<Vec<u8>, (Row, Option<Row>)>,
        only_one: bool,
    ) -> Self {
        let mut wanted = vec![false; child.columns.len()];
        let mut max_col = 0;
        for &c in cols {
            wanted[c] = true;
            max_col = max_col.max(c + 1);
        }
        let single_int = if cols.len() == 1
            && matches!(
                child.columns[cols[0]].data_type,
                DataType::Int2 | DataType::Int4 | DataType::Int8 | DataType::Oid
            )
            && keys
                .values()
                .all(|(vals, _)| matches!(vals.as_slice(), [Value::Int64(_)]))
        {
            let mut map = FastHashMap::with_capacity_and_hasher(keys.len(), Default::default());
            for (enc, (vals, _)) in keys {
                if let [Value::Int64(v)] = vals.as_slice() {
                    map.insert(*v, enc);
                }
            }
            Some((cols[0], map))
        } else {
            None
        };
        let needs_common = cols.iter().any(|&c| {
            matches!(
                child.columns[c].data_type,
                DataType::Float8 | DataType::Numeric
            )
        });
        let by_common_key = needs_common.then(|| {
            let mut map: HashMap<Vec<u8>, Vec<&'a Vec<u8>>> = HashMap::with_capacity(keys.len());
            for (enc, (vals, _)) in keys {
                let types = cols.iter().map(|&c| &child.columns[c].data_type);
                map.entry(common_key(vals.iter().zip(types)))
                    .or_default()
                    .push(enc);
            }
            map
        });
        Self {
            child,
            cols,
            decoder: RowDecoder::new(child),
            wanted,
            max_col,
            keys,
            single_int,
            by_common_key,
            only_one,
        }
    }

    pub(crate) fn scratch(&self) -> MatchScratch {
        let row = if self.single_int.is_some() {
            Vec::new()
        } else {
            row_not_loaded(self.child.id, self.child.columns.len())
        };
        MatchScratch {
            row,
            key_buf: Vec::with_capacity(32),
        }
    }

    /// Decode only the FK column(s) of `(rk, raw)` and return `Some(ChildMatch)` if it references
    /// one of `keys`.
    pub(crate) fn check(
        &self,
        rk: &[u8],
        raw: &[u8],
        scratch: &mut MatchScratch,
    ) -> SqlResult<Option<ChildMatch>> {
        let matched: Option<&Vec<u8>> = if let Some((col, int_map)) = &self.single_int {
            match self.decoder.decode_single(raw, *col)? {
                Value::Int64(v) => int_map.get(&v).copied(),
                _ => None,
            }
        } else {
            self.decoder
                .decode_into_mask(raw, &self.wanted, self.max_col, &mut scratch.row)?;
            if self.cols.iter().any(|&c| scratch.row[c].is_null()) {
                return Ok(None);
            }
            scratch.key_buf.clear();
            scratch.key_buf.push(PREFIX_ROW);
            scratch.key_buf.extend_from_slice(&0u32.to_be_bytes());
            for &c in self.cols {
                encode_sort_key(std::slice::from_ref(&scratch.row[c]), &mut scratch.key_buf);
            }
            if let Some((enc, _)) = self.keys.get_key_value(&scratch.key_buf) {
                Some(enc)
            } else if let Some(by_common) = &self.by_common_key
                && self
                    .cols
                    .iter()
                    .any(|&c| is_other_type(&scratch.row[c], &self.child.columns[c].data_type))
            {
                let vals: Vec<Value> = self.cols.iter().map(|&c| scratch.row[c].clone()).collect();
                let types = self.cols.iter().map(|&c| &self.child.columns[c].data_type);
                let ck = common_key(vals.iter().zip(types));
                by_common
                    .get(&ck)
                    .and_then(|same| same.iter().find(|enc| self.keys[**enc].0 == vals).copied())
            } else {
                None
            }
        };

        let Some(enc) = matched else {
            return Ok(None);
        };
        let row = if self.only_one || split_shortened(raw).1.is_some() {
            None
        } else {
            Some(self.decoder.decode(raw)?)
        };
        Ok(Some(ChildMatch {
            key: rk.to_vec(),
            row,
            enc: enc.clone(),
        }))
    }
}

/// Rows of `child` whose `cols` hold one of `keys` (encoded as by `encode_row_key(0, ..)`). If
/// `only_one`, any of them is enough (and its returned `Row` may be empty because callers only
/// need the matched parent key `enc`).
#[allow(clippy::type_complexity)]
fn referencing_rows(
    tables: &dyn Cascade,
    child: &TableSchema,
    cols: &[usize],
    keys: &HashMap<Vec<u8>, (Row, Option<Row>)>,
    only_one: bool,
) -> SqlResult<Vec<(Vec<u8>, Row, Vec<u8>)>> {
    let interrupt = tables.interrupt();
    let old_scan = force_old_fk_scan();
    let try_index = has_lookup_index(child, cols)
        && (keys.len() <= MAX_LOOKUPS
            || (!old_scan && only_one && keys.len() <= MAX_INDEX_LOOKUPS));
    if try_index {
        let mut use_index = keys.len() <= MAX_LOOKUPS;
        if !use_index {
            let pfx = row_prefix(child.id);
            let end = next_prefix(&pfx);
            let min_rows = keys.len().saturating_mul(32);
            let mut rough = 0u64;
            tables.read(&mut |view| {
                rough = crate::key_lookup::rough_size(
                    view,
                    Some(&pfx),
                    end.as_deref(),
                    min_rows.saturating_add(1),
                )?;
                Ok(())
            })?;
            use_index = rough > min_rows as u64;
        }
        if use_index {
            let prefixes: Option<Vec<_>> = (keys.iter())
                .map(|(enc, (vals, _))| Some((enc, lookup_prefix(child, cols, vals)?)))
                .collect();
            if let Some(prefixes) = prefixes {
                let mut out = Vec::new();
                tables.read(&mut |view| {
                    let mut referenced = Referenced {
                        child,
                        cols,
                        keys,
                        by_common_key: None,
                    };
                    let mut odd = OddKeys::default();
                    let mut odd_entries = Vec::new();
                    // Rows that may have two entries. Only those are remembered.
                    let mut left_over = HashSet::new();
                    for (enc, prefix) in &prefixes {
                        interrupt.tick()?;
                        let mut entries = match only_one {
                            true => {
                                let end = next_prefix(prefix);
                                view.kv_range_limit(Some(prefix), end.as_deref(), Some(1))?
                            }
                            false => view.kv_scan_prefix(prefix)?,
                        };
                        if only_one && let Some((k, v)) = entries.first() {
                            if let Some((rk, row)) = row_of(view, child, (k, v))? {
                                out = vec![(rk, row, (*enc).clone())];
                                return Ok(());
                            }
                            entries = view.kv_scan_prefix(prefix)?;
                        }
                        for (k, v) in entries {
                            interrupt.tick()?;
                            let row = row_of(view, child, (&k, &v))?;
                            let Some((rk, row)) = row else { continue };
                            if may_be_left_over(&k, &rk) {
                                left_over.insert(rk.clone());
                            }
                            out.push((rk, row, (*enc).clone()));
                        }
                        odd_entries.extend(odd.next_to(view, prefix, values_start(prefix))?);
                    }
                    for (k, v) in odd_entries {
                        interrupt.tick()?;
                        let Some((rk, row)) = row_of(view, child, (&k, &v))? else {
                            continue;
                        };
                        if let Some(enc) = referenced.find(&row) {
                            left_over.insert(rk.clone());
                            out.push((rk, row, enc));
                        }
                    }
                    let mut seen = HashSet::new();
                    out.retain(|(rk, ..)| !left_over.contains(rk) || seen.insert(rk.clone()));
                    Ok(())
                })?;
                return Ok(out);
            }
        }
    }

    if old_scan {
        let mut out = Vec::new();
        tables.read(&mut |view| {
            let mut referenced = Referenced {
                child,
                cols,
                keys,
                by_common_key: None,
            };
            for (rk, raw) in view.kv_scan_prefix(&row_prefix(child.id))? {
                interrupt.tick()?;
                let row = child.decode_row(&raw)?;
                if let Some(enc) = referenced.find(&row) {
                    out.push((rk, row, enc));
                    if only_one {
                        break;
                    }
                }
            }
            Ok(())
        })?;
        return Ok(out);
    }

    let matcher = ChildKeyMatcher::new(child, cols, keys, only_one);
    let columns = matcher
        .wanted
        .contains(&false)
        .then(|| Columns::new(child.id, matcher.wanted.clone()));
    let matches = tables.scan_child_rows(child, columns.as_ref(), only_one, &matcher)?;
    if only_one {
        return Ok(matches
            .into_iter()
            .map(|m| (m.key, Vec::new(), m.enc))
            .collect());
    }
    let needs_fetch = matches.iter().any(|m| m.row.is_none());
    if !needs_fetch {
        return Ok(matches
            .into_iter()
            .map(|m| (m.key, m.row.unwrap_or_default(), m.enc))
            .collect());
    }
    let mut out = Vec::with_capacity(matches.len());
    tables.read(&mut |view| {
        for m in &matches {
            interrupt.tick()?;
            let row = match &m.row {
                Some(row) => row.clone(),
                None => {
                    let Some(raw) = view.kv_get(&m.key)? else {
                        continue;
                    };
                    child.decode_row(&raw)?
                }
            };
            out.push((m.key.clone(), row, m.enc.clone()));
        }
        Ok(())
    })?;
    Ok(out)
}

/// `vals` are what `child` references in the columns `ref_cols` of `parent`.
fn still_referenced(
    (parent, ref_cols): (&TableSchema, &[usize]),
    vals: &[Value],
    child: &TableSchema,
    fk: &ForeignKeyConstraint,
    action: ForeignKeyAction,
) -> SqlError {
    let (code, setting) = match action {
        ForeignKeyAction::Restrict => ("23001", "RESTRICT setting of "),
        _ => ("23503", ""),
    };
    let constraint = fk.constraint_name(&child.name);
    let mut row = vec![Value::Null; parent.columns.len()];
    for (&c, v) in ref_cols.iter().zip(vals) {
        row[c] = v.clone();
    }
    let key = describe_key(parent, ref_cols, &row, false);
    SqlError::Pg {
        code,
        message: format!(
            "update or delete on table \"{}\" violates {setting}foreign key constraint \"{constraint}\" on table \"{}\"",
            parent.name, child.name
        ),
    }
    .with_detail(match action {
        ForeignKeyAction::Restrict => {
            format!("Key {key} is referenced from table \"{}\".", child.name)
        }
        _ => format!("Key {key} is still referenced from table \"{}\".", child.name),
    })
    .on_constraint(child, &constraint)
}

/// A row of a child table that a foreign key changes or, if `new` is `None`, deletes.
pub(crate) struct ChildRow {
    pub key: Vec<u8>,
    pub old: Row,
    pub new: Option<Row>,
}

/// What `ON DELETE` / `ON UPDATE` actions work on.
pub(crate) trait Cascade {
    /// Stops the statement.
    fn interrupt(&self) -> &Interrupt;

    /// Read the tables as they are now.
    fn read(&self, f: &mut dyn FnMut(&dyn KvView) -> SqlResult<()>) -> SqlResult<()>;

    /// Stream rows of `child` through `matcher` (possibly on several threads when the table is
    /// large), stopping early on `only_one` and skipping unwanted overflow columns via `columns`.
    fn scan_child_rows(
        &self,
        child: &TableSchema,
        columns: Option<&Columns<'_>>,
        only_one: bool,
        matcher: &ChildKeyMatcher<'_>,
    ) -> SqlResult<Vec<ChildMatch>>;

    /// The tables with a foreign key to `parent`.
    fn children(&self, parent: &TableSchema) -> SqlResult<Vec<Arc<TableSchema>>>;

    /// A new default value for a column.
    fn default_value(&self, table: &TableSchema, column: usize) -> SqlResult<Value>;

    /// Change rows of `child`, all in the same way: either delete them, or set `columns`. Returns
    /// what has changed, with the new keys of updated rows.
    fn change(
        &mut self,
        child: &Arc<TableSchema>,
        columns: &[usize],
        rows: Vec<ChildRow>,
        effects: &mut Effects,
    ) -> SqlResult<Vec<(Vec<u8>, ParentChange)>>;

    /// Whether `fk` on `child` is currently `DEFERRED` in the active transaction.
    fn is_fk_deferred(&self, _child: &TableSchema, _fk: &ForeignKeyConstraint) -> bool {
        false
    }

    /// Queue a deferred FK check for `SET CONSTRAINTS ... IMMEDIATE` or `COMMIT`.
    fn defer_fk(&mut self, _check: DeferredFkCheck) {}
}

/// Apply `ON DELETE` / `ON UPDATE` actions after the rows of `parent` in `changes` were changed.
pub(crate) fn cascade(
    tables: &mut dyn Cascade,
    effects: &mut Effects,
    parent: &TableSchema,
    changes: Vec<ParentChange>,
) -> SqlResult<()> {
    if changes.is_empty() {
        return Ok(());
    }
    // Tables referencing a table, by its id.
    let mut children = HashMap::new();
    // `NO ACTION` is checked last: cascades may remove the reference or restore the key.
    let mut no_action: Vec<NoAction> = Vec::new();
    // Keys of the updated rows of each table.
    let mut updated: BTreeMap<u32, (Arc<TableSchema>, BTreeSet<Vec<u8>>)> = BTreeMap::new();
    // A work list instead of recursion: cascades can be as long as the table.
    let mut pending = vec![(Arc::new(parent.clone()), changes)];
    while let Some((parent, changes)) = pending.pop() {
        let parent = &parent;
        if !changes.is_empty() && !effects.rekeyed.contains(&parent.id) {
            effects.rekeyed.push(parent.id);
        }
        let children = match children.entry(parent.id) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => e.insert(tables.children(parent)?),
        };
        // Collect work for `parent` so any leading read-only `RESTRICT` checks can probe indexed
        // children before scanning unindexed ones without ever crossing a mutating action.
        let mut work = Vec::new();
        for child in children.iter() {
            for fk in &child.foreign_keys {
                if !fk.references(parent) {
                    continue;
                }
                let ref_cols = referenced_columns(fk, parent)?;
                let to_child = |key: &Row| -> SqlResult<Row> {
                    (key.iter().zip(&fk.columns))
                        .map(|(v, &c)| v.cast_to(&child.columns[c].data_type))
                        .collect()
                };
                // Old key -> its new value, not converted to the types of the child yet.
                let mut keys: HashMap<Vec<u8>, (Row, Option<Row>)> = HashMap::new();
                for ch in &changes {
                    let Some(key) = key_of(&ch.old, &ref_cols) else {
                        continue;
                    };
                    let new: Option<Row> = (ch.new.as_ref())
                        .map(|row| ref_cols.iter().map(|&c| row[c].clone()).collect());
                    if new.as_ref() == Some(&key) {
                        continue;
                    }
                    // No child can hold a value like 1.5 in an integer column.
                    match to_child(&key) {
                        Ok(old) if old == key => {
                            keys.insert(encode_row_key(0, &old), (old, new));
                        }
                        _ => {}
                    }
                }
                if keys.is_empty() {
                    continue;
                }
                // A batch holds only deletes or only updates.
                let deleted = keys.values().any(|(_, new)| new.is_none());
                let action = if deleted { fk.on_delete } else { fk.on_update };
                let defer_no_action = matches!(
                    action,
                    ForeignKeyAction::NoAction | ForeignKeyAction::SetDefault
                ) && tables.is_fk_deferred(child, fk);
                effects.catalog.push(child.catalog_key());
                if !(action == ForeignKeyAction::NoAction && defer_no_action) {
                    effects.children.push(ChildRef {
                        table_id: child.id,
                        decoder: RowDecoder::new(child),
                        columns: fk.columns.clone(),
                        keys: keys.keys().cloned().collect(),
                    });
                }
                // The defaults may be the old key.
                if matches!(
                    action,
                    ForeignKeyAction::NoAction | ForeignKeyAction::SetDefault
                ) {
                    if defer_no_action {
                        let old_keys: Vec<Row> =
                            keys.values().map(|(old, _)| old.clone()).collect();
                        tables.defer_fk(DeferredFkCheck::ParentKeys {
                            parent_id: parent.id,
                            parent_key: Arc::from(parent.catalog_key()),
                            child_id: child.id,
                            child_key: Arc::from(child.catalog_key()),
                            constraint_name: fk.constraint_name(&child.name),
                            keys: old_keys,
                        });
                    } else {
                        no_action.push((
                            Arc::clone(parent),
                            ref_cols.clone(),
                            Arc::clone(child),
                            fk.clone(),
                            keys.clone(),
                        ));
                    }
                }
                if action == ForeignKeyAction::NoAction {
                    continue;
                }
                work.push((
                    Arc::clone(child),
                    fk.clone(),
                    ref_cols,
                    keys,
                    deleted,
                    action,
                ));
            }
        }
        if !force_old_fk_scan() {
            let leading_restrict = work
                .iter()
                .take_while(|(_, _, _, _, _, action)| *action == ForeignKeyAction::Restrict)
                .count();
            if leading_restrict > 1 {
                work[..leading_restrict]
                    .sort_by_key(|(child, fk, ..)| !has_lookup_index(child, &fk.columns));
            }
        }
        for (child, fk, ref_cols, keys, deleted, action) in work {
            let to_child = |key: &Row| -> SqlResult<Row> {
                (key.iter().zip(&fk.columns))
                    .map(|(v, &c)| v.cast_to(&child.columns[c].data_type))
                    .collect()
            };
            let columns = match action {
                ForeignKeyAction::SetNull | ForeignKeyAction::SetDefault if deleted => {
                    fk.set_on_delete()
                }
                _ => &fk.columns,
            };
            // One is enough to refuse.
            let only_one = action == ForeignKeyAction::Restrict;
            let found = referencing_rows(tables, &child, &fk.columns, &keys, only_one)?;
            let mut rows = Vec::with_capacity(found.len());
            for (key, old, enc) in found {
                let new_key = match action {
                    ForeignKeyAction::Cascade => keys[&enc].1.as_ref().map(to_child).transpose()?,
                    ForeignKeyAction::SetNull => Some(vec![Value::Null; columns.len()]),
                    ForeignKeyAction::SetDefault => {
                        let defaults = columns.iter().map(|&c| tables.default_value(&child, c));
                        Some(defaults.collect::<SqlResult<_>>()?)
                    }
                    ForeignKeyAction::Restrict | ForeignKeyAction::NoAction => {
                        let (vals, _) = &keys[&enc];
                        let parent = (&**parent, ref_cols.as_slice());
                        return Err(still_referenced(parent, vals, &child, &fk, action));
                    }
                };
                let new = new_key.map(|new_key| {
                    let mut row = old.clone();
                    for (&c, v) in columns.iter().zip(new_key) {
                        row[c] = v;
                    }
                    row
                });
                rows.push(ChildRow { key, old, new });
            }
            if rows.is_empty() {
                continue;
            }
            let old_keys: Vec<Vec<u8>> = match rows[0].new {
                Some(_) => rows.iter().map(|r| r.key.clone()).collect(),
                None => Vec::new(),
            };
            let changed = tables.change(&child, columns, rows, effects)?;
            if !old_keys.is_empty() {
                let (_, rows) = updated
                    .entry(child.id)
                    .or_insert_with(|| (Arc::clone(&child), BTreeSet::new()));
                old_keys.iter().for_each(|key| _ = rows.remove(key));
                rows.extend(changed.iter().map(|(key, _)| key.clone()));
            }
            let child_changes: Vec<_> = changed.into_iter().map(|(_, c)| c).collect();
            if !child_changes.is_empty() {
                pending.push((child, child_changes));
            }
        }
    }
    check_no_action(tables, std::mem::take(&mut no_action))?;
    if !updated.is_empty() {
        let mut deferred = Vec::new();
        tables.read(&mut |view| {
            // Cascaded columns may be part of other foreign keys, or not fit the new value exactly.
            for (child, keys) in std::mem::take(&mut updated).into_values() {
                let mut rows = Vec::new();
                for rk in keys {
                    if let Some(raw) = view.kv_get(&rk)? {
                        rows.push((rk, child.decode_row(&raw)?));
                    }
                }
                check_references_or_defer(
                    view,
                    effects,
                    &child,
                    &rows,
                    tables.interrupt(),
                    |c, fk| tables.is_fk_deferred(c, fk),
                    |chk| deferred.push(chk),
                )?;
            }
            Ok(())
        })?;
        for chk in deferred {
            tables.defer_fk(chk);
        }
    }
    Ok(())
}

/// A foreign key with `NO ACTION`: the parent, the columns that are referenced there, the child,
/// and the old keys with what replaced them.
type NoAction = (
    Arc<TableSchema>,
    Vec<usize>,
    Arc<TableSchema>,
    ForeignKeyConstraint,
    HashMap<Vec<u8>, (Row, Option<Row>)>,
);

fn check_no_action(tables: &dyn Cascade, mut keys: Vec<NoAction>) -> SqlResult<()> {
    if !force_old_fk_scan() && keys.len() > 1 {
        // All cascades and triggers have already finished; probe indexed children before scanning
        // unindexed ones.
        keys.sort_by_key(|(_, _, child, fk, _)| !has_lookup_index(child, &fk.columns));
    }
    let interrupt = tables.interrupt();
    let mut odd = OddKeys::default();
    for (parent, ref_cols, child, fk, mut keys) in keys {
        let mut gone = HashMap::new();
        tables.read(&mut |view| {
            for (enc, (old, new)) in keys.drain() {
                interrupt.tick()?;
                let vals = (old.iter().zip(&ref_cols))
                    .map(|(v, &c)| v.cast_to(&parent.columns[c].data_type))
                    .collect::<SqlResult<Row>>()?;
                let found = find_key(view, &parent, (&ref_cols, &vals), &mut odd, interrupt)?;
                if found.is_none() {
                    gone.insert(enc, (old, new));
                }
            }
            Ok(())
        })?;
        if gone.is_empty() {
            continue;
        }
        if let Some((_, _, enc)) =
            referencing_rows(tables, &child, &fk.columns, &gone, true)?.first()
        {
            let parent = (&*parent, ref_cols.as_slice());
            let action = ForeignKeyAction::NoAction;
            return Err(still_referenced(parent, &gone[enc].0, &child, &fk, action));
        }
    }
    Ok(())
}

/// Outcome of validating deferred foreign key checks.
pub(crate) enum DeferredFkOutcome {
    Ok,
    Violated {
        wait_row_key: Option<Vec<u8>>,
        error: SqlError,
    },
}

struct DeferredParentWork<'a> {
    parent: &'a TableSchema,
    ref_cols: Vec<usize>,
    child: &'a TableSchema,
    fk: &'a ForeignKeyConstraint,
    keys: HashMap<Vec<u8>, (Row, Option<Row>)>,
}

/// Validate deferred foreign key checks against `tables` (the current transactional view).
pub(crate) fn validate_deferred_fks(
    tables: &dyn Cascade,
    effects: &mut Effects,
    by_id: &HashMap<u32, TableSchema>,
    checks: &[DeferredFkCheck],
) -> SqlResult<DeferredFkOutcome> {
    if checks.is_empty() {
        return Ok(DeferredFkOutcome::Ok);
    }
    let interrupt = tables.interrupt();

    let mut full_children: BTreeSet<(u32, String)> = BTreeSet::new();
    let mut child_rows: BTreeMap<(u32, String), Vec<&[u8]>> = BTreeMap::new();
    let mut parent_groups: BTreeMap<(u32, u32, String), Vec<&Row>> = BTreeMap::new();

    for check in checks {
        match check {
            DeferredFkCheck::FullChild {
                child_id,
                constraint_name,
                ..
            } => {
                full_children.insert((*child_id, constraint_name.to_ascii_lowercase()));
            }
            DeferredFkCheck::ChildRow {
                child_id,
                constraint_name,
                row_key,
                ..
            } => {
                child_rows
                    .entry((*child_id, constraint_name.to_ascii_lowercase()))
                    .or_default()
                    .push(row_key.as_slice());
            }
            DeferredFkCheck::ParentKeys {
                parent_id,
                child_id,
                constraint_name,
                keys,
                ..
            } => {
                parent_groups
                    .entry((*parent_id, *child_id, constraint_name.to_ascii_lowercase()))
                    .or_default()
                    .extend(keys.iter());
            }
        }
    }

    // Ensure every `FullChild` constraint is visited even if no `ChildRow` entries exist for it.
    for key in &full_children {
        child_rows.entry(key.clone()).or_default();
    }

    // 1. Validate child-side deferred checks (`INSERT` / `UPDATE` on child).
    let mut violation: Option<(Option<Vec<u8>>, SqlError)> = None;
    if !child_rows.is_empty() {
        tables.read(&mut |view| {
            for ((child_id, cname_lower), row_keys) in &child_rows {
                let Some(child) = by_id.get(child_id) else {
                    continue;
                };
                let Some(fk) = child.foreign_keys.iter().find(|fk| {
                    fk.constraint_name(&child.name)
                        .eq_ignore_ascii_case(cname_lower)
                }) else {
                    continue;
                };
                let Some(parent) = load_table_in_schema(view, &fk.ref_schema, &fk.ref_table)?
                else {
                    continue;
                };
                let ref_cols = referenced_columns(fk, &parent)?;
                let parent_pk_exact = parent.has_pk_row_key()
                    && ref_cols.len() == parent.primary_key.len()
                    && ref_cols.iter().all(|c| parent.primary_key.contains(c));
                let mut seen_vals = HashSet::new();
                let mut check_row = |row: &Row| -> SqlResult<bool> {
                    interrupt.tick()?;
                    let Some(vals) = key_of(row, &fk.columns) else {
                        return Ok(true);
                    };
                    let cast = (vals.iter().zip(&ref_cols))
                        .map(|(v, &c)| v.cast_to(&parent.columns[c].data_type))
                        .collect::<SqlResult<Row>>()?;
                    let is_exact = vals == cast;
                    if !seen_vals.insert(encode_row_key(0, &cast)) && is_exact {
                        return Ok(true);
                    }
                    let found = if is_exact {
                        find_key(
                            view,
                            &parent,
                            (&ref_cols, &cast),
                            &mut effects.old_keys,
                            interrupt,
                        )?
                    } else {
                        None
                    };
                    let Some(found) = found else {
                        let wait_key = (is_exact && parent_pk_exact)
                            .then(|| lookup_prefix(&parent, &ref_cols, &cast))
                            .flatten();
                        violation = Some((wait_key, fk_violation(child, fk, &parent, row)));
                        return Ok(false);
                    };
                    effects
                        .parents
                        .extend(Some(found).filter(|k| !k.is_empty()));
                    Ok(true)
                };

                if full_children.contains(&(*child_id, cname_lower.clone())) {
                    for (_, raw) in view.kv_scan_prefix(&row_prefix(child.id))? {
                        let row = child.decode_row(&raw)?;
                        if !check_row(&row)? {
                            return Ok(());
                        }
                    }
                } else {
                    let mut seen_rks: HashSet<&[u8]> = HashSet::with_capacity(row_keys.len());
                    for &rk in row_keys {
                        if !seen_rks.insert(rk) {
                            continue;
                        }
                        let Some(raw) = view.kv_get(rk)? else {
                            continue;
                        };
                        let row = child.decode_row(&raw)?;
                        if !check_row(&row)? {
                            return Ok(());
                        }
                    }
                }
                effects.catalog.push(parent.catalog_key());
                effects.catalog.push(child.catalog_key());
            }
            Ok(())
        })?;
    }
    if let Some((wait_row_key, error)) = violation {
        return Ok(DeferredFkOutcome::Violated {
            wait_row_key,
            error,
        });
    }

    // 2. Validate parent-side deferred `NO ACTION` checks (`DELETE` / `UPDATE` on parent).
    if parent_groups.is_empty() {
        return Ok(DeferredFkOutcome::Ok);
    }
    let mut work: Vec<DeferredParentWork<'_>> = Vec::new();
    for ((parent_id, child_id, cname_lower), raw_keys) in parent_groups {
        let Some(parent) = by_id.get(&parent_id) else {
            continue;
        };
        let Some(child) = by_id.get(&child_id) else {
            continue;
        };
        let Some(fk) = child.foreign_keys.iter().find(|fk| {
            fk.constraint_name(&child.name)
                .eq_ignore_ascii_case(&cname_lower)
        }) else {
            continue;
        };
        if !fk.references(parent) {
            continue;
        }
        let ref_cols = referenced_columns(fk, parent)?;
        let to_child = |key: &Row| -> SqlResult<Row> {
            (key.iter().zip(&fk.columns))
                .map(|(v, &c)| v.cast_to(&child.columns[c].data_type))
                .collect()
        };
        let mut keys_map: HashMap<Vec<u8>, (Row, Option<Row>)> = HashMap::new();
        for old in raw_keys {
            if old.len() != fk.columns.len() {
                continue;
            }
            if let Ok(cast) = to_child(old)
                && cast == *old
            {
                keys_map.insert(encode_row_key(0, &cast), (cast, None));
            }
        }
        if !keys_map.is_empty() {
            work.push(DeferredParentWork {
                parent,
                ref_cols,
                child,
                fk,
                keys: keys_map,
            });
        }
    }
    if !force_old_fk_scan() && work.len() > 1 {
        work.sort_by_key(|w| !has_lookup_index(w.child, &w.fk.columns));
    }
    let mut odd = OddKeys::default();
    for DeferredParentWork {
        parent,
        ref_cols,
        child,
        fk,
        keys: mut keys_map,
    } in work
    {
        let mut gone = HashMap::new();
        let mut saw_parent = false;
        tables.read(&mut |view| {
            for (enc, (old, new)) in keys_map.drain() {
                interrupt.tick()?;
                let vals = (old.iter().zip(&ref_cols))
                    .map(|(v, &c)| v.cast_to(&parent.columns[c].data_type))
                    .collect::<SqlResult<Row>>()?;
                match find_key(view, parent, (&ref_cols, &vals), &mut odd, interrupt)? {
                    Some(found) => {
                        saw_parent = true;
                        effects
                            .parents
                            .extend(Some(found).filter(|k| !k.is_empty()));
                    }
                    None => {
                        gone.insert(enc, (old, new));
                    }
                }
            }
            Ok(())
        })?;
        if saw_parent {
            effects.catalog.push(parent.catalog_key());
        }
        if gone.is_empty() {
            continue;
        }
        effects.catalog.push(parent.catalog_key());
        effects.catalog.push(child.catalog_key());
        if !effects.rekeyed.contains(&parent.id) {
            effects.rekeyed.push(parent.id);
        }
        effects.children.push(ChildRef {
            table_id: child.id,
            decoder: RowDecoder::new(child),
            columns: fk.columns.clone(),
            keys: gone.keys().cloned().collect(),
        });
        if let Some((child_rk, _, enc)) =
            referencing_rows(tables, child, &fk.columns, &gone, true)?.first()
        {
            let err = still_referenced(
                (parent, ref_cols.as_slice()),
                &gone[enc].0,
                child,
                fk,
                ForeignKeyAction::NoAction,
            );
            return Ok(DeferredFkOutcome::Violated {
                wait_row_key: Some(child_rk.clone()),
                error: err,
            });
        }
    }
    Ok(DeferredFkOutcome::Ok)
}
