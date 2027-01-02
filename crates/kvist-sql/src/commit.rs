//! Optimistic commit checks shared by autocommit statements and explicit transactions.
//!
//! A statement reads one snapshot and produces a `WriteBatch`. Before the batch lands on a newer
//! branch head, [`WriteSet::still_valid`] checks that nothing it depends on has changed.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::mem::size_of;
use std::ops::Bound;
use std::sync::Arc;

use kvist_store::{
    DiffEntry, DiffRange, KvOp, KvistStore, ReadSnapshot, SequenceState, TableLockMode, WriteBatch,
    next_prefix,
};

use crate::catalog::{
    DbScopedView, KvView, PREFIX_CAT_COMPOSITE, PREFIX_CAT_DOMAIN, PREFIX_CAT_FUNCTION,
    PREFIX_CAT_SEQ, PREFIX_CAT_TABLE, PREFIX_CAT_VIEW, PREFIX_ROW, PREFIX_VEC, RowDecoder,
    TableSchema, decode_u64, encode_row_key, encode_u64, is_counter_key, list_functions,
    list_views, row_key_table_id, strip_db_namespace, to_json, type_name_in,
};
use crate::entry_search::{Ids, Names, read_tables_where};
use crate::error::{SqlError, SqlResult};
use crate::interrupt::{Interrupt, Locker};
use crate::memory::MemoryReservation;
use crate::multimodal::update_fts_stats;
use crate::old_keys::OddKeys;
use crate::types::Value;

/// Row locks only avoid needless retries and aborts; correctness comes from `still_valid`.
/// Writes of more rows than this take no locks, but still wait for the locks of others.
pub(crate) const MAX_LOCKS: usize = 1_000;

/// Maximum concurrently inserted survivor keys hole-punched under the branch commit lock.
/// Beyond this cap, autocommit `DELETE FROM t` aborts and retries once on the per-key path, and
/// explicit transactions expand the affected `DeleteRange` into per-key `KvOp::Delete` ops from
/// their snapshot so commit-lock work and memory stay bounded and survivors remain untouched.
pub(crate) const MAX_HOLE_PUNCH_SURVIVORS: usize = 64;

/// Result of validating a [`WriteSet`] against the latest branch head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ValidCheck {
    Valid,
    Conflict,
    TooManySurvivors,
}

/// Concurrently inserted keys inside `preserve_concurrent_inserts` `DeleteRange`s discovered
/// during [`WriteSet::still_valid_collecting`].
#[derive(Default)]
pub(crate) struct RangeSurvivors {
    /// Up to `max_hole_punch_survivors()` survivor keys to skip around with split `DeleteRange`s.
    pub keys: Vec<Vec<u8>>,
    /// Half-open `[start, end)` ranges that exceeded the hole-punch cap and must be expanded into
    /// per-key `KvOp::Delete` ops from the covering `WriteSet` snapshots instead.
    pub expand_ranges: Vec<(Vec<u8>, Vec<u8>)>,
}

impl RangeSurvivors {
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.expand_ranges.is_empty()
    }
}

#[cfg(test)]
thread_local! {
    /// Makes `WriteSet::net_changes` do nothing, to compare the results.
    pub(crate) static KEEP_WHOLE_BATCHES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Disables bulk `WriteSet`/`net_changes` skips to test parity with the old path.
    pub(crate) static FORCE_FULL_COMMIT_CHECKS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Lowers `MAX_HOLE_PUNCH_SURVIVORS` in tests to exercise the per-key fallback cleanly.
    pub(crate) static MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

fn max_hole_punch_survivors() -> usize {
    #[cfg(test)]
    if let Some(cap) = MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.get() {
        return cap;
    }
    MAX_HOLE_PUNCH_SURVIVORS
}

pub(crate) fn force_full_commit_checks() -> bool {
    #[cfg(test)]
    {
        FORCE_FULL_COMMIT_CHECKS.get()
    }
    #[cfg(not(test))]
    {
        false
    }
}

/// A lock on a row or table, which ends when the last copy of this is dropped.
pub(crate) type Guard = Arc<dyn Send + Sync>;

/// Before the id of a table and a mode: the key of a lock on a table.
const TABLE_LOCK: &[u8] = b"\x01lock/table/";

/// The key of a lock on a table for [`LockSet`]. The table itself is all but the last byte.
pub(crate) fn table_lock_key(db_prefix: &[u8], table_id: u32, mode: TableLockMode) -> Vec<u8> {
    [
        db_prefix,
        TABLE_LOCK,
        &table_id.to_be_bytes(),
        &[mode as u8],
    ]
    .concat()
}

/// The table ID encoded in a key made by [`table_lock_key`] (with or without the trailing mode byte).
pub(crate) fn table_lock_table_id(key: &[u8]) -> Option<u32> {
    let suffix = strip_db_namespace(key).strip_prefix(TABLE_LOCK)?;
    if suffix.len() < 4 {
        return None;
    }
    Some(u32::from_be_bytes(suffix[..4].try_into().ok()?))
}

/// The mode of a key made by [`table_lock_key`], or `None` for a row lock key.
#[cfg(test)]
pub(crate) fn table_lock_mode(key: &[u8]) -> Option<TableLockMode> {
    let suffix = strip_db_namespace(key).strip_prefix(TABLE_LOCK)?;
    TableLockMode::from_u8(*suffix.last()?)
}

/// Held locks. After a call to [`LockSet::mark`], it also remembers the order of new ones.
#[derive(Default)]
pub(crate) struct LockSet {
    /// Shared if functions run in a fork of the session.
    guards: BTreeMap<Vec<u8>, Guard>,
    /// Keys locked since the first mark, oldest first. `None` without marks.
    log: Option<Vec<Vec<u8>>>,
}

impl LockSet {
    pub fn is_empty(&self) -> bool {
        self.guards.is_empty()
    }

    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.guards.contains_key(key)
    }

    pub fn insert(&mut self, key: Vec<u8>, guard: Guard) {
        if let Some(log) = &mut self.log
            && !self.guards.contains_key(&key)
        {
            log.push(key.clone());
        }
        self.guards.insert(key, guard);
    }

    pub fn extend(&mut self, other: LockSet) {
        for (key, guard) in other.guards {
            self.insert(key, guard);
        }
    }

    /// Leaves the order of those that are known already.
    pub fn extend_new(&mut self, other: LockSet) {
        for (key, guard) in other.guards {
            if !self.guards.contains_key(&key) {
                self.insert(key, guard);
            }
        }
    }

    /// The same locks for a fork of the session. They are released when nobody has them any more.
    pub fn share(&self) -> Self {
        Self {
            guards: self.guards.clone(),
            log: None,
        }
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<Guard> {
        self.guards.remove(key)
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// Release the locks on rows, but not those on tables.
    pub fn clear_rows(&mut self) {
        self.guards
            .retain(|key, _| strip_db_namespace(key).starts_with(TABLE_LOCK));
    }

    /// A position for [`LockSet::release_since`].
    pub fn mark(&mut self) -> usize {
        self.log.get_or_insert_default().len()
    }

    /// Release every lock taken after `mark`, which stays valid.
    pub fn release_since(&mut self, mark: usize) {
        for key in self.log.iter_mut().flat_map(|log| log.drain(mark..)) {
            self.guards.remove(&key);
        }
    }

    /// No mark is needed any more.
    pub fn forget_marks(&mut self) {
        self.log = None;
    }

    #[cfg(test)]
    pub fn guards(&mut self) -> &mut BTreeMap<Vec<u8>, Guard> {
        &mut self.guards
    }

    #[cfg(test)]
    pub fn log_len(&self) -> Option<usize> {
        self.log.as_ref().map(Vec::len)
    }
}

/// What a statement relied on besides the keys it writes. Keys are relative to its database.
#[derive(Default)]
pub(crate) struct Effects {
    /// Catalog entries (mostly table schemas) used to produce the written rows.
    pub catalog: Vec<Vec<u8>>,
    /// `unique index | value` prefixes for which no other entry may appear.
    pub unique: Vec<Vec<u8>>,
    /// The same for deferrable constraints: others that are there already may stay for now.
    pub deferrable: Vec<Vec<u8>>,
    /// Keys of rows that were left alone because of what is in them.
    pub locked: Vec<Vec<u8>>,
    /// Ids of tables that were read completely (DDL): none of their rows may change.
    pub scanned: Vec<u32>,
    /// Row key or `unique index | value` prefixes of referenced rows, which must keep existing.
    pub parents: Vec<Vec<u8>>,
    /// Foreign keys to rows that are being deleted or re-keyed: no new references may appear.
    pub children: Vec<ChildRef>,
    /// Empty child tables referencing a bulk-deleted parent: no non-NULL FK row may appear.
    pub empty_children: Vec<EmptyChildRef>,
    /// Ids of tables that lost keys: no new foreign keys may reference them.
    pub rekeyed: Vec<u32>,
    /// Schemas and names of tables, views and sequences that were dropped or changed. Nobody else may
    /// have made a view that reads them, or a function on their rows.
    pub unread: Vec<(String, String)>,
    /// A type was dropped or changed. Nobody else may have changed the definition of something that
    /// could use it.
    pub changes_type: bool,
    /// All rows are new, so every write changes something.
    pub only_new_rows: bool,
    /// Every op in the batch is a distinct key that actually changes `base`, so `net_changes` can
    /// be skipped when committing this batch alone.
    pub all_changes_distinct: bool,
    /// Concurrent `INSERT`s (`DiffEntry::Added`) inside this statement's `DeleteRange`s survive
    /// instead of conflicting (`DELETE FROM t` semantics, unlike `TRUNCATE`).
    pub preserve_concurrent_inserts: bool,
    /// Where the tables have keys of older versions. Not an effect, but known for as long.
    pub old_keys: OddKeys,
}

impl Effects {
    /// Effects of a statement that drops or changes an enum or a composite type.
    pub fn changing_type() -> Self {
        Self {
            changes_type: true,
            ..Self::default()
        }
    }

    /// Effects of a statement that writes rows of `schema`.
    pub fn on(schema: &TableSchema) -> Self {
        Self {
            catalog: vec![schema.catalog_key()],
            ..Self::default()
        }
    }

    /// Effects of a statement that changes `schema` itself.
    pub fn redefining(schema: &TableSchema) -> Self {
        Self {
            scanned: vec![schema.id],
            ..Self::default()
        }
    }
}

/// Rows of table `table_id` whose `columns` hold one of `keys` (see [`ChildRef::matches`]).
pub(crate) struct ChildRef {
    pub table_id: u32,
    pub decoder: RowDecoder,
    pub columns: Vec<usize>,
    pub keys: HashSet<Vec<u8>>,
}

impl ChildRef {
    pub(crate) fn matches(&self, row: &[Value]) -> bool {
        let vals: Vec<Value> = (self.columns.iter())
            .map(|&c| row.get(c).cloned().unwrap_or(Value::Null))
            .collect();
        self.keys.contains(&encode_row_key(0, &vals))
    }
}

/// Child table referencing a bulk-deleted parent that was empty at snapshot time: a concurrent
/// child row conflicts only if its non-NULL FK values reference a parent row that existed in
/// the `DELETE`'s snapshot (`base`). Concurrently inserted parent+child pairs survive cleanly.
pub(crate) struct EmptyChildRef {
    pub table_id: u32,
    pub decoder: RowDecoder,
    pub columns: Vec<usize>,
    pub parent: Arc<TableSchema>,
    pub ref_columns: Vec<usize>,
}

impl EmptyChildRef {
    pub(crate) fn conflicts_with_base(
        &self,
        base: &ReadSnapshot,
        db_prefix: &[u8],
        row: &[Value],
    ) -> SqlResult<bool> {
        if self.columns.is_empty() {
            return Ok(false);
        }
        let mut vals = Vec::with_capacity(self.columns.len());
        for &c in &self.columns {
            let v = row.get(c).cloned().unwrap_or(Value::Null);
            if v.is_null() {
                return Ok(false);
            }
            vals.push(v);
        }
        let cast = vals
            .iter()
            .zip(&self.ref_columns)
            .map(|(v, &c)| v.cast_to(&self.parent.columns[c].data_type))
            .collect::<SqlResult<Vec<Value>>>()?;
        if vals != cast {
            return Ok(false);
        }
        let Some(prefix) =
            crate::foreign_keys::lookup_prefix(&self.parent, &self.ref_columns, &cast)
        else {
            return Ok(true);
        };
        let phys = [db_prefix, prefix.as_slice()].concat();
        let found = if prefix.first() == Some(&PREFIX_ROW) {
            base.contains_key(&phys)?
        } else {
            crate::foreign_keys::snap_has_prefix(base, &phys)?
        };
        if found {
            return Ok(true);
        }
        let view = DbScopedView {
            inner: base,
            prefix: db_prefix,
        };
        let mut odd = OddKeys::default();
        Ok(crate::foreign_keys::find_odd_key(
            &view,
            &self.parent,
            (&self.ref_columns, &cast),
            &prefix,
            &mut odd,
        )?
        .is_some())
    }
}

/// Everything one statement wrote, with the snapshot it was computed from.
pub(crate) struct WriteSet {
    snapshot: Arc<ReadSnapshot>,
    /// Catalog version of `snapshot`.
    cat_ver: u64,
    /// Key prefix of the database. The keys below include it.
    db_prefix: Vec<u8>,
    keys: BTreeSet<Vec<u8>>,
    unique: BTreeSet<Vec<u8>>,
    deferrable: BTreeSet<Vec<u8>>,
    /// They are not written, but may not change either.
    locked: BTreeSet<Vec<u8>>,
    scanned: Vec<u32>,
    parents: BTreeSet<Vec<u8>>,
    children: Vec<ChildRef>,
    empty_children: Vec<EmptyChildRef>,
    rekeyed: Vec<u32>,
    unread: Vec<(String, String)>,
    changes_type: bool,
    only_new_rows: bool,
    /// True when `keys` omitted row keys of `scanned` tables because there were > `2 * MAX_LOCKS`
    /// of them (guaranteeing > `MAX_LOCKS` distinct keys, so `is_bulk()` already holds).
    scanned_bulk_rows: bool,
    /// Half-open `[start, end)` ranges deleted by `KvOp::DeleteRange` in this statement.
    deleted_ranges: Vec<(Vec<u8>, Vec<u8>)>,
    all_changes_distinct: bool,
    preserve_concurrent_inserts: bool,
}

impl WriteSet {
    /// `batch` holds complete keys, that is including `db_prefix`.
    pub fn new(
        (snapshot, cat_ver): (Arc<ReadSnapshot>, u64),
        db_prefix: &[u8],
        batch: &WriteBatch,
        effects: Effects,
    ) -> Self {
        let scope = |keys: Vec<Vec<u8>>| -> BTreeSet<Vec<u8>> {
            (keys.into_iter())
                .map(|k| [db_prefix, k.as_slice()].concat())
                .collect()
        };
        let force_full = force_full_commit_checks();
        let mut deleted_ranges: Vec<(Vec<u8>, Vec<u8>)> = batch
            .ops()
            .iter()
            .filter_map(|op| match op {
                KvOp::DeleteRange { start, end } if start < end => {
                    Some((start.clone(), end.clone()))
                }
                _ => None,
            })
            .collect();
        deleted_ranges.sort_by(|a, b| a.0.cmp(&b.0));
        deleted_ranges.dedup_by(|next, last| {
            let overlaps = next.0 <= last.1;
            if overlaps && next.1 > last.1 {
                last.1 = std::mem::take(&mut next.1);
            }
            overlaps
        });
        let scanned_row_ops =
            if !force_full && !effects.scanned.is_empty() && batch.len() > 2 * MAX_LOCKS {
                batch
                    .ops()
                    .iter()
                    .filter(|op| {
                        let k = match op {
                            KvOp::Put { key, .. } | KvOp::Delete { key } => strip_db_namespace(key),
                            KvOp::DeleteRange { .. } => return false,
                        };
                        k.first() == Some(&PREFIX_ROW)
                            && row_key_table_id(k).is_some_and(|id| effects.scanned.contains(&id))
                    })
                    .count()
            } else {
                0
            };
        let scanned_bulk_rows = scanned_row_ops > 2 * MAX_LOCKS;
        // B-Tree, full-text and GIN entries embed their row key, so checking the row is enough.
        // HNSW nodes and catalog entries are shared between rows.
        // Row keys of `scanned` tables are already checked as a whole by `still_valid` and
        // `locked_by_others`, so omitting them when > 2 * MAX_LOCKS skips a million-key BTreeSet.
        let keys = batch
            .ops()
            .iter()
            .filter_map(|op| match op {
                KvOp::Put { key, .. } | KvOp::Delete { key } => Some(key),
                KvOp::DeleteRange { .. } => None,
            })
            .filter(|k| {
                let k = strip_db_namespace(k);
                match k.first() {
                    Some(&PREFIX_ROW) if scanned_bulk_rows => {
                        row_key_table_id(k).is_none_or(|id| !effects.scanned.contains(&id))
                    }
                    Some(&(0x01 | PREFIX_ROW | PREFIX_VEC)) => !is_counter_key(k),
                    _ => false,
                }
            })
            .cloned()
            .collect();
        Self {
            snapshot,
            cat_ver,
            db_prefix: db_prefix.to_vec(),
            keys,
            unique: scope(effects.unique),
            deferrable: scope(effects.deferrable),
            locked: scope(effects.locked),
            scanned: effects.scanned,
            parents: scope(effects.parents),
            children: effects.children,
            empty_children: effects.empty_children,
            rekeyed: effects.rekeyed,
            unread: effects.unread,
            changes_type: effects.changes_type,
            only_new_rows: effects.only_new_rows,
            scanned_bulk_rows,
            deleted_ranges,
            all_changes_distinct: effects.all_changes_distinct && !force_full,
            preserve_concurrent_inserts: effects.preserve_concurrent_inserts,
        }
    }

    /// Rows that were locked but not written: they must not change either.
    pub fn locked_rows(snapshot: Arc<ReadSnapshot>, keys: BTreeSet<Vec<u8>>) -> Self {
        Self {
            snapshot,
            cat_ver: 0,
            db_prefix: Vec::new(),
            keys,
            unique: BTreeSet::new(),
            deferrable: BTreeSet::new(),
            locked: BTreeSet::new(),
            scanned: Vec::new(),
            parents: BTreeSet::new(),
            children: Vec::new(),
            empty_children: Vec::new(),
            rekeyed: Vec::new(),
            unread: Vec::new(),
            changes_type: false,
            only_new_rows: true,
            scanned_bulk_rows: false,
            deleted_ranges: Vec::new(),
            all_changes_distinct: false,
            preserve_concurrent_inserts: false,
        }
    }

    /// The part of `batch` that changes something. The keys of the rest stay in this write set:
    /// they must not have changed on the branch either. (Index entries follow from their row.)
    pub fn net_changes(&self, batch: WriteBatch, interrupt: &Interrupt) -> SqlResult<WriteBatch> {
        #[cfg(test)]
        if KEEP_WHOLE_BATCHES.get() {
            return Ok(batch);
        }
        batch.net_changes_with(
            &self.snapshot,
            |key| {
                interrupt.tick()?;
                // Any write of a catalog key tells other sessions to look at the schema again. (Counters
                // are catalog keys too. They are never checked, but merged.)
                let is_catalog = strip_db_namespace(key).first() == Some(&0x01);
                Ok(!self.only_new_rows && !is_catalog)
            },
            row_bytes_equal,
        )
    }

    pub fn has_only_new_rows(&self) -> bool {
        self.only_new_rows
    }

    pub fn skips_net_changes(&self) -> bool {
        self.all_changes_distinct
    }

    pub fn preserves_concurrent_inserts(&self) -> bool {
        self.preserve_concurrent_inserts
    }

    pub fn snapshot(&self) -> &Arc<ReadSnapshot> {
        &self.snapshot
    }

    pub fn deleted_ranges(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.deleted_ranges
    }

    pub fn deleted_ranges_contain(&self, key: &[u8]) -> bool {
        ranges_contain(&self.deleted_ranges, key)
    }

    pub fn has_same_base(&self, other: &Self) -> bool {
        self.snapshot.commit_id() == other.snapshot.commit_id()
    }

    /// Lock everything this write set touches, in key order. Locks already in `held` are kept.
    pub fn lock(&self, locker: &Locker<'_>, held: &mut LockSet) -> SqlResult<()> {
        let keys = match self.is_bulk() {
            true => self.locked_by_others(locker),
            false => self.lock_keys(),
        };
        for key in keys {
            if !held.contains_key(&key) {
                let guard = locker.lock(&key)?;
                held.insert(key, guard);
            }
        }
        Ok(())
    }

    /// The rows that this changes, and that others may find. None if that takes no locks.
    pub fn changed_rows(&self) -> impl Iterator<Item = &Vec<u8>> {
        let is_row = |key: &&Vec<u8>| key.get(self.db_prefix.len()) == Some(&PREFIX_ROW);
        let has_any = !self.only_new_rows && !self.is_bulk();
        (self.keys.iter()).filter(move |key| has_any && is_row(key))
    }

    pub fn is_locked_by(&self, held: &LockSet) -> bool {
        !self.is_bulk() && self.lock_keys().iter().all(|k| held.contains_key(k))
    }

    pub fn is_bulk(&self) -> bool {
        self.scanned_bulk_rows
            || !self.deleted_ranges.is_empty()
            || self.keys.len() + self.unique.len() + self.deferrable.len() + self.locked.len()
                > MAX_LOCKS
    }

    /// Must a bulk write wait, because someone locked one of its rows since `lock`?
    pub fn is_blocked(&self, locker: &Locker<'_>) -> bool {
        self.is_bulk() && !self.locked_by_others(locker).is_empty()
    }

    fn locked_by_others(&self, locker: &Locker<'_>) -> BTreeSet<Vec<u8>> {
        let locked = locker
            .store
            .rows_locked_by_others(locker.branch_id, locker.owner);
        (locked.into_iter())
            .filter(|k| {
                (self.scanned_bulk_rows
                    && k.strip_prefix(self.db_prefix.as_slice())
                        .and_then(row_key_table_id)
                        .is_some_and(|id| self.scanned.contains(&id)))
                    || (ranges_contain(&self.deleted_ranges, k)
                        && match strip_db_namespace(k).first() {
                            Some(&(0x01 | PREFIX_ROW)) => {
                                self.snapshot.contains_key(k).unwrap_or(false)
                            }
                            Some(&PREFIX_VEC) => exists(&self.snapshot, k).unwrap_or(false),
                            _ => false,
                        })
                    || [&self.keys, &self.unique, &self.deferrable, &self.locked]
                        .iter()
                        .any(|set| set.contains(k))
            })
            .collect()
    }

    fn lock_keys(&self) -> BTreeSet<Vec<u8>> {
        self.keys
            .iter()
            // One lock per HNSW index: every insert rewrites shared graph nodes.
            .map(|k| match k.get(self.db_prefix.len()) {
                Some(&PREFIX_VEC) => k[..k.len().min(self.db_prefix.len() + 9)].to_vec(),
                _ => k.clone(),
            })
            .chain(self.unique.iter().cloned())
            .chain(self.deferrable.iter().cloned())
            .chain(self.locked.iter().cloned())
            .collect()
    }

    /// Would `ops` on top of `head` leave two rows with the same key in a deferrable constraint? The
    /// constraint was checked, but a row that was gone then could be back.
    pub fn leaves_duplicates(sets: &[Self], head: &ReadSnapshot, ops: &[KvOp]) -> SqlResult<bool> {
        let mut prefixes = sets.iter().flat_map(|ws| &ws.deferrable).peekable();
        if prefixes.peek().is_none() {
            return Ok(false);
        }
        let mut points: BTreeMap<&[u8], bool> = BTreeMap::new();
        let mut ranges: Vec<(&[u8], &[u8])> = Vec::new();
        for op in ops {
            match op {
                KvOp::Put { key, .. } => {
                    points.insert(key.as_slice(), true);
                }
                KvOp::Delete { key } => {
                    points.insert(key.as_slice(), false);
                }
                KvOp::DeleteRange { start, end } if start < end => {
                    let gone: Vec<&[u8]> = points
                        .range(start.as_slice()..end.as_slice())
                        .map(|(&k, _)| k)
                        .collect();
                    for k in gone {
                        points.remove(k);
                    }
                    ranges.push((start.as_slice(), end.as_slice()));
                }
                KvOp::DeleteRange { .. } => {}
            }
        }
        ranges.sort_by(|a, b| a.0.cmp(b.0));
        ranges.dedup_by(|next, last| {
            let overlaps = next.0 <= last.1;
            if overlaps && next.1 > last.1 {
                last.1 = next.1;
            }
            overlaps
        });
        for prefix in prefixes {
            let from = (Bound::Included(&prefix[..]), Bound::Unbounded);
            let written = (points.range::<[u8], _>(from))
                .take_while(|(key, _)| key.starts_with(prefix))
                .filter(|(_, is_put)| **is_put);
            let others = head.scan_prefix(prefix)?;
            let kept = others.iter().filter(|(key, _)| {
                let k = key.as_slice();
                !points.contains_key(k) && !slice_ranges_contain(&ranges, k)
            });
            if written.count() + kept.count() > 1 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Would the statement have produced the same writes on `head`, with catalog version `cat_ver`?
    pub fn still_valid(
        &self,
        store: &KvistStore,
        head: &ReadSnapshot,
        cat_ver: u64,
        interrupt: &Interrupt,
    ) -> SqlResult<bool> {
        let mut ignored = RangeSurvivors::default();
        Ok(
            self.still_valid_collecting(store, head, cat_ver, interrupt, true, &mut ignored)?
                == ValidCheck::Valid,
        )
    }

    /// Like [`Self::still_valid`], streaming differences via `for_each_difference` without reading
    /// overflow values. Collects up to `MAX_HOLE_PUNCH_SURVIVORS` concurrently inserted keys inside
    /// `preserve_concurrent_inserts` `DeleteRange`s. Past the cap:
    /// - When `allow_expand` is `false` (autocommit), stops immediately with
    ///   [`ValidCheck::TooManySurvivors`] so the caller retries once on the per-key path.
    /// - When `allow_expand` is `true` (explicit transaction commit), marks the range in
    ///   `survivors.expand_ranges` and keeps scanning with zero per-survivor allocation to confirm
    ///   there are no concurrent `Modified`/`Removed` conflicts.
    pub fn still_valid_collecting(
        &self,
        store: &KvistStore,
        head: &ReadSnapshot,
        cat_ver: u64,
        interrupt: &Interrupt,
        allow_expand: bool,
        survivors: &mut RangeSurvivors,
    ) -> SqlResult<ValidCheck> {
        let base = &*self.snapshot;
        if base.commit_id() == head.commit_id() {
            return Ok(ValidCheck::Valid);
        }
        for key in self.keys.iter().chain(&self.locked) {
            let same = match (base.get(key)?, head.get(key)?) {
                (None, None) => true,
                (Some(a), Some(b)) => row_bytes_equal(key, &a, &b),
                _ => false,
            };
            if !same {
                return Ok(ValidCheck::Conflict);
            }
        }
        for prefix in &self.unique {
            if base.scan_prefix(prefix)? != head.scan_prefix(prefix)? {
                return Ok(ValidCheck::Conflict);
            }
        }
        for prefix in &self.deferrable {
            // Those that were there may be gone. `leaves_duplicates` looks at the rest.
            let known = base.scan_prefix(prefix)?;
            if !(head.scan_prefix(prefix)?.iter()).all(|entry| known.contains(entry)) {
                return Ok(ValidCheck::Conflict);
            }
        }
        for prefix in &self.parents {
            // A parent inserted by this very transaction is on neither side.
            if exists(base, prefix)? && !exists(head, prefix)? {
                return Ok(ValidCheck::Conflict);
            }
        }
        if !self.rekeyed.is_empty() && self.cat_ver != cat_ver && self.has_new_foreign_key(head)? {
            return Ok(ValidCheck::Conflict);
        }
        if !self.unread.is_empty() && self.cat_ver != cat_ver && self.has_new_reader(head)? {
            return Ok(ValidCheck::Conflict);
        }
        if self.changes_type && self.cat_ver != cat_ver {
            for prefix in [
                PREFIX_CAT_TABLE,
                PREFIX_CAT_VIEW,
                PREFIX_CAT_FUNCTION,
                PREFIX_CAT_COMPOSITE,
                PREFIX_CAT_DOMAIN,
            ] {
                let prefix = [&self.db_prefix, prefix].concat();
                if base.scan_prefix(&prefix)? != head.scan_prefix(&prefix)? {
                    return Ok(ValidCheck::Conflict);
                }
            }
        }
        if self.scanned.is_empty()
            && self.children.is_empty()
            && self.empty_children.is_empty()
            && self.deleted_ranges.is_empty()
        {
            return Ok(ValidCheck::Valid);
        }
        let max_survivors = max_hole_punch_survivors();
        // When only `deleted_ranges` need diffing, stream only those ranges in O(height) memory
        // without reading overflow values so concurrent writes to unrelated tables are skipped.
        if self.scanned.is_empty() && self.children.is_empty() && self.empty_children.is_empty() {
            for (start, end) in &self.deleted_ranges {
                let range = DiffRange {
                    start: Some(start.as_slice()),
                    end: Some(end.as_slice()),
                };
                let mut outcome = ValidCheck::Valid;
                let mut count = 0usize;
                let mut overflowed = false;
                let mut seen = 0usize;
                store.for_each_difference::<SqlError>(base, head, range, |d| {
                    seen += 1;
                    if seen.is_multiple_of(1024) {
                        interrupt.tick()?;
                    }
                    if !self.preserve_concurrent_inserts || d.old.is_some() {
                        outcome = ValidCheck::Conflict;
                        return Ok(false);
                    }
                    if !overflowed {
                        if count >= max_survivors || survivors.keys.len() >= max_survivors {
                            if !allow_expand {
                                outcome = ValidCheck::TooManySurvivors;
                                return Ok(false);
                            }
                            overflowed = true;
                            survivors.expand_ranges.push((start.clone(), end.clone()));
                        } else {
                            count += 1;
                            survivors.keys.push(d.key.to_vec());
                        }
                    }
                    Ok(true)
                })?;
                if outcome != ValidCheck::Valid {
                    return Ok(outcome);
                }
            }
            return Ok(ValidCheck::Valid);
        }
        let mut range_counts = vec![0usize; self.deleted_ranges.len()];
        let mut range_overflow = vec![false; self.deleted_ranges.len()];
        let mut outcome = ValidCheck::Valid;
        let mut seen = 0usize;
        store.for_each_difference::<SqlError>(base, head, DiffRange::default(), |d| {
            seen += 1;
            if seen.is_multiple_of(1024) {
                interrupt.tick()?;
            }
            if let Some(ri) = ranges_find(&self.deleted_ranges, d.key) {
                if !self.preserve_concurrent_inserts || d.old.is_some() {
                    outcome = ValidCheck::Conflict;
                    return Ok(false);
                }
                if !range_overflow[ri] {
                    if range_counts[ri] >= max_survivors || survivors.keys.len() >= max_survivors {
                        if !allow_expand {
                            outcome = ValidCheck::TooManySurvivors;
                            return Ok(false);
                        }
                        range_overflow[ri] = true;
                        let (s, e) = &self.deleted_ranges[ri];
                        survivors.expand_ranges.push((s.clone(), e.clone()));
                    } else {
                        range_counts[ri] += 1;
                        survivors.keys.push(d.key.to_vec());
                    }
                }
            }
            let key = d.key.strip_prefix(self.db_prefix.as_slice());
            let Some(tid) = key.and_then(row_key_table_id) else {
                return Ok(true);
            };
            if self.scanned.contains(&tid) {
                if let (Some(old), Some(new)) = (d.old, d.new)
                    && old.len().abs_diff(new.len()) <= 4
                    && crate::types::row_payloads_equal(&old.read()?, &new.read()?)
                {
                    return Ok(true);
                }
                outcome = ValidCheck::Conflict;
                return Ok(false);
            }
            let Some(new) = d.new else {
                return Ok(true);
            };
            let mut refs = self
                .children
                .iter()
                .filter(|c| c.table_id == tid)
                .peekable();
            let mut empty_refs = self
                .empty_children
                .iter()
                .filter(|c| c.table_id == tid)
                .peekable();
            if refs.peek().is_none() && empty_refs.peek().is_none() {
                return Ok(true);
            }
            let raw = new.read()?;
            if let Some(first) = refs.peek() {
                let row = first.decoder.decode(&raw)?;
                if refs.any(|c| c.matches(&row)) {
                    outcome = ValidCheck::Conflict;
                    return Ok(false);
                }
            }
            if let Some(first) = empty_refs.peek() {
                let row = first.decoder.decode(&raw)?;
                for c in empty_refs {
                    if c.conflicts_with_base(base, &self.db_prefix, &row)? {
                        outcome = ValidCheck::Conflict;
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        })?;
        Ok(outcome)
    }
}

impl WriteSet {
    /// Does `head` have foreign keys to `rekeyed` tables that the snapshot lacks?
    fn has_new_foreign_key(&self, head: &ReadSnapshot) -> SqlResult<bool> {
        let keys_in = |snap: &ReadSnapshot| -> SqlResult<HashSet<String>> {
            let entries = DbScopedView {
                inner: snap,
                prefix: &self.db_prefix,
            }
            .kv_scan_prefix(PREFIX_CAT_TABLE)?;
            let ids = Ids {
                field: "\"id\":",
                ids: &self.rekeyed.iter().copied().collect(),
            };
            let mut parents = read_tables_where(&entries, |raw| ids.are_in(raw))?;
            parents.retain(|t| self.rekeyed.contains(&t.id));
            let names = Names::of_parents(parents.iter().map(|t| t.name.as_str()))?;
            let children = read_tables_where(&entries, |raw| names.are_in(raw))?;
            Ok((parents.iter())
                .flat_map(|p| {
                    children.iter().flat_map(move |t| {
                        (t.foreign_keys.iter())
                            .filter(move |fk| fk.references(p))
                            .map(move |fk| format!("{} {} {fk:?}", p.id, t.id))
                    })
                })
                .collect())
        };
        Ok(!keys_in(head)?.is_subset(&keys_in(&self.snapshot)?))
    }
}

impl WriteSet {
    /// Does a view or function in `head` use one of the `unread` relations, but not in the snapshot?
    fn has_new_reader(&self, head: &ReadSnapshot) -> SqlResult<bool> {
        let readers = |snap: &ReadSnapshot| -> SqlResult<HashSet<Vec<u8>>> {
            let snap = DbScopedView {
                inner: snap,
                prefix: &self.db_prefix,
            };
            let views = (list_views(&snap)?.into_iter())
                .filter(|v| {
                    (v.reads.iter().flatten())
                        .any(|r| self.unread.iter().any(|(schema, name)| r.is(schema, name)))
                })
                .map(|v| to_json(&v));
            let functions = (list_functions(&snap)?.into_iter())
                .filter(|f| {
                    f.types().filter_map(|ty| ty.name.as_ref()).any(|ty| {
                        (self.unread.iter()).any(|(schema, name)| {
                            type_name_in(schema, name).eq_ignore_ascii_case(ty)
                        })
                    })
                })
                .map(|f| to_json(&f));
            views.chain(functions).collect()
        };
        Ok(!readers(head)?.is_subset(&readers(&self.snapshot)?))
    }
}

fn exists(snap: &ReadSnapshot, prefix: &[u8]) -> SqlResult<bool> {
    let end = next_prefix(prefix);
    Ok(!snap
        .kv_range_limit(Some(prefix), end.as_deref(), Some(1))?
        .is_empty())
}

/// Combine totals that several writers change with the latest ones: never move a counter
/// backwards or a sequence to an older state, and count the documents of all writers in full-text
/// indexes.
pub(crate) fn merge_counters(head: &ReadSnapshot, ops: &mut Vec<KvOp>) -> SqlResult<()> {
    for op in ops.iter_mut() {
        if let KvOp::Put { key, value } = op
            && is_counter_key(strip_db_namespace(key))
            && let Some(cur) = head.get(key)?
        {
            if !strip_db_namespace(key).starts_with(PREFIX_CAT_SEQ) {
                *value = encode_u64(decode_u64(&cur).max(decode_u64(value)));
            } else if let (Some(own), Some(cur)) =
                (SequenceState::decode(value), SequenceState::decode(&cur))
            {
                *value = SequenceState::combine(own, cur).encode();
            }
        }
    }
    update_fts_stats(head, ops)
}

pub(crate) fn diff_key(d: &DiffEntry) -> &Vec<u8> {
    match d {
        DiffEntry::Added { key, .. }
        | DiffEntry::Removed { key, .. }
        | DiffEntry::Modified { key, .. } => key,
    }
}

/// Preserve concurrently inserted keys inside `DeleteRange` ops in `ops`:
/// - For ranges within `MAX_HOLE_PUNCH_SURVIVORS`, splits `DeleteRange` around each survivor key.
/// - For ranges that exceeded the cap (explicit transactions), expands those subranges into
///   per-key `KvOp::Delete` ops streamed from the covering `WriteSet` snapshots (leaving every
///   survivor untouched in storage, diff/merge views, read tracking, and live queries), tracking
///   memory in `mem`.
pub(crate) fn preserve_survivors(
    sets: &[WriteSet],
    survivors: &mut RangeSurvivors,
    ops: &mut Vec<KvOp>,
    interrupt: &Interrupt,
    mem: &mut MemoryReservation,
) -> SqlResult<()> {
    if survivors.is_empty() {
        return Ok(());
    }
    let mut expand = std::mem::take(&mut survivors.expand_ranges);
    merge_ranges(&mut expand);
    if !expand.is_empty() {
        let mut truncate_ranges: Vec<(Vec<u8>, Vec<u8>)> = sets
            .iter()
            .filter(|ws| !ws.preserve_concurrent_inserts)
            .flat_map(|ws| ws.deleted_ranges.iter().cloned())
            .collect();
        if !truncate_ranges.is_empty() {
            merge_ranges(&mut truncate_ranges);
            expand = subtract_ranges(&expand, &truncate_ranges);
        }
    }
    let mut keep = Vec::new();
    if !survivors.keys.is_empty() {
        let mut raw_keys = std::mem::take(&mut survivors.keys);
        if !expand.is_empty() {
            raw_keys.retain(|k| !ranges_contain(&expand, k));
        }
        raw_keys.sort();
        raw_keys.dedup();
        // Keep a key only if EVERY range-deleting WriteSet covering it allows concurrent inserts
        // AND did not already see the key in its own snapshot.
        keep.reserve(raw_keys.len());
        for key in raw_keys {
            let mut deleted_by_any = false;
            for ws in sets {
                if ws.deleted_ranges_contain(&key)
                    && (!ws.preserve_concurrent_inserts || ws.snapshot.contains_key(&key)?)
                {
                    deleted_by_any = true;
                    break;
                }
            }
            if !deleted_by_any {
                keep.push(key);
            }
        }
    }
    if expand.is_empty() && keep.is_empty() {
        return Ok(());
    }
    let old_ops = std::mem::take(ops);
    ops.reserve(old_ops.len() + keep.len());
    for op in old_ops {
        match op {
            KvOp::DeleteRange { start, end } if start < end => {
                if expand.is_empty() {
                    emit_hole_punched(start, end, &keep, ops);
                    continue;
                }
                let mut cursor = start;
                let mut idx = expand.partition_point(|(_, ee)| ee.as_slice() <= cursor.as_slice());
                while idx < expand.len() && expand[idx].0.as_slice() < end.as_slice() {
                    let (es, ee) = &expand[idx];
                    let ov_lo = if cursor.as_slice() < es.as_slice() {
                        emit_hole_punched(cursor, es.clone(), &keep, ops);
                        es.as_slice()
                    } else {
                        cursor.as_slice()
                    };
                    let ov_hi = end.as_slice().min(ee.as_slice());
                    if ov_lo < ov_hi {
                        expand_range_to_deletes(sets, ov_lo, ov_hi, ops, interrupt, mem)?;
                    }
                    cursor = ov_hi.to_vec();
                    if cursor >= end {
                        break;
                    }
                    idx += 1;
                }
                if cursor < end {
                    emit_hole_punched(cursor, end, &keep, ops);
                }
            }
            other => ops.push(other),
        }
    }
    Ok(())
}

fn emit_hole_punched(start: Vec<u8>, end: Vec<u8>, keep: &[Vec<u8>], ops: &mut Vec<KvOp>) {
    let lo = keep.partition_point(|k| k.as_slice() < start.as_slice());
    let hi = keep.partition_point(|k| k.as_slice() < end.as_slice());
    if lo == hi {
        ops.push(KvOp::DeleteRange { start, end });
        return;
    }
    let mut cursor = start;
    for k in &keep[lo..hi] {
        if cursor.as_slice() < k.as_slice() {
            ops.push(KvOp::DeleteRange {
                start: cursor,
                end: k.clone(),
            });
        }
        let mut next = Vec::with_capacity(k.len() + 1);
        next.extend_from_slice(k);
        next.push(0);
        cursor = next;
    }
    if cursor < end {
        ops.push(KvOp::DeleteRange { start: cursor, end });
    }
}

/// Expand `[start, end)` into per-key `KvOp::Delete` ops for every key that existed in any
/// covering `preserve_concurrent_inserts` `WriteSet`'s snapshot.
fn expand_range_to_deletes(
    sets: &[WriteSet],
    start: &[u8],
    end: &[u8],
    ops: &mut Vec<KvOp>,
    interrupt: &Interrupt,
    mem: &mut MemoryReservation,
) -> SqlResult<()> {
    let mut pieces: Vec<(&Arc<ReadSnapshot>, &[u8], &[u8])> = Vec::new();
    let mut distinct_cids = Vec::new();
    for ws in sets {
        if !ws.preserve_concurrent_inserts {
            continue;
        }
        let mut matched = false;
        let mut ri = ws
            .deleted_ranges
            .partition_point(|(_, de)| de.as_slice() <= start);
        while ri < ws.deleted_ranges.len() && ws.deleted_ranges[ri].0.as_slice() < end {
            let (ds, de) = &ws.deleted_ranges[ri];
            let lo = ds.as_slice().max(start);
            let hi = de.as_slice().min(end);
            if lo < hi {
                pieces.push((&ws.snapshot, lo, hi));
                matched = true;
            }
            ri += 1;
        }
        if matched {
            let cid = ws.snapshot.commit_id();
            if !distinct_cids.contains(&cid) {
                distinct_cids.push(cid);
            }
        }
    }
    if pieces.is_empty() {
        return Ok(());
    }
    let map_scan_err = |e: std::result::Result<kvist_store::StoreError, SqlError>| match e {
        Ok(store_err) => SqlError::from(store_err),
        Err(sql_err) => sql_err,
    };
    let mut seen = 0usize;
    if distinct_cids.len() == 1 && pieces.len() == 1 {
        let (snap, lo, hi) = pieces[0];
        snap.for_each_key_in_range((Some(lo), Some(hi)), |k| {
            seen += 1;
            if seen.is_multiple_of(1024) {
                interrupt.tick()?;
            }
            mem.try_grow_with(|| size_of::<KvOp>() + k.len() + 16)?;
            ops.push(KvOp::Delete { key: k.to_vec() });
            Ok(true)
        })
        .map_err(map_scan_err)?;
        return Ok(());
    }
    let mut keys: BTreeSet<Vec<u8>> = BTreeSet::new();
    let mut set_overhead = MemoryReservation::new();
    for (snap, lo, hi) in pieces {
        snap.for_each_key_in_range((Some(lo), Some(hi)), |k| {
            seen += 1;
            if seen.is_multiple_of(1024) {
                interrupt.tick()?;
            }
            if !keys.contains(k) {
                mem.try_grow_with(|| size_of::<KvOp>() + k.len() + 16)?;
                set_overhead.try_grow_with(|| size_of::<Vec<u8>>() + 32)?;
                keys.insert(k.to_vec());
            }
            Ok(true)
        })
        .map_err(map_scan_err)?;
    }
    ops.reserve(keys.len());
    for key in keys {
        ops.push(KvOp::Delete { key });
    }
    Ok(())
}

fn merge_ranges(ranges: &mut Vec<(Vec<u8>, Vec<u8>)>) {
    ranges.retain(|(s, e)| s < e);
    ranges.sort_by(|a, b| a.0.cmp(&b.0));
    ranges.dedup_by(|next, last| {
        let overlaps = next.0 <= last.1;
        if overlaps && next.1 > last.1 {
            last.1 = std::mem::take(&mut next.1);
        }
        overlaps
    });
}

fn subtract_ranges(
    ranges: &[(Vec<u8>, Vec<u8>)],
    cut: &[(Vec<u8>, Vec<u8>)],
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out = Vec::with_capacity(ranges.len());
    for (rs, re) in ranges {
        let mut cur = rs.as_slice();
        let mut ci = cut.partition_point(|(_, ce)| ce.as_slice() <= cur);
        while ci < cut.len() && cut[ci].0.as_slice() < re.as_slice() {
            let (cs, ce) = &cut[ci];
            if cur < cs.as_slice() {
                out.push((cur.to_vec(), cs.clone()));
            }
            if ce.as_slice() >= re.as_slice() {
                cur = re.as_slice();
                break;
            }
            cur = ce.as_slice();
            ci += 1;
        }
        if cur < re.as_slice() {
            out.push((cur.to_vec(), re.clone()));
        }
    }
    out
}

/// Binary search over sorted, merged half-open `[start, end)` ranges.
fn ranges_find(ranges: &[(Vec<u8>, Vec<u8>)], key: &[u8]) -> Option<usize> {
    let after = ranges.partition_point(|(s, _)| s.as_slice() <= key);
    if after > 0 && key < ranges[after - 1].1.as_slice() {
        Some(after - 1)
    } else {
        None
    }
}

/// Binary search over sorted, merged half-open `[start, end)` ranges.
fn ranges_contain(ranges: &[(Vec<u8>, Vec<u8>)], key: &[u8]) -> bool {
    ranges_find(ranges, key).is_some()
}

/// Binary search over sorted, merged borrowed half-open `[start, end)` ranges.
fn slice_ranges_contain(ranges: &[(&[u8], &[u8])], key: &[u8]) -> bool {
    let after = ranges.partition_point(|(s, _)| *s <= key);
    after > 0 && key < ranges[after - 1].1
}

/// Whether two stored values for `key` carry the same logical data, ignoring trailing `xmin`
/// metadata on row keys.
fn row_bytes_equal(key: &[u8], old: &[u8], new: &[u8]) -> bool {
    if old == new {
        return true;
    }
    if strip_db_namespace(key).first() != Some(&PREFIX_ROW) {
        return false;
    }
    crate::types::row_payloads_equal(old, new)
}
