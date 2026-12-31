//! In-memory reverse index over committed catalog entries (`PREFIX_CAT_TABLE` and
//! `PREFIX_CAT_SEQUENCE`) for O(1) DDL lookups on databases with thousands of tables.
//!
//! Each [`CatalogIndex`] is derived solely from an immutable committed catalog version and cached
//! in a small bounded LRU (sharing a single `Arc` across branches at the same commit). Open
//! transactions layer their own pending `tx.overlay` catalog writes on top via [`CatalogDelta`];
//! historical (`AS OF`), read-tracked, range-deleted, or offloaded paths bypass the index and fall
//! back to the full scan.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Mutex, PoisonError, Weak};

use kvist_store::{CommitId, KvOp};
use serde::Deserialize;

use crate::ast::Expr;
use crate::catalog::{
    KvView, PREFIX_CAT_SEQUENCE, PREFIX_CAT_TABLE, from_json, strip_db_namespace,
};
use crate::error::SqlResult;
use crate::executor::for_each_sequence_name;

/// Maximum distinct committed catalog snapshots retained across all stores and branches.
/// Bounds peak memory (~2 MB per 5,000-table database -> <= ~16 MB even with 1,000 diverged
/// branches). Branches sharing the same `(store_id, commit_id, db_prefix)` share one `Arc`.
const MAX_CACHED_INDEXES: usize = 8;

/// Maximum stale entries before pruning dead `Weak` aliases in `by_commit`.
const MAX_COMMIT_ALIASES: usize = 64;

#[cfg(test)]
thread_local! {
    /// Test oracle switch: forces all DDL catalog lookups onto the legacy full-prefix scan.
    pub(crate) static FORCE_FULL_CATALOG_SCAN: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
    /// Per-thread count of full `PREFIX_CAT_TABLE` / `PREFIX_CAT_SEQUENCE` scans in tests.
    pub(crate) static CAT_PREFIX_SCANS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

fn default_public_schema() -> String {
    "public".to_string()
}

#[derive(Deserialize)]
struct ColMeta {
    name: String,
    #[serde(default)]
    auto_increment: bool,
    #[serde(default)]
    default_expr: Option<Expr>,
}

#[derive(Deserialize)]
struct IdxMeta {
    name: String,
}

#[derive(Deserialize)]
struct FkMeta {
    #[serde(default = "default_public_schema")]
    ref_schema: String,
    ref_table: String,
}

#[derive(Deserialize)]
struct TableMeta {
    id: u32,
    #[serde(default = "default_public_schema")]
    schema: String,
    name: String,
    #[serde(default)]
    columns: Vec<ColMeta>,
    #[serde(default)]
    indexes: Vec<IdxMeta>,
    #[serde(default)]
    foreign_keys: Vec<FkMeta>,
    #[serde(default)]
    matview_query: Option<serde::de::IgnoredAny>,
}

#[derive(Deserialize)]
struct SeqMeta {
    #[serde(default)]
    owner: Option<(u32, serde::de::IgnoredAny)>,
}

/// Compact per-table metadata extracted from a `PREFIX_CAT_TABLE` value.
#[derive(Clone, Debug)]
pub(crate) struct TableEntry {
    pub(crate) id: u32,
    /// Lowercase schema name.
    pub(crate) schema: String,
    /// Lowercase index names on this table.
    pub(crate) indexes: Vec<String>,
    /// Lowercase implicit `SERIAL` sequence names (`{table}_{col}_seq`).
    pub(crate) implicit_seqs: Vec<String>,
    /// Lowercase `(ref_schema, ref_table)` pairs from foreign keys.
    pub(crate) fk_parents: Vec<(String, String)>,
    /// Exact qualified sequence names referenced in column `default_expr`s (matching
    /// `SequenceSchema::qualified_name()`).
    pub(crate) seq_defaults: Vec<String>,
    pub(crate) is_matview: bool,
}

impl TableEntry {
    pub(crate) fn from_raw(raw: &[u8]) -> SqlResult<Self> {
        let t: TableMeta = from_json(raw)?;
        let schema = t.schema.to_ascii_lowercase();
        let mut indexes = Vec::with_capacity(t.indexes.len());
        for idx in t.indexes {
            indexes.push(idx.name.to_ascii_lowercase());
        }
        let mut implicit_seqs = Vec::new();
        let mut seq_defaults = Vec::new();
        for mut col in t.columns {
            if col.auto_increment {
                implicit_seqs.push(format!("{}_{}_seq", t.name, col.name).to_ascii_lowercase());
            }
            if let Some(expr) = &mut col.default_expr {
                for_each_sequence_name(expr, &mut |name| {
                    seq_defaults.push(name.clone());
                });
            }
        }
        let mut fk_parents = Vec::with_capacity(t.foreign_keys.len());
        for fk in t.foreign_keys {
            let ref_schema = if fk.ref_schema.is_empty() {
                schema.clone()
            } else {
                fk.ref_schema.to_ascii_lowercase()
            };
            fk_parents.push((ref_schema, fk.ref_table.to_ascii_lowercase()));
        }
        Ok(Self {
            id: t.id,
            schema,
            indexes,
            implicit_seqs,
            fk_parents,
            seq_defaults,
            is_matview: t.matview_query.is_some(),
        })
    }
}

pub(crate) fn seq_owner_from_raw(raw: &[u8]) -> SqlResult<Option<u32>> {
    let s: SeqMeta = from_json(raw)?;
    Ok(s.owner.map(|(table_id, _)| table_id))
}

/// Immutable reverse index of all committed tables and sequences in one database at one catalog
/// version.
#[derive(Default)]
pub(crate) struct CatalogIndex {
    tables: HashMap<Vec<u8>, TableEntry>,
    index_tables: HashMap<String, HashSet<Vec<u8>>>,
    implicit_seq_tables: HashMap<(String, String), HashSet<Vec<u8>>>,
    implicit_seqs_by_owner: HashMap<u32, HashSet<Vec<u8>>>,
    fk_children: HashMap<(String, String), HashSet<Vec<u8>>>,
    seq_default_tables: HashMap<String, HashSet<Vec<u8>>>,
    matviews: HashSet<Vec<u8>>,
    seqs: HashMap<Vec<u8>, Option<u32>>,
    seqs_by_owner: HashMap<u32, HashSet<Vec<u8>>>,
}

fn insert_set<K: Eq + std::hash::Hash>(map: &mut HashMap<K, HashSet<Vec<u8>>>, k: K, val: Vec<u8>) {
    map.entry(k).or_default().insert(val);
}

fn remove_set<K: Eq + std::hash::Hash>(map: &mut HashMap<K, HashSet<Vec<u8>>>, k: &K, val: &[u8]) {
    if let Some(set) = map.get_mut(k) {
        set.remove(val);
        if set.is_empty() {
            map.remove(k);
        }
    }
}

impl CatalogIndex {
    /// Load a fresh index by scanning committed `PREFIX_CAT_TABLE` and `PREFIX_CAT_SEQUENCE` once.
    /// Returns `Ok(None)` if any catalog entry fails JSON decoding (dropping the index so the
    /// legacy byte-filtered scan handles damaged unrelated entries without failing). Store errors
    /// (`NeedsOffload`, I/O) propagate unchanged.
    pub(crate) fn load(view: &dyn KvView) -> SqlResult<Option<Self>> {
        let mut idx = Self::default();
        for (key, raw) in view.kv_scan_prefix(PREFIX_CAT_TABLE)? {
            let Ok(entry) = TableEntry::from_raw(&raw) else {
                return Ok(None);
            };
            idx.apply_table(key, Some(entry));
        }
        for (key, raw) in view.kv_scan_prefix(PREFIX_CAT_SEQUENCE)? {
            let Ok(owner) = seq_owner_from_raw(&raw) else {
                return Ok(None);
            };
            idx.apply_seq(key, Some(owner));
        }
        Ok(Some(idx))
    }

    fn apply_table(&mut self, key: Vec<u8>, next: Option<TableEntry>) {
        if let Some(old) = self.tables.remove(&key) {
            for name in &old.indexes {
                remove_set(&mut self.index_tables, name, &key);
            }
            for seq in &old.implicit_seqs {
                let k = (old.schema.clone(), seq.clone());
                remove_set(&mut self.implicit_seq_tables, &k, &key);
            }
            if !old.implicit_seqs.is_empty() {
                remove_set(&mut self.implicit_seqs_by_owner, &old.id, &key);
            }
            for parent in &old.fk_parents {
                remove_set(&mut self.fk_children, parent, &key);
            }
            for seq_name in &old.seq_defaults {
                remove_set(&mut self.seq_default_tables, seq_name, &key);
            }
            if old.is_matview {
                self.matviews.remove(&key);
            }
        }
        if let Some(entry) = next {
            for name in &entry.indexes {
                insert_set(&mut self.index_tables, name.clone(), key.clone());
            }
            for seq in &entry.implicit_seqs {
                insert_set(
                    &mut self.implicit_seq_tables,
                    (entry.schema.clone(), seq.clone()),
                    key.clone(),
                );
            }
            if !entry.implicit_seqs.is_empty() {
                insert_set(&mut self.implicit_seqs_by_owner, entry.id, key.clone());
            }
            for parent in &entry.fk_parents {
                insert_set(&mut self.fk_children, parent.clone(), key.clone());
            }
            for seq_name in &entry.seq_defaults {
                insert_set(&mut self.seq_default_tables, seq_name.clone(), key.clone());
            }
            if entry.is_matview {
                self.matviews.insert(key.clone());
            }
            self.tables.insert(key, entry);
        }
    }

    fn apply_seq(&mut self, key: Vec<u8>, next: Option<Option<u32>>) {
        if let Some(Some(old_owner)) = self.seqs.remove(&key) {
            remove_set(&mut self.seqs_by_owner, &old_owner, &key);
        }
        if let Some(owner) = next {
            if let Some(tid) = owner {
                insert_set(&mut self.seqs_by_owner, tid, key.clone());
            }
            self.seqs.insert(key, owner);
        }
    }

    /// True if any table in `schema` has an implicit `SERIAL` sequence named `name`.
    pub(crate) fn has_implicit_seq_in_schema(
        &self,
        delta: &CatalogDelta,
        schema: &str,
        name: &str,
    ) -> bool {
        let s_low = schema.to_ascii_lowercase();
        let n_low = name.to_ascii_lowercase();
        if let Some(keys) = self
            .implicit_seq_tables
            .get(&(s_low.clone(), n_low.clone()))
            && keys.iter().any(|k| !delta.tables.contains_key(k))
        {
            return true;
        }
        delta.tables.values().any(|opt| {
            opt.as_ref()
                .is_some_and(|e| e.schema == s_low && e.implicit_seqs.iter().any(|s| s == &n_low))
        })
    }

    /// True if any table in `schema` owns an index named `name`.
    pub(crate) fn has_index_in_schema(
        &self,
        delta: &CatalogDelta,
        schema: &str,
        name: &str,
    ) -> bool {
        let s_low = schema.to_ascii_lowercase();
        let n_low = name.to_ascii_lowercase();
        if let Some(keys) = self.index_tables.get(&n_low)
            && keys.iter().any(|k| {
                !delta.tables.contains_key(k)
                    && self.tables.get(k).is_some_and(|e| e.schema == s_low)
            })
        {
            return true;
        }
        delta.tables.values().any(|opt| {
            opt.as_ref()
                .is_some_and(|e| e.schema == s_low && e.indexes.iter().any(|i| i == &n_low))
        })
    }

    /// Catalog keys of all tables owning an index named `name` (across all schemas).
    pub(crate) fn table_keys_with_index(&self, delta: &CatalogDelta, name: &str) -> Vec<Vec<u8>> {
        let n_low = name.to_ascii_lowercase();
        let mut out = Vec::new();
        if let Some(keys) = self.index_tables.get(&n_low) {
            for k in keys {
                if !delta.tables.contains_key(k) {
                    out.push(k.clone());
                }
            }
        }
        for (k, opt) in &delta.tables {
            if opt
                .as_ref()
                .is_some_and(|e| e.indexes.iter().any(|i| i == &n_low))
            {
                out.push(k.clone());
            }
        }
        out
    }

    /// Catalog keys of tables in `owner_ids` that have implicit `SERIAL` sequences.
    pub(crate) fn implicit_seq_table_keys_for_owners(
        &self,
        delta: &CatalogDelta,
        owner_ids: &HashSet<u32>,
    ) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        for &tid in owner_ids {
            if let Some(keys) = self.implicit_seqs_by_owner.get(&tid) {
                for k in keys {
                    if !delta.tables.contains_key(k) {
                        out.push(k.clone());
                    }
                }
            }
        }
        for (k, opt) in &delta.tables {
            if opt
                .as_ref()
                .is_some_and(|e| owner_ids.contains(&e.id) && !e.implicit_seqs.is_empty())
            {
                out.push(k.clone());
            }
        }
        out
    }

    /// Catalog keys of explicit sequences owned by any table in `owner_ids`.
    pub(crate) fn seq_keys_owned_by(
        &self,
        delta: &CatalogDelta,
        owner_ids: &HashSet<u32>,
    ) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        for &tid in owner_ids {
            if let Some(keys) = self.seqs_by_owner.get(&tid) {
                for k in keys {
                    if !delta.seqs.contains_key(k) {
                        out.push(k.clone());
                    }
                }
            }
        }
        for (k, opt) in &delta.seqs {
            if opt
                .flatten()
                .is_some_and(|owner| owner_ids.contains(&owner))
            {
                out.push(k.clone());
            }
        }
        out
    }

    /// Catalog keys of tables (excluding `dropped_ids`) that have a foreign key to any
    /// `(schema_lower, table_lower)` in `dropped_names` or a column default referencing any
    /// qualified sequence name in `dropped_seq_names`.
    pub(crate) fn table_keys_dependent_on_drop(
        &self,
        delta: &CatalogDelta,
        dropped_names: &HashSet<(String, String)>,
        dropped_seq_names: &HashSet<String>,
        dropped_ids: &HashSet<u32>,
    ) -> Vec<Vec<u8>> {
        let mut found: HashSet<Vec<u8>> = HashSet::new();
        for name in dropped_names {
            if let Some(keys) = self.fk_children.get(name) {
                for k in keys {
                    if !delta.tables.contains_key(k)
                        && self
                            .tables
                            .get(k)
                            .is_some_and(|e| !dropped_ids.contains(&e.id))
                    {
                        found.insert(k.clone());
                    }
                }
            }
        }
        for seq_name in dropped_seq_names {
            if let Some(keys) = self.seq_default_tables.get(seq_name) {
                for k in keys {
                    if !delta.tables.contains_key(k)
                        && self
                            .tables
                            .get(k)
                            .is_some_and(|e| !dropped_ids.contains(&e.id))
                    {
                        found.insert(k.clone());
                    }
                }
            }
        }
        for (k, opt) in &delta.tables {
            let Some(entry) = opt else { continue };
            if dropped_ids.contains(&entry.id) {
                continue;
            }
            let matches_fk = entry.fk_parents.iter().any(|p| dropped_names.contains(p));
            let matches_seq = !dropped_seq_names.is_empty()
                && entry
                    .seq_defaults
                    .iter()
                    .any(|s| dropped_seq_names.contains(s));
            if matches_fk || matches_seq {
                found.insert(k.clone());
            }
        }
        found.into_iter().collect()
    }

    /// Catalog keys of all materialized views.
    pub(crate) fn matview_keys(&self, delta: &CatalogDelta) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        for k in &self.matviews {
            if !delta.tables.contains_key(k) {
                out.push(k.clone());
            }
        }
        for (k, opt) in &delta.tables {
            if opt.as_ref().is_some_and(|e| e.is_matview) {
                out.push(k.clone());
            }
        }
        out
    }

    /// Catalog keys of tables with a foreign key referencing `(schema, name)`.
    pub(crate) fn fk_child_table_keys(
        &self,
        delta: &CatalogDelta,
        schema: &str,
        name: &str,
    ) -> Vec<Vec<u8>> {
        let target = (schema.to_ascii_lowercase(), name.to_ascii_lowercase());
        let mut out = Vec::new();
        if let Some(keys) = self.fk_children.get(&target) {
            for k in keys {
                if !delta.tables.contains_key(k) {
                    out.push(k.clone());
                }
            }
        }
        for (k, opt) in &delta.tables {
            if opt
                .as_ref()
                .is_some_and(|e| e.fk_parents.iter().any(|p| p == &target))
            {
                out.push(k.clone());
            }
        }
        out
    }
}

/// Uncommitted per-transaction catalog writes layered on top of an immutable [`CatalogIndex`].
#[derive(Default)]
pub(crate) struct CatalogDelta {
    pub(crate) tables: HashMap<Vec<u8>, Option<TableEntry>>,
    pub(crate) seqs: HashMap<Vec<u8>, Option<Option<u32>>>,
}

/// One catalog mutation extracted from a committed `WriteBatch` for O(1) incremental advancement.
pub(crate) enum CatalogOp {
    Table(Vec<u8>, Option<TableEntry>),
    Seq(Vec<u8>, Option<Option<u32>>),
}

/// Extract catalog mutations for `db_prefix` from `ops`. Returns `Ok(None)` if any `DeleteRange`
/// touches `PREFIX_CAT_TABLE` or `PREFIX_CAT_SEQUENCE` (caller must drop/skip incremental cache
/// update).
pub(crate) fn extract_catalog_ops(
    db_prefix: &[u8],
    ops: &[KvOp],
) -> SqlResult<Option<Vec<CatalogOp>>> {
    let mut out = Vec::new();
    let tbl_start = [db_prefix, PREFIX_CAT_TABLE].concat();
    let tbl_end = kvist_store::next_prefix(&tbl_start);
    let seq_start = [db_prefix, PREFIX_CAT_SEQUENCE].concat();
    let seq_end = kvist_store::next_prefix(&seq_start);
    let overlaps =
        |s: &[u8], e: &[u8], lo: &[u8], hi: Option<&[u8]>| e > lo && hi.is_none_or(|h| s < h);
    for op in ops {
        match op {
            KvOp::Put { key, value } => {
                let Some(unscoped) = key.strip_prefix(db_prefix) else {
                    continue;
                };
                if unscoped.starts_with(PREFIX_CAT_TABLE) {
                    let Ok(entry) = TableEntry::from_raw(value) else {
                        return Ok(None);
                    };
                    out.push(CatalogOp::Table(unscoped.to_vec(), Some(entry)));
                } else if unscoped.starts_with(PREFIX_CAT_SEQUENCE) {
                    let Ok(owner) = seq_owner_from_raw(value) else {
                        return Ok(None);
                    };
                    out.push(CatalogOp::Seq(unscoped.to_vec(), Some(owner)));
                }
            }
            KvOp::Delete { key } => {
                let Some(unscoped) = key.strip_prefix(db_prefix) else {
                    continue;
                };
                if unscoped.starts_with(PREFIX_CAT_TABLE) {
                    out.push(CatalogOp::Table(unscoped.to_vec(), None));
                } else if unscoped.starts_with(PREFIX_CAT_SEQUENCE) {
                    out.push(CatalogOp::Seq(unscoped.to_vec(), None));
                }
            }
            KvOp::DeleteRange { start, end } => {
                if overlaps(start, end, &tbl_start, tbl_end.as_deref())
                    || overlaps(start, end, &seq_start, seq_end.as_deref())
                {
                    return Ok(None);
                }
                // Also conservatively bail if a DeleteRange strips db_prefix differently.
                if db_prefix.is_empty()
                    && (strip_db_namespace(start).starts_with(PREFIX_CAT_TABLE)
                        || strip_db_namespace(start).starts_with(PREFIX_CAT_SEQUENCE))
                {
                    return Ok(None);
                }
            }
        }
    }
    Ok(Some(out))
}

struct CachedEntry {
    ver_key: (u64, Vec<u8>),
    commit_key: (u64, u64, Vec<u8>),
    index: Arc<CatalogIndex>,
}

#[derive(Default)]
struct CatalogCache {
    /// Bounded LRU of up to `MAX_CACHED_INDEXES` distinct `Arc<CatalogIndex>` owners.
    lru: VecDeque<CachedEntry>,
    /// Branches at the same `(store_id, commit_id, db_prefix)` share one `Arc<CatalogIndex>`
    /// without duplicating memory across 1,000 forked branches.
    by_commit: HashMap<(u64, u64, Vec<u8>), Weak<CatalogIndex>>,
}

impl CatalogCache {
    fn touch_ver(&mut self, cat_ver: u64, db_prefix: &[u8]) -> Option<Arc<CatalogIndex>> {
        let pos = self
            .lru
            .iter()
            .position(|e| e.ver_key.0 == cat_ver && e.ver_key.1.as_slice() == db_prefix)?;
        let entry = self.lru.remove(pos)?;
        let arc = Arc::clone(&entry.index);
        self.lru.push_back(entry);
        Some(arc)
    }

    fn insert(
        &mut self,
        ver_key: (u64, Vec<u8>),
        commit_key: (u64, u64, Vec<u8>),
        index: Arc<CatalogIndex>,
    ) {
        if let Some(pos) = self.lru.iter().position(|e| e.ver_key == ver_key) {
            self.lru.remove(pos);
        }
        self.by_commit
            .insert(commit_key.clone(), Arc::downgrade(&index));
        self.lru.push_back(CachedEntry {
            ver_key,
            commit_key,
            index,
        });
        while self.lru.len() > MAX_CACHED_INDEXES {
            let Some(evicted) = self.lru.pop_front() else {
                break;
            };
            let commit_key = evicted.commit_key;
            drop(evicted.index);
            if self
                .by_commit
                .get(&commit_key)
                .is_some_and(|w| w.strong_count() == 0)
            {
                self.by_commit.remove(&commit_key);
            }
        }
        if self.by_commit.len() > MAX_COMMIT_ALIASES {
            self.by_commit.retain(|_, w| w.strong_count() > 0);
        }
    }
}

static CACHE: LazyLock<Mutex<CatalogCache>> = LazyLock::new(Mutex::default);

/// Fetch or build the immutable [`CatalogIndex`] for `(cat_ver, store_id, commit_id, db_prefix)`.
/// Never inserts into the cache if inline offload was triggered during loading or if any catalog
/// entry could not be decoded.
pub(crate) fn get_or_load(
    cat_ver: u64,
    store_id: u64,
    commit_id: CommitId,
    db_prefix: &[u8],
    load: impl FnOnce() -> SqlResult<Option<CatalogIndex>>,
) -> SqlResult<Option<Arc<CatalogIndex>>> {
    let commit_key = (store_id, commit_id.0, db_prefix.to_vec());
    {
        let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(arc) = cache.touch_ver(cat_ver, db_prefix) {
            return Ok(Some(arc));
        }
        if let Some(arc) = cache.by_commit.get(&commit_key).and_then(Weak::upgrade) {
            // Share the exact same `Arc<CatalogIndex>` across branches at the same commit without
            // growing the LRU past `MAX_CACHED_INDEXES` distinct indexes.
            return Ok(Some(arc));
        }
    }
    let loaded = load()?;
    if kvist_store::offload_triggered() {
        return Err(crate::SqlError::needs_offload());
    }
    let Some(loaded) = loaded else {
        return Ok(None);
    };
    let arc = Arc::new(loaded);
    let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(existing) = cache.touch_ver(cat_ver, db_prefix) {
        return Ok(Some(existing));
    }
    if let Some(existing) = cache.by_commit.get(&commit_key).and_then(Weak::upgrade) {
        return Ok(Some(existing));
    }
    cache.insert((cat_ver, db_prefix.to_vec()), commit_key, Arc::clone(&arc));
    Ok(Some(arc))
}

/// Incrementally derive the cached [`CatalogIndex`] for `(new_cat_ver, db_prefix)` from
/// `(old_cat_ver, db_prefix)` by applying `ops` in place when this cache entry is the sole owner.
/// When `ops` is empty (e.g. a schema/view/type DDL that bumped `catalog_version` without changing
/// any table or sequence entry), the immutable `Arc<CatalogIndex>` is re-keyed directly.
/// When `ops` is non-empty and another reader or branch shares the `Arc`, leaves the old entry
/// untouched and skips caching `new_cat_ver` ("dropped when in doubt").
pub(crate) fn advance(
    old_cat_ver: u64,
    new_cat_ver: u64,
    store_id: u64,
    new_commit_id: CommitId,
    db_prefix: &[u8],
    ops: Vec<CatalogOp>,
) {
    if new_cat_ver == 0 || new_cat_ver == old_cat_ver {
        return;
    }
    let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if cache
        .lru
        .iter()
        .any(|e| e.ver_key.0 == new_cat_ver && e.ver_key.1.as_slice() == db_prefix)
    {
        return;
    }
    let Some(pos) = cache
        .lru
        .iter()
        .position(|e| e.ver_key.0 == old_cat_ver && e.ver_key.1.as_slice() == db_prefix)
    else {
        return;
    };
    if ops.is_empty() {
        let arc = Arc::clone(&cache.lru[pos].index);
        if Arc::strong_count(&arc) == 2 && Arc::weak_count(&arc) <= 1 {
            // Sole cached owner: advance its version key in place without growing the LRU.
            let old_commit = cache.lru[pos].commit_key.clone();
            cache.by_commit.remove(&old_commit);
            let new_commit_key = (store_id, new_commit_id.0, db_prefix.to_vec());
            cache.lru[pos].ver_key = (new_cat_ver, db_prefix.to_vec());
            cache.lru[pos].commit_key = new_commit_key.clone();
            cache.by_commit.insert(new_commit_key, Arc::downgrade(&arc));
            let moved = cache.lru.remove(pos).unwrap();
            cache.lru.push_back(moved);
        } else {
            // Shared with another reader or branch: alias the same immutable Arc under the new ver.
            cache.insert(
                (new_cat_ver, db_prefix.to_vec()),
                (store_id, new_commit_id.0, db_prefix.to_vec()),
                arc,
            );
        }
        return;
    }
    let entry = cache.lru.remove(pos).unwrap();
    // Check if the only weak reference is our own `by_commit` entry; drop it before `try_unwrap`.
    let own_weak = cache.by_commit.remove(&entry.commit_key);
    let expected_weak = usize::from(own_weak.is_some());
    if Arc::strong_count(&entry.index) == 1 && Arc::weak_count(&entry.index) == expected_weak {
        drop(own_weak);
        match Arc::try_unwrap(entry.index) {
            Ok(mut index) => {
                for op in ops {
                    match op {
                        CatalogOp::Table(k, v) => index.apply_table(k, v),
                        CatalogOp::Seq(k, v) => index.apply_seq(k, v),
                    }
                }
                let arc = Arc::new(index);
                cache.insert(
                    (new_cat_ver, db_prefix.to_vec()),
                    (store_id, new_commit_id.0, db_prefix.to_vec()),
                    arc,
                );
                return;
            }
            Err(shared) => {
                // Concurrent reader arrived; restore untouched and drop `new_cat_ver` caching.
                let weak = Arc::downgrade(&shared);
                cache.by_commit.insert(entry.commit_key.clone(), weak);
                cache.lru.push_back(CachedEntry {
                    ver_key: entry.ver_key,
                    commit_key: entry.commit_key,
                    index: shared,
                });
                return;
            }
        }
    }
    // Shared with another reader or branch alias; restore untouched and drop `new_cat_ver` caching.
    if let Some(w) = own_weak {
        cache.by_commit.insert(entry.commit_key.clone(), w);
    }
    cache.lru.push_back(entry);
}

#[cfg(test)]
pub(crate) fn cache_stats() -> (usize, usize) {
    let cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    (cache.lru.len(), cache.by_commit.len())
}

#[cfg(test)]
pub(crate) fn has_cached_for_store(store_id: u64) -> bool {
    let cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    cache.lru.iter().any(|e| e.commit_key.0 == store_id)
}
