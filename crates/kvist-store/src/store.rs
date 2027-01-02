use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::ops::Deref;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use parking_lot::{
    Condvar, Mutex, MutexGuard, ReentrantMutex, RwLock, RwLockReadGuard, RwLockWriteGuard,
};

use crate::btree::{
    BTreeCursor, DiffEntry, DiffRange, DiffStats, Difference, Gap, MergeConflict, PageAlloc,
    SampleRangeStats, ScanWork, SharedPagePool, Shorten, StagedPages, TreeCheck,
    btree_bulk_put_sorted, btree_collect_range_subtrees, btree_contains_key,
    btree_count_exclusive_pages, btree_count_range, btree_delete, btree_diff, btree_estimate_range,
    btree_flatten_if_high, btree_for_each_difference, btree_for_each_key_in_range,
    btree_for_each_range, btree_for_each_range_rev, btree_get, btree_get_ascending, btree_get_with,
    btree_levels_above, btree_put, btree_range_limit, btree_range_rev_limit, btree_read_ahead,
    btree_rough_range_size, btree_sample_range, btree_scan_work, btree_split_keys,
    btree_three_way_merge, collect_reachable_pages, read_meta_blob,
};
use crate::busy_cores::{BusyCore, in_parts, most_threads};
use crate::cache::{
    CacheBudget, FxHashMap, FxHashSet, PageCache, StagedPageOverlayGuard, has_staged_overlay,
};
use crate::checkpoint::{ChainStart, Checkpointer, MetaWriter};
use crate::dag::{
    BranchInfo, CatalogVersion, CommitId, CommitNode, CompactCommit, DagState, HistoryPolicy,
    MergeStrategy, PrunePlan, SnapshotInfo, is_ddl_message, plan_prune,
};
use crate::error::{Result, StoreError};
use crate::flush::{FlushError, Flusher, WalFrame, WalTap};
use crate::gc::{
    GcState, MAX_CONSECUTIVE_ABORTED_VACUUMS, MAX_PLAN_RETRIES, PageRefs, Pages, Prune, PruneCheck,
    Pruned,
};
use crate::io::{Clock, DirLock, OsFileIo, StorageIo, SystemClock, sync_dir};
use crate::locks::{AdvisoryKey, LockKey, LockTable, RowLockFuture, RowLockGuard};
use crate::page::{MAX_KEY_LEN, PAGE_SIZE, Page, PageId, PageKind};
use crate::reactive::{CommitEvent, KeyRange, ReactiveRegistry};
use crate::read_ahead::PagesAhead;
use crate::superblock::{FIRST_DATA_PAGE, StoreRole, Superblock, SuperblockRole};
use crate::table_locks::{TableLockGuard, TableLockMode};
use crate::wal::{KvOp, Wal, WalOp, WalReader, decode_wal_frame, preencode_commit_batch_into};
use crate::writeback::{
    DEFAULT_PROTECTED_ACTIVE_WINDOW, DEFAULT_STANDARD_DIRTY_LIMIT_PCT, WriteTier, Writeback,
};

/// When a checkpoint does part of its work before it locks out writers. This is not a setting:
/// tests make it lower, so that small databases get there too.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct OnlineCheckpoint {
    /// Below this number of commits, and of changed pages, a checkpoint does all of its work at
    /// once: it is quick, and doing it in advance costs another sync.
    pub min_commits: usize,
    pub min_dirty_pages: usize,
    /// Commits encoded at once while the DAG is locked for reading, which holds up new commits.
    pub commits_per_step: usize,
}

impl OnlineCheckpoint {
    pub const EARLY: Self = Self {
        min_commits: 20,
        min_dirty_pages: 8,
        commits_per_step: 3,
    };
}

impl Default for OnlineCheckpoint {
    fn default() -> Self {
        if cfg!(test) {
            return Self::EARLY;
        }
        Self {
            min_commits: 4096,
            min_dirty_pages: 1024,
            commits_per_step: 1024,
        }
    }
}

#[derive(Debug, Clone)]
pub struct StoreConfig {
    /// Size of the page cache. `None` shares one cache size with all other such stores of the
    /// process: `KVIST_CACHE_MB`, or 256 MB. See also [`crate::share_part_of_memory`].
    pub cache_pages: Option<usize>,
    pub sync_wal_on_commit: bool,
    pub auto_checkpoint_wal_bytes: u64,
    /// Run automatic checkpoints on their own thread. Without it, the commit that makes one
    /// necessary runs it, which is slower but deterministic.
    pub background_checkpoints: bool,
    /// How far back time travel reaches after a [`KvistStore::vacuum`]. `None` keeps all
    /// reachable history forever while still reclaiming deleted unreachable branches.
    /// Snapshots and branch heads are always kept.
    ///
    /// Ignored when [`Self::history_policy`] is `Some`.
    pub history_retention: Option<Duration>,
    /// Optional rich history retention policy (e.g. [`HistoryPolicy::Tiered`]). When `Some`,
    /// takes precedence over [`Self::history_retention`].
    pub history_policy: Option<HistoryPolicy>,
    /// Optional default per-branch CoW delta byte limit (`None` = unlimited).
    ///
    /// Enforced atomically before WAL append on branches without an explicit per-branch override.
    pub max_branch_bytes: Option<u64>,
    /// Percentage (`1..=100`, default `50`) of the store's dirty-page ceiling at which
    /// [`WriteTier::Standard`] branches trigger eager background writeback and pause when
    /// [`WriteTier::Protected`] write activity is recent.
    pub standard_dirty_limit_pct: u8,
    /// How long after a [`WriteTier::Protected`] data commit [`WriteTier::Standard`] branches
    /// enforce [`Self::standard_dirty_limit_pct`] before falling back to the full dirty-page
    /// ceiling (default: 2s).
    pub protected_write_active_window: Duration,
    #[doc(hidden)]
    pub online_checkpoint: OnlineCheckpoint,
    /// Run an automatic checkpoint after this many [`WriteState::replay_steps`], or later if the
    /// history is long. Not a setting: tests make it lower.
    #[doc(hidden)]
    pub max_replay_steps: u64,
}

impl StoreConfig {
    /// Resolve the active [`HistoryPolicy`] from [`Self::history_policy`] and
    /// [`Self::history_retention`].
    pub fn effective_history_policy(&self) -> HistoryPolicy {
        if let Some(policy) = &self.history_policy {
            policy.clone()
        } else if let Some(duration) = self.history_retention {
            HistoryPolicy::Window(duration)
        } else {
            HistoryPolicy::KeepAll
        }
    }
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            cache_pages: None,
            sync_wal_on_commit: true,
            auto_checkpoint_wal_bytes: 128 * 1024 * 1024, // 128 MB WAL auto-checkpoint
            background_checkpoints: true,
            history_retention: None,
            history_policy: None,
            max_branch_bytes: None,
            standard_dirty_limit_pct: DEFAULT_STANDARD_DIRTY_LIMIT_PCT,
            protected_write_active_window: DEFAULT_PROTECTED_ACTIVE_WINDOW,
            online_checkpoint: OnlineCheckpoint::default(),
            max_replay_steps: 100_000, // About a second
        }
    }
}

#[derive(Debug, Clone)]
pub struct StoreStats {
    pub branches: usize,
    pub snapshots: usize,
    pub commits: usize,
    pub next_page_id: PageId,
    pub free_pages: usize,
    pub dirty_pages: usize,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub cached_pages: usize,
    pub wal_bytes: u64,
    pub wal_lsn: u64,
    pub checkpoint_generation: u64,
    /// Earliest timestamp (ms) that time travel can reach after pruning.
    pub history_floor_ms: u64,
    /// Active history retention / thinning policy.
    pub history_policy: HistoryPolicy,
    /// Checkpoints that wrote the commit history without locking out writers.
    #[doc(hidden)]
    pub online_checkpoints: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VacuumReport {
    /// Commits dropped from the history.
    pub commits_removed: usize,
    /// Pages that nothing used any more.
    pub pages_freed: usize,
    /// Unused pages that were cut off the end of the data file. The others get reused.
    pub pages_truncated: usize,
}

/// What the pages of the data file are used for. See [`KvistStore::audit`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PageAudit {
    /// Used by a commit or by the last checkpoint.
    pub live: usize,
    pub free: usize,
    /// Metadata of earlier checkpoints, which the next vacuum frees.
    pub old_metadata: usize,
    /// Neither used nor free. The next vacuum frees these as well, but there should not be any.
    pub leaked: Vec<PageId>,
}

/// Writers wait while a store has more changed pages in memory than this (64 MB). A larger cache
/// does not raise it: dirty pages can't be dropped, and a checkpoint writes the last of them with
/// writers locked out. If writers are faster than the disk, there are always this many. With fewer,
/// loading a million rows waits for a slow disk.
const MAX_DIRTY_PAGES: usize = 16_384;

/// During a checkpoint, the limit goes down to this (16 MB), step by step.
const MAX_DIRTY_PAGES_IN_CHECKPOINT: usize = 4_096;

/// Commits scanned per short `dag.read()` chunk during off-lock prune planning and page-ref scans.
const PRUNE_SCAN_CHUNK: usize = if cfg!(test) { 16 } else { 8_192 };

/// Commits rewired or removed per `dag.write()` chunk during chunked prune apply.
const PRUNE_APPLY_CHUNK: usize = if cfg!(test) { 4 } else { 4_096 };

fn duration_ms(keep: Duration) -> u64 {
    u64::try_from(keep.as_millis()).unwrap_or(u64::MAX)
}

/// Pages get allocated before they are written, but never by far this many.
const MAX_UNWRITTEN_PAGES: u64 = 1 << 24;

/// Everything else relies on this, and could otherwise panic, loop, or take a branch for empty.
fn check_dag(dag: &DagState, next_page_id: PageId) -> Result<()> {
    dag.check_invariants(next_page_id)
}

/// Point reads skip pinning a commit, which would serialize them on one mutex. They hold a slot
/// here instead, so that GC can wait for them before pages are reused.
struct PointReads([CacheLine<RwLock<()>>; 16]);

#[repr(align(128))]
#[derive(Default)]
struct CacheLine<T>(T);

impl<T> Deref for CacheLine<T> {
    type Target = T;
    #[inline]
    fn deref(&self) -> &T {
        &self.0
    }
}

impl PointReads {
    fn enter(&self) -> RwLockReadGuard<'_, ()> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        thread_local!(static SLOT: usize = NEXT.fetch_add(1, Ordering::Relaxed));
        self.0[SLOT.with(|s| s % self.0.len())].0.read()
    }

    fn wait_for_all(&self) {
        for slot in &self.0 {
            drop(slot.0.write());
        }
    }
}

/// Read every page that the checkpoint in `superblock` refers to, and check it.
fn check_live_pages(io: &dyn StorageIo, superblock: &Superblock) -> Result<()> {
    if superblock.dag_meta_page == 0 {
        return Ok(());
    }
    // Not the cache of the store: it may have a good copy of a page that is damaged on disk.
    let cache = PageCache::new(CacheBudget::new(0));
    let mut seen = HashSet::new();
    let (meta, len) = (superblock.dag_meta_page, superblock.dag_meta_len as usize);
    let dag = DagState::decode(&read_meta_blob(io, &cache, meta, len)?)?;
    for root in dag.all_root_pages().into_iter().chain([meta]) {
        collect_reachable_pages(io, &cache, root, &mut seen)?;
    }
    Ok(())
}

/// A copy of the database as of one checkpoint, read page by page while writers carry on.
pub struct CheckpointReader<'a> {
    data_io: &'a dyn StorageIo,
    superblock: Superblock,
    branch_heads: BTreeMap<String, CommitId>,
    /// All pages in use were checked, so a damaged one is unused.
    damage_is_unused: Cell<bool>,
    /// While held, no page of the checkpoint is reused.
    _no_gc: RwLockReadGuard<'a, GcState>,
}

impl CheckpointReader<'_> {
    pub fn generation(&self) -> u64 {
        self.superblock.generation
    }

    pub fn total_pages(&self) -> u64 {
        self.superblock.next_page_id
    }

    pub fn active_superblock_page(&self) -> PageId {
        self.superblock.slot_page_id()
    }

    pub fn branch_head(&self, branch: &str) -> Result<CommitId> {
        self.branch_heads
            .get(branch)
            .copied()
            .ok_or_else(|| StoreError::BranchNotFound(branch.to_string()))
    }

    pub fn read_page(&self, pid: PageId) -> Result<[u8; PAGE_SIZE]> {
        // Later checkpoints overwrite the superblocks, and refer to pages that are not copied.
        if pid == self.superblock.slot_page_id() {
            return Ok(self.superblock.encode());
        }
        let mut buf = [0u8; PAGE_SIZE];
        if pid >= FIRST_DATA_PAGE {
            crate::worker_guard::check_blocking_allowed("direct_page_read")?;
            // Pages that were allocated but never written can be missing at the end of the file.
            self.data_io.read_at(pid * PAGE_SIZE as u64, &mut buf)?;
        }
        Ok(buf)
    }

    /// Like `read_page`, but fails if the page is damaged. Unused pages can have any content.
    pub fn read_page_checked(&self, pid: PageId) -> Result<[u8; PAGE_SIZE]> {
        let buf = self.read_page(pid)?;
        self.check_page(pid, &buf)?;
        Ok(buf)
    }

    /// Like `read_page_checked`, for the pages from `first` on that fit into `buf`, a multiple of
    /// [`PAGE_SIZE`] long.
    pub fn read_pages_checked(&self, first: PageId, buf: &mut [u8]) -> Result<()> {
        crate::worker_guard::check_blocking_allowed("direct_pages_read")?;
        let n = self.data_io.read_at(first * PAGE_SIZE as u64, buf)?;
        buf[n..].fill(0);
        for (pid, page) in (first..).zip(buf.as_chunks_mut::<PAGE_SIZE>().0) {
            if pid < FIRST_DATA_PAGE {
                *page = self.read_page(pid)?;
            }
            self.check_page(pid, page)?;
        }
        Ok(())
    }

    fn check_page(&self, pid: PageId, buf: &[u8; PAGE_SIZE]) -> Result<()> {
        if pid >= FIRST_DATA_PAGE
            && !self.damage_is_unused.get()
            && Page::from_bytes(pid, *buf).is_err()
        {
            // This takes long, but one time is enough.
            check_live_pages(self.data_io, &self.superblock)?;
            self.damage_is_unused.set(true);
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct MergeReport {
    pub new_commit: CommitId,
    pub applied: usize,
    pub conflicts: Vec<MergeConflict>,
}

/// Write-side state protected by a mutex ONLY for writers/checkpoints (never blocks MVCC readers!).
///
/// Page allocation (`next_page_id`, `free_pages`, `free_pages_sorted`, `next_tx_id`) lives in
/// `StoreCore::page_pool` / `StoreCore::next_tx_id` so parallel cross-branch writers can build CoW
/// B+Tree pages off `write_state` while holding `prep_gate.read()` + per-branch `branch_lock`.
struct WriteState {
    superblock: Superblock,
    /// Last superblock durably written to `data_io` (keeps on-disk `next_page_id`/`commit_seq`/
    /// `dag_meta_page`/`wal_checkpoint_lsn` separate from in-memory uncheckpointed allocations).
    on_disk_superblock: Superblock,
    wal: Wal,
    /// The metadata of the last checkpoint.
    meta_pages: Vec<PageId>,
    /// Metadata of earlier checkpoints, which someone may still be reading.
    old_meta: Vec<PageId>,
    /// Metadata that nobody reads any more. Added to `free_pages` by the next checkpoint, and not
    /// earlier: after a crash, a page that is not on the list on disk must not have other content.
    freed_meta: Vec<PageId>,
    /// `true` when `freed_meta` is sorted descending with no duplicates.
    freed_meta_sorted: bool,
    /// `page_pool.pages_in_use()` after the last checkpoint.
    pages_in_use_before: u64,
    /// This many [`Self::replay_steps`] call for a checkpoint.
    max_replay_steps: u64,
    /// Incremented on any DAG mutation other than a monotonic linear `CommitBatch`.
    prune_epoch: u64,
    /// Smallest timestamp of commits added (and their parents) since the last full prune.
    min_commit_ts_since_prune: u64,
    /// Largest timestamp of commits added since the last full prune.
    max_commit_ts_since_prune: u64,
}

/// Does the store need a checkpoint?
#[derive(Clone, Copy, PartialEq, Eq)]
enum Need {
    No,
    InBackground,
    /// The WAL is so big that commits have to wait.
    AtOnce,
}

/// Each checkpoint writes the whole history again. The commits before the next one must create this
/// many times as many pages, so that this is only 5 % of what gets written. So recovery takes
/// longer with a long history, but commits don't.
const PAGES_PER_META_PAGE: u64 = 20;

impl WriteState {
    /// How much work recovery has after a crash right now: the WAL records to apply, the pages
    /// that this creates, and the kilobytes to read. About 12 µs each, for small commits as well as
    /// for large ones. The size of the WAL alone says little: a commit of one row copies as many
    /// pages as one of a hundred rows next to each other.
    fn replay_steps(&self, pages_in_use: u64) -> u64 {
        let records = self.wal.current_lsn() - self.superblock.wal_checkpoint_lsn;
        let new_pages = pages_in_use.saturating_sub(self.pages_in_use_before);
        records + new_pages + self.wal.write_offset() / 1024
    }

    fn checkpoint_need(&self, config: &StoreConfig, pages_in_use: u64) -> Need {
        let limit = config.auto_checkpoint_wal_bytes;
        let wal_bytes = self.wal.write_offset();
        if limit == 0 {
            Need::No
        } else if wal_bytes / 2 >= limit {
            Need::AtOnce
        } else if wal_bytes >= limit || self.replay_steps(pages_in_use) >= self.max_replay_steps {
            Need::InBackground
        } else {
            Need::No
        }
    }

    /// Call this after a checkpoint.
    fn start_counting_steps(&mut self, config: &StoreConfig, pages_in_use: u64) {
        self.pages_in_use_before = pages_in_use;
        let meta_pages = self.meta_pages.len() as u64;
        self.max_replay_steps = config
            .max_replay_steps
            .max(meta_pages * PAGES_PER_META_PAGE);
    }
}

/// Holds `write_state` (Level 6) inside `prep_gate.write()` (Level 4).
///
/// Rust drops struct fields in declaration order, guaranteeing `ws` always releases before `_prep`.
struct ExclusiveWriteGuard<'a> {
    ws: MutexGuard<'a, WriteState>,
    _prep: RwLockWriteGuard<'a, ()>,
}

thread_local! {
    static WAL_PREENCODE_BUF: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Thread-local reusable buffer for off-lock WAL payload pre-encoding (zero heap allocs in steady
/// state; caps retained TLS capacity at 64 KiB).
struct PreencodeBuf(Vec<u8>);

impl PreencodeBuf {
    #[inline]
    fn take() -> Self {
        let buf = WAL_PREENCODE_BUF
            .try_with(|cell| {
                cell.try_borrow_mut()
                    .map(|mut b| std::mem::take(&mut *b))
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        Self(buf)
    }
}

impl Drop for PreencodeBuf {
    #[inline]
    fn drop(&mut self) {
        let mut buf = std::mem::take(&mut self.0);
        if buf.capacity() > 64 * 1024 {
            buf.clear();
            buf.shrink_to(64 * 1024);
        } else {
            buf.clear();
        }
        let _ = WAL_PREENCODE_BUF.try_with(|cell| {
            if let Ok(mut slot) = cell.try_borrow_mut()
                && slot.capacity() < buf.capacity()
            {
                *slot = buf;
            }
        });
    }
}

/// The old part of the commit history, written before the checkpoint that it is for.
///
/// Automatically returns unconsumed allocated pages back to `page_pool` on drop (including panic
/// unwinds or early aborts on `fence()`/`demote_to_standby()`).
struct WrittenHistory<'a> {
    /// Starts with a preliminary head; `None` once consumed by `write_meta`.
    start: Option<ChainStart>,
    head_len: usize,
    commits: usize,
    /// Commits from this id on are not included.
    end: u64,
    page_pool: &'a SharedPagePool,
}

impl Drop for WrittenHistory<'_> {
    fn drop(&mut self) {
        if let Some(start) = self.start.take() {
            self.page_pool.release_many(start.into_allocated_pages());
        }
    }
}

/// Return the branch whose B+Tree pages are dirtied by `op`, or `None` for metadata-only DAG ops.
#[inline]
fn dirtying_branch(op: &WalOp) -> Option<&str> {
    match op {
        WalOp::CommitBatch { branch, .. } | WalOp::CommitMergeBatch { branch, .. } => {
            Some(branch.as_str())
        }
        WalOp::MergeBranch { target, .. } => Some(target.as_str()),
        _ => None,
    }
}

/// Callback invoked in nanoseconds whenever a new `CommitId` lands on a branch.
pub type CommitListener = Arc<dyn Fn(&str, CommitId) + Send + Sync>;

/// Catalog keys start with `0x01`. Sequence counters live there too, but they change on every
/// SERIAL insert and carry no schema, so they must not invalidate cached schemas.
fn is_schema_key(key: &[u8]) -> bool {
    let key = strip_database_prefix(key);
    key.first() == Some(&0x01) && !key.starts_with(SEQUENCE_KEY_PREFIX)
}

/// First byte of the keys of every database but the default one: `0x10 | name | 0x00 | key`.
pub const DATABASE_KEY_PREFIX: u8 = 0x10;

/// The key as its database sees it.
#[inline]
pub fn strip_database_prefix(key: &[u8]) -> &[u8] {
    if key.first() != Some(&DATABASE_KEY_PREFIX) {
        return key;
    }
    match key.iter().position(|&b| b == 0x00) {
        Some(end) => &key[end + 1..],
        None => key,
    }
}

/// Key prefix of persisted sequence counters.
pub const SEQUENCE_KEY_PREFIX: &[u8] = b"\x01cat/seq/";

/// Where a SQL sequence is. Every change of one gets a larger version, so that commits which land
/// out of order never move the persisted state back. Versions of different branches do not
/// compare: a merge can bring in a state that knows nothing of what open transactions did here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SequenceState {
    pub last: i64,
    /// If not, `last` is the next value to hand out.
    pub is_called: bool,
    pub descends: bool,
    /// The branch that made this change, and the number of the change.
    origin: (u64, u64),
    /// The last state of another branch that this one follows.
    seen: (u64, u64),
}

impl SequenceState {
    /// One that no branch has changed so far.
    pub fn new(last: i64, is_called: bool, descends: bool) -> Self {
        Self {
            last,
            is_called,
            descends,
            ..Self::default()
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(41);
        out.extend(self.last.to_le_bytes());
        out.push(u8::from(self.is_called) | u8::from(self.descends) << 1);
        for n in [self.origin.0, self.origin.1, self.seen.0, self.seen.1] {
            out.extend(n.to_le_bytes());
        }
        out
    }

    /// Older versions only stored the next value, as a `u64`.
    pub fn decode(raw: &[u8]) -> Option<Self> {
        if let Ok(next) = raw.try_into().map(u64::from_le_bytes) {
            return Some(Self::new(
                i64::try_from(next).unwrap_or(i64::MAX),
                false,
                false,
            ));
        }
        let number = |at: usize| Some(u64::from_le_bytes(*raw.get(at..)?.first_chunk()?));
        let flags = *raw.get(8)?;
        Some(Self {
            last: number(0)?.cast_signed(),
            is_called: flags & 1 != 0,
            descends: flags & 2 != 0,
            origin: (number(9)?, number(17)?),
            seen: (number(25)?, number(33)?),
        })
    }

    /// Stands for a merge in place of a branch. The number tells merges apart.
    const MERGE: u64 = u64::MAX;

    /// Whether this one was made with knowledge of `other`.
    fn follows(&self, other: &Self) -> bool {
        let (branch, version) = other.origin;
        [self.origin, self.seen]
            .iter()
            .any(|&(b, v)| b == branch && (v == version || (v > version && branch != Self::MERGE)))
    }

    /// What holds after `own`, a change on this branch, and `stored`, the state of its last
    /// commit. If neither knows the other, no value that one of them handed out may come again.
    pub fn combine(own: Self, stored: Self) -> Self {
        if stored.follows(&own) {
            stored
        } else if own.follows(&stored) {
            own
        } else {
            Self {
                origin: stored.origin,
                seen: own.origin,
                ..Self::furthest(own, stored)
            }
        }
    }

    /// The state for `target` when `source` is merged into it, and both used the sequence.
    pub fn merge(target: Self, source: Self) -> Self {
        let both = [target.encode(), source.encode()].concat();
        let number = both.iter().fold(0xcbf2_9ce4_8422_2325, |hash: u64, b| {
            (hash ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
        });
        Self {
            origin: (Self::MERGE, number),
            seen: target.origin,
            ..Self::furthest(target, source)
        }
    }

    fn furthest(a: Self, b: Self) -> Self {
        let position = |s: &Self| {
            let last = i128::from(s.last);
            (if b.descends { -last } else { last }, s.is_called)
        };
        if position(&a) > position(&b) { a } else { b }
    }

    /// Record a change that `branch` made.
    fn changed_by(&mut self, branch: u64) {
        if self.origin.0 != branch {
            let last = if self.seen.0 == branch {
                self.seen.1
            } else {
                0
            };
            self.seen = self.origin;
            self.origin = (branch, last);
        }
        self.origin.1 += 1;
    }
}

/// The state of a sequence with the changes of transactions that are still open, and the commit
/// it was last combined with.
type LiveSequence = (SequenceState, CommitId);
type SequenceMap = HashMap<String, HashMap<Vec<u8>, LiveSequence>>;

fn combined(own: Option<SequenceState>, stored: Option<SequenceState>) -> Option<SequenceState> {
    match (own, stored) {
        (Some(own), Some(stored)) => Some(SequenceState::combine(own, stored)),
        (own, stored) => own.or(stored),
    }
}
/// Rich callback invoked after the WAL `fsync` barrier completes with full `CommitEvent` metadata.
pub type CommitEventListener = Arc<dyn Fn(&CommitEvent) + Send + Sync>;

/// Store-aware commit event listener that receives `&KvistStore` without creating an `Arc` cycle!
pub type CommitStoreEventListener = Arc<dyn Fn(&KvistStore, &CommitEvent) + Send + Sync>;

/// Callback invoked with the name of a branch after it was deleted.
pub type BranchDeleteListener = Arc<dyn Fn(&str) + Send + Sync>;

struct PendingNotify {
    branch: String,
    commit_id: CommitId,
    timestamp_ms: u64,
    written_keys: Vec<Vec<u8>>,
    deleted_ranges: Vec<KeyRange>,
    full_branch_invalidation: bool,
    rewound: bool,
}

/// Events on their way to the commit listeners.
#[derive(Default)]
struct Dispatch {
    queue: RefCell<VecDeque<PendingNotify>>,
    running: Cell<bool>,
}

/// What all handles of an open store share.
struct StoreShared {
    /// Monotonic process-local store identifier (never reused across store opens).
    store_id: u64,
    /// Dropped first: it uses `core`.
    checkpointer: Checkpointer,
    core: Arc<StoreCore>,
}

impl Deref for StoreShared {
    type Target = StoreCore;

    fn deref(&self) -> &StoreCore {
        &self.core
    }
}

impl StoreShared {
    /// Pin `commit`. Requires the DAG lock, so GC (which takes it exclusively) cannot free the
    /// pages between looking up the root and pinning it.
    fn pin(self: &Arc<Self>, dag: &DagState, commit: CommitId) -> Result<ReadSnapshot> {
        let root_page = dag.commit(commit)?.root_page;
        *self.pinned_readers.lock().entry(commit).or_insert(0) += 1;
        let pin = Arc::new(SnapshotPin {
            shared: Arc::clone(self),
            commit_id: commit,
        });
        Ok(ReadSnapshot {
            shared: Arc::clone(self),
            commit_id: commit,
            root_page,
            pin,
            levels_above: OnceLock::new(),
        })
    }

    /// Call this without holding locks.
    fn maybe_auto_checkpoint(&self, need: Need) -> Result<()> {
        if need == Need::No {
            return Ok(());
        }
        // Wait for it if checkpoints can't keep up, so that the WAL does not grow forever.
        if !self.config.background_checkpoints || need == Need::AtOnce {
            return self.checkpoint_if_needed().map_err(|e| match e {
                // `Poisoned` means that nothing was written, but the caller's op is in the WAL.
                StoreError::Poisoned(e) => StoreError::Io(std::io::Error::other(e)),
                e => e,
            });
        }
        self.checkpointer.request(|| {
            let core = Arc::clone(&self.core);
            move || {
                // Nobody waits for this, and no change is accepted from now on. `kvistdb` has no
                // `tracing` subscriber.
                if let Err(e) = core.checkpoint_if_needed() {
                    eprintln!(
                        "kvistdb: automatic checkpoint failed, read-only until a restart: {e}"
                    );
                }
            }
        });
        Ok(())
    }
}

/// In-memory per-branch CoW delta quota limits and upper-bound delta byte estimates.
///
/// Keyed by immutable [`BranchInfo::id`] so deleted/recreated branches never inherit stale state,
/// with zero on-disk format changes.
#[derive(Default)]
struct BranchQuotas {
    /// Default limit for branches without an explicit override (`None` = unlimited).
    default_limit: Option<u64>,
    /// Per-branch overrides keyed by `BranchInfo::id`.
    /// `Some(Some(limit))` enforces `limit`; `Some(None)` explicitly exempts the branch.
    overrides: HashMap<u64, Option<u64>>,
    /// Upper-bound estimate of exclusive CoW delta bytes per `BranchInfo::id`.
    /// Absent (`None`) means uninitialized and lazily recomputed on the slow path.
    estimated_delta: HashMap<u64, u64>,
}

impl BranchQuotas {
    fn new(default_limit: Option<u64>) -> Self {
        Self {
            default_limit,
            overrides: HashMap::new(),
            estimated_delta: HashMap::new(),
        }
    }

    fn effective_limit(&self, branch_id: u64) -> Option<u64> {
        match self.overrides.get(&branch_id) {
            Some(&override_limit) => override_limit,
            None => self.default_limit,
        }
    }

    /// Invalidate cached estimates for `min_branch_id` and any younger branches whose fork base
    /// could depend on it (or all branches when `is_default_branch` is true, covering legacy
    /// pre-`branch_id` checkpoints where `default_branch` may have an ID > 1).
    fn invalidate_dependents(
        &mut self,
        branch_id: u64,
        is_default_branch: bool,
        include_self: bool,
    ) {
        if is_default_branch {
            if include_self {
                self.estimated_delta.clear();
            } else {
                self.estimated_delta.retain(|&id, _| id == branch_id);
            }
        } else if include_self {
            self.estimated_delta.retain(|&id, _| id < branch_id);
        } else {
            self.estimated_delta.retain(|&id, _| id <= branch_id);
        }
    }

    fn on_branch_deleted(&mut self, branch_id: u64) {
        self.overrides.remove(&branch_id);
        self.invalidate_dependents(branch_id, false, true);
    }
}

/// Test callback invoked during off-lock prune phases.
#[cfg(test)]
type PruneHook = Mutex<Option<Arc<dyn Fn(usize) + Send + Sync>>>;

/// Atomic snapshot of page-GC bounds captured once prune finishes.
struct PageGcSnapshot {
    dropped: Vec<(u64, PageId)>,
    not_in_trees: Vec<PageId>,
    end: PageId,
    next_commit: u64,
}

/// Maximum number of concurrent same-branch transactions coalesced into a single CoW B+Tree
/// generation and WAL record.
const MAX_COALESCE_BATCH: usize = 64;

/// Maximum combined `KvOp` count in a single coalesced CoW wave.
const MAX_COALESCE_OPS: usize = 512;

/// Synthetic `CommitId` namespace (`>= 1 << 62`, disjoint from all real DAG commits `< 1 << 62`)
/// used transiently while a follower in a coalescing wave runs its `validate` closure against
/// earlier accepted uncommitted writes in the same wave.
const STAGED_COMMIT_BASE: u64 = 1u64 << 62;

struct StagedCommitCtx {
    store_id: u64,
    branch_name: std::borrow::Cow<'static, str>,
    base_head: CommitId,
    staged_commit_id: CommitId,
    staged_root_page: PageId,
}

thread_local! {
    static STAGED_COMMIT_CTX: RefCell<Option<StagedCommitCtx>> = const { RefCell::new(None) };
}

struct StagedCommitCtxGuard {
    prev: Option<StagedCommitCtx>,
}

impl StagedCommitCtxGuard {
    fn enter(ctx: StagedCommitCtx) -> Self {
        let prev = STAGED_COMMIT_CTX.with(|cell| cell.borrow_mut().replace(ctx));
        Self { prev }
    }
}

impl Drop for StagedCommitCtxGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        STAGED_COMMIT_CTX.with(|cell| {
            *cell.borrow_mut() = prev;
        });
    }
}

fn clone_store_error(err: &StoreError) -> StoreError {
    match err {
        StoreError::Io(e) => StoreError::Io(std::io::Error::new(e.kind(), e.to_string())),
        StoreError::CorruptPage { page_id, reason } => StoreError::CorruptPage {
            page_id: *page_id,
            reason: reason.clone(),
        },
        StoreError::CorruptSuperblock(s) => StoreError::CorruptSuperblock(s.clone()),
        StoreError::CorruptWal { offset, reason } => StoreError::CorruptWal {
            offset: *offset,
            reason: reason.clone(),
        },
        StoreError::BranchNotFound(s) => StoreError::BranchNotFound(s.clone()),
        StoreError::BranchAlreadyExists(s) => StoreError::BranchAlreadyExists(s.clone()),
        StoreError::CannotDeleteDefaultBranch(s) => {
            StoreError::CannotDeleteDefaultBranch(s.clone())
        }
        StoreError::SnapshotNotFound(s) => StoreError::SnapshotNotFound(s.clone()),
        StoreError::SnapshotAlreadyExists(s) => StoreError::SnapshotAlreadyExists(s.clone()),
        StoreError::BeforeHistory { branch, oldest_ms } => StoreError::BeforeHistory {
            branch: branch.clone(),
            oldest_ms: *oldest_ms,
        },
        StoreError::CommitNotFound(id) => StoreError::CommitNotFound(*id),
        StoreError::HistoryPruned {
            floor_ms,
            target_ms,
        } => StoreError::HistoryPruned {
            floor_ms: *floor_ms,
            target_ms: *target_ms,
        },
        StoreError::NoCommonAncestor(a, b) => StoreError::NoCommonAncestor(*a, *b),
        StoreError::MergeConflict { count } => StoreError::MergeConflict { count: *count },
        StoreError::KeyTooLarge { len, max } => StoreError::KeyTooLarge {
            len: *len,
            max: *max,
        },
        StoreError::Serialization(s) => StoreError::Serialization(s.clone()),
        StoreError::Poisoned(s) => StoreError::Poisoned(s.clone()),
        StoreError::Locked(s) => StoreError::Locked(s.clone()),
        StoreError::Deadlock => StoreError::Deadlock,
        StoreError::Stopped => StoreError::Stopped,
        StoreError::NeedsOffload => StoreError::NeedsOffload,
        StoreError::QuotaExceeded {
            branch,
            used_bytes,
            limit_bytes,
        } => StoreError::QuotaExceeded {
            branch: branch.clone(),
            used_bytes: *used_bytes,
            limit_bytes: *limit_bytes,
        },
        StoreError::ReadOnly => StoreError::ReadOnly,
        StoreError::Fenced {
            current_term,
            fenced_term,
        } => StoreError::Fenced {
            current_term: *current_term,
            fenced_term: *fenced_term,
        },
    }
}

struct StagedCommitOut {
    commit: CommitId,
    catalog_version: u64,
    lsn: u64,
    term: u64,
    need: Need,
    unsynced_tap: Option<WalFrame>,
    is_finalizer: bool,
    flushed_early: bool,
}

struct PostFinalize {
    need: Need,
    unsynced_tap: Option<WalFrame>,
    sync: bool,
    branch_id: u64,
}

enum WaiterOutcome {
    Pending,
    Done(Result<StagedCommitOut>),
    Baton(Option<Box<WaveState>>),
    BatonUnvalidated {
        ops: Vec<KvOp>,
        message: String,
        stop: Option<Box<dyn Fn() -> bool + Send + Sync>>,
    },
    /// Woken from a parked state without exclusive ownership (barging-friendly: avoids holding
    /// Level-5 leadership hostage behind an OS futex wakeup!).
    Retry,
    RetryUnvalidated {
        ops: Vec<KvOp>,
        message: String,
        stop: Option<Box<dyn Fn() -> bool + Send + Sync>>,
    },
}

const SLOT_SPINNING: u8 = 0;
const SLOT_PARKED: u8 = 1;
const SLOT_DONE: u8 = 2;

/// Maximum concurrent spinning `Validated` waiters per branch combiner (keeps baton handoff
/// syscall-free without burning CPU across all cores or starving the active leader / WAL flusher).
const MAX_SPINNING_WAITERS: usize = 2;

/// Adaptive spin iterations for spinning `Validated` waiters (~4-6 us on Apple Silicon / x86,
/// covering one peer's `validate + apply` without causing spin storms under contention).
const WAIT_SPIN_ITERS: usize = 256;

struct SpinPermit<'a>(&'a AtomicUsize);

impl Drop for SpinPermit<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct WaitSlot {
    /// Atomic fast-path state (`SLOT_SPINNING` / `SLOT_PARKED` / `SLOT_DONE`) enabling
    /// syscall-free adaptive spinning and spinning-only baton handoff.
    state: AtomicU8,
    mu: Mutex<WaiterOutcome>,
    cv: Condvar,
}

impl WaitSlot {
    fn new() -> Self {
        Self {
            state: AtomicU8::new(SLOT_SPINNING),
            mu: Mutex::new(WaiterOutcome::Pending),
            cv: Condvar::new(),
        }
    }

    #[inline]
    fn reset_for_wait(&self, spinning: bool) {
        self.state.store(
            if spinning { SLOT_SPINNING } else { SLOT_PARKED },
            Ordering::Release,
        );
    }

    #[inline]
    fn is_spinning(&self) -> bool {
        self.state.load(Ordering::Acquire) == SLOT_SPINNING
    }

    fn complete(&self, outcome: WaiterOutcome) {
        let was_parked = {
            let mut g = self.mu.lock();
            *g = outcome;
            self.state.swap(SLOT_DONE, Ordering::AcqRel) == SLOT_PARKED
        };
        if was_parked {
            self.cv.notify_one();
        }
    }

    fn wait(&self, permit: Option<SpinPermit<'_>>) -> WaiterOutcome {
        if let Some(permit) = permit {
            for _ in 0..WAIT_SPIN_ITERS {
                if self.state.load(Ordering::Acquire) == SLOT_DONE {
                    let mut g = self.mu.lock();
                    if !matches!(*g, WaiterOutcome::Pending) {
                        return std::mem::replace(&mut *g, WaiterOutcome::Pending);
                    }
                }
                std::hint::spin_loop();
            }
            // Release spin permit BEFORE blocking on Condvar so another active waiter can spin.
            drop(permit);
        }
        let mut g = self.mu.lock();
        loop {
            if !matches!(*g, WaiterOutcome::Pending) {
                return std::mem::replace(&mut *g, WaiterOutcome::Pending);
            }
            self.state.store(SLOT_PARKED, Ordering::Release);
            crate::worker_guard::assert_blocking_allowed("wal_stage_commit");
            self.cv.wait(&mut g);
        }
    }
}

thread_local! {
    static TLS_WAIT_SLOT: RefCell<Option<Arc<WaitSlot>>> = const { RefCell::new(None) };
}

/// Thread-local reusable `Arc<WaitSlot>` guard (zero heap allocations in steady state).
struct ReusableWaitSlot(Option<Arc<WaitSlot>>);

impl ReusableWaitSlot {
    #[inline]
    fn take(spinning: bool) -> Self {
        let slot = TLS_WAIT_SLOT
            .try_with(|cell| {
                cell.try_borrow_mut()
                    .ok()
                    .and_then(|mut opt| opt.take())
                    .filter(|s| Arc::strong_count(s) == 1)
            })
            .ok()
            .flatten()
            .unwrap_or_else(|| Arc::new(WaitSlot::new()));
        slot.reset_for_wait(spinning);
        Self(Some(slot))
    }

    #[inline]
    fn arc(&self) -> &Arc<WaitSlot> {
        self.0.as_ref().expect("slot present")
    }
}

impl Drop for ReusableWaitSlot {
    #[inline]
    fn drop(&mut self) {
        if let Some(slot) = self.0.take()
            && Arc::strong_count(&slot) == 1
        {
            let _ = TLS_WAIT_SLOT.try_with(|cell| {
                if let Ok(mut opt) = cell.try_borrow_mut()
                    && opt.is_none()
                {
                    *opt = Some(slot);
                }
            });
        }
    }
}

enum QueuedReq {
    Unvalidated {
        ops: Vec<KvOp>,
        message: String,
        stop: Option<Box<dyn Fn() -> bool + Send + Sync>>,
        slot: Arc<WaitSlot>,
    },
    Validated {
        slot: Arc<WaitSlot>,
    },
}

impl QueuedReq {
    #[inline]
    fn is_spinning(&self) -> bool {
        match self {
            QueuedReq::Unvalidated { slot, .. } | QueuedReq::Validated { slot } => {
                slot.is_spinning()
            }
        }
    }
}

// 2-bit non-convoy state machine: bit 0 = LOCKED, bit 1 = WAITERS.
const COMBINER_FREE: u8 = 0;
const COMBINER_ACTIVE: u8 = 1;
const COMBINER_FREE_WAITERS: u8 = 2;
const COMBINER_ACTIVE_WAITERS: u8 = 3;
const COMBINER_BIT_LOCKED: u8 = 1;
const COMBINER_BIT_WAITERS: u8 = 2;

/// Maximum number of times spinning waiters may bypass a parked front waiter before the front
/// waiter is strictly served next (guaranteeing bounded progress for parked `Validated` waiters
/// and non-coalesceable DDL / `DeleteRange` / large batches sitting at `q.queue[0]`).
const MAX_SPIN_BYPASSES: u8 = 8;

#[derive(Default)]
struct CombinerQueue {
    queue: VecDeque<QueuedReq>,
    spin_bypasses: u8,
}

/// Per-branch flat-combining queue (Level 5 logical ownership; internal `state` mutex is a strict
/// Level 10 leaf lock never held across I/O, B+Tree mutation, `validate`, or `write_state`).
///
/// Uncontended fast path uses a single lock-free `AtomicU8` CAS (`0 -> 1` on acquire, `1 -> 0` on
/// release) with zero mutex acquisitions and zero heap allocations. Contended release hands
/// leadership directly to a spinning waiter (100 ns cache-to-cache, zero futex) or unlocks with
/// barging (`FREE_WAITERS`) while waking one parked waiter to avoid FIFO OS futex convoys.
#[derive(Default)]
struct BranchCombiner {
    fast: AtomicU8,
    spinning: AtomicUsize,
    state: Mutex<CombinerQueue>,
}

impl BranchCombiner {
    #[inline]
    fn try_claim_spin(&self) -> Option<SpinPermit<'_>> {
        let mut cur = self.spinning.load(Ordering::Relaxed);
        while cur < MAX_SPINNING_WAITERS {
            match self.spinning.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(SpinPermit(&self.spinning)),
                Err(next) => cur = next,
            }
        }
        None
    }

    #[inline]
    fn try_acquire_fast(&self) -> bool {
        let cur = self.fast.load(Ordering::Relaxed);
        if cur & COMBINER_BIT_LOCKED != 0 {
            return false;
        }
        self.fast
            .compare_exchange(
                cur,
                cur | COMBINER_BIT_LOCKED,
                Ordering::Acquire,
                Ordering::Relaxed,
            )
            .is_ok()
    }

    #[inline]
    fn has_waiters(&self) -> bool {
        self.fast.load(Ordering::Acquire) & COMBINER_BIT_WAITERS != 0
    }

    /// Release Level-5 leadership: hand directly to a spinning waiter (zero futex!) or release
    /// lock (`FREE` / `FREE_WAITERS`) and wake one parked waiter for barging-friendly re-acquire.
    fn release_or_handoff(&self) {
        // Lock-free uncontended release fast path: succeeds iff no waiter ever set
        // `COMBINER_BIT_WAITERS`.
        if self
            .fast
            .compare_exchange(
                COMBINER_ACTIVE,
                COMBINER_FREE,
                Ordering::Release,
                Ordering::Acquire,
            )
            .is_ok()
        {
            return;
        }
        enum Wake {
            None,
            Direct(QueuedReq),
            Retry(QueuedReq),
        }
        let wake = {
            let mut q = self.state.lock();
            let front_parked = q.queue.front().is_some_and(|req| !req.is_spinning());
            let force_front = front_parked && q.spin_bypasses >= MAX_SPIN_BYPASSES;
            if force_front {
                let req = q.queue.pop_front().unwrap();
                q.spin_bypasses = 0;
                let next_fast = if q.queue.is_empty() {
                    COMBINER_ACTIVE
                } else {
                    COMBINER_ACTIVE_WAITERS
                };
                self.fast.store(next_fast, Ordering::Release);
                Wake::Direct(req)
            } else if let Some(idx) = q.queue.iter().position(QueuedReq::is_spinning) {
                let req = q.queue.remove(idx).unwrap();
                if idx == 0 {
                    q.spin_bypasses = 0;
                } else {
                    q.spin_bypasses = q.spin_bypasses.saturating_add(1);
                }
                let next_fast = if q.queue.is_empty() {
                    COMBINER_ACTIVE
                } else {
                    COMBINER_ACTIVE_WAITERS
                };
                self.fast.store(next_fast, Ordering::Release);
                Wake::Direct(req)
            } else {
                let front = q.queue.pop_front();
                q.spin_bypasses = 0;
                let next_fast = if q.queue.is_empty() {
                    COMBINER_FREE
                } else {
                    COMBINER_FREE_WAITERS
                };
                self.fast.store(next_fast, Ordering::Release);
                match front {
                    Some(req) => Wake::Retry(req),
                    None => Wake::None,
                }
            }
        };
        match wake {
            Wake::None => {}
            Wake::Direct(QueuedReq::Validated { slot }) => {
                slot.complete(WaiterOutcome::Baton(None));
            }
            Wake::Direct(QueuedReq::Unvalidated {
                ops,
                message,
                stop,
                slot,
            }) => {
                slot.complete(WaiterOutcome::BatonUnvalidated { ops, message, stop });
            }
            Wake::Retry(QueuedReq::Validated { slot }) => {
                slot.complete(WaiterOutcome::Retry);
            }
            Wake::Retry(QueuedReq::Unvalidated {
                ops,
                message,
                stop,
                slot,
            }) => {
                slot.complete(WaiterOutcome::RetryUnvalidated { ops, message, stop });
            }
        }
    }

    /// Pop the oldest `Validated` waiter that is currently spinning on a CPU core (avoiding
    /// holding an in-flight `WaveState` hostage behind an OS futex wakeup!), respecting
    /// `MAX_SPIN_BYPASSES` so a parked front waiter (e.g. DDL or `> MAX_SPINNING_WAITERS` client)
    /// is never starved.
    fn try_pop_spinning_validated(&self) -> Option<Arc<WaitSlot>> {
        if !self.has_waiters() {
            return None;
        }
        let mut q = self.state.lock();
        let front_parked = q.queue.front().is_some_and(|req| !req.is_spinning());
        if front_parked && q.spin_bypasses >= MAX_SPIN_BYPASSES {
            return None;
        }
        let idx = q
            .queue
            .iter()
            .position(|req| matches!(req, QueuedReq::Validated { slot } if slot.is_spinning()))?;
        let Some(QueuedReq::Validated { slot }) = q.queue.remove(idx) else {
            unreachable!();
        };
        if idx == 0 {
            q.spin_bypasses = 0;
        } else {
            q.spin_bypasses = q.spin_bypasses.saturating_add(1);
        }
        let next_fast = if q.queue.is_empty() {
            COMBINER_ACTIVE
        } else {
            COMBINER_ACTIVE_WAITERS
        };
        self.fast.store(next_fast, Ordering::Release);
        Some(slot)
    }
}

/// RAII guard guaranteeing Level-5 leadership is always released or handed off, even on panic.
struct LeaderGuard<'a> {
    combiner: &'a BranchCombiner,
    armed: bool,
}

impl<'a> LeaderGuard<'a> {
    #[inline]
    fn new(combiner: &'a BranchCombiner) -> Self {
        Self {
            combiner,
            armed: true,
        }
    }

    /// Atomically transfer leadership to another thread (e.g. baton pass).
    #[inline]
    fn disarm(&mut self) {
        self.armed = false;
    }

    #[inline]
    fn release_now(&mut self) {
        if self.armed {
            self.armed = false;
            self.combiner.release_or_handoff();
        }
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            self.combiner.release_or_handoff();
        }
    }
}

/// In-flight coalescing CoW wave owned exclusively by the current Level-5 leader/baton-holder.
struct WaveState {
    core: Arc<StoreCore>,
    branch: String,
    branch_id: u64,
    base_head: CommitId,
    base_parent_ts: u64,
    base_root: PageId,
    cur_root: PageId,
    base_pin: Option<ReadSnapshot>,
    staged: Option<StagedPages>,
    /// Combined ops of all accepted transactions in this wave, in exact validation order.
    combined_ops: Vec<KvOp>,
    /// Per-transaction `(start, end)` slices into `combined_ops` so commit listeners receive one
    /// exact `CommitEvent` per coalesced transaction (in exact validation order) with zero
    /// overhead when no listeners are registered.
    op_ranges: Vec<(usize, usize)>,
    message: String,
    tx_count: usize,
    approx_wal_bytes: u64,
    followers: Vec<Arc<WaitSlot>>,
    staged_step: u64,
}

impl WaveState {
    fn fail_followers(&mut self, err: &StoreError) {
        for slot in self.followers.drain(..) {
            slot.complete(WaiterOutcome::Done(Err(clone_store_error(err))));
        }
    }

    fn complete_followers(&mut self, out: &StagedCommitOut) {
        for slot in self.followers.drain(..) {
            slot.complete(WaiterOutcome::Done(Ok(StagedCommitOut {
                commit: out.commit,
                catalog_version: out.catalog_version,
                lsn: out.lsn,
                term: out.term,
                need: Need::No,
                unsynced_tap: None,
                is_finalizer: false,
                flushed_early: true,
            })));
        }
    }
}

impl Drop for WaveState {
    fn drop(&mut self) {
        if let Some(mut staged) = self.staged.take() {
            staged.rollback_with(&self.core.cache, &self.core.page_pool);
        }
        if !self.followers.is_empty() {
            let err = StoreError::Io(std::io::Error::other("coalesced commit wave aborted"));
            self.fail_followers(&err);
        }
    }
}

#[inline]
fn is_coalesceable_batch(ops: &[KvOp], message: &str) -> bool {
    ops.len() < 128
        && !StoreCore::touches_schema(ops)
        && !is_ddl_message(message)
        && !ops.iter().any(|op| matches!(op, KvOp::DeleteRange { .. }))
}

/// Pre-validate `stop`, key lengths, and WAL payload byte delta before touching a shared `PageAlloc`.
fn precheck_coalesce_ops(
    ops: &[KvOp],
    stop: Option<&(dyn Fn() -> bool + Send + Sync)>,
) -> Result<u64> {
    if stop.is_some_and(|s| s()) {
        return Err(StoreError::Stopped);
    }
    let mut bytes = 0u64;
    for op in ops {
        match op {
            KvOp::Put { key, value } => {
                if key.len() > MAX_KEY_LEN {
                    return Err(StoreError::KeyTooLarge {
                        len: key.len(),
                        max: MAX_KEY_LEN,
                    });
                }
                if u32::try_from(value.len()).is_err() {
                    return Err(StoreError::Serialization(
                        "WAL field exceeds 4 GiB limit".into(),
                    ));
                }
                bytes = bytes.saturating_add(1 + 4 + key.len() as u64 + 4 + value.len() as u64);
            }
            KvOp::Delete { key } => {
                if u32::try_from(key.len()).is_err() {
                    return Err(StoreError::Serialization(
                        "WAL field exceeds 4 GiB limit".into(),
                    ));
                }
                bytes = bytes.saturating_add(1 + 4 + key.len() as u64);
            }
            KvOp::DeleteRange { start, end } => {
                if u32::try_from(start.len()).is_err() || u32::try_from(end.len()).is_err() {
                    return Err(StoreError::Serialization(
                        "WAL field exceeds 4 GiB limit".into(),
                    ));
                }
                bytes = bytes.saturating_add(1 + 4 + start.len() as u64 + 4 + end.len() as u64);
            }
        }
    }
    Ok(bytes)
}

/// Callback invoked whenever the store's PacificA [`StoreRole`] transitions.
pub type RoleListener = Arc<dyn Fn(StoreRole) + Send + Sync>;

/// Shared immutable/concurrent resources enabling lock-free parallel MVCC reads and parallel
/// cross-branch CoW writes with same-branch leader/follower flat-combined CoW batch coalescing.
///
/// Strict global lock hierarchy (never acquire an earlier lock while holding a later one):
/// 1. `role_transition_lock`
/// 2. `gc_lock`
/// 3. `checkpoint_lock`
/// 4. `prep_gate` (`.read()` for parallel `CommitBatch` prep; `.write()` for checkpoint inner,
///    GC snapshots, metadata ops, `CommitMergeBatch`, audit, role transitions, standby apply)
/// 5. per-branch combiner leadership (`default_branch_combiner` or `branch_combiners[branch_id]`,
///    at most one active leader/baton-holder per branch at a time)
/// 6. `write_state`
/// 7. `writeback.next` -> `writeback.file` (held across `write_meta` / `flusher.reset` in
///    `checkpoint_inner`; `Writeback` never takes `dag`, `page_pool`, or `flusher`)
/// 8. `dag`
/// 9. `page_pool` (leaf lock — never acquires any lock above or `cache`)
/// 10. leaf locks (`cache` shards, `flusher.file` -> `flusher.state`, `writeback.state`,
///     `pinned_readers`, `quotas`, `standard_branches`, `sequences`, `pending_notifies`,
///     `branch_combiners` map, `BranchCombiner::state`, `WaitSlot::mu`)
struct StoreCore {
    /// Dropped first: these finish writing before `_dir_lock` lets another process in.
    flusher: Flusher,
    writeback: Writeback,
    data_io: Arc<dyn StorageIo>,
    wal_io: Arc<dyn StorageIo>,
    clock: Arc<dyn Clock>,
    config: StoreConfig,
    /// 64-shard concurrent page cache (parallel readers never block each other or writers).
    cache: Arc<PageCache>,
    /// Commit/Branch/Snapshot DAG behind RwLock: readers take brief shared lock to resolve head.
    dag: RwLock<DagState>,
    /// Active pinned reader commit refcounts for epoch-based GC.
    pinned_readers: Mutex<FxHashMap<CommitId, usize>>,
    /// Point reads in progress that are not in `pinned_readers`.
    point_reads: PointReads,
    /// Taken for writing by GC. Taken before `checkpoint_lock`.
    gc_lock: RwLock<GcState>,
    /// Held during a checkpoint. Commits can be added meanwhile, but none removed. Taken before
    /// `prep_gate` and `write_state`.
    checkpoint_lock: Mutex<()>,
    online_checkpoints: AtomicU64,
    /// Active history retention / thinning policy applied by [`KvistStore::vacuum`].
    history_policy: RwLock<HistoryPolicy>,
    /// Incremented whenever tiered thinning drops commits or `undone` edges, so cached branch
    /// timelines refresh cleanly even when `history_floor_ms` did not move.
    history_prune_epoch: AtomicU64,
    /// Cross-branch parallel CoW preparation gate (Level 4): `CommitBatch` writers take `.read()`,
    /// while exclusive operations (checkpoint finalize, GC window snapshots, metadata ops, audit,
    /// role transitions) take `.write()`. Padded to avoid false sharing with `write_state`.
    prep_gate: CacheLine<RwLock<()>>,
    /// Immutable default branch name and ID for zero-HashMap fast-path locking on `"main"`.
    default_branch_name: String,
    default_branch_id: u64,
    /// Per-branch flat-combining coordinator for the default branch (Level 5), cache-line padded.
    default_branch_combiner: CacheLine<BranchCombiner>,
    /// Per-branch flat-combining coordinators keyed by immutable `BranchInfo::id` (Level 5).
    /// The map mutex is a leaf lock held only to clone the `Arc<BranchCombiner>` (or remove on delete).
    branch_combiners: Mutex<FxHashMap<u64, Arc<BranchCombiner>>>,
    /// Thread-safe leaf page allocator shared by parallel CoW writers and online checkpoints
    /// (Level 8), cache-line padded.
    page_pool: CacheLine<SharedPagePool>,
    /// Lock-free monotonic transaction ID for transient CoW page ownership tracking.
    next_tx_id: CacheLine<AtomicU64>,
    /// Serialized commit-stamp & WAL coordinator (Level 6), cache-line padded.
    write_state: CacheLine<Mutex<WriteState>>,
    /// Lock-free fast-path writability mirror (`!read_only && !poisoned && Primary`).
    writable_fast: AtomicBool,
    /// Lock-free cached B+Tree root PageId for `"main"` (1ns Acquire read, zero RwLock contention!).
    main_root_page: CacheLine<AtomicU64>,
    /// 64-shard per-row lock table for `READ COMMITTED` EvalPlanQual concurrency.
    locks: Arc<LockTable>,
    /// Lock-free monotonic counter for keyless table implicit rowids (zero `seq_key` contention!).
    implicit_rowid_seq: AtomicU64,
    sql_xid_seq: AtomicU64,
    /// Reactive commit listeners (powers live CDC, SSE invalidation, and PG `LISTEN`/`NOTIFY`).
    commit_listeners: RwLock<Vec<CommitListener>>,
    /// States of sequences per branch and key.
    sequences: Mutex<SequenceMap>,
    /// Next values by branch and key.
    counters: Mutex<HashMap<(String, Vec<u8>), u64>>,
    /// Set once by the first failed checkpoint or unsynced write. Memory and disk may then differ,
    /// so every later write is refused until the database is reopened and recovered.
    poisoned: OnceLock<String>,
    /// Held for the lifetime of the store so no other process can open the same files.
    _dir_lock: Option<Arc<DirLock>>,
    /// Rich post-fsync commit event listeners (powers table-level invalidation & ReadSet reactivity).
    commit_event_listeners: RwLock<Vec<CommitEventListener>>,
    /// Store-aware post-fsync commit event listeners (no `Arc<StoreShared>` capture cycle).
    commit_store_event_listeners: RwLock<Vec<CommitStoreEventListener>>,
    /// Pending durable notifications queued by WAL LSN so group-commit callbacks fire in strict
    /// order (a coalesced wave emits one notification per accepted transaction at the shared LSN).
    pending_notifies: Mutex<BTreeMap<u64, Vec<PendingNotify>>>,
    /// Calls listeners for one commit after the other. Listeners may commit themselves.
    dispatch: ReentrantMutex<Dispatch>,
    /// Lock-free fast-path flags avoiding RwLock contention on hot write paths when no listeners exist.
    has_commit_listeners: AtomicBool,
    has_commit_event_listeners: AtomicBool,
    branch_delete_listeners: RwLock<Vec<BranchDeleteListener>>,
    /// Number of branches deleted since the store was opened.
    branch_deletes: AtomicU64,
    /// In-memory Convex-style ReadSet registry shared across all sessions on this store.
    reactive: Arc<ReactiveRegistry>,
    /// In-memory per-branch CoW delta storage quotas and fast-path byte estimates (leaf lock).
    quotas: Mutex<BranchQuotas>,
    /// Lock-free fast-path flag (`true` iff `default_limit.is_some() || !overrides.is_empty()`).
    has_branch_quotas: AtomicBool,
    /// Immutable `BranchInfo::id` set for branches assigned [`WriteTier::Standard`] (leaf lock).
    standard_branches: Mutex<FxHashSet<u64>>,
    /// Lock-free count of [`WriteTier::Standard`] branches (fast-path skip when `0`).
    standard_branch_count: AtomicUsize,
    #[cfg(test)]
    prune_after_plan_hook: PruneHook,
    #[cfg(test)]
    prune_chunk_hook: PruneHook,
    /// True if opened via `open_read_only` (underlying files cannot be written).
    read_only_handle: bool,
    /// Active PacificA role (enforces fail-closed write fencing).
    role: RwLock<StoreRole>,
    /// Monotonic counter bumped on every role transition (observed by SQL sessions).
    role_epoch: AtomicU64,
    /// Current PacificA term mirrored lock-free for fast fencing error construction.
    current_term: AtomicU64,
    /// Highest fenced term mirrored lock-free.
    fenced_term: AtomicU64,
    /// Cluster identifier persisted in the superblock HA trailer.
    cluster_id: RwLock<u128>,
    /// Subscribers notified synchronously whenever the store's PacificA role changes.
    role_listeners: RwLock<Vec<(u64, RoleListener)>>,
    /// Serializes PacificA role/term transitions (`promote_to_primary`, `demote_to_standby`,
    /// `fence`) WITHOUT blocking on `checkpoint_lock` during online `write_in_advance()`.
    /// Lock order: `role_transition_lock` -> `checkpoint_lock` -> `prep_gate` -> `write_state`.
    role_transition_lock: Mutex<()>,
}

impl StoreCore {
    #[inline]
    fn lock_exclusive_write(&self) -> ExclusiveWriteGuard<'_> {
        let _prep = self.prep_gate.write();
        let ws = self.write_state.lock();
        ExclusiveWriteGuard { ws, _prep }
    }

    #[inline]
    fn has_listeners(&self) -> bool {
        self.has_commit_listeners.load(Ordering::Acquire)
            || self.has_commit_event_listeners.load(Ordering::Acquire)
    }

    /// Build `PendingNotify` for a `CommitBatch` (`commit_id` and `timestamp_ms` are filled in at
    /// stamp time). Populates `written_keys` / `deleted_ranges` iff `include_event_keys` is true.
    fn build_notify_meta_batch(
        &self,
        branch: &str,
        ops: &[KvOp],
        include_event_keys: bool,
    ) -> PendingNotify {
        let mut written_keys = Vec::new();
        let mut deleted_ranges = Vec::new();
        if include_event_keys {
            for kv in ops {
                match kv {
                    KvOp::Put { key, .. } | KvOp::Delete { key } => {
                        written_keys.push(key.clone());
                    }
                    KvOp::DeleteRange { start, end } if start < end => {
                        deleted_ranges.push(KeyRange::new(Some(start.clone()), Some(end.clone())));
                    }
                    KvOp::DeleteRange { .. } => {}
                }
            }
            written_keys.sort();
            written_keys.dedup();
            KeyRange::merge(&mut deleted_ranges);
        }
        PendingNotify {
            branch: branch.to_string(),
            commit_id: CommitId(0),
            timestamp_ms: 0,
            written_keys,
            deleted_ranges,
            full_branch_invalidation: false,
            rewound: false,
        }
    }

    #[inline]
    fn touches_schema(ops: &[KvOp]) -> bool {
        ops.iter().any(|kv| match kv {
            KvOp::Put { key, .. } | KvOp::Delete { key } => is_schema_key(key),
            KvOp::DeleteRange { start, end } => {
                start < end
                    && (is_schema_key(start)
                        || strip_database_prefix(start)
                            .first()
                            .is_none_or(|&b| b <= 0x01))
            }
        })
    }

    /// What to tell commit listeners about `op`; `commit_id` is filled in once it is applied.
    fn notify_meta(&self, op: &WalOp) -> Option<PendingNotify> {
        if !self.has_listeners() {
            return None;
        }
        let (branch, timestamp_ms, ops, rewound) = match op {
            WalOp::CommitBatch {
                branch,
                ops,
                timestamp_ms,
                ..
            }
            | WalOp::CommitMergeBatch {
                branch,
                ops,
                timestamp_ms,
                ..
            } => (branch, *timestamp_ms, Some(ops), false),
            WalOp::MergeBranch {
                target,
                timestamp_ms,
                ..
            } => (target, *timestamp_ms, None, false),
            WalOp::RestoreSnapshot { target_branch, .. } => {
                (target_branch, self.clock.now_ms(), None, true)
            }
            WalOp::ResetBranch { name, .. } => (name, self.clock.now_ms(), None, true),
            WalOp::PublishBranchRoot {
                target: branch,
                timestamp_ms,
                ..
            } => (branch, *timestamp_ms, None, false),
            WalOp::RestoreCommit {
                branch,
                timestamp_ms,
                ..
            } => (branch, *timestamp_ms, None, true),
            _ => return None,
        };
        let mut written_keys = Vec::new();
        let mut deleted_ranges = Vec::new();
        if let Some(ops) = ops
            && self.has_commit_event_listeners.load(Ordering::Acquire)
        {
            for kv in ops {
                match kv {
                    KvOp::Put { key, .. } | KvOp::Delete { key } => {
                        written_keys.push(key.clone());
                    }
                    KvOp::DeleteRange { start, end } if start < end => {
                        deleted_ranges.push(KeyRange::new(Some(start.clone()), Some(end.clone())));
                    }
                    KvOp::DeleteRange { .. } => {}
                }
            }
            written_keys.sort();
            written_keys.dedup();
            KeyRange::merge(&mut deleted_ranges);
        }
        Some(PendingNotify {
            branch: branch.clone(),
            commit_id: CommitId(0),
            timestamp_ms,
            written_keys,
            deleted_ranges,
            full_branch_invalidation: ops.is_none(),
            rewound,
        })
    }

    /// Assign a monotonic commit timestamp under `write_state`, after `validate` has finalized
    /// `op`, so waiting writers and backward clock steps never put an older timestamp on top of a
    /// newer branch head.
    fn stamp_timestamp(&self, op: &mut WalOp) {
        let now = self.clock.now_ms();
        let dag = self.dag.read();
        let head_ts = |branch: &str| {
            dag.branch(branch)
                .ok()
                .and_then(|b| dag.commit(b.head).ok())
                .map_or(0, |c| c.timestamp_ms)
        };
        match op {
            WalOp::CommitBatch {
                branch,
                timestamp_ms,
                ..
            }
            | WalOp::CommitMergeBatch {
                branch,
                timestamp_ms,
                ..
            } => *timestamp_ms = now.max(head_ts(branch)),
            WalOp::RestoreCommit {
                branch,
                commit,
                timestamp_ms,
                ..
            } => {
                let target_ts = dag.commit(*commit).map_or(0, |c| c.timestamp_ms);
                *timestamp_ms = now.max(head_ts(branch)).max(target_ts);
            }
            WalOp::MergeBranch {
                target,
                timestamp_ms,
                ..
            } => *timestamp_ms = now.max(head_ts(target)),
            WalOp::PublishBranchRoot {
                target,
                create_target,
                timestamp_ms,
                ..
            } => {
                *timestamp_ms = if *create_target {
                    now
                } else {
                    now.max(head_ts(target))
                };
            }
            _ => {}
        }
    }

    #[inline]
    fn check_writable(&self) -> Result<()> {
        if self.writable_fast.load(Ordering::Acquire) {
            return Ok(());
        }
        self.check_writable_slow()
    }

    #[cold]
    fn check_writable_slow(&self) -> Result<()> {
        if let Some(e) = self.poisoned.get() {
            return Err(StoreError::Poisoned(e.clone()));
        }
        if self.read_only_handle {
            return Err(StoreError::ReadOnly);
        }
        match *self.role.read() {
            StoreRole::Primary { .. } => Ok(()),
            StoreRole::Standby { .. } => Err(StoreError::ReadOnly),
            StoreRole::Fenced { fenced_term } => Err(StoreError::Fenced {
                current_term: self.current_term.load(Ordering::Acquire),
                fenced_term,
            }),
        }
    }

    fn mark_poisoned(&self, msg: String) {
        let _ = self.poisoned.set(msg);
        self.writable_fast.store(false, Ordering::SeqCst);
        self.writeback.mark_poisoned();
    }

    /// Writable handle check for maintenance operations (checkpoints, standby WAL apply) that are
    /// valid on a writable `Standby` as well as `Primary`, while still refusing poisoned,
    /// `open_read_only`, and `Fenced` stores.
    fn check_not_fenced_or_readonly_handle(&self) -> Result<()> {
        if let Some(e) = self.poisoned.get() {
            return Err(StoreError::Poisoned(e.clone()));
        }
        if self.read_only_handle {
            return Err(StoreError::ReadOnly);
        }
        if let StoreRole::Fenced { fenced_term } = *self.role.read() {
            return Err(StoreError::Fenced {
                current_term: self.current_term.load(Ordering::Acquire),
                fenced_term,
            });
        }
        Ok(())
    }

    fn set_role_in_memory(&self, new_role: StoreRole, term: u64, fenced_term: u64) {
        self.current_term.store(term, Ordering::Release);
        self.fenced_term.store(fenced_term, Ordering::Release);
        {
            let mut role = self.role.write();
            *role = new_role;
            if !self.read_only_handle
                && self.poisoned.get().is_none()
                && matches!(new_role, StoreRole::Primary { .. })
            {
                self.writable_fast.store(true, Ordering::SeqCst);
                if self.poisoned.get().is_some() {
                    self.writable_fast.store(false, Ordering::SeqCst);
                }
            } else {
                self.writable_fast.store(false, Ordering::SeqCst);
            }
        }
        self.role_epoch.fetch_add(1, Ordering::AcqRel);
        let listeners: Vec<RoleListener> = self
            .role_listeners
            .read()
            .iter()
            .map(|(_, f)| Arc::clone(f))
            .collect();
        for listener in listeners {
            listener(new_role);
        }
    }

    /// Atomically persist updated HA metadata (`cluster_id`, `term`, `fenced_term`, `role`) to
    /// both superblock slots without discarding active WAL records or exposing uncheckpointed
    /// `next_page_id` / `commit_seq` allocations, and without mutating `ws.superblock` on I/O
    /// failure. Caller must hold `checkpoint_lock` and `write_state`.
    fn persist_superblock_metadata(
        &self,
        ws: &mut WriteState,
        cluster_id: u128,
        term: u64,
        fenced_term: u64,
        role: SuperblockRole,
    ) -> Result<()> {
        if ws.on_disk_superblock.dag_meta_page == 0 {
            let prev = (
                ws.superblock.cluster_id,
                ws.superblock.term,
                ws.superblock.fenced_term,
                ws.superblock.role,
            );
            ws.superblock.cluster_id = cluster_id;
            ws.superblock.term = term;
            ws.superblock.fenced_term = fenced_term;
            ws.superblock.role = role;
            let res = self.checkpoint_inner(ws, None);
            if res.is_err() {
                (
                    ws.superblock.cluster_id,
                    ws.superblock.term,
                    ws.superblock.fenced_term,
                    ws.superblock.role,
                ) = prev;
                return self.poison_on_err(res);
            }
            return Ok(());
        }
        let mut next_sb = ws.on_disk_superblock.clone();
        next_sb.generation = ws.superblock.generation + 1;
        next_sb.cluster_id = cluster_id;
        next_sb.term = term;
        next_sb.fenced_term = fenced_term;
        next_sb.role = role;
        next_sb.write_to(&*self.data_io)?;
        self.data_io.sync()?;
        next_sb.write_copy_to(&*self.data_io)?;
        self.data_io.sync()?;
        ws.superblock.generation = next_sb.generation;
        ws.superblock.cluster_id = cluster_id;
        ws.superblock.term = term;
        ws.superblock.fenced_term = fenced_term;
        ws.superblock.role = role;
        ws.on_disk_superblock = next_sb;
        Ok(())
    }

    /// Refuse all further writes if `res` failed.
    fn poison_on_err<T>(&self, res: Result<T>) -> Result<T> {
        if let Err(e) = &res {
            self.mark_poisoned(e.to_string());
        }
        res
    }

    #[inline]
    fn branch_has_quota(&self, branch_id: u64) -> bool {
        if !self.has_branch_quotas.load(Ordering::Acquire) {
            return false;
        }
        self.quotas.lock().effective_limit(branch_id).is_some()
    }

    #[inline]
    fn write_tier_for_branch_id(&self, branch_id: u64) -> WriteTier {
        if self.standard_branch_count.load(Ordering::Acquire) == 0 {
            return WriteTier::Protected;
        }
        if self.standard_branches.lock().contains(&branch_id) {
            WriteTier::Standard
        } else {
            WriteTier::Protected
        }
    }

    #[inline]
    fn write_tier_for_branch(&self, branch: &str) -> WriteTier {
        if self.standard_branch_count.load(Ordering::Acquire) == 0 {
            return WriteTier::Protected;
        }
        let Some(branch_id) = self.dag.read().branches.get(branch).map(|b| b.id) else {
            return WriteTier::Protected;
        };
        self.write_tier_for_branch_id(branch_id)
    }

    fn unpin(&self, commit: CommitId) {
        let mut pins = self.pinned_readers.lock();
        if let Some(n) = pins.get_mut(&commit) {
            *n -= 1;
            if *n == 0 {
                pins.remove(&commit);
            }
        }
    }

    #[inline]
    fn sync_main_root(&self, dag: &DagState) {
        if let Some(mb) = dag.branches.get("main")
            && let Ok(c) = dag.commit(mb.head)
        {
            self.main_root_page.store(c.root_page, Ordering::Release);
        }
    }

    /// Check `branch`'s CoW delta quota for a candidate `new_root` before publishing or WAL append.
    ///
    /// Fast path: O(1) when `estimated_delta + commit_bytes <= limit`.
    /// Slow path: O(delta * height) exact exclusive page count relative to the branch's fork base.
    /// Returns `Ok(Some(new_estimate))` when a quota is active and satisfied, `Ok(None)` when
    /// unlimited, or `Err(StoreError::QuotaExceeded { .. })` if the candidate exceeds the limit.
    #[allow(clippy::too_many_arguments)]
    fn check_branch_quota(
        &self,
        branch: &str,
        branch_id: u64,
        new_root: PageId,
        staged: Option<&FxHashMap<PageId, Page>>,
        commit_bytes: u64,
        use_fast_path: bool,
        base_root_fn: impl FnOnce() -> Result<PageId>,
    ) -> Result<Option<u64>> {
        if !self.has_branch_quotas.load(Ordering::Acquire) {
            return Ok(None);
        }
        let (limit, cached_estimate) = {
            let quotas = self.quotas.lock();
            (
                quotas.effective_limit(branch_id),
                quotas.estimated_delta.get(&branch_id).copied(),
            )
        };
        let Some(limit_bytes) = limit else {
            return Ok(None);
        };
        if use_fast_path && let Some(est) = cached_estimate {
            let projected = est.saturating_add(commit_bytes);
            if projected <= limit_bytes {
                return Ok(Some(projected));
            }
        }
        let base_root = base_root_fn()?;
        let exact_pages =
            btree_count_exclusive_pages(&*self.data_io, &self.cache, staged, new_root, base_root)?;
        let used_bytes = exact_pages.saturating_mul(PAGE_SIZE as u64);
        if used_bytes > limit_bytes {
            return Err(StoreError::QuotaExceeded {
                branch: branch.to_string(),
                used_bytes,
                limit_bytes,
            });
        }
        Ok(Some(used_bytes))
    }

    /// Apply a batch of writes to `branch`. Readers are only held up while the new root is
    /// published, not while the tree changes: pages in use are never modified.
    fn apply_batch(
        &self,
        ws: &mut WriteState,
        (branch, ops): (&str, &[KvOp]),
        second_parent: Option<CommitId>,
        timestamp_ms: u64,
        message: &str,
        limits: Limits<'_>,
    ) -> Result<CommitId> {
        // Only the holder of `write_state` changes the DAG, so the head stays the same.
        let (branch_id, head, parent_ts, mut root) = {
            let dag = self.dag.read();
            if let Some(p) = second_parent {
                dag.commit(p)?;
            }
            let b = dag.branch(branch)?;
            let head = b.head;
            let head_node = dag.commit(head)?;
            (b.id, head, head_node.timestamp_ms, head_node.root_page)
        };
        let tx_id = self.next_tx_id.fetch_add(1, Ordering::Relaxed);

        let mut alloc = PageAlloc::new_pooled(&*self.data_io, &self.cache, &self.page_pool, tx_id);
        alloc.skip_hashes = true;
        alloc.stop = limits.stop;
        let mut applied = Self::apply_ops_staged(&mut alloc, root, ops);
        if let Err(StoreError::CorruptPage { .. }) = applied {
            alloc.rollback();
            // Maybe nothing is wrong except that the tree is too high.
            let keys = ops
                .iter()
                .flat_map(|op| match op {
                    KvOp::Put { key, .. } | KvOp::Delete { key } => [Some(key.as_slice()), None],
                    KvOp::DeleteRange { start, end } => {
                        [Some(start.as_slice()), Some(end.as_slice())]
                    }
                })
                .flatten();
            if let Ok(flat) = btree_flatten_if_high(&mut alloc, root, keys)
                && flat != root
            {
                applied = Self::apply_ops_staged(&mut alloc, flat, ops);
            }
        }
        if applied.is_err() {
            alloc.rollback();
        }
        root = applied?;

        let new_estimate = if limits.enforce_quota {
            let commit_bytes = (alloc.owned_in_tx.len() as u64).saturating_mul(PAGE_SIZE as u64);
            let checked = self.check_branch_quota(
                branch,
                branch_id,
                root,
                Some(&alloc.staged),
                commit_bytes,
                second_parent.is_none(),
                || {
                    let dag = self.dag.read();
                    let b = dag.branch(branch)?;
                    Ok(dag
                        .find_fork_base(b, second_parent)
                        .and_then(|cid| dag.commit(cid).ok())
                        .map_or(0, |c| c.root_page))
                },
            );
            match checked {
                Ok(est) => est,
                Err(e) => {
                    alloc.rollback();
                    return Err(e);
                }
            }
        } else {
            None
        };

        if let Err(e) = alloc.finish_batch(root) {
            alloc.rollback();
            return Err(e);
        }

        let touches_schema = Self::touches_schema(ops);
        let mut dag = self.dag.write();
        let cid = dag.add_commit(
            Some(head),
            second_parent,
            root,
            timestamp_ms,
            message.to_string(),
        );
        if let Some(b) = dag.branches.get_mut(branch) {
            b.head = cid;
            if touches_schema {
                // Before anyone can see the new head: they must never use it with the old version.
                b.catalog.bump();
            }
        }
        alloc.commit();
        if self.has_branch_quotas.load(Ordering::Acquire) {
            let mut quotas = self.quotas.lock();
            if second_parent.is_some() {
                quotas.invalidate_dependents(branch_id, branch == dag.default_branch, false);
            }
            match new_estimate {
                Some(est) => {
                    quotas.estimated_delta.insert(branch_id, est);
                }
                None => {
                    quotas.estimated_delta.remove(&branch_id);
                }
            }
        }
        self.sync_main_root(&dag);
        ws.superblock.commit_seq = cid.0;
        if second_parent.is_some() || timestamp_ms < parent_ts {
            ws.prune_epoch += 1;
        } else {
            ws.min_commit_ts_since_prune = ws
                .min_commit_ts_since_prune
                .min(timestamp_ms)
                .min(parent_ts);
            ws.max_commit_ts_since_prune = ws.max_commit_ts_since_prune.max(timestamp_ms);
        }
        Ok(cid)
    }

    /// Apply point `Put`/`Delete` ops incrementally via per-key `btree_put`/`btree_delete` so
    /// overwriting a key whose prior overflow value was allocated earlier in the SAME `PageAlloc`
    /// wave always releases the superseded overflow chain via `PageAlloc::release_overflow`.
    fn apply_point_ops_incremental(
        alloc: &mut PageAlloc<'_>,
        mut root: PageId,
        ops: &[KvOp],
    ) -> Result<PageId> {
        for kv in ops {
            root = match kv {
                KvOp::Put { key, value } => btree_put(alloc, root, key, value)?,
                KvOp::Delete { key } => btree_delete(alloc, root, key)?.0,
                KvOp::DeleteRange { start, end } => {
                    crate::btree::btree_delete_range(alloc, root, start, end)?
                }
            };
        }
        Ok(root)
    }

    /// Apply `ops` into `alloc.staged` and return the candidate new root without flushing staged
    /// pages into the shared cache yet.
    fn apply_ops_staged(
        alloc: &mut PageAlloc<'_>,
        mut root: PageId,
        ops: &[KvOp],
    ) -> Result<PageId> {
        if ops.iter().any(|o| matches!(o, KvOp::DeleteRange { .. })) {
            let mut seg_start = 0usize;
            for (i, kv) in ops.iter().enumerate() {
                if let KvOp::DeleteRange { start, end } = kv {
                    if seg_start < i {
                        root = Self::apply_point_ops_staged(alloc, root, &ops[seg_start..i])?;
                    }
                    root = crate::btree::btree_delete_range(alloc, root, start, end)?;
                    seg_start = i + 1;
                }
            }
            if seg_start < ops.len() {
                root = Self::apply_point_ops_staged(alloc, root, &ops[seg_start..])?;
            }
            return Ok(root);
        }
        Self::apply_point_ops_staged(alloc, root, ops)
    }

    fn apply_point_ops_staged(
        alloc: &mut PageAlloc<'_>,
        mut root: PageId,
        ops: &[KvOp],
    ) -> Result<PageId> {
        if ops.len() >= 128 && ops.iter().all(|o| matches!(o, KvOp::Put { .. })) {
            let mut pairs: Vec<(&[u8], &[u8])> = Vec::with_capacity(ops.len());
            for kv in ops {
                if let KvOp::Put { key, value } = kv {
                    pairs.push((key, value));
                }
            }
            // The sort is stable, and the last value of a key wins.
            pairs.sort_by(|a, b| a.0.cmp(b.0));
            pairs.dedup_by(|next, prev| {
                let same = next.0 == prev.0;
                if same {
                    prev.1 = next.1;
                }
                same
            });
            root = btree_bulk_put_sorted(alloc, root, &pairs)?;
        } else if ops.len() >= 128 {
            root = crate::btree::btree_apply_mixed_ops(alloc, root, ops)?;
        } else {
            for kv in ops {
                root = match kv {
                    KvOp::Put { key, value } => btree_put(alloc, root, key, value)?,
                    KvOp::Delete { key } => btree_delete(alloc, root, key)?.0,
                    KvOp::DeleteRange { .. } => unreachable!(),
                };
            }
        }
        Ok(root)
    }

    fn apply_op_locked(
        &self,
        ws: &mut WriteState,
        op: &WalOp,
        limits: Limits<'_>,
    ) -> Result<Option<CommitId>> {
        match op {
            WalOp::CommitBatch {
                branch,
                ops,
                timestamp_ms,
                message,
            } => {
                return self
                    .apply_batch(ws, (branch, ops), None, *timestamp_ms, message, limits)
                    .map(Some);
            }
            WalOp::CommitMergeBatch {
                branch,
                second_parent,
                ops,
                timestamp_ms,
                message,
            } => {
                let parent = Some(*second_parent);
                return self
                    .apply_batch(ws, (branch, ops), parent, *timestamp_ms, message, limits)
                    .map(Some);
            }
            _ => {}
        }
        let mut dag = self.dag.write();
        let res = match op {
            WalOp::CommitBatch { .. } | WalOp::CommitMergeBatch { .. } => unreachable!(),
            WalOp::CreateBranch {
                name,
                from_commit,
                timestamp_ms,
            } => {
                if dag.branches.contains_key(name) {
                    return Err(StoreError::BranchAlreadyExists(name.clone()));
                }
                let head = if *from_commit == CommitId(0) {
                    dag.add_commit(None, None, 0, *timestamp_ms, "orphan root".into())
                } else {
                    let _ = dag.commit(*from_commit)?;
                    *from_commit
                };
                let id = dag.next_branch_id;
                dag.next_branch_id += 1;
                dag.branches.insert(
                    name.clone(),
                    BranchInfo {
                        name: name.clone(),
                        head,
                        created_head: Some(head),
                        created_at_ms: *timestamp_ms,
                        id,
                        catalog: CatalogVersion::default(),
                    },
                );
                Ok(Some(head))
            }
            WalOp::DeleteBranch { name } => {
                if name == &dag.default_branch {
                    return Err(StoreError::CannotDeleteDefaultBranch(name.clone()));
                }
                let Some(removed) = dag.branches.remove(name) else {
                    return Err(StoreError::BranchNotFound(name.clone()));
                };
                {
                    let mut quotas = self.quotas.lock();
                    quotas.on_branch_deleted(removed.id);
                    self.has_branch_quotas.store(
                        quotas.default_limit.is_some() || !quotas.overrides.is_empty(),
                        Ordering::Release,
                    );
                }
                self.branch_combiners.lock().remove(&removed.id);
                if self.standard_branch_count.load(Ordering::Acquire) > 0 {
                    let mut tiers = self.standard_branches.lock();
                    if tiers.remove(&removed.id) {
                        self.standard_branch_count
                            .store(tiers.len(), Ordering::Release);
                    }
                }
                self.sequences.lock().remove(name);
                // Prune reactive subscriptions while `write_state` + `dag` write
                // lock are held so a concurrently recreated branch with the same slug cannot lose
                // its newly registered state.
                self.reactive.remove_branch(name);
                self.branch_deletes.fetch_add(1, Ordering::Release);
                Ok(None)
            }
            WalOp::ResetBranch { name, to_commit } => {
                let _ = dag.commit(*to_commit)?;
                let is_default = name == &dag.default_branch;
                let b = dag
                    .branches
                    .get_mut(name)
                    .ok_or_else(|| StoreError::BranchNotFound(name.clone()))?;
                let bid = b.id;
                b.head = *to_commit;
                b.catalog.bump();
                self.quotas
                    .lock()
                    .invalidate_dependents(bid, is_default, true);
                self.sequences.lock().remove(name);
                Ok(Some(*to_commit))
            }
            WalOp::CreateSnapshot {
                name,
                commit,
                timestamp_ms,
            } => {
                if dag.snapshots.contains_key(name) {
                    return Err(StoreError::SnapshotAlreadyExists(name.clone()));
                }
                let _ = dag.commit(*commit)?;
                dag.snapshots.insert(
                    name.clone(),
                    SnapshotInfo {
                        name: name.clone(),
                        commit: *commit,
                        created_at_ms: *timestamp_ms,
                    },
                );
                Ok(Some(*commit))
            }
            WalOp::DeleteSnapshot { name } => {
                if dag.snapshots.remove(name).is_none() {
                    return Err(StoreError::SnapshotNotFound(name.clone()));
                }
                Ok(None)
            }
            WalOp::RestoreSnapshot {
                snapshot,
                target_branch,
            } => {
                let snap_commit = dag
                    .snapshots
                    .get(snapshot)
                    .ok_or_else(|| StoreError::SnapshotNotFound(snapshot.clone()))?
                    .commit;
                let is_default = target_branch == &dag.default_branch;
                let b = dag
                    .branches
                    .get_mut(target_branch)
                    .ok_or_else(|| StoreError::BranchNotFound(target_branch.clone()))?;
                let bid = b.id;
                b.head = snap_commit;
                b.catalog.bump();
                self.quotas
                    .lock()
                    .invalidate_dependents(bid, is_default, true);
                self.sequences.lock().remove(target_branch);
                Ok(Some(snap_commit))
            }
            WalOp::MergeBranch {
                source,
                target,
                strategy,
                timestamp_ms,
            } => {
                let src_head = dag.branch(source)?.head;
                let tgt_branch = dag.branch(target)?;
                let tgt_branch_id = tgt_branch.id;
                let tgt_head = tgt_branch.head;
                let lca = dag.find_lca(tgt_head, src_head)?;
                let base_root = dag.commit(lca)?.root_page;
                let tgt_root = dag.commit(tgt_head)?.root_page;
                let src_root = dag.commit(src_head)?.root_page;

                let tx_id = self.next_tx_id.fetch_add(1, Ordering::Relaxed);
                let mut alloc =
                    PageAlloc::new_pooled(&*self.data_io, &self.cache, &self.page_pool, tx_id);
                let outcome =
                    btree_three_way_merge(&mut alloc, base_root, tgt_root, src_root, *strategy);
                if outcome.is_err() {
                    alloc.rollback();
                }
                let outcome = outcome?;
                if limits.enforce_quota
                    && !outcome.conflicts.is_empty()
                    && *strategy == MergeStrategy::AbortOnConflict
                {
                    alloc.rollback();
                    return Err(StoreError::MergeConflict {
                        count: outcome.conflicts.len(),
                    });
                }
                let new_estimate = if limits.enforce_quota {
                    let commit_bytes =
                        (alloc.owned_in_tx.len() as u64).saturating_mul(PAGE_SIZE as u64);
                    let checked = self.check_branch_quota(
                        target,
                        tgt_branch_id,
                        outcome.merged_root,
                        None,
                        commit_bytes,
                        false,
                        || {
                            let b = dag.branch(target)?;
                            Ok(dag
                                .find_fork_base(b, Some(src_head))
                                .and_then(|cid| dag.commit(cid).ok())
                                .map_or(0, |c| c.root_page))
                        },
                    );
                    match checked {
                        Ok(est) => est,
                        Err(e) => {
                            alloc.rollback();
                            return Err(e);
                        }
                    }
                } else {
                    None
                };
                let cid = dag.add_commit(
                    Some(tgt_head),
                    Some(src_head),
                    outcome.merged_root,
                    *timestamp_ms,
                    format!("merge {source} into {target}"),
                );
                let is_default = target == &dag.default_branch;
                let b = dag.branches.get_mut(target).unwrap();
                b.head = cid;
                b.catalog.bump();
                alloc.commit();
                {
                    let mut quotas = self.quotas.lock();
                    quotas.invalidate_dependents(tgt_branch_id, is_default, false);
                    match new_estimate {
                        Some(est) => {
                            quotas.estimated_delta.insert(tgt_branch_id, est);
                        }
                        None => {
                            quotas.estimated_delta.remove(&tgt_branch_id);
                        }
                    }
                }
                ws.superblock.commit_seq = cid.0;
                Ok(Some(cid))
            }
            WalOp::PublishBranchRoot {
                target,
                source,
                create_target,
                keep_parent,
                timestamp_ms,
                message,
            } => {
                let src_head = dag.branch(source)?.head;
                let src_root = dag.commit(src_head)?.root_page;
                let cid = if *create_target {
                    if dag.branches.contains_key(target) {
                        return Err(StoreError::BranchAlreadyExists(target.clone()));
                    }
                    let cid = dag.add_commit(None, None, src_root, *timestamp_ms, message.clone());
                    let id = dag.next_branch_id;
                    dag.next_branch_id += 1;
                    dag.branches.insert(
                        target.clone(),
                        BranchInfo {
                            name: target.clone(),
                            head: cid,
                            created_head: Some(cid),
                            created_at_ms: *timestamp_ms,
                            id,
                            catalog: CatalogVersion::default(),
                        },
                    );
                    cid
                } else {
                    let old_head = dag.branch(target)?.head;
                    let is_default = target == &dag.default_branch;
                    let parent = if *keep_parent { Some(old_head) } else { None };
                    let cid =
                        dag.add_commit(parent, None, src_root, *timestamp_ms, message.clone());
                    let b = dag.branches.get_mut(target).unwrap();
                    let bid = b.id;
                    b.head = cid;
                    b.catalog.bump();
                    self.quotas
                        .lock()
                        .invalidate_dependents(bid, is_default, true);
                    cid
                };
                self.sequences.lock().remove(target);
                ws.superblock.commit_seq = cid.0;
                Ok(Some(cid))
            }
            WalOp::RestoreCommit {
                branch,
                commit,
                timestamp_ms,
                message,
            } => {
                let is_default = branch == &dag.default_branch;
                let bid = dag.branch(branch)?.id;
                let cid = dag.add_restore(branch, *commit, *timestamp_ms, message.clone())?;
                self.quotas
                    .lock()
                    .invalidate_dependents(bid, is_default, true);
                self.sequences.lock().remove(branch);
                ws.superblock.commit_seq = cid.0;
                Ok(Some(cid))
            }
        };
        if res.is_ok() {
            self.sync_main_root(&dag);
            ws.prune_epoch += 1;
        }
        res
    }

    fn checkpoint_if_needed(&self) -> Result<()> {
        let running = self.checkpoint_lock.lock();
        // Somebody else may have been faster.
        let need = self
            .write_state
            .lock()
            .checkpoint_need(&self.config, self.page_pool.pages_in_use_approx());
        if need != Need::No {
            drop(self.checkpoint(&running)?);
        }
        Ok(())
    }

    /// Make everything committed so far part of the data file, and empty the WAL. Returns with
    /// `prep_gate.write()` and `write_state` still held, so nothing has been committed since.
    ///
    /// Readers and writers carry on while the bulk of the pages is written. Nothing on disk refers
    /// to these pages yet, so a crash in the meantime leaves the last checkpoint and the WAL,
    /// which are both unchanged. `checkpoint_inner` does the rest, with writers locked out.
    fn checkpoint(&self, _: &MutexGuard<'_, ()>) -> Result<ExclusiveWriteGuard<'_>> {
        crate::worker_guard::check_blocking_allowed("checkpoint")?;
        self.check_not_fenced_or_readonly_handle()?;
        let _slow_down = self.writeback.slow_down();
        let res = self.write_in_advance();
        let history = self.poison_on_err(res)?;
        let mut excl = self.lock_exclusive_write();
        if let Err(e) = self.check_not_fenced_or_readonly_handle() {
            // Release allocated history pages while holding `excl` (`prep_gate.write()`).
            drop(history);
            return Err(e);
        }
        let res = self.checkpoint_inner(&mut excl.ws, history);
        self.poison_on_err(res)?;
        Ok(excl)
    }

    /// Like `checkpoint`, but does everything with writers locked out. Also needs
    /// `checkpoint_lock`, unless nobody else can use the store yet.
    fn checkpoint_locked(&self, ws: &mut WriteState) -> Result<()> {
        self.check_not_fenced_or_readonly_handle()?;
        let res = self.checkpoint_inner(ws, None);
        self.poison_on_err(res)
    }

    /// Write what a checkpoint can write without locking out writers, if it is worth it.
    fn write_in_advance(&self) -> Result<Option<WrittenHistory<'_>>> {
        let mut history = None;
        if self.dag.read().commit_count() >= self.config.online_checkpoint.min_commits {
            let written = self.write_history()?;
            let any = u64::from(written.start.as_ref().is_some_and(ChainStart::has_pages));
            self.online_checkpoints.fetch_add(any, Ordering::Relaxed);
            history = Some(written);
        }
        // Few pages are left after the first round, unless the disk is slow and commits are fast.
        for _ in 0..3 {
            if history.is_none()
                && self.cache.dirty_count() < self.config.online_checkpoint.min_dirty_pages
            {
                break;
            }
            let file = self.writeback.pause()?;
            self.writeback.flush(&file)?;
            if self.cache.dirty_count() < self.config.online_checkpoint.min_dirty_pages {
                break;
            }
        }
        Ok(history)
    }

    fn checkpoint_inner(
        &self,
        ws: &mut WriteState,
        history: Option<WrittenHistory<'_>>,
    ) -> Result<()> {
        crate::worker_guard::check_blocking_allowed("checkpoint")?;
        let file = self.writeback.pause()?;
        let (meta_page, meta_len, meta_pages) = self.write_meta(ws, history)?;

        // 1. Flush and sync all dirty CoW data + meta pages to data file (readers continue uninterrupted!).
        // The sync also covers what was written in advance.
        self.writeback.flush(&file)?;

        // 2. Flip inactive dual-superblock atomically. A crash before the end of this leaves the
        // other superblock and the WAL.
        let mut next_sb = ws.superblock.clone();
        next_sb.generation += 1;
        next_sb.dag_meta_page = meta_page;
        next_sb.dag_meta_len = meta_len;
        next_sb.wal_checkpoint_lsn = ws.wal.current_lsn();
        next_sb.write_to(&*self.data_io)?;
        self.data_io.sync()?;

        // 3. Replace the other one too, before the WAL records it would need are gone.
        next_sb.write_copy_to(&*self.data_io)?;
        self.data_io.sync()?;

        ws.on_disk_superblock = next_sb.clone();
        ws.superblock = next_sb;
        let old = std::mem::replace(&mut ws.meta_pages, meta_pages);
        ws.old_meta.extend(old);
        // Neither superblock refers to it any more, but a backup may still read it. GC does this
        // itself.
        if let Some(_no_readers) = self.gc_lock.try_write() {
            self.release_old_meta(ws);
        }

        // 4. Start the WAL over now that all records up to `wal_checkpoint_lsn` are durable in data file.
        self.flusher.reset(&mut ws.wal)?;
        ws.start_counting_steps(&self.config, self.page_pool.pages_in_use_approx());
        Ok(())
    }

    /// Wait until all records that are in the WAL by now are on disk.
    fn sync_wal(&self) -> Result<()> {
        if !self.config.sync_wal_on_commit {
            // Trying again could succeed without writing what got lost the first time.
            self.poison_on_err(self.wal_io.sync())?;
        }
        let res = self.flusher.wait_for_all();
        res.map_err(|e| match e {
            FlushError::Io(msg) => StoreError::Io(std::io::Error::other(msg)),
            FlushError::Fenced {
                current_term,
                fenced_term,
            } => StoreError::Fenced {
                current_term,
                fenced_term,
            },
        })
    }

    /// Write all commits made so far to unused pages, while others may add new ones.
    fn write_history(&self) -> Result<WrittenHistory<'_>> {
        struct HistoryAllocGuard<'a> {
            pool: &'a SharedPagePool,
            pages: RefCell<Vec<PageId>>,
            armed: Cell<bool>,
        }
        impl Drop for HistoryAllocGuard<'_> {
            fn drop(&mut self) {
                if self.armed.get() {
                    let pages = self.pages.get_mut();
                    if !pages.is_empty() {
                        self.pool.release_many(std::mem::take(pages));
                    }
                }
            }
        }

        // Commits never change, and only GC removes them, which waits for us.
        let end = self.dag.read().next_commit_id;
        let guard = HistoryAllocGuard {
            pool: &self.page_pool,
            pages: RefCell::new(Vec::new()),
            armed: Cell::new(true),
        };
        let mut alloc = |n: usize| {
            let mut pages = self.page_pool.alloc_many(n);
            guard.pages.borrow_mut().extend_from_slice(&pages);
            // Neighbours can be written together.
            pages.sort_unstable();
            pages
        };
        let tx_id = self.next_tx_id.fetch_add(1, Ordering::Relaxed);
        let first_page = self.page_pool.alloc_one();
        guard.pages.borrow_mut().push(first_page);
        let write = |offset: u64, bytes: &[u8]| {
            let _file = self.writeback.pause()?;
            self.data_io.write_at(offset, bytes)
        };
        let mut out = MetaWriter::new(&write, tx_id, first_page, &mut alloc);
        // The number of commits in it is not known yet, but its size does not depend on that.
        let mut head = Vec::new();
        self.dag.read().encode_head(&mut head);
        let head_len = head.len();
        out.append(|buf| *buf = head)?;
        let (mut from, mut commits) = (0, 0);
        while from < end {
            // The ids have gaps, so a step can get past `end`. The newer commits are fine too:
            // `end` moves along.
            let mut step = (0, None);
            out.append(|buf| {
                let dag = self.dag.read();
                step =
                    dag.encode_commits(from, self.config.online_checkpoint.commits_per_step, buf);
            })?;
            let (count, Some(last)) = step else { break };
            commits += count;
            from = last + 1;
        }
        let start = out.pause(first_page)?;
        // Transfer page ownership from `guard` to `WrittenHistory`'s `Drop`.
        guard.armed.set(false);
        Ok(WrittenHistory {
            start: Some(start),
            head_len,
            commits,
            end: from,
            page_pool: &self.page_pool,
        })
    }

    /// Write the DAG and the free list. Of the commits, only those that `history` does not include.
    /// Returns the first page, the number of bytes, and all pages. Writeback must be paused and
    /// `prep_gate.write()` + `write_state` must be held.
    fn write_meta(
        &self,
        ws: &mut WriteState,
        mut history: Option<WrittenHistory<'_>>,
    ) -> Result<(PageId, u64, Vec<PageId>)> {
        let tx_id = self.next_tx_id.fetch_add(1, Ordering::Relaxed);

        {
            let mut dag = self.dag.write();
            let rowid = self.implicit_rowid_seq.load(Ordering::Acquire);
            dag.next_implicit_rowid = dag.next_implicit_rowid.max(rowid);
        }
        // Exclusive `prep_gate.write()` + `write_state` are held, so no commits or allocations can
        // come in between. Readers can go on.
        let dag = self.dag.read();
        let (from, written) = history.as_ref().map_or((0, 0), |h| (h.end, h.commits));
        let mut head = Vec::new();
        dag.encode_head(&mut head);
        let mut tail = Vec::new();
        let (count, _) = dag.encode_commits(from, usize::MAX, &mut tail);
        if written + count != dag.commit_count()
            || history.as_ref().is_some_and(|h| h.head_len != head.len())
        {
            // Never write a checkpoint like this: the WAL still has everything.
            return Err(StoreError::Serialization("commits are missing".into()));
        }
        dag.encode_refs(&mut tail);

        // The free list is part of what we write, so take the pages for it off that list first.
        // Otherwise recovery would hand out live metadata pages. Take exactly as many as get used:
        // the others would be missing in the list on disk. Each one makes the list shorter.
        // The history already has the page that its last bytes go to.
        let (before, has_page) = match &history {
            Some(h) => (h.start.as_ref().unwrap().pending_len(), 1),
            None => (head.len(), 0),
        };
        let mut end_without_list = Vec::new();
        dag.encode_tail(&[], &mut end_without_list);
        let bytes = before + tail.len() + end_without_list.len();

        // Acquire `page_pool` (Level 8) inside `dag.read()` (Level 7).
        let mut pages = self.page_pool.with_locked(|pool| {
            // In front, so that the metadata only gets these if there is nothing else.
            let has_freed = !ws.freed_meta.is_empty();
            if has_freed {
                if !ws.freed_meta_sorted {
                    sort_free_pages(&mut ws.freed_meta);
                }
                pool.free_pages.splice(0..0, ws.freed_meta.drain(..));
                ws.freed_meta_sorted = true;
                *pool.free_pages_sorted = false;
            }
            let need = |from_free_list: usize| {
                let list = 8 * (pool.free_pages.len() - from_free_list);
                (bytes + list).div_ceil(Page::OVERFLOW_CAPACITY) - has_page
            };
            let mut from_free_list = need(0).min(pool.free_pages.len());
            while need(from_free_list) < from_free_list {
                from_free_list -= 1;
            }
            let new_pages = need(from_free_list) - from_free_list;
            let keep = pool.free_pages.len() - from_free_list;
            let mut pages = pool.free_pages.split_off(keep);
            let end = *pool.next_page_id;
            pages.extend(end..end + new_pages as u64);
            *pool.next_page_id += new_pages as u64;
            ws.superblock.next_page_id = *pool.next_page_id;
            pages.sort_unstable();
            dag.encode_tail(pool.free_pages, &mut tail);
            if has_freed {
                sort_free_pages(pool.free_pages);
                *pool.free_pages_sorted = true;
            }
            pages
        });
        drop(dag);

        let mut alloc = |n: usize| pages.drain(..n).collect::<Vec<_>>();
        let write = |offset: u64, bytes: &[u8]| self.data_io.write_at(offset, bytes);
        let (first_page, mut out) = match history.as_mut().and_then(|h| h.start.take()) {
            Some(start) => {
                let first_page = start.first_page;
                (first_page, start.resume(&head, &write, tx_id, &mut alloc)?)
            }
            None => {
                let first_page = alloc(1)[0];
                let mut out = MetaWriter::new(&write, tx_id, first_page, &mut alloc);
                out.append(|buf| *buf = head)?;
                (first_page, out)
            }
        };
        out.append(|buf| buf.append(&mut tail))?;
        let (len, all_pages) = out.finish()?;
        debug_assert!(pages.is_empty());
        Ok((first_page, len, all_pages))
    }

    /// Forget commits and make every page nothing refers to any more reusable.
    ///
    /// Only dropping a commit can make pages unused: a commit keeps all of its pages, and whatever
    /// a transaction did not need went back to the free list right away. So there is nothing to
    /// look for if no commit was dropped since the last time.
    ///
    /// Otherwise this reads the pages of new commits and those that become unused, or all pages in
    /// use the first time. That runs without blocking readers or writers: pages are immutable, and
    /// writers only use pages that were free or unallocated when we started, which are never
    /// candidates.
    fn build_prune(&self, policy: Option<&HistoryPolicy>) -> Prune {
        match policy {
            None => Prune::Nothing,
            Some(HistoryPolicy::KeepAll) => Prune::Unreachable,
            Some(HistoryPolicy::Window(keep)) => {
                let keep_ms = duration_ms(*keep);
                let now_ms = self.clock.now_ms();
                Prune::Before {
                    cutoff_ms: now_ms.saturating_sub(keep_ms),
                    now_ms,
                }
            }
            Some(HistoryPolicy::Tiered(tiered)) => Prune::Tiered {
                now_ms: self.clock.now_ms(),
                policy: tiered.clone(),
            },
        }
    }

    /// Collect `(commit_id, root_page)` for commits in `[from, end_exclusive)` in short
    /// `dag.read()` chunks. Safe while holding `gc_lock.write()`, since no commit `< end_exclusive`
    /// can be removed concurrently.
    fn collect_roots_in_chunks(&self, from: u64, end_exclusive: u64) -> Vec<(u64, PageId)> {
        let mut out = Vec::new();
        let mut cur = from;
        while cur < end_exclusive {
            let next = {
                let dag = self.dag.read();
                dag.collect_roots_chunk(cur, end_exclusive, PRUNE_SCAN_CHUNK, &mut out)
            };
            match next {
                Some(n) => {
                    cur = n;
                    std::thread::yield_now();
                }
                None => break,
            }
        }
        out
    }

    /// Collect [`CompactCommit`] records for commits in `[0, end_exclusive)` in short `dag.read()`
    /// chunks for off-lock prune planning.
    fn collect_compact_in_chunks(&self, end_exclusive: u64) -> Vec<CompactCommit> {
        let mut out = Vec::new();
        let mut cur = 0u64;
        while cur < end_exclusive {
            let next = {
                let dag = self.dag.read();
                dag.collect_compact_chunk(cur, end_exclusive, PRUNE_SCAN_CHUNK, &mut out)
            };
            match next {
                Some(n) => {
                    cur = n;
                    std::thread::yield_now();
                }
                None => break,
            }
        }
        out
    }

    #[cfg(test)]
    fn fire_prune_after_plan_hook(&self, attempt: usize) {
        let hook = self.prune_after_plan_hook.lock().clone();
        if let Some(f) = hook {
            f(attempt);
        }
    }

    #[cfg(test)]
    fn fire_prune_chunk_hook(&self, chunk_idx: usize) {
        let hook = self.prune_chunk_hook.lock().clone();
        if let Some(f) = hook {
            f(chunk_idx);
        }
    }

    /// Store `gc.pruned` after an off-lock plan completed, folding commits added since `T_snap`
    /// into `next_expiry_ms` and keeping `plan.snap_prune_epoch` so any concurrent branch/snapshot
    /// mutation causes the next vacuum to walk again.
    fn finish_gc_pruned(&self, gc: &mut GcState, ws: &mut WriteState, plan: &PrunePlan) {
        let final_now_ms = self.clock.now_ms();
        let min_ts = ws.min_commit_ts_since_prune;
        let max_ts = ws.max_commit_ts_since_prune;
        ws.min_commit_ts_since_prune = u64::MAX;
        ws.max_commit_ts_since_prune = 0;

        let no_new = min_ts == u64::MAX;
        let next_expiry = match &plan.how {
            Prune::Nothing | Prune::Unreachable => Some(plan.next_expiry_ms),
            &Prune::Before { cutoff_ms, .. } => {
                if no_new {
                    Some(plan.next_expiry_ms)
                } else if min_ts > cutoff_ms && max_ts <= final_now_ms {
                    Some(plan.next_expiry_ms.min(min_ts))
                } else {
                    None
                }
            }
            Prune::Tiered { now_ms, policy } => {
                if no_new {
                    Some(plan.next_expiry_ms)
                } else {
                    let (full_window_ms, _, _) = policy.normalized_ms();
                    let full_cutoff_ms = now_ms.saturating_sub(full_window_ms);
                    if full_window_ms > 0 && min_ts > full_cutoff_ms && max_ts <= final_now_ms {
                        Some(
                            plan.next_expiry_ms
                                .min(min_ts.saturating_add(full_window_ms).saturating_add(1)),
                        )
                    } else {
                        None
                    }
                }
            }
        };

        gc.pruned = next_expiry.map(|next_expiry_ms| Pruned {
            how: plan.how.clone(),
            lsn: ws.wal.current_lsn(),
            prune_epoch: plan.snap_prune_epoch,
            pinned: plan.pin_dependent.clone(),
            next_expiry_ms,
        });
    }

    /// Finish a vacuum that dropped zero commits when `known_refs` is already warm.
    fn finish_noop_vacuum(
        &self,
        gc: &mut GcState,
        known_refs: Option<PageRefs>,
        running: &MutexGuard<'_, ()>,
        mut excl: ExclusiveWriteGuard<'_>,
    ) -> Result<VacuumReport> {
        let pages_freed = self.release_old_meta(&mut excl.ws);
        let (pages_truncated, excl) = self.shrink_data_file(running, excl)?;
        gc.refs = known_refs;
        let report = VacuumReport {
            commits_removed: 0,
            pages_freed,
            pages_truncated,
        };
        let lsn = excl.ws.wal.current_lsn();
        drop(excl);
        // Like after a checkpoint, everything is durable once GC is done.
        if gc.durable_lsn != lsn {
            self.sync_wal()?;
            gc.durable_lsn = lsn;
        }
        Ok(report)
    }

    /// Snapshot `(not_in_trees, end, next_commit)` atomically under `checkpoint_lock +
    /// prep_gate.write() + write_state + dag + page_pool`.
    ///
    /// Holding `prep_gate.write()` guarantees zero parallel writers have uncommitted pages
    /// allocated from `page_pool`, so every page `< end` is either in `not_in_trees` or reachable
    /// from some commit `< next_commit`.
    fn snapshot_page_gc_window(
        &self,
        ws: &WriteState,
        dag: &DagState,
    ) -> (Vec<PageId>, PageId, u64) {
        self.page_pool.read_locked(|pool| {
            let lists: [&[PageId]; 4] = [
                pool.free_pages,
                &ws.freed_meta,
                &ws.old_meta,
                &ws.meta_pages,
            ];
            let not_in_trees: Vec<PageId> = lists.into_iter().flatten().copied().collect();
            (not_in_trees, pool.next_page_id, dag.next_commit_id)
        })
    }

    /// Forget commits and make every page nothing refers to any more reusable.
    ///
    /// Only dropping a commit can make pages unused: a commit keeps all of its pages, and whatever
    /// a transaction did not need went back to the free list right away. So there is nothing to
    /// look for if no commit was dropped since the last time.
    ///
    /// When a prune walk is needed, it plans off-lock over a chunked `dag.read()` snapshot,
    /// validates root safety under Chunk 0 locks (retrying up to 3 times, then deferring up to
    /// 10 vacuums before a locked fallback), and applies rewires and commit removals in small
    /// `dag.write()` chunks while holding `checkpoint_lock` so no checkpoint writes a half-applied
    /// DAG. Page-ref updates also read commit roots in chunks off-lock.
    fn collect_garbage(&self, policy: Option<HistoryPolicy>) -> Result<VacuumReport> {
        crate::worker_guard::check_blocking_allowed("gc")?;
        let mut gc = self.gc_lock.write();
        // If anything goes wrong, the next GC looks at everything.
        let known_refs = gc.refs.take();

        // Phase 1: fast-skip check (never acquires `dag.write()` when `can_skip` holds), or
        // locked fallback after `MAX_CONSECUTIVE_ABORTED_VACUUMS` consecutive deferred vacuums.
        let phase1: Option<PageGcSnapshot> = {
            let running = self.checkpoint_lock.lock();
            let mut excl = self.lock_exclusive_write();
            self.check_writable()?;
            let prune = self.build_prune(policy.as_ref());
            let (skipped, debug_pins) = {
                let pins = self.pinned_readers.lock();
                let skipped = gc.can_skip(
                    &prune,
                    &PruneCheck {
                        lsn: excl.ws.wal.current_lsn(),
                        prune_epoch: excl.ws.prune_epoch,
                        min_commit_ts: excl.ws.min_commit_ts_since_prune,
                        max_commit_ts: excl.ws.max_commit_ts_since_prune,
                        pinned: &pins,
                    },
                );
                #[cfg(any(test, debug_assertions))]
                let debug_pins = if skipped {
                    pins.keys().copied().collect::<Vec<CommitId>>()
                } else {
                    Vec::new()
                };
                #[cfg(not(any(test, debug_assertions)))]
                let debug_pins = ();
                (skipped, debug_pins)
            };

            if skipped {
                #[cfg(any(test, debug_assertions))]
                {
                    let dag = self.dag.read();
                    assert_skip_drops_nothing(&dag, &prune, &debug_pins);
                }
                #[cfg(not(any(test, debug_assertions)))]
                let _ = debug_pins;
                gc.consecutive_aborted_vacuums = 0;
                if known_refs.is_some() {
                    return self.finish_noop_vacuum(&mut gc, known_refs, &running, excl);
                }
                let dag = self.dag.read();
                let (not_in_trees, end, next_commit) = self.snapshot_page_gc_window(&excl.ws, &dag);
                Some(PageGcSnapshot {
                    dropped: Vec::new(),
                    not_in_trees,
                    end,
                    next_commit,
                })
            } else if gc.consecutive_aborted_vacuums >= MAX_CONSECUTIVE_ABORTED_VACUUMS
                || self.dag.read().commit_count() >= (u32::MAX - 1) as usize
            {
                let mut dag = self.dag.write();
                let dropped = self.prune_commits(&mut gc, &mut excl.ws, &mut dag, prune);
                gc.consecutive_aborted_vacuums = 0;
                if dropped.is_empty() && known_refs.is_some() {
                    drop(dag);
                    return self.finish_noop_vacuum(&mut gc, known_refs, &running, excl);
                }
                let (not_in_trees, end, next_commit) = self.snapshot_page_gc_window(&excl.ws, &dag);
                Some(PageGcSnapshot {
                    dropped,
                    not_in_trees,
                    end,
                    next_commit,
                })
            } else {
                None
            }
        };

        let PageGcSnapshot {
            dropped,
            not_in_trees,
            end,
            next_commit,
        } = match phase1 {
            Some(done) => done,
            None => {
                // Phase 2: off-lock planning + relaxed Chunk 0 validation (up to 3 attempts).
                let mut committed_plan: Option<(PrunePlan, MutexGuard<'_, ()>)> = None;
                let mut cold_noop: Option<(Vec<PageId>, PageId, u64)> = None;

                for _attempt in 0..MAX_PLAN_RETRIES {
                    let (prune, snap_meta) = {
                        let ws = self.write_state.lock();
                        self.check_writable()?;
                        let prune = self.build_prune(policy.as_ref());
                        let dag = self.dag.read();
                        let pinned: Vec<CommitId> =
                            self.pinned_readers.lock().keys().copied().collect();
                        let meta = dag.snapshot_prune_meta(ws.prune_epoch, pinned);
                        (prune, meta)
                    };

                    let commits = self.collect_compact_in_chunks(snap_meta.snap_next_commit_id);
                    let plan = plan_prune(snap_meta, commits, &prune);
                    // Build the boxed `PendingPrune` overlay off-lock before acquiring `dag.write()`.
                    let pending = plan.make_pending_prune();

                    #[cfg(test)]
                    self.fire_prune_after_plan_hook(_attempt);

                    let running = self.checkpoint_lock.lock();
                    // Ensure chunked apply starts with full WAL headroom so writers do not stall
                    // on `Need::AtOnce` while `checkpoint_lock` is held across apply chunks.
                    let need_pre_ckpt = {
                        let ws = self.write_state.lock();
                        self.check_writable()?;
                        self.config.auto_checkpoint_wal_bytes > 0
                            && ws.wal.write_offset() >= self.config.auto_checkpoint_wal_bytes
                    };
                    if need_pre_ckpt {
                        drop(self.checkpoint(&running)?);
                    }

                    let mut excl = self.lock_exclusive_write();
                    self.check_writable()?;
                    let mut dag = self.dag.write();
                    let pins = self.pinned_readers.lock();
                    let Some((plan_min_ts, plan_max_ts)) = dag.validate_prune_plan(&plan, &pins)
                    else {
                        drop(pins);
                        drop(dag);
                        drop(excl);
                        drop(running);
                        continue;
                    };
                    drop(pins);

                    if plan.is_noop(dag.history_floor_ms) {
                        excl.ws.min_commit_ts_since_prune = plan_min_ts;
                        excl.ws.max_commit_ts_since_prune = plan_max_ts;
                        self.finish_gc_pruned(&mut gc, &mut excl.ws, &plan);
                        gc.consecutive_aborted_vacuums = 0;
                        if known_refs.is_some() {
                            drop(dag);
                            return self.finish_noop_vacuum(&mut gc, known_refs, &running, excl);
                        }
                        cold_noop = Some(self.snapshot_page_gc_window(&excl.ws, &dag));
                        break;
                    }

                    // Chunk 0: install `pending_prune`, advance `history_floor_ms`, drop expired
                    // `undone` edges, and keep `running` (`checkpoint_lock`) held until apply ends.
                    dag.begin_chunked_prune(&plan, pending);
                    if plan.bump_history_prune_epoch {
                        self.history_prune_epoch.fetch_add(1, Ordering::Release);
                    }
                    excl.ws.min_commit_ts_since_prune = plan_min_ts;
                    excl.ws.max_commit_ts_since_prune = plan_max_ts;
                    drop(dag);
                    drop(excl);
                    committed_plan = Some((plan, running));
                    break;
                }

                if let Some((not_in_trees, end, next_commit)) = cold_noop {
                    PageGcSnapshot {
                        dropped: Vec::new(),
                        not_in_trees,
                        end,
                        next_commit,
                    }
                } else if let Some((plan, running)) = committed_plan {
                    // Phase 3: apply rewires and commit removals in small `dag.write()` chunks.
                    let mut chunk_idx = 0usize;
                    for chunk in plan.rewires.chunks(PRUNE_APPLY_CHUNK) {
                        #[cfg(test)]
                        self.fire_prune_chunk_hook(chunk_idx);
                        chunk_idx += 1;
                        {
                            let mut dag = self.dag.write();
                            dag.apply_prune_rewire_chunk(chunk);
                        }
                        std::thread::yield_now();
                    }
                    let mut dropped = Vec::with_capacity(plan.to_drop.len());
                    for chunk in plan.to_drop.chunks(PRUNE_APPLY_CHUNK) {
                        #[cfg(test)]
                        self.fire_prune_chunk_hook(chunk_idx);
                        chunk_idx += 1;
                        {
                            let mut dag = self.dag.write();
                            dag.apply_prune_remove_chunk(chunk, &mut dropped);
                        }
                        std::thread::yield_now();
                    }
                    // Also fire the hook once if only `undone_to_drop`/`history_floor_ms` changed.
                    if chunk_idx == 0 {
                        #[cfg(test)]
                        self.fire_prune_chunk_hook(0);
                    }

                    // Final chunk: detach `pending_prune`, update `gc.pruned`, snapshot page GC
                    // window, and drop the detached overlay only after releasing the locks.
                    let mut excl = self.lock_exclusive_write();
                    let mut dag = self.dag.write();
                    let old_pending = dag.finish_chunked_prune();
                    if let Err(err) = self.check_writable() {
                        drop(dag);
                        drop(excl);
                        drop(old_pending);
                        return Err(err);
                    }
                    self.finish_gc_pruned(&mut gc, &mut excl.ws, &plan);
                    gc.consecutive_aborted_vacuums = 0;
                    if dropped.is_empty() && known_refs.is_some() {
                        drop(dag);
                        let res = self.finish_noop_vacuum(&mut gc, known_refs, &running, excl);
                        drop(old_pending);
                        return res;
                    }
                    let (not_in_trees, end, next_commit) =
                        self.snapshot_page_gc_window(&excl.ws, &dag);
                    drop(dag);
                    drop(excl);
                    drop(running);
                    drop(old_pending);
                    PageGcSnapshot {
                        dropped,
                        not_in_trees,
                        end,
                        next_commit,
                    }
                } else {
                    // All `MAX_PLAN_RETRIES` plans conflicted with live roots/pins: defer until
                    // the next vacuum instead of blocking everyone with a locked walk.
                    gc.consecutive_aborted_vacuums =
                        gc.consecutive_aborted_vacuums.saturating_add(1);
                    gc.aborted_vacuums_total = gc.aborted_vacuums_total.saturating_add(1);
                    if gc.consecutive_aborted_vacuums == 1 {
                        eprintln!(
                            "kvistdb: vacuum deferred after {MAX_PLAN_RETRIES} conflicted plans; will retry on next vacuum"
                        );
                    }
                    gc.refs = known_refs;
                    return Ok(VacuumReport::default());
                }
            }
        };

        let pages = Pages {
            io: &*self.data_io,
            cache: &self.cache,
        };
        let refs = known_refs.and_then(|refs| {
            let added = self.collect_roots_in_chunks(gc.counted_until, next_commit);
            refs.update(pages, gc.counted_until, &added, &dropped, end)
        });
        let refs = match refs {
            Some(refs) => refs,
            None => {
                let all_roots = self.collect_roots_in_chunks(0, next_commit);
                PageRefs::of_all(pages, &all_roots, end)?
            }
        };
        let mut is_candidate = vec![true; end as usize];
        for pid in not_in_trees {
            if let Some(is_candidate) = is_candidate.get_mut(pid as usize) {
                *is_candidate = false;
            }
        }
        let mut garbage: Vec<PageId> = (FIRST_DATA_PAGE..end)
            .filter(|&pid| is_candidate[pid as usize] && !refs.is_used(pid))
            .collect();

        let running = self.checkpoint_lock.lock();
        {
            let _excl = self.lock_exclusive_write();
            // Only a damaged list has pages that were in use before we started.
            self.page_pool
                .with_locked(|pool| pool.free_pages.retain(|&pid| !refs.is_used(pid)));
        }
        // Checkpoint BEFORE adding `garbage` into `free_pages` so dual-superblock atomicity holds!
        let mut excl = self.checkpoint(&running)?;
        let pages_freed = garbage.len() + self.release_old_meta(&mut excl.ws);
        if !garbage.is_empty() {
            // Release `write_state` and `prep_gate` before waiting on point reads and evicting
            // `garbage` from `PageCache`. No reader can re-insert a page in `garbage` afterwards:
            // - Every commit that could reach `garbage` was already removed from `dag` before
            //   `snapshot_page_gc_window` and persisted by the checkpoint above, and `garbage` is
            //   not in `free_pages` yet so no writer can allocate it.
            // - Pinned readers (`ReadSnapshot`, AS OF, `read_ahead`, diff/merge) only pin commits
            //   that survived pruning (`refs.is_used == true`, disjoint from `garbage`).
            // - Backups / replicas (`CheckpointReader`) and `audit()` take `gc_lock.read()`,
            //   blocked by our `gc_lock.write()`.
            // - Unpinned point reads (`get`/`get_with`) enter `point_reads` before reading
            //   `head_root` (`main_root_page` or `dag.branch`), so any read starting now only sees
            //   live heads; `wait_for_all()` waits for every earlier point read to finish.
            drop(excl);
            self.point_reads.wait_for_all();
            for &pid in &garbage {
                self.cache.remove(pid);
            }
            self.cache.bump_gc_epoch();
            // `garbage` was collected in ascending order; reverse off-lock so it is a single
            // descending run that stable `sort_free_pages` merges with `pool.free_pages` in O(n).
            garbage.reverse();
            {
                let _excl = self.lock_exclusive_write();
                self.check_writable()?;
                self.page_pool.with_locked(|pool| {
                    pool.free_pages.extend(&garbage);
                    sort_free_pages(pool.free_pages);
                    *pool.free_pages_sorted = true;
                });
            }
            excl = self.checkpoint(&running)?;
            self.release_old_meta(&mut excl.ws);
        }
        let (pages_truncated, excl) = self.shrink_data_file(&running, excl)?;
        drop(excl);
        gc.refs = Some(refs);
        gc.counted_until = next_commit;
        Ok(VacuumReport {
            commits_removed: dropped.len(),
            pages_freed,
            pages_truncated,
        })
    }

    /// Locked fallback prune walk, used only after `MAX_CONSECUTIVE_ABORTED_VACUUMS` consecutive
    /// deferred off-lock vacuums. Returns the ids and roots of the commits that were dropped.
    fn prune_commits(
        &self,
        gc: &mut GcState,
        ws: &mut WriteState,
        dag: &mut DagState,
        prune: Prune,
    ) -> Vec<(u64, PageId)> {
        let lsn = ws.wal.current_lsn();
        let pinned: Vec<CommitId> = {
            let pins = self.pinned_readers.lock();
            pins.keys().copied().collect()
        };
        let mut dropped = dag.all_roots();
        let floor_before = dag.history_floor_ms;
        let undone_before = dag.undone.len();
        let mut next_expiry_ms = u64::MAX;
        let pin_dependent = match &prune {
            Prune::Nothing => Vec::new(),
            Prune::Unreachable => dag.prune_unreachable_with_pin_deps(&pinned).1,
            &Prune::Before { cutoff_ms, .. } => {
                let (_, pin_deps) = dag.prune_history_with_pin_deps(cutoff_ms, &pinned);
                next_expiry_ms = dag.min_timestamp_since(cutoff_ms);
                pin_deps
            }
            Prune::Tiered { now_ms, policy } => {
                let (_, pin_deps) =
                    dag.prune_history_tiered_with_pin_deps(*now_ms, policy, &pinned);
                next_expiry_ms = dag.next_tiered_expiry_ms(*now_ms, policy);
                pin_deps
            }
        };
        dropped.retain(|&(id, _)| dag.commit(CommitId(id)).is_err());
        if (!dropped.is_empty() || dag.undone.len() != undone_before)
            && (matches!(prune, Prune::Tiered { .. })
                || (matches!(prune, Prune::Before { .. }) && dag.history_floor_ms == floor_before))
        {
            self.history_prune_epoch.fetch_add(1, Ordering::Release);
        }
        ws.min_commit_ts_since_prune = u64::MAX;
        ws.max_commit_ts_since_prune = 0;
        gc.pruned = Some(Pruned {
            how: prune,
            lsn,
            prune_epoch: ws.prune_epoch,
            pinned: pin_dependent,
            next_expiry_ms,
        });
        dropped
    }

    /// Free the metadata of earlier checkpoints, except for the last one. Returns how many pages.
    ///
    /// Only with `gc_lock` locked for writing: nobody may be reading an earlier checkpoint. The
    /// pages are used again after the next checkpoint. Until then, the free list on disk does not
    /// have them.
    fn release_old_meta(&self, ws: &mut WriteState) -> usize {
        for &pid in &ws.old_meta {
            self.cache.remove(pid);
        }
        let released = ws.old_meta.len();
        if released > 0 {
            ws.freed_meta.append(&mut ws.old_meta);
            ws.freed_meta_sorted = false;
        }
        released
    }

    /// Count contiguous unused pages at the end of the data file (`free_pages` ∪ `freed_meta`)
    /// without merging `freed_meta` into `free_pages` or changing `next_page_id`.
    ///
    /// When `free_pages` / `freed_meta` are already sorted descending (the normal steady state),
    /// the tail check is O(1) via `.first()` and the walk is O(`unused`) with zero sorts.
    fn count_free_tail(
        end: PageId,
        free_pages: &mut Vec<PageId>,
        free_pages_sorted: &mut bool,
        freed_meta: &mut Vec<PageId>,
        freed_meta_sorted: &mut bool,
    ) -> usize {
        if end <= FIRST_DATA_PAGE {
            return 0;
        }
        let last = end - 1;
        if *free_pages_sorted {
            debug_assert!(
                free_pages.windows(2).all(|w| w[0] >= w[1]),
                "free_pages_sorted flag drifted"
            );
        }
        if *freed_meta_sorted {
            debug_assert!(
                freed_meta.windows(2).all(|w| w[0] >= w[1]),
                "freed_meta_sorted flag drifted"
            );
        }
        let in_free = if *free_pages_sorted {
            free_pages.first() == Some(&last)
        } else {
            free_pages.contains(&last)
        };
        let in_meta = if *freed_meta_sorted {
            freed_meta.first() == Some(&last)
        } else {
            freed_meta.contains(&last)
        };
        if !in_free && !in_meta {
            return 0;
        }
        if !*free_pages_sorted {
            sort_free_pages(free_pages);
            free_pages.dedup();
            *free_pages_sorted = true;
        }
        if !*freed_meta_sorted {
            sort_free_pages(freed_meta);
            freed_meta.dedup();
            *freed_meta_sorted = true;
        }
        let (mut i, mut j) = (0usize, 0usize);
        let mut expected = last;
        let mut unused = 0usize;
        while expected >= FIRST_DATA_PAGE {
            let mut matched = false;
            while i < free_pages.len() && free_pages[i] > expected {
                i += 1;
            }
            while i < free_pages.len() && free_pages[i] == expected {
                matched = true;
                i += 1;
            }
            while j < freed_meta.len() && freed_meta[j] > expected {
                j += 1;
            }
            while j < freed_meta.len() && freed_meta[j] == expected {
                matched = true;
                j += 1;
            }
            if !matched {
                break;
            }
            unused += 1;
            expected -= 1;
        }
        unused
    }

    /// Run an online checkpoint (`write_in_advance` without `prep_gate` / `write_state`), then
    /// under `prep_gate.write()` + `write_state` merge `freed_meta` and trim any contiguous free
    /// tail right before `checkpoint_inner` syncs both superblock slots.
    ///
    /// Keeping `freed_meta` and `next_page_id` untouched during `write_in_advance` means concurrent
    /// commits cannot allocate `freed_meta` pages before the superblock flip, and any pages
    /// allocated by concurrent commits or `write_history` are accounted for when `unused` is
    /// recomputed under `prep_gate.write()` + `write_state`. If `checkpoint_inner` fails before
    /// flipping the superblock, the drained tail and `next_page_id` are restored into `PagePool`
    /// before poisoning.
    fn checkpoint_and_trim_tail(
        &self,
        _: &MutexGuard<'_, ()>,
    ) -> Result<(ExclusiveWriteGuard<'_>, usize)> {
        crate::worker_guard::check_blocking_allowed("checkpoint")?;
        self.check_writable()?;
        let _slow_down = self.writeback.slow_down();
        let res = self.write_in_advance();
        let history = self.poison_on_err(res)?;
        let mut excl = self.lock_exclusive_write();
        if let Err(e) = self.check_writable() {
            // Release allocated history pages while holding `excl` (`prep_gate.write()`).
            drop(history);
            return Err(e);
        }

        let prev_gen = excl.ws.superblock.generation;
        let mut prev_freed_meta = std::mem::take(&mut excl.ws.freed_meta);
        let prev_freed_meta_sorted = std::mem::replace(&mut excl.ws.freed_meta_sorted, true);
        let mut restored_meta_on_err = prev_freed_meta.clone();
        let (prev_end, drained_tail) = self.page_pool.with_locked(|pool| {
            let prev_end = *pool.next_page_id;
            if !prev_freed_meta.is_empty() {
                if !prev_freed_meta_sorted {
                    sort_free_pages(&mut prev_freed_meta);
                }
                pool.free_pages.extend(prev_freed_meta);
                sort_free_pages(pool.free_pages);
                pool.free_pages.dedup();
                *pool.free_pages_sorted = true;
            } else if !*pool.free_pages_sorted {
                sort_free_pages(pool.free_pages);
                pool.free_pages.dedup();
                *pool.free_pages_sorted = true;
            }
            let unused = (pool
                .free_pages
                .iter()
                .zip((FIRST_DATA_PAGE..prev_end).rev()))
            .take_while(|(free, last)| *free == last)
            .count();
            let drained_tail: Vec<PageId> = pool.free_pages.drain(..unused).collect();
            *pool.next_page_id = prev_end - unused as u64;
            (prev_end, drained_tail)
        });

        let res = self.checkpoint_inner(&mut excl.ws, history);
        if res.is_err() && excl.ws.superblock.generation == prev_gen {
            self.page_pool.with_locked(|pool| {
                *pool.next_page_id = (*pool.next_page_id).max(prev_end);
                pool.free_pages.extend(drained_tail);
                if !restored_meta_on_err.is_empty() {
                    let meta_set: HashSet<PageId> = restored_meta_on_err.iter().copied().collect();
                    pool.free_pages.retain(|p| !meta_set.contains(p));
                    excl.ws.freed_meta.append(&mut restored_meta_on_err);
                    excl.ws.freed_meta_sorted = false;
                }
                sort_free_pages(pool.free_pages);
                pool.free_pages.dedup();
                *pool.free_pages_sorted = true;
            });
            excl.ws.superblock.next_page_id = excl.ws.superblock.next_page_id.max(prev_end);
        }
        self.poison_on_err(res)?;
        let cut = prev_end.saturating_sub(excl.ws.superblock.next_page_id) as usize;
        Ok((excl, cut))
    }

    /// Cut unused pages off the end of the data file. Returns `(pages_truncated, excl)`.
    ///
    /// Only for GC, right after [`Self::release_old_meta`], holding `gc_lock` (write),
    /// `checkpoint_lock`, `prep_gate` (write), and `write_state`.
    fn shrink_data_file<'a>(
        &'a self,
        running: &MutexGuard<'_, ()>,
        mut excl: ExclusiveWriteGuard<'a>,
    ) -> Result<(usize, ExclusiveWriteGuard<'a>)> {
        // Avoid paying an extra full-history checkpoint just to trim a handful of trailing
        // `old_meta` pages: skip when the contiguous free tail is both `< 1 MiB` and `< 1%` of the
        // file. Those pages remain reusable in `free_pages`/`freed_meta` and will be truncated once
        // the free tail grows past either threshold.
        const MIN_SHRINK_PAGES: usize = 256; // 1 MiB
        const MAX_SHRINK_ITERS: usize = 4;

        let mut total_truncated = 0usize;
        // The metadata moves with each checkpoint. That can leave more unused pages at the end, but
        // not for long: it goes to the first free pages.
        for _ in 0..MAX_SHRINK_ITERS {
            let (end, unused) = self.page_pool.with_locked(|pool| {
                let end = *pool.next_page_id;
                let w = &mut *excl.ws;
                let unused = Self::count_free_tail(
                    end,
                    pool.free_pages,
                    pool.free_pages_sorted,
                    &mut w.freed_meta,
                    &mut w.freed_meta_sorted,
                );
                (end, unused)
            });
            if unused == 0 {
                break;
            }
            if unused < MIN_SHRINK_PAGES && (unused as u64).saturating_mul(100) < end {
                break;
            }
            // The superblocks must be durable before the file shrinks. Drop `write_state` and
            // `prep_gate` so the checkpoint writes commit history off-lock instead of blocking
            // writers.
            drop(excl);
            let (next_excl, cut) = self.checkpoint_and_trim_tail(running)?;
            excl = next_excl;
            total_truncated += cut;
            self.release_old_meta(&mut excl.ws);
            if cut == 0 {
                break;
            }
        }
        // Also longer if we crashed right here the last time.
        //
        // Read the truncation bound under `prep_gate.write()` + `write_state` right now, never
        // from a length planned before `drop(excl)`:
        // 1. We hold `write_state`, `prep_gate.write()`, `checkpoint_lock`, and `gc_lock` (write),
        //    so no commit, parallel prep, online checkpoint, or `CheckpointReader` can allocate or
        //    reference a new page.
        // 2. Both superblock slots on disk were already synced by `checkpoint_inner` before it
        //    returned (and `next_page_id` only grows between shrink checkpoints), so neither valid
        //    superblock slot, nor any live head, nor any commit since the last checkpoint can
        //    reference a page `>= pool.next_page_id`.
        // 3. `self.writeback.pause()` acquires the exclusive data-file lock before `truncate`, so
        //    no background writeback write or sync can be in flight past the cut; every dirty page
        //    in `PageCache` was allocated `< pool.next_page_id`.
        self.check_writable()?;
        let end_page = self.page_pool.read_locked(|pool| pool.next_page_id);
        let len = end_page * PAGE_SIZE as u64;
        if self.data_io.len()? > len {
            let _file = self.writeback.pause()?;
            let res = (self.data_io.truncate(len)).and_then(|()| self.data_io.sync());
            self.poison_on_err(res)?;
        }
        Ok((total_truncated, excl))
    }
}

#[cfg(any(test, debug_assertions))]
fn assert_skip_drops_nothing(dag: &DagState, prune: &Prune, pinned: &[CommitId]) {
    let mut clone = dag.clone();
    let commits_before = clone.commit_count();
    let undone_before = clone.undone.len();
    let floor_before = clone.history_floor_ms;
    match prune {
        Prune::Nothing => return,
        Prune::Unreachable => {
            clone.prune_unreachable_with_pin_deps(pinned);
        }
        &Prune::Before { cutoff_ms, .. } => {
            clone.prune_history(cutoff_ms, pinned);
        }
        Prune::Tiered { now_ms, policy } => {
            clone.prune_history_tiered(*now_ms, policy, pinned);
        }
    }
    assert_eq!(
        clone.commit_count(),
        commits_before,
        "vacuum skip missed {} droppable commits for {prune:?}",
        commits_before - clone.commit_count()
    );
    assert_eq!(
        clone.undone.len(),
        undone_before,
        "vacuum skip missed expired undone edges for {prune:?}"
    );
    assert_eq!(
        clone.history_floor_ms, floor_before,
        "vacuum skip missed history_floor_ms advance for {prune:?}"
    );
}

/// Pages are taken from the end. Reuse the first ones in the file, so that the end of the file
/// becomes unused over time.
fn sort_free_pages(free: &mut [PageId]) {
    // Stable sort merges already-sorted descending runs (e.g. `ws.free_pages` + reversed `garbage`
    // or `freed_meta`) in O(n) while holding `write_state`.
    free.sort_by(|a, b| b.cmp(a));
}

/// Resolves once a commit is durable. Its writes are already visible to everyone.
///
/// If this fails, the outcome is not known: the commit is visible, but gets lost if the server
/// crashes before a later write succeeds.
pub struct WalSyncFuture {
    store: KvistStore,
    commit: Option<CommitId>,
    catalog_version: u64,
    lsn: u64,
    term: u64,
    id: u64,
    done: bool,
}

impl WalSyncFuture {
    pub fn commit_id(&self) -> Option<CommitId> {
        self.commit
    }

    /// Branch catalog version observed atomically when this commit was applied (`0` if none).
    pub fn catalog_version(&self) -> u64 {
        self.catalog_version
    }

    pub fn lsn(&self) -> u64 {
        self.lsn
    }

    pub fn term(&self) -> u64 {
        self.term
    }

    /// Block until the commit is durable.
    pub fn wait(mut self) -> Result<()> {
        crate::worker_guard::check_blocking_allowed("wal_sync")?;
        let res = self.store.shared.flusher.wait(self.lsn, self.term);
        self.finish(res)
    }

    fn finish(&mut self, res: std::result::Result<(), FlushError>) -> Result<()> {
        self.done = true;
        // The writes are visible even if they are not on disk, so listeners always get to know.
        self.store.drain_pending_notifies(self.lsn, res.is_err());
        res.map_err(|e| match e {
            FlushError::Io(msg) => StoreError::Io(std::io::Error::other(msg)),
            FlushError::Fenced {
                current_term,
                fenced_term,
            } => StoreError::Fenced {
                current_term,
                fenced_term,
            },
        })
    }
}

impl Future for WalSyncFuture {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let flusher = &this.store.shared.flusher;
        match flusher.poll(this.id, this.lsn, this.term, cx.waker()) {
            Some(res) => Poll::Ready(this.finish(res)),
            None => Poll::Pending,
        }
    }
}

impl Drop for WalSyncFuture {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        self.store.shared.flusher.forget(self.id);
        if self.store.shared.has_listeners() {
            // Nobody waits for the commit any more, but its listeners still do.
            let (store, lsn, term) = (self.store.clone(), self.lsn, self.term);
            std::thread::spawn(move || {
                let res = store.shared.flusher.wait(lsn, term);
                store.drain_pending_notifies(lsn, res.is_err());
            });
        }
    }
}

/// High-concurrency, crash-safe Copy-on-Write branching key-value storage engine.
/// Parallel MVCC readers never block each other or writers; concurrent writers coalesce
/// through a pipelined WAL `pwrite` + `fsync` group-commit flusher with Early Lock Release!
#[derive(Clone)]
pub struct KvistStore {
    shared: Arc<StoreShared>,
}

/// RAII guard that keeps an MVCC commit pinned across both a `ReadSnapshot` and any streaming
/// `BTreeCursor` created from it, preventing GC from recycling pages mid-scan.
struct SnapshotPin {
    shared: Arc<StoreShared>,
    commit_id: CommitId,
}

impl Drop for SnapshotPin {
    fn drop(&mut self) {
        self.shared.unpin(self.commit_id);
    }
}

/// Pinned MVCC snapshot reader. Fully parallel-safe (`Send + Sync`): reads hit the 16-shard
/// `PageCache` directly without touching any writer lock!
pub struct ReadSnapshot {
    shared: Arc<StoreShared>,
    commit_id: CommitId,
    root_page: PageId,
    pin: Arc<SnapshotPin>,
    /// See [`btree_levels_above`]. Only known once it is needed.
    levels_above: OnceLock<usize>,
}

/// A long scan is cut into this many parts, each for one thread at a time.
const PARTS: usize = 8;

/// Less than this is not worth starting a thread.
const TIME_PER_THREAD: Duration = Duration::from_micros(100);

/// About as many narrow rows are read in that time. A scan with fewer rows is not cut. Tests have small
/// tables, and should use threads too.
const ROWS_PER_THREAD: usize = if cfg!(debug_assertions) { 200 } else { 2000 };

/// Tells that a thread has ended, also after a panic.
struct SendAtEnd<T>(std::sync::mpsc::Sender<Option<T>>);

impl<T> Drop for SendAtEnd<T> {
    fn drop(&mut self) {
        let _ = self.0.send(None);
    }
}

impl ReadSnapshot {
    pub fn commit_id(&self) -> CommitId {
        self.commit_id
    }

    pub fn root_page(&self) -> PageId {
        self.root_page
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        btree_get(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            key,
            None,
        )
    }

    /// Zero-copy point lookup passing `&[u8]` straight from the leaf page.
    pub fn get_with<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Result<Option<R>> {
        btree_get_with(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            key,
            f,
        )
    }

    /// Have the pages for these keys read from the disk while the caller goes on. It reads the first
    /// of them now, so that one is left out. If this does not work, or if others do the same,
    /// getting the keys only takes longer.
    pub fn read_ahead(&self, mut keys: Vec<&[u8]>) -> PagesAhead {
        let (io, cache, root) = (&*self.shared.data_io, &self.shared.cache, self.root_page);
        let Some(&first) = (keys.first()).filter(|_| root != 0 && io.can_read_ahead()) else {
            return PagesAhead::default();
        };
        let Some(mut ahead) = cache.start_ahead() else {
            return PagesAhead::default();
        };
        // Whoever gets the keys runs into the same error.
        let levels = match self.levels_above.get() {
            Some(levels) => Ok(*levels),
            None => btree_levels_above(io, cache, root, first),
        };
        let Ok(levels) = levels else {
            return PagesAhead::default();
        };
        let _ = self.levels_above.set(levels);
        let next = (first, keys.is_sorted());
        keys.sort_unstable();
        match btree_read_ahead(io, cache, root, levels, &keys, next, &mut ahead) {
            Ok(()) if !ahead.is_empty() => ahead,
            _ => PagesAhead::default(),
        }
    }

    /// Pages that are on their way for all readers of the stores that share a cache with this one,
    /// and how many readers that are.
    #[doc(hidden)]
    pub fn pages_ahead(&self) -> (usize, usize) {
        self.shared.cache.pages_ahead()
    }

    /// Like [`Self::get`], for a reader that does not need the whole value.
    pub fn get_shortened(&self, key: &[u8], shorten: &Shorten<'_>) -> Result<Option<Vec<u8>>> {
        btree_get(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            key,
            Some(shorten),
        )
    }

    /// True if `key` exists in this snapshot, without reading its value or overflow pages.
    pub fn contains_key(&self, key: &[u8]) -> Result<bool> {
        btree_contains_key(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            key,
        )
    }

    /// Exact number of keys in `[start, end)`, counted from leaf entry counts without reading
    /// values or overflow pages.
    pub fn count_in_range<E>(
        &self,
        (start, end): (Option<&[u8]>, Option<&[u8]>),
        mut tick: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<u64, std::result::Result<StoreError, E>> {
        btree_count_range(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
            &mut tick,
        )
    }

    /// Stream every key in `[start, end)` in ascending order without reading overflow values.
    /// Return `Ok(false)` from `f` to stop early.
    pub fn for_each_key_in_range<E>(
        &self,
        (start, end): (Option<&[u8]>, Option<&[u8]>),
        mut f: impl FnMut(&[u8]) -> std::result::Result<bool, E>,
    ) -> std::result::Result<bool, std::result::Result<StoreError, E>> {
        btree_for_each_key_in_range(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
            &mut f,
        )
    }

    pub fn range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        btree_range_limit(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
            None,
            None,
            &mut out,
        )?;
        Ok(out)
    }

    pub fn range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        btree_range_limit(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
            limit,
            None,
            &mut out,
        )?;
        Ok(out)
    }

    /// Like [`Self::range_limit`], for a reader that does not need the whole values.
    pub fn range_shortened(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
        shorten: &Shorten<'_>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        btree_range_limit(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
            limit,
            Some(shorten),
            &mut out,
        )?;
        Ok(out)
    }

    /// The last `limit` entries of `[start, end)`, in descending key order.
    pub fn range_rev_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        btree_range_rev_limit(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
            limit,
            None,
            &mut out,
        )?;
        Ok(out)
    }

    /// Like [`Self::range_rev_limit`], for a reader that does not need the whole values.
    pub fn range_rev_shortened(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
        shorten: &Shorten<'_>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        btree_range_rev_limit(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
            limit,
            Some(shorten),
            &mut out,
        )?;
        Ok(out)
    }

    /// Estimated number of entries in `[start, end)`, exact for small ranges. See
    /// `btree_estimate_range`.
    pub fn estimate_range(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<u64> {
        btree_estimate_range(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
        )
    }

    /// Roughly how many entries `[start, end)` holds, from about one page per tree level.
    pub fn rough_range_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Result<u64> {
        btree_rough_range_size(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
        )
    }

    /// Scan-resistant B+Tree range sampler using `get_no_promote` (see [`btree_sample_range`]).
    pub fn sample_range<E>(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        target_samples: usize,
        seed: u64,
        mut f: impl FnMut(&[u8], &[u8]) -> std::result::Result<bool, E>,
    ) -> std::result::Result<SampleRangeStats, std::result::Result<StoreError, E>> {
        btree_sample_range(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
            target_samples,
            seed,
            &mut f,
        )
    }

    /// Keys that cut `[start, end)` into about `parts` parts or more. See `btree_split_keys`.
    pub fn split_keys(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        parts: usize,
    ) -> Result<Vec<Vec<u8>>> {
        btree_split_keys(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            start,
            end,
            parts,
        )
    }

    /// Calls `f` for the entries of `[start, end)`, from the last one if `backwards`, until it
    /// returns `false`. `shorten` applies to values outside of the leaf only.
    pub fn for_each_in_range<E>(
        &self,
        (start, end): (Option<&[u8]>, Option<&[u8]>),
        backwards: bool,
        shorten: Option<&Shorten<'_>>,
        mut f: impl FnMut(&[u8], &[u8]) -> std::result::Result<bool, E>,
    ) -> std::result::Result<(), std::result::Result<StoreError, E>> {
        let (io, cache) = (&*self.shared.data_io, &self.shared.cache);
        let root = self.root_page;
        match backwards {
            true => btree_for_each_range_rev(io, cache, root, start, end, shorten, &mut f),
            false => btree_for_each_range(io, cache, root, start, end, shorten, &mut f),
        }
        .map(drop)
    }

    /// Zero-copy streaming prefix scan directly from 4KB leaf pages (zero `Vec` clones!).
    pub fn for_each_prefix<E>(
        &self,
        prefix: &[u8],
        mut f: impl FnMut(&[u8], &[u8]) -> std::result::Result<bool, E>,
    ) -> std::result::Result<(), std::result::Result<StoreError, E>> {
        let end = next_prefix(prefix);
        let _ = btree_for_each_range(
            &*self.shared.data_io,
            &self.shared.cache,
            self.root_page,
            if prefix.is_empty() {
                None
            } else {
                Some(prefix)
            },
            end.as_deref(),
            None,
            &mut f,
        )?;
        Ok(())
    }

    /// Calls `fold` for each entry with this prefix, in several threads if it takes long and there are
    /// free cores. Returns what `init` made for each part of the range, in key order. How many parts
    /// there are depends on the entries alone, not on the number of threads.
    pub fn parallel_for_each_prefix<Acc, E, Init, Fold>(
        &self,
        prefix: &[u8],
        init: Init,
        fold: Fold,
    ) -> std::result::Result<Vec<Acc>, std::result::Result<StoreError, E>>
    where
        Acc: Send,
        E: Send,
        Init: Fn() -> Acc + Sync,
        Fold: Fn(&mut Acc, &[u8], &[u8]) -> std::result::Result<bool, E> + Sync,
    {
        self.parallel_for_each_prefix_shortened(prefix, None, init, fold)
    }

    /// Like [`Self::parallel_for_each_prefix`], for a `fold` that does not need the whole values.
    /// Those stored in a leaf page are passed on as they are.
    pub fn parallel_for_each_prefix_shortened<Acc, E, Init, Fold>(
        &self,
        prefix: &[u8],
        shorten: Option<&Shorten<'_>>,
        init: Init,
        fold: Fold,
    ) -> std::result::Result<Vec<Acc>, std::result::Result<StoreError, E>>
    where
        Acc: Send,
        E: Send,
        Init: Fn() -> Acc + Sync,
        Fold: Fn(&mut Acc, &[u8], &[u8]) -> std::result::Result<bool, E> + Sync,
    {
        let start = (!prefix.is_empty()).then_some(prefix);
        let end = next_prefix(prefix);
        self.parallel_for_each_in_range((start, end.as_deref()), shorten, 1, init, fold)
    }

    /// Like [`Self::parallel_for_each_prefix_shortened`], for the keys from `start` to before `end`.
    /// `fold` takes about `row_cost` times as long as counting a row.
    pub fn parallel_for_each_in_range<Acc, E, Init, Fold>(
        &self,
        range: (Option<&[u8]>, Option<&[u8]>),
        shorten: Option<&Shorten<'_>>,
        row_cost: usize,
        init: Init,
        fold: Fold,
    ) -> std::result::Result<Vec<Acc>, std::result::Result<StoreError, E>>
    where
        Acc: Send,
        E: Send,
        Init: Fn() -> Acc + Sync,
        Fold: Fn(&mut Acc, &[u8], &[u8]) -> std::result::Result<bool, E> + Sync,
    {
        self.parallel_for_each_in_range_with_worker(range, shorten, row_cost, || (), init, fold)
    }

    /// Like [`Self::parallel_for_each_in_range`], running `on_worker` once on each spawned helper
    /// thread and dropping its returned guard before the helper thread exits (on normal return,
    /// error, or panic) so thread-local resources are released before `std::thread::scope` returns.
    pub fn parallel_for_each_in_range_with_worker<Acc, E, G, Worker, Init, Fold>(
        &self,
        (start, end): (Option<&[u8]>, Option<&[u8]>),
        shorten: Option<&Shorten<'_>>,
        row_cost: usize,
        on_worker: Worker,
        init: Init,
        fold: Fold,
    ) -> std::result::Result<Vec<Acc>, std::result::Result<StoreError, E>>
    where
        Acc: Send,
        E: Send,
        Worker: Fn() -> G + Sync,
        Init: Fn() -> Acc + Sync,
        Fold: Fn(&mut Acc, &[u8], &[u8]) -> std::result::Result<bool, E> + Sync,
    {
        let root_page = self.root_page;
        if root_page == 0 {
            return Ok(Vec::new());
        }
        let (io, cache) = (&*self.shared.data_io, &*self.shared.cache);
        let own_core = BusyCore::own();
        let subtrees = btree_collect_range_subtrees(io, cache, root_page, start, end, 2 * PARTS)
            .map_err(Ok)?;
        let work = match subtrees.len() {
            0..4 => ScanWork {
                rows: 0,
                is_cold: false,
            },
            _ => btree_scan_work(io, cache, &subtrees, shorten, row_cost).map_err(Ok)?,
        };
        // `look` gets how many subtrees are done, a few times for each part.
        let scan = |roots: &[PageId], look: &mut dyn FnMut(usize)| {
            let mut acc = init();
            let step = roots.len().div_ceil(4);
            for (i, some) in roots.chunks(step).enumerate() {
                for &root in some {
                    let f = &mut |k: &[u8], v: &[u8]| fold(&mut acc, k, v);
                    if !btree_for_each_range(io, cache, root, start, end, shorten, f)? {
                        return Ok(acc);
                    }
                }
                look(i * step + some.len());
            }
            Ok(acc)
        };
        if work.rows < ROWS_PER_THREAD || has_staged_overlay() {
            return Ok(vec![scan(&[root_page], &mut |_| ())?]);
        }

        // The parts do not depend on the number of threads, as adding up the floats of other parts
        // can give another result. For the same reason the first error in key order counts.
        let parts = (2 * work.rows / ROWS_PER_THREAD)
            .clamp(4, PARTS)
            .min(subtrees.len());
        // The larger ones come first, so that no thread is alone with one at the end.
        let (size, larger) = (subtrees.len() / parts, subtrees.len() % parts);
        let first = |part: usize| part * size + part.min(larger);
        let (next, failed) = (AtomicUsize::new(0), AtomicUsize::new(usize::MAX));
        let parts_left = || parts - next.load(Ordering::Relaxed).min(parts);
        let scan_next = |look: &mut dyn FnMut(usize)| {
            let i = next.fetch_add(1, Ordering::Relaxed);
            if i >= parts || i > failed.load(Ordering::Relaxed) {
                return None;
            }
            let res = scan(&subtrees[first(i)..first(i + 1)], look);
            if res.is_err() {
                failed.fetch_min(i, Ordering::Relaxed);
            }
            Some((i, res))
        };
        // Each helper sends its parts and the time they took, and nothing when it ends.
        crate::worker_guard::check_blocking_allowed("parallel_scan").map_err(Ok)?;
        let (sender, results) = std::sync::mpsc::channel();
        let mut done = std::thread::scope(|s| {
            let scan_next = &scan_next;
            let on_worker = &on_worker;
            let start = |core: Option<BusyCore>| {
                let sender = SendAtEnd(sender.clone());
                s.spawn(move || {
                    let _sender = sender;
                    let _core = core.map(BusyCore::for_this_thread);
                    let _worker = on_worker();
                    let mut begin = Instant::now();
                    while let Some(part) = scan_next(&mut |_| ()) {
                        let now = Instant::now();
                        let _ = _sender.0.send(Some((part, now - begin)));
                        begin = now;
                    }
                });
            };
            // With this one, and later with the one that takes its core.
            let threads = Cell::new(1);
            let use_free_cores = |wanted: usize| {
                for _ in 0..parts_left() {
                    if threads.get() >= wanted.min(most_threads()) {
                        break;
                    }
                    let Some(core) = BusyCore::if_free() else {
                        break;
                    };
                    start(Some(core));
                    threads.set(threads.get() + 1);
                }
            };
            // The conditions of a query or the disk can take longer than the rows tell, and other
            // scans end.
            let look = |took: Duration, subtrees_done: usize| {
                let left = subtrees.len() - first(parts - parts_left());
                let time_left = took * left as u32 / subtrees_done as u32;
                use_free_cores((time_left.as_nanos() / TIME_PER_THREAD.as_nanos()) as usize);
            };

            let mut done = Vec::with_capacity(parts);
            if work.is_cold {
                // They mostly wait for the disk, so they need no core of their own.
                for _ in 1..crate::memory::cores().unwrap_or(4).min(parts) {
                    start(None);
                    threads.set(threads.get() + 1);
                }
            } else {
                use_free_cores(work.rows / ROWS_PER_THREAD);
            }
            while threads.get() == 1 {
                let begin = Instant::now();
                let look = &mut |subtrees_done| look(begin.elapsed(), subtrees_done);
                let Some(part) = in_parts(|| scan_next(look)) else {
                    break;
                };
                done.push(part);
            }
            // This thread only waits now. It has allocated what all of them read, and would slow them
            // down with what it writes next to that.
            if parts_left() > 0 {
                start(Some(own_core.for_another_thread()));
            } else {
                drop(own_core);
                threads.set(threads.get() - 1);
            }
            while threads.get() > 0 {
                match results.recv() {
                    Ok(Some((part, took))) => {
                        let i = part.0;
                        done.push(part);
                        look(took, first(i + 1) - first(i));
                    }
                    _ => threads.set(threads.get() - 1),
                }
            }
            done
        });
        done.sort_unstable_by_key(|(i, _)| *i);
        done.into_iter().map(|(_, res)| res).collect()
    }

    /// Like [`Self::parallel_for_each_in_range`], for callers whose accumulator is associative
    /// under in-order prefix folding and merging.
    ///
    /// When only one thread is granted, all parts are folded in key order into a single
    /// accumulator so only one table is allocated. If helper threads are granted late mid-scan
    /// while the main thread is in part `k`, the main thread finishes part `k` into its prefix
    /// accumulator (`0..=k`), helpers scan remaining parts `k+1..parts` into per-part
    /// accumulators, and all parts are merged in strict key order.
    pub fn parallel_fold_in_range<Acc, E, Init, Fold, Merge>(
        &self,
        range: (Option<&[u8]>, Option<&[u8]>),
        shorten: Option<&Shorten<'_>>,
        row_cost: usize,
        init: Init,
        fold: Fold,
        merge: Merge,
    ) -> std::result::Result<Option<Acc>, std::result::Result<StoreError, E>>
    where
        Acc: Send,
        E: Send,
        Init: Fn() -> Acc + Sync,
        Fold: Fn(&mut Acc, &[u8], &[u8]) -> std::result::Result<(), E> + Sync,
        Merge: FnMut(&mut Acc, Acc) -> std::result::Result<(), E>,
    {
        self.parallel_fold_in_range_with_worker(range, shorten, row_cost, || (), init, fold, merge)
    }

    /// Like [`Self::parallel_fold_in_range`], running `on_worker` once on each spawned helper
    /// thread and dropping its returned guard before the helper thread exits (on normal return,
    /// error, or panic) so thread-local resources are released before `std::thread::scope` returns.
    #[allow(clippy::too_many_arguments)]
    pub fn parallel_fold_in_range_with_worker<Acc, E, G, Worker, Init, Fold, Merge>(
        &self,
        (start, end): (Option<&[u8]>, Option<&[u8]>),
        shorten: Option<&Shorten<'_>>,
        row_cost: usize,
        on_worker: Worker,
        init: Init,
        fold: Fold,
        mut merge: Merge,
    ) -> std::result::Result<Option<Acc>, std::result::Result<StoreError, E>>
    where
        Acc: Send,
        E: Send,
        Worker: Fn() -> G + Sync,
        Init: Fn() -> Acc + Sync,
        Fold: Fn(&mut Acc, &[u8], &[u8]) -> std::result::Result<(), E> + Sync,
        Merge: FnMut(&mut Acc, Acc) -> std::result::Result<(), E>,
    {
        let root_page = self.root_page;
        if root_page == 0 {
            return Ok(None);
        }
        let (io, cache) = (&*self.shared.data_io, &self.shared.cache);
        let own_core = BusyCore::own();
        let subtrees = btree_collect_range_subtrees(io, cache, root_page, start, end, 2 * PARTS)
            .map_err(Ok)?;
        let work = match subtrees.len() {
            0..4 => ScanWork {
                rows: 0,
                is_cold: false,
            },
            _ => btree_scan_work(io, cache, &subtrees, shorten, row_cost).map_err(Ok)?,
        };
        let scan_into = |acc: &mut Acc, roots: &[PageId], look: &mut dyn FnMut(usize)| {
            let step = roots.len().div_ceil(4);
            for (i, some) in roots.chunks(step).enumerate() {
                for &root in some {
                    let f = &mut |k: &[u8], v: &[u8]| fold(acc, k, v).map(|()| true);
                    btree_for_each_range(io, cache, root, start, end, shorten, f)?;
                }
                look(i * step + some.len());
            }
            Ok(())
        };
        if work.rows < ROWS_PER_THREAD || has_staged_overlay() {
            let mut acc = init();
            scan_into(&mut acc, &[root_page], &mut |_| ())?;
            return Ok(Some(acc));
        }

        let parts = (2 * work.rows / ROWS_PER_THREAD)
            .clamp(4, PARTS)
            .min(subtrees.len());
        let (size, larger) = (subtrees.len() / parts, subtrees.len() % parts);
        let first = |part: usize| part * size + part.min(larger);
        let (next, failed) = (AtomicUsize::new(0), AtomicUsize::new(usize::MAX));
        let parts_left = || parts - next.load(Ordering::Relaxed).min(parts);
        let scan_next = || {
            let i = next.fetch_add(1, Ordering::Relaxed);
            if i >= parts || i > failed.load(Ordering::Relaxed) {
                return None;
            }
            let mut acc = init();
            let res =
                scan_into(&mut acc, &subtrees[first(i)..first(i + 1)], &mut |_| ()).map(|()| acc);
            if res.is_err() {
                failed.fetch_min(i, Ordering::Relaxed);
            }
            Some((i, res))
        };
        crate::worker_guard::check_blocking_allowed("parallel_scan").map_err(Ok)?;
        let single_thread = crate::busy_cores::force_one_thread();
        let (sender, results) = std::sync::mpsc::channel();
        let mut prefix: Option<Acc> = None;
        let mut next_merge: usize = 0;
        let mut first_err: Option<(usize, std::result::Result<StoreError, E>)> = None;
        std::thread::scope(|s| {
            let scan_next = &scan_next;
            let on_worker = &on_worker;
            let start = |core: Option<BusyCore>| {
                let sender = SendAtEnd(sender.clone());
                s.spawn(move || {
                    let _sender = sender;
                    let _core = core.map(BusyCore::for_this_thread);
                    let _worker = on_worker();
                    let mut begin = Instant::now();
                    while let Some(part) = scan_next() {
                        let now = Instant::now();
                        let _ = _sender.0.send(Some((part, now - begin)));
                        begin = now;
                    }
                });
            };
            let threads = Cell::new(1);
            let use_free_cores = |wanted: usize| {
                if single_thread {
                    return;
                }
                for _ in 0..parts_left() {
                    if threads.get() >= wanted.min(most_threads()) {
                        break;
                    }
                    let Some(core) = BusyCore::if_free() else {
                        break;
                    };
                    start(Some(core));
                    threads.set(threads.get() + 1);
                }
            };
            let look = |took: Duration, subtrees_done: usize| {
                let left = subtrees.len() - first(parts - parts_left());
                let time_left = took * left as u32 / subtrees_done as u32;
                use_free_cores((time_left.as_nanos() / TIME_PER_THREAD.as_nanos()) as usize);
            };

            if work.is_cold && !single_thread {
                for _ in 1..crate::memory::cores().unwrap_or(4).min(parts) {
                    start(None);
                    threads.set(threads.get() + 1);
                }
            } else {
                use_free_cores(work.rows / ROWS_PER_THREAD);
            }
            // While this thread is the sole worker, fold contiguous parts 0, 1, 2, ... directly
            // into one accumulator. If a helper is granted late mid-part, it takes part `i + 1`
            // while this thread finishes part `i` into `prefix` (`0..=i`).
            while threads.get() == 1 {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= parts || i > failed.load(Ordering::Relaxed) {
                    break;
                }
                debug_assert_eq!(i, next_merge);
                let acc = prefix.get_or_insert_with(&init);
                let begin = Instant::now();
                let look = &mut |subtrees_done| look(begin.elapsed(), subtrees_done);
                let res = in_parts(|| scan_into(acc, &subtrees[first(i)..first(i + 1)], look));
                match res {
                    Ok(()) => next_merge = i + 1,
                    Err(e) => {
                        failed.fetch_min(i, Ordering::Relaxed);
                        first_err = Some((i, e));
                        break;
                    }
                }
            }
            if first_err.is_none() && parts_left() > 0 {
                start(Some(own_core.for_another_thread()));
            } else {
                drop(own_core);
                threads.set(threads.get() - 1);
            }
            // Merge each finished part into the finished prefix as soon as its predecessor is
            // done so fewer per-part tables stay alive at once.
            let mut pending: Vec<
                Option<std::result::Result<Acc, std::result::Result<StoreError, E>>>,
            > = (0..parts).map(|_| None).collect();
            while threads.get() > 0 {
                match results.recv() {
                    Ok(Some(((i, res), took))) => {
                        if first_err.is_none() {
                            look(took, first(i + 1) - first(i));
                        }
                        pending[i] = Some(res);
                        while first_err.is_none() && next_merge < parts {
                            let Some(ready) = pending[next_merge].take() else {
                                break;
                            };
                            match ready {
                                Ok(acc) => {
                                    let merged = match &mut prefix {
                                        None => {
                                            prefix = Some(acc);
                                            Ok(())
                                        }
                                        Some(dst) => merge(dst, acc),
                                    };
                                    if let Err(e) = merged {
                                        failed.fetch_min(next_merge, Ordering::Relaxed);
                                        first_err = Some((next_merge, Err(e)));
                                        break;
                                    }
                                    next_merge += 1;
                                }
                                Err(e) => {
                                    first_err = Some((next_merge, e));
                                    break;
                                }
                            }
                        }
                    }
                    _ => threads.set(threads.get() - 1),
                }
            }
        });
        if let Some((_, e)) = first_err {
            return Err(e);
        }
        Ok(prefix)
    }

    pub fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if prefix.is_empty() {
            return self.range(None, None);
        }
        let end = next_prefix(prefix);
        self.range(Some(prefix), end.as_deref())
    }

    /// Open a lazy O(log N)-memory streaming cursor for vectorized chunked execution!
    pub fn cursor(&self, start: Option<&[u8]>, end: Option<Vec<u8>>) -> Result<BTreeCursor> {
        BTreeCursor::with_pin(
            Arc::clone(&self.shared.data_io),
            Arc::clone(&self.shared.cache),
            self.root_page,
            start,
            end,
            Some(Arc::clone(&self.pin) as Arc<dyn std::any::Any + Send + Sync>),
        )
    }

    pub fn cursor_prefix(&self, prefix: &[u8]) -> Result<BTreeCursor> {
        if prefix.is_empty() {
            self.cursor(None, None)
        } else {
            self.cursor(Some(prefix), next_prefix(prefix))
        }
    }
}

/// What may keep a batch from being applied. The replay of the WAL has no such limits.
#[derive(Clone, Copy, Default)]
struct Limits<'a> {
    enforce_quota: bool,
    stop: Option<&'a dyn Fn() -> bool>,
}

/// Write batch builder targeting a branch.
pub struct WriteBatch {
    branch: String,
    branch_id: Option<u64>,
    second_parent: Option<CommitId>,
    ops: Vec<KvOp>,
    /// Optional O(1) key->index overlay enabled on demand (e.g. HNSW bulk mutations)
    /// to avoid O(N^2) scans and duplicate full-vector rewrites in the same batch.
    lookup_index: Option<HashMap<Vec<u8>, usize>>,
    message: String,
    stop: Option<Box<dyn Fn() -> bool + Send + Sync>>,
}

impl WriteBatch {
    pub fn new(branch: impl Into<String>) -> Self {
        Self {
            branch: branch.into(),
            branch_id: None,
            second_parent: None,
            ops: Vec::new(),
            lookup_index: None,
            message: String::new(),
            stop: None,
        }
    }

    /// Enable an O(1) key lookup & in-place deduplication index on this batch.
    pub fn enable_lookup_index(&mut self) {
        if self.lookup_index.is_some() {
            return;
        }
        let mut idx = HashMap::with_capacity(self.ops.len());
        for (i, op) in self.ops.iter().enumerate() {
            match op {
                KvOp::Put { key, .. } | KvOp::Delete { key } => {
                    idx.insert(key.clone(), i);
                }
                KvOp::DeleteRange { start, end } => {
                    idx.retain(|k, _| {
                        k.as_slice() < start.as_slice() || k.as_slice() >= end.as_slice()
                    });
                }
            }
        }
        self.lookup_index = Some(idx);
    }

    /// Returns `true` when the O(1) lookup index is active on this batch.
    pub fn has_lookup_index(&self) -> bool {
        self.lookup_index.is_some()
    }

    /// O(1) lookup of the latest staged mutation for `key` when `enable_lookup_index()` is active.
    pub fn get_indexed(&self, key: &[u8]) -> Option<Option<&[u8]>> {
        let idx = *self.lookup_index.as_ref()?.get(key)?;
        match &self.ops[idx] {
            KvOp::Put { value, .. } => Some(Some(value.as_slice())),
            KvOp::Delete { .. } => Some(None),
            KvOp::DeleteRange { .. } => None,
        }
    }

    /// Fail the commit if the branch was deleted, even if a new one has the same name.
    pub fn for_branch_id(mut self, id: Option<u64>) -> Self {
        self.branch_id = id;
        self
    }

    /// Asked now and then while a large batch is applied and nobody else can commit. If it returns
    /// true, the commit fails with [`StoreError::Stopped`], and nothing has changed.
    pub fn stop_if(mut self, stop: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.stop = Some(Box::new(stop));
        self
    }

    pub fn with_second_parent(mut self, second_parent: CommitId) -> Self {
        self.second_parent = Some(second_parent);
        self
    }

    pub fn with_message(mut self, msg: impl Into<String>) -> Self {
        self.message = msg.into();
        self
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn with_key_prefix(mut self, prefix: &[u8]) -> Self {
        if prefix.is_empty() {
            return self;
        }
        self.lookup_index = None;
        for op in &mut self.ops {
            match op {
                KvOp::Put { key, .. } | KvOp::Delete { key } => {
                    let mut prefixed = Vec::with_capacity(prefix.len() + key.len());
                    prefixed.extend_from_slice(prefix);
                    prefixed.extend_from_slice(key);
                    *key = prefixed;
                }
                KvOp::DeleteRange { start, end } => {
                    for bound in [start, end] {
                        let mut prefixed = Vec::with_capacity(prefix.len() + bound.len());
                        prefixed.extend_from_slice(prefix);
                        prefixed.extend_from_slice(bound);
                        *bound = prefixed;
                    }
                }
            }
        }
        self
    }

    pub fn reserve(&mut self, additional: usize) {
        self.ops.reserve(additional);
    }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> &mut Self {
        let key = key.into();
        let value = value.into();
        if let Some(ref mut idx) = self.lookup_index {
            if let Some(&pos) = idx.get(&key) {
                self.ops[pos] = KvOp::Put { key, value };
                return self;
            }
            let pos = self.ops.len();
            idx.insert(key.clone(), pos);
        }
        self.ops.push(KvOp::Put { key, value });
        self
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> &mut Self {
        let key = key.into();
        if let Some(ref mut idx) = self.lookup_index {
            if let Some(&pos) = idx.get(&key) {
                self.ops[pos] = KvOp::Delete { key };
                return self;
            }
            let pos = self.ops.len();
            idx.insert(key.clone(), pos);
        }
        self.ops.push(KvOp::Delete { key });
        self
    }

    /// Delete every key `k` with `start <= k < end` in O(height).
    pub fn delete_range(
        &mut self,
        start: impl Into<Vec<u8>>,
        end: impl Into<Vec<u8>>,
    ) -> &mut Self {
        let start = start.into();
        let end = end.into();
        if start >= end {
            return self;
        }
        // Invalidate the point-only lookup index so views like `BatchOverlayView` scan ranges.
        self.lookup_index = None;
        self.ops.push(KvOp::DeleteRange { start, end });
        self
    }

    /// Reduce the batch to what it changes in `base`: the last write of every key, in key order,
    /// without those that leave the key as it is. That is much cheaper to apply, and does not
    /// need the writer lock.
    ///
    /// The result is only the same if the branch has the same values as `base` for all keys that
    /// were left out. `is_checked` says for which keys the caller makes sure of that. If it fails,
    /// so does this.
    pub fn net_changes<E: From<StoreError>>(
        self,
        base: &ReadSnapshot,
        is_checked: impl FnMut(&[u8]) -> std::result::Result<bool, E>,
    ) -> std::result::Result<Self, E> {
        self.net_changes_with(base, is_checked, |_, old, new| old == new)
    }

    /// Like [`Self::net_changes`], using `values_equal(key, old, new)` to decide whether a
    /// replacement leaves the logical value unchanged (e.g. ignoring row version metadata).
    pub fn net_changes_with<E: From<StoreError>>(
        mut self,
        base: &ReadSnapshot,
        mut is_checked: impl FnMut(&[u8]) -> std::result::Result<bool, E>,
        mut values_equal: impl FnMut(&[u8], &[u8], &[u8]) -> bool,
    ) -> std::result::Result<Self, E> {
        self.lookup_index = None;
        if self
            .ops
            .iter()
            .any(|op| matches!(op, KvOp::DeleteRange { .. }))
        {
            return self.net_changes_with_ranges(base, is_checked, values_equal);
        }
        // The sort is stable, so the last write of a key stays the last.
        self.ops.sort_by(|a, b| a.key().cmp(b.key()));
        self.ops.dedup_by(|next, prev| {
            let same = next.key() == prev.key();
            if same {
                std::mem::swap(next, prev);
            }
            same
        });
        let mut gap = Gap::default();
        let mut changes_nothing = |op: &KvOp| {
            if !is_checked(op.key())? {
                return Ok(false);
            }
            let (key, new) = match op {
                KvOp::Put { key, value } => (key, Some(value)),
                KvOp::Delete { key } => (key, None),
                KvOp::DeleteRange { .. } => return Ok(false),
            };
            let is_same = |old: &[u8]| new.is_some_and(|new| values_equal(key, old, new));
            let (io, cache) = (&*base.shared.data_io, &base.shared.cache);
            let same = btree_get_ascending(io, cache, base.root_page, key, &mut gap, is_same)?;
            Ok(same.unwrap_or(new.is_none()))
        };
        let mut res = Ok(());
        self.ops.retain(|op| {
            res.is_err()
                || changes_nothing(op).map_or_else(
                    |e| {
                        res = Err(e);
                        true
                    },
                    |nothing| !nothing,
                )
        });
        res.map(|()| self)
    }

    fn net_changes_with_ranges<E: From<StoreError>>(
        mut self,
        base: &ReadSnapshot,
        mut is_checked: impl FnMut(&[u8]) -> std::result::Result<bool, E>,
        mut values_equal: impl FnMut(&[u8], &[u8], &[u8]) -> bool,
    ) -> std::result::Result<Self, E> {
        // Collapse chronological ops into merged deleted ranges (applied first) plus final
        // point writes (applied after the ranges).
        let mut ranges: Vec<KeyRange> = Vec::new();
        let mut points: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        for op in std::mem::take(&mut self.ops) {
            match op {
                KvOp::Put { key, value } => {
                    points.insert(key, Some(value));
                }
                KvOp::Delete { key } => {
                    points.insert(key, None);
                }
                KvOp::DeleteRange { start, end } if start < end => {
                    let gone: Vec<Vec<u8>> = points
                        .range::<[u8], _>((
                            std::ops::Bound::Included(start.as_slice()),
                            std::ops::Bound::Excluded(end.as_slice()),
                        ))
                        .map(|(k, _)| k.clone())
                        .collect();
                    for k in gone {
                        points.remove(&k);
                    }
                    ranges.push(KeyRange::new(Some(start), Some(end)));
                }
                KvOp::DeleteRange { .. } => {}
            }
        }
        KeyRange::merge(&mut ranges);

        let mut out = Vec::with_capacity(ranges.len() + points.len());
        for r in &ranges {
            if let (Some(start), Some(end)) = (&r.start, &r.end) {
                out.push(KvOp::DeleteRange {
                    start: start.clone(),
                    end: end.clone(),
                });
            }
        }
        let mut gap = Gap::default();
        let (io, cache) = (&*base.shared.data_io, &base.shared.cache);
        for (key, new) in points {
            let in_deleted = KeyRange::any_contains(&ranges, &key);
            if in_deleted {
                // `DeleteRange` already wipes `key`; only a subsequent `Put` matters, and it must
                // NEVER be dropped even if `base` held the same bytes.
                if let Some(value) = new {
                    out.push(KvOp::Put { key, value });
                }
                continue;
            }
            if is_checked(&key)? {
                let is_same =
                    |old: &[u8]| new.as_deref().is_some_and(|n| values_equal(&key, old, n));
                let same = btree_get_ascending(io, cache, base.root_page, &key, &mut gap, is_same)?;
                if same.unwrap_or(new.is_none()) {
                    continue;
                }
            }
            match new {
                Some(value) => out.push(KvOp::Put { key, value }),
                None => out.push(KvOp::Delete { key }),
            }
        }
        self.ops = out;
        Ok(self)
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn ops(&self) -> &[KvOp] {
        &self.ops
    }

    pub fn into_ops(self) -> Vec<KvOp> {
        self.ops
    }
}

impl KvistStore {
    /// Open (or create) the database in `dir`. Fails with [`StoreError::Locked`] if another
    /// process has it open.
    pub fn open(dir: impl AsRef<Path>, config: StoreConfig) -> Result<Self> {
        let dir = dir.as_ref();
        std::fs::create_dir_all(dir)?;
        let lock = DirLock::acquire(dir)?;
        let data_io: Arc<dyn StorageIo> = Arc::new(OsFileIo::open(dir.join("kvist.data"))?);
        let wal_io: Arc<dyn StorageIo> = Arc::new(OsFileIo::open(dir.join("kvist.wal"))?);
        sync_dir(dir)?;
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        Self::open_locked(data_io, wal_io, clock, config, Some(lock), false)
    }

    pub fn open_with_io(
        data_io: Arc<dyn StorageIo>,
        wal_io: Arc<dyn StorageIo>,
        clock: Arc<dyn Clock>,
        config: StoreConfig,
    ) -> Result<Self> {
        Self::open_locked(data_io, wal_io, clock, config, None, false)
    }

    /// Open a store with custom I/O backends while holding an exclusive [`DirLock`].
    pub fn open_with_io_and_lock(
        data_io: Arc<dyn StorageIo>,
        wal_io: Arc<dyn StorageIo>,
        clock: Arc<dyn Clock>,
        config: StoreConfig,
        dir_lock: Arc<DirLock>,
    ) -> Result<Self> {
        Self::open_locked(data_io, wal_io, clock, config, Some(dir_lock), false)
    }

    /// Open an existing database directory in read-only mode without taking the exclusive writer
    /// lock. Used by read replicas whose underlying file is atomically replaced via rename.
    pub fn open_read_only(dir: impl AsRef<Path>, config: StoreConfig) -> Result<Self> {
        let dir = dir.as_ref();
        let data_io: Arc<dyn StorageIo> =
            Arc::new(OsFileIo::open_read_only(dir.join("kvist.data"))?);
        let wal_path = dir.join("kvist.wal");
        let wal_io: Arc<dyn StorageIo> = if wal_path.exists() {
            Arc::new(OsFileIo::open_read_only(wal_path)?)
        } else {
            Arc::new(crate::io::SimIo::new())
        };
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        Self::open_locked(data_io, wal_io, clock, config, None, true)
    }

    fn open_locked(
        data_io: Arc<dyn StorageIo>,
        wal_io: Arc<dyn StorageIo>,
        clock: Arc<dyn Clock>,
        config: StoreConfig,
        dir_lock: Option<Arc<DirLock>>,
        read_only: bool,
    ) -> Result<Self> {
        let budget = (config.cache_pages).map_or_else(CacheBudget::shared, CacheBudget::new);
        let cache_pages = config.cache_pages.unwrap_or(budget.limit());
        let cache = Arc::new(PageCache::new(budget));
        let data_pages = data_io.len()? / PAGE_SIZE as u64;
        let found = Superblock::load_latest(&*data_io)?;
        // The first checkpoint of a new database writes less than this, and there is no log yet.
        let lost_superblocks =
            found.is_none() && (data_pages > FIRST_DATA_PAGE + 1 || wal_io.len()? > 0);
        let (superblock, mut dag, current_meta_page) = if let Some(sb) = found {
            if sb.next_page_id > data_pages + MAX_UNWRITTEN_PAGES {
                return Err(StoreError::CorruptSuperblock(format!(
                    "{} pages in a file of {data_pages}",
                    sb.next_page_id
                )));
            }
            // Like the records in `WalReader::into_wal`: the last process may have written this
            // without being able to sync it.
            if !read_only {
                sb.write_to(&*data_io)?;
                data_io.sync()?;
            }
            let (page, len) = (sb.dag_meta_page, sb.dag_meta_len as usize);
            let dag = DagState::decode(&read_meta_blob(&*data_io, &cache, page, len)?)?;
            check_dag(&dag, sb.next_page_id)?;
            (sb, dag, page)
        } else {
            (Superblock::initial(), DagState::initial(clock.now_ms()), 0)
        };

        // Heal databases checkpointed before live metadata pages were kept off the free list. A page
        // that is on it twice, or that is also handed out as a new one, would get two uses.
        let mut unusable = HashSet::new();
        collect_reachable_pages(&*data_io, &cache, current_meta_page, &mut unusable)?;
        let allocated = FIRST_DATA_PAGE..superblock.next_page_id;
        let meta_pages = unusable.iter().copied().collect();
        dag.free_pages
            .retain(|pid| allocated.contains(pid) && unusable.insert(*pid));

        let ckpt_lsn = superblock.wal_checkpoint_lsn;
        let sb_cluster_id = superblock.cluster_id;
        let sb_term = superblock.term;
        let sb_fenced_term = superblock.fenced_term;
        let initial_role = if read_only {
            match superblock.role {
                SuperblockRole::Fenced => StoreRole::Fenced {
                    fenced_term: sb_fenced_term,
                },
                _ => StoreRole::Standby { term: sb_term },
            }
        } else {
            superblock.store_role()
        };
        // Replaying the log changes the one in memory.
        let on_disk = superblock.clone();
        let flusher = Flusher::new(Arc::clone(&wal_io));
        let default_branch_name = dag.default_branch.clone();
        let default_branch_id = dag
            .branches
            .get(&default_branch_name)
            .map(|b| b.id)
            .unwrap_or(1);
        let page_pool =
            SharedPagePool::new(superblock.next_page_id, std::mem::take(&mut dag.free_pages));
        let init_pages_in_use = page_pool.pages_in_use_approx();
        let mut ws = WriteState {
            on_disk_superblock: superblock.clone(),
            superblock,
            // Set after replaying it.
            wal: Wal::with_term(ckpt_lsn + 1, 0, sb_term),
            meta_pages,
            old_meta: Vec::new(),
            freed_meta: Vec::new(),
            freed_meta_sorted: true,
            pages_in_use_before: 0,
            max_replay_steps: 0,
            prune_epoch: 0,
            min_commit_ts_since_prune: u64::MAX,
            max_commit_ts_since_prune: 0,
        };
        ws.start_counting_steps(&config, init_pages_in_use);

        let init_main_root = dag
            .branches
            .get("main")
            .and_then(|b| dag.commit(b.head).ok())
            .map(|c| c.root_page)
            .unwrap_or(0);
        let writeback = Writeback::with_tier_config(
            Arc::clone(&cache),
            Arc::clone(&data_io),
            cache_pages.min(MAX_DIRTY_PAGES),
            MAX_DIRTY_PAGES_IN_CHECKPOINT,
            config.standard_dirty_limit_pct,
            config.protected_write_active_window,
        );
        let history_policy = config.effective_history_policy();
        let default_branch_quota = config.max_branch_bytes;
        let init_writable = !read_only && matches!(initial_role, StoreRole::Primary { .. });
        let core = Arc::new(StoreCore {
            flusher,
            writeback,
            data_io,
            wal_io,
            clock,
            history_policy: RwLock::new(history_policy),
            history_prune_epoch: AtomicU64::new(0),
            config,
            cache,
            sql_xid_seq: AtomicU64::new(dag.next_commit_id + 3),
            dag: RwLock::new(dag),
            pinned_readers: Mutex::default(),
            point_reads: PointReads(Default::default()),
            gc_lock: RwLock::default(),
            checkpoint_lock: Mutex::new(()),
            online_checkpoints: AtomicU64::new(0),
            prep_gate: CacheLine(RwLock::new(())),
            default_branch_name,
            default_branch_id,
            default_branch_combiner: CacheLine(BranchCombiner::default()),
            branch_combiners: Mutex::default(),
            page_pool: CacheLine(page_pool),
            next_tx_id: CacheLine(AtomicU64::new(1)),
            write_state: CacheLine(Mutex::new(ws)),
            writable_fast: AtomicBool::new(init_writable),
            main_root_page: CacheLine(AtomicU64::new(init_main_root)),
            locks: Arc::new(LockTable::new()),
            implicit_rowid_seq: AtomicU64::new(0),
            commit_listeners: RwLock::new(Vec::new()),
            sequences: Mutex::default(),
            counters: Mutex::default(),
            poisoned: OnceLock::new(),
            _dir_lock: dir_lock,
            commit_event_listeners: RwLock::new(Vec::new()),
            commit_store_event_listeners: RwLock::new(Vec::new()),
            pending_notifies: Mutex::new(BTreeMap::new()),
            dispatch: ReentrantMutex::default(),
            has_commit_listeners: AtomicBool::new(false),
            has_commit_event_listeners: AtomicBool::new(false),
            branch_delete_listeners: RwLock::new(Vec::new()),
            branch_deletes: AtomicU64::new(0),
            reactive: Arc::new(ReactiveRegistry::new()),
            quotas: Mutex::new(BranchQuotas::new(default_branch_quota)),
            has_branch_quotas: AtomicBool::new(default_branch_quota.is_some()),
            standard_branches: Mutex::default(),
            standard_branch_count: AtomicUsize::new(0),
            #[cfg(test)]
            prune_after_plan_hook: Mutex::new(None),
            #[cfg(test)]
            prune_chunk_hook: Mutex::new(None),
            read_only_handle: read_only,
            role: RwLock::new(initial_role),
            role_epoch: AtomicU64::new(0),
            current_term: AtomicU64::new(sb_term),
            fenced_term: AtomicU64::new(sb_fenced_term),
            cluster_id: RwLock::new(sb_cluster_id),
            role_listeners: RwLock::new(Vec::new()),
            role_transition_lock: Mutex::new(()),
        });
        static NEXT_STORE_ID: AtomicU64 = AtomicU64::new(1);
        let shared = Arc::new(StoreShared {
            store_id: NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed),
            checkpointer: Checkpointer::default(),
            core,
        });

        let mut max_wal_rowid = 0u64;
        let mut replaying = false;
        let mut prev_active_term = 0u64;
        {
            let mut guard = shared.write_state.lock();
            let mut reader = WalReader::new(&*shared.wal_io, ckpt_lsn)?;
            while let Some(rec) = reader.next_record()? {
                if rec.lsn > ckpt_lsn {
                    // The reader makes sure that there are no gaps after this record.
                    if !std::mem::replace(&mut replaying, true) && rec.lsn != ckpt_lsn + 1 {
                        return Err(StoreError::CorruptSuperblock(format!(
                            "the data file ends at LSN {ckpt_lsn}, but the log starts at {}",
                            rec.lsn
                        )));
                    }
                    if rec.term < prev_active_term {
                        return Err(StoreError::CorruptWal {
                            offset: 0,
                            reason: format!(
                                "WAL record {} regressed term from {prev_active_term} to {}",
                                rec.lsn, rec.term
                            ),
                        });
                    }
                    if rec.term > sb_term {
                        return Err(StoreError::CorruptWal {
                            offset: 0,
                            reason: format!(
                                "WAL record {} carries term {} newer than superblock term {sb_term}",
                                rec.lsn, rec.term
                            ),
                        });
                    }
                    prev_active_term = rec.term;
                    // Track any implicit rowid keys replayed from WAL so a crash before
                    // checkpoint cannot hand out a duplicate rowid on restart (even with a
                    // stationary clock).
                    if let WalOp::CommitBatch { ops, .. } | WalOp::CommitMergeBatch { ops, .. } =
                        &rec.op
                    {
                        for kv in ops {
                            if let KvOp::Put { key, .. } = kv {
                                let stripped = strip_database_prefix(key);
                                if stripped.len() == 14
                                    && stripped[0] == 0x02
                                    && stripped[5] == 0x02
                                {
                                    let pk =
                                        (u64::from_be_bytes(stripped[6..14].try_into().unwrap())
                                            ^ (1u64 << 63))
                                            as i64;
                                    if pk > 0 && (pk as u64) < (1u64 << 62) {
                                        max_wal_rowid =
                                            max_wal_rowid.max((pk as u64).saturating_add(1));
                                    }
                                }
                            }
                        }
                    }
                    shared.apply_op_locked(&mut guard, &rec.op, Limits::default())?;
                    if !read_only {
                        shared.writeback.throttle(WriteTier::Protected);
                    }
                }
            }
            if lost_superblocks && !replaying {
                return Err(StoreError::CorruptSuperblock(
                    "no valid superblock, but this is not a new database".into(),
                ));
            }
            // The last checkpoint may not have come to this, and the next line can cut the log.
            if !read_only && on_disk.generation > 0 && reader.last_lsn().is_some() {
                on_disk.write_copy_to(&*shared.data_io)?;
                shared.data_io.sync()?;
            }
            let is_brand_new = guard.superblock.generation == 0 && reader.last_lsn().is_none();
            guard.wal = reader.into_wal_with_term(read_only, guard.superblock.term)?;
            shared.flusher.mark_synced(guard.wal.current_lsn());
            if is_brand_new && !read_only {
                shared.checkpoint_locked(&mut guard)?;
            }
        }

        // Start after every existing commit, persisted watermark, and replayed WAL rowid, so a
        // clock that stood still or went back since the last run cannot hand out duplicate rowids.
        let (last_commit_ms, dag_rowid_floor) = {
            let dag = shared.dag.read();
            (dag.max_commit_timestamp_ms(), dag.next_implicit_rowid)
        };
        let rowid_ms = shared
            .clock
            .now_ms()
            .max(last_commit_ms.unwrap_or(0).saturating_add(1));
        let time_floor = ((rowid_ms & 0x0000_1FFF_FFFF_FFFF) << 16) | 1;
        shared.implicit_rowid_seq.store(
            time_floor.max(dag_rowid_floor).max(max_wal_rowid),
            Ordering::Relaxed,
        );

        // After a long recovery, save the result, so that another crash does not start over. Not
        // before the rowids are known: the next recovery can't learn them from an empty WAL.
        if !read_only && !matches!(*shared.role.read(), StoreRole::Fenced { .. }) {
            let need = {
                let mut ws = shared.write_state.lock();
                let in_use = shared.page_pool.pages_in_use_approx();
                let long = shared.config.max_replay_steps / 10;
                if ws.replay_steps(in_use) >= long {
                    // Until the next checkpoint.
                    ws.max_replay_steps = long;
                }
                ws.checkpoint_need(&shared.config, in_use)
            };
            shared.maybe_auto_checkpoint(need)?;
        }

        Ok(Self { shared })
    }

    /// Apply `op` and add it to the WAL. The result resolves once it is durable.
    ///
    /// `validate` runs first, under the writer lock: nothing can commit between it and the apply.
    /// `on_applied` runs as soon as the writes are visible, long before they are on disk (Early
    /// Lock Release): whoever builds on them gets a later place in the WAL.
    fn stage<E: From<StoreError>>(
        &self,
        op: WalOp,
        validate: impl FnOnce(&mut WalOp) -> std::result::Result<(), E>,
        on_applied: impl FnOnce(),
    ) -> std::result::Result<WalSyncFuture, E> {
        self.stage_unless(None, op, validate, on_applied)
    }

    /// Fails if `stop` returns true during the apply.
    ///
    /// Exclusive path (`prep_gate.write()` -> `write_state`) used by DAG metadata ops and
    /// two-parent `CommitMergeBatch` commits.
    fn stage_unless<E: From<StoreError>>(
        &self,
        stop: Option<&dyn Fn() -> bool>,
        mut op: WalOp,
        validate: impl FnOnce(&mut WalOp) -> std::result::Result<(), E>,
        on_applied: impl FnOnce(),
    ) -> std::result::Result<WalSyncFuture, E> {
        crate::worker_guard::check_blocking_allowed("wal_stage_commit")?;
        crate::worker_guard::disarm_offload_demote();
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let shared = &*self.shared;
        // Fail closed immediately in memory before waiting on `prep_gate` / `write_state`
        // (e.g. while `fence()` or `demote_to_standby()` is syncing superblocks to disk).
        shared.check_writable()?;
        let sync = shared.config.sync_wal_on_commit;
        let (commit, catalog_version, lsn, term, need, unsynced_tap, data_write_tier) = {
            let mut excl = shared.lock_exclusive_write();
            let ws = &mut *excl.ws;
            shared.check_writable()?;
            validate(&mut op)?;
            shared.stamp_timestamp(&mut op);
            Wal::check_wal_op_size(&op)?;
            // After `validate`, which may still change the ops.
            let notify_meta = shared.notify_meta(&op);
            let limits = Limits {
                enforce_quota: true,
                stop,
            };
            let commit = shared.apply_op_locked(ws, &op, limits)?;
            let catalog_version = dirtying_branch(&op)
                .and_then(|branch| {
                    shared
                        .dag
                        .read()
                        .branch(branch)
                        .ok()
                        .map(|b| b.catalog.get())
                })
                .unwrap_or(0);
            let data_write_tier =
                dirtying_branch(&op).map(|branch| shared.write_tier_for_branch(branch));
            let commit_id = commit.map_or(0, |c| c.0);
            let term = ws.wal.current_term();
            let (lsn, unsynced_tap) = if sync {
                let appended = shared.flusher.append(&mut ws.wal, &op, commit_id);
                (shared.poison_on_err(appended)?, None)
            } else if shared.flusher.has_tap() {
                shared.poison_on_err(shared.check_writable())?;
                let mut frame_bytes = Vec::with_capacity(64);
                let appended = ws.wal.encode_op_into(&op, &mut frame_bytes);
                let (lsn, start_off) = shared.poison_on_err(appended)?;
                shared.poison_on_err(shared.wal_io.write_at(start_off, &frame_bytes))?;
                shared.flusher.mark_synced(lsn);
                (
                    lsn,
                    Some(WalFrame {
                        term,
                        lsn,
                        commit_id,
                        bytes: frame_bytes,
                    }),
                )
            } else {
                shared.poison_on_err(shared.check_writable())?;
                let appended = ws.wal.append_batch(&*shared.wal_io, &[op], false);
                let lsn = shared.poison_on_err(appended)?;
                shared.flusher.mark_synced(lsn);
                (lsn, None)
            };
            // Under `write_state`, so that notifications are queued in the order of the commits.
            if let (Some(mut pending), Some(commit)) = (notify_meta, commit) {
                pending.commit_id = commit;
                shared.pending_notifies.lock().insert(lsn, vec![pending]);
            }
            (
                commit,
                catalog_version,
                lsn,
                term,
                ws.checkpoint_need(&shared.config, shared.page_pool.pages_in_use_approx()),
                unsynced_tap,
                data_write_tier,
            )
        };
        on_applied();
        if let Some(frame) = unsynced_tap {
            shared.flusher.emit_tapped_frames(&[frame]);
        }
        if sync {
            shared.flusher.flush();
        }
        shared.maybe_auto_checkpoint(need)?;
        if data_write_tier == Some(WriteTier::Protected) {
            shared.writeback.note_protected_write();
        }
        shared
            .writeback
            .throttle(data_write_tier.unwrap_or(WriteTier::Protected));
        Ok(WalSyncFuture {
            store: self.clone(),
            commit,
            catalog_version,
            lsn,
            term,
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            done: false,
        })
    }

    /// Execute and stamp a single solo linear `WriteBatch` while the caller already holds
    /// `prep_gate.read()` (Level 4) and per-branch combiner leadership (Level 5).
    ///
    /// Used both for the zero-overhead 1-client fast path (when uncontended) and for commits
    /// that must not coalesce with neighbors (DDL / schema-touching, branch quotas, bulk writes
    /// `>= 128` ops, or `DeleteRange`).
    #[allow(clippy::too_many_arguments)]
    fn commit_solo_prepared(
        &self,
        branch: &str,
        branch_id: u64,
        head: CommitId,
        parent_ts: u64,
        mut root: PageId,
        ops: &[KvOp],
        message: String,
        stop_ref: Option<&dyn Fn() -> bool>,
    ) -> Result<StagedCommitOut> {
        let shared = &*self.shared;
        let sync = shared.config.sync_wal_on_commit;

        // Off-lock WAL size validation & payload pre-encoding into reusable TLS buffer.
        let mut payload = PreencodeBuf::take();
        let ts_offset = preencode_commit_batch_into(branch, &message, ops, &mut payload.0)?;

        // Off-lock notification metadata & schema-touch scan.
        let notify_has_events = shared.has_commit_event_listeners.load(Ordering::Acquire);
        let mut notify_meta =
            if notify_has_events || shared.has_commit_listeners.load(Ordering::Acquire) {
                Some(shared.build_notify_meta_batch(branch, ops, notify_has_events))
            } else {
                None
            };
        let touches_schema = StoreCore::touches_schema(ops);

        // Off-lock CoW B+Tree construction using thread-safe `SharedPagePool`.
        let tx_id = shared.next_tx_id.fetch_add(1, Ordering::Relaxed);
        let mut alloc =
            PageAlloc::new_pooled(&*shared.data_io, &shared.cache, &shared.page_pool, tx_id);
        alloc.skip_hashes = true;
        alloc.stop = stop_ref;
        let mut applied = StoreCore::apply_ops_staged(&mut alloc, root, ops);
        if let Err(StoreError::CorruptPage { .. }) = applied {
            alloc.rollback();
            let keys = ops
                .iter()
                .flat_map(|op| match op {
                    KvOp::Put { key, .. } | KvOp::Delete { key } => [Some(key.as_slice()), None],
                    KvOp::DeleteRange { start, end } => {
                        [Some(start.as_slice()), Some(end.as_slice())]
                    }
                })
                .flatten();
            if let Ok(flat) = btree_flatten_if_high(&mut alloc, root, keys)
                && flat != root
            {
                applied = StoreCore::apply_ops_staged(&mut alloc, flat, ops);
            }
        }
        if applied.is_err() {
            alloc.rollback();
        }
        root = applied?;

        // Off-lock per-branch CoW delta quota check (skipped in 1 atomic load when no branch
        // quotas are configured).
        let new_estimate = if shared.has_branch_quotas.load(Ordering::Acquire) {
            let commit_bytes = (alloc.owned_in_tx.len() as u64).saturating_mul(PAGE_SIZE as u64);
            let checked = shared.check_branch_quota(
                branch,
                branch_id,
                root,
                Some(&alloc.staged),
                commit_bytes,
                true,
                || {
                    let dag = shared.dag.read();
                    let b = dag.branch(branch)?;
                    Ok(dag
                        .find_fork_base(b, None)
                        .and_then(|cid| dag.commit(cid).ok())
                        .map_or(0, |c| c.root_page))
                },
            );
            match checked {
                Ok(est) => est,
                Err(e) => {
                    alloc.rollback();
                    return Err(e);
                }
            }
        } else {
            None
        };

        // Publish staged dirty pages into the 64-shard `PageCache` off `write_state`, BEFORE
        // making `root` visible in `dag`.
        if let Err(e) = alloc.finish_batch(root) {
            alloc.rollback();
            return Err(e);
        }

        let is_main = branch == "main";

        // Level 6: Brief global commit stamp (`check_writable` -> timestamp -> DAG head
        // update -> pre-encoded WAL append -> notify queue).
        let mut ws = shared.write_state.lock();
        if let Err(e) = shared.check_writable() {
            drop(ws);
            alloc.rollback();
            return Err(e);
        }

        let timestamp_ms = shared.clock.now_ms().max(parent_ts);
        payload.0[ts_offset..ts_offset + 8].copy_from_slice(&timestamp_ms.to_le_bytes());

        let (cid, catalog_version) = {
            let mut dag = shared.dag.write();
            let cid = dag.add_commit(Some(head), None, root, timestamp_ms, message);
            let mut catalog_version = 0u64;
            if let Some(b) = dag.branches.get_mut(branch) {
                b.head = cid;
                if touches_schema {
                    // Before anyone can see the new head: they must never use it with the old
                    // version.
                    b.catalog.bump();
                }
                catalog_version = b.catalog.get();
            }
            if is_main {
                shared.main_root_page.store(root, Ordering::Release);
            }
            // Root is now live in `dag`; disarm `PageAlloc` unwind rollback.
            alloc.commit();
            (cid, catalog_version)
        };

        ws.superblock.commit_seq = cid.0;
        ws.min_commit_ts_since_prune = ws
            .min_commit_ts_since_prune
            .min(timestamp_ms)
            .min(parent_ts);
        ws.max_commit_ts_since_prune = ws.max_commit_ts_since_prune.max(timestamp_ms);

        if shared.has_branch_quotas.load(Ordering::Acquire) {
            let mut quotas = shared.quotas.lock();
            match new_estimate {
                Some(est) => {
                    quotas.estimated_delta.insert(branch_id, est);
                }
                None => {
                    quotas.estimated_delta.remove(&branch_id);
                }
            }
        }

        let term = ws.wal.current_term();
        let (lsn, unsynced_tap) = if sync {
            let appended = shared
                .flusher
                .append_preencoded(&mut ws.wal, &mut payload.0, cid.0);
            (shared.poison_on_err(appended)?, None)
        } else {
            shared.poison_on_err(shared.check_writable())?;
            let sealed = ws.wal.seal_preencoded_frame(&mut payload.0);
            let (lsn, start_off, frame) = shared.poison_on_err(sealed)?;
            shared.poison_on_err(shared.wal_io.write_at(start_off, frame))?;
            shared.flusher.mark_synced(lsn);
            let tap = if shared.flusher.has_tap() {
                Some(WalFrame {
                    term,
                    lsn,
                    commit_id: cid.0,
                    bytes: frame.to_vec(),
                })
            } else {
                None
            };
            (lsn, tap)
        };

        // Re-check listener registration flags under `write_state` so a subscriber registered
        // during off-lock preparation (having observed `head`) never misses this commit or
        // receives an empty `CommitEvent` without `written_keys` / `deleted_ranges`.
        let now_has_events = shared.has_commit_event_listeners.load(Ordering::Acquire);
        let now_has_any = now_has_events || shared.has_commit_listeners.load(Ordering::Acquire);
        if now_has_any && (notify_meta.is_none() || (now_has_events && !notify_has_events)) {
            notify_meta = Some(shared.build_notify_meta_batch(branch, ops, now_has_events));
        }
        if let Some(mut pending) = notify_meta {
            pending.commit_id = cid;
            pending.timestamp_ms = timestamp_ms;
            shared.pending_notifies.lock().insert(lsn, vec![pending]);
        }

        let need = ws.checkpoint_need(&shared.config, shared.page_pool.pages_in_use_approx());
        Ok(StagedCommitOut {
            commit: cid,
            catalog_version,
            lsn,
            term,
            need,
            unsynced_tap,
            is_finalizer: true,
            flushed_early: false,
        })
    }

    /// Finalize an already-applied `PageAlloc` (1-client fast path or coalesced `WaveState`) by
    /// pre-encoding its WAL payload, flushing dirty CoW pages into `PageCache`, and stamping once
    /// under `write_state` + `dag.write()` + `Flusher`.
    #[allow(clippy::too_many_arguments)]
    fn stamp_prepared_alloc(
        &self,
        branch: &str,
        head: CommitId,
        parent_ts: u64,
        root: PageId,
        ops: &[KvOp],
        op_ranges: &[(usize, usize)],
        message: String,
        mut alloc: PageAlloc<'_>,
    ) -> Result<StagedCommitOut> {
        let shared = &*self.shared;
        let sync = shared.config.sync_wal_on_commit;

        let mut payload = PreencodeBuf::take();
        let ts_offset = preencode_commit_batch_into(branch, &message, ops, &mut payload.0)?;

        let notify_has_events = shared.has_commit_event_listeners.load(Ordering::Acquire);
        let mut notify_list =
            if notify_has_events || shared.has_commit_listeners.load(Ordering::Acquire) {
                Some(
                    op_ranges
                        .iter()
                        .map(|&(s, e)| {
                            shared.build_notify_meta_batch(branch, &ops[s..e], notify_has_events)
                        })
                        .collect::<Vec<_>>(),
                )
            } else {
                None
            };

        if let Err(e) = alloc.finish_batch(root) {
            alloc.rollback();
            return Err(e);
        }

        let is_main = branch == "main";

        let mut ws = shared.write_state.lock();
        if let Err(e) = shared.check_writable() {
            drop(ws);
            alloc.rollback();
            return Err(e);
        }

        let timestamp_ms = shared.clock.now_ms().max(parent_ts);
        payload.0[ts_offset..ts_offset + 8].copy_from_slice(&timestamp_ms.to_le_bytes());

        let (cid, catalog_version) = {
            let mut dag = shared.dag.write();
            let cid = dag.add_commit(Some(head), None, root, timestamp_ms, message);
            let mut catalog_version = 0u64;
            if let Some(b) = dag.branches.get_mut(branch) {
                b.head = cid;
                catalog_version = b.catalog.get();
            }
            if is_main {
                shared.main_root_page.store(root, Ordering::Release);
            }
            alloc.commit();
            (cid, catalog_version)
        };

        ws.superblock.commit_seq = cid.0;
        ws.min_commit_ts_since_prune = ws
            .min_commit_ts_since_prune
            .min(timestamp_ms)
            .min(parent_ts);
        ws.max_commit_ts_since_prune = ws.max_commit_ts_since_prune.max(timestamp_ms);

        let term = ws.wal.current_term();
        let (lsn, unsynced_tap) = if sync {
            let appended = shared
                .flusher
                .append_preencoded(&mut ws.wal, &mut payload.0, cid.0);
            (shared.poison_on_err(appended)?, None)
        } else {
            shared.poison_on_err(shared.check_writable())?;
            let sealed = ws.wal.seal_preencoded_frame(&mut payload.0);
            let (lsn, start_off, frame) = shared.poison_on_err(sealed)?;
            shared.poison_on_err(shared.wal_io.write_at(start_off, frame))?;
            shared.flusher.mark_synced(lsn);
            let tap = if shared.flusher.has_tap() {
                Some(WalFrame {
                    term,
                    lsn,
                    commit_id: cid.0,
                    bytes: frame.to_vec(),
                })
            } else {
                None
            };
            (lsn, tap)
        };

        let now_has_events = shared.has_commit_event_listeners.load(Ordering::Acquire);
        let now_has_any = now_has_events || shared.has_commit_listeners.load(Ordering::Acquire);
        if now_has_any && (notify_list.is_none() || (now_has_events && !notify_has_events)) {
            notify_list = Some(
                op_ranges
                    .iter()
                    .map(|&(s, e)| {
                        shared.build_notify_meta_batch(branch, &ops[s..e], now_has_events)
                    })
                    .collect(),
            );
        }
        if let Some(mut list) = notify_list {
            for pending in &mut list {
                pending.commit_id = cid;
                pending.timestamp_ms = timestamp_ms;
            }
            shared.pending_notifies.lock().insert(lsn, list);
        }

        let need = ws.checkpoint_need(&shared.config, shared.page_pool.pages_in_use_approx());
        Ok(StagedCommitOut {
            commit: cid,
            catalog_version,
            lsn,
            term,
            need,
            unsynced_tap,
            is_finalizer: true,
            flushed_early: false,
        })
    }

    fn new_wave(&self, branch: String, branch_id: u64, pin_base: bool) -> Result<WaveState> {
        let shared = &*self.shared;
        let (base_head, base_parent_ts, base_root, base_pin) = {
            let dag = shared.dag.read();
            let b = dag.branch(&branch)?;
            let head = b.head;
            let head_node = dag.commit(head)?;
            let pin = if pin_base {
                Some(self.shared.pin(&dag, head)?)
            } else {
                None
            };
            (head, head_node.timestamp_ms, head_node.root_page, pin)
        };
        let tx_id = shared.next_tx_id.fetch_add(1, Ordering::Relaxed);
        let mut alloc =
            PageAlloc::new_pooled(&*shared.data_io, &shared.cache, &shared.page_pool, tx_id);
        alloc.skip_hashes = true;
        Ok(WaveState {
            core: Arc::clone(&self.shared.core),
            branch,
            branch_id,
            base_head,
            base_parent_ts,
            base_root,
            cur_root: base_root,
            base_pin,
            staged: Some(alloc.into_staged()),
            combined_ops: Vec::new(),
            op_ranges: Vec::new(),
            message: String::new(),
            tx_count: 0,
            approx_wal_bytes: 64,
            followers: Vec::new(),
            staged_step: 0,
        })
    }

    /// Apply `ops` into an active `WaveState`'s shared `PageAlloc`.
    fn apply_ops_into_wave(
        &self,
        wave: &mut WaveState,
        ops: &[KvOp],
        message: &str,
        op_wal_bytes: u64,
    ) -> Result<()> {
        let shared = &*self.shared;
        let Some(staged) = wave.staged.take() else {
            return Err(StoreError::Io(std::io::Error::other(
                "coalesced commit wave lost staged pages",
            )));
        };
        let mut alloc =
            PageAlloc::from_staged(&*shared.data_io, &shared.cache, &shared.page_pool, staged);
        // When `wave.tx_count > 0`, earlier txns in this same `PageAlloc` may have allocated
        // overflow chains; use incremental per-key apply so `release_overflow` frees any
        // overwritten overflow pages from this wave (avoiding `put_run`'s single-pass assumption).
        let mut applied = if wave.tx_count == 0 {
            StoreCore::apply_ops_staged(&mut alloc, wave.cur_root, ops)
        } else {
            StoreCore::apply_point_ops_incremental(&mut alloc, wave.cur_root, ops)
        };
        if let Err(StoreError::CorruptPage { .. }) = applied
            && wave.tx_count == 0
        {
            alloc.rollback();
            let keys = ops
                .iter()
                .flat_map(|op| match op {
                    KvOp::Put { key, .. } | KvOp::Delete { key } => [Some(key.as_slice()), None],
                    KvOp::DeleteRange { start, end } => {
                        [Some(start.as_slice()), Some(end.as_slice())]
                    }
                })
                .flatten();
            if let Ok(flat) = btree_flatten_if_high(&mut alloc, wave.base_root, keys)
                && flat != wave.base_root
            {
                applied = StoreCore::apply_ops_staged(&mut alloc, flat, ops);
            }
        }
        match applied {
            Ok(new_root) => {
                let start = wave.combined_ops.len();
                wave.cur_root = new_root;
                wave.staged = Some(alloc.into_staged());
                wave.combined_ops.extend_from_slice(ops);
                wave.op_ranges.push((start, wave.combined_ops.len()));
                if wave.message.is_empty() && !message.is_empty() {
                    wave.message = message.to_string();
                }
                wave.tx_count += 1;
                wave.staged_step += 1;
                wave.approx_wal_bytes = wave.approx_wal_bytes.saturating_add(op_wal_bytes);
                Ok(())
            }
            Err(err) => {
                alloc.rollback();
                if wave.tx_count > 0 {
                    // Preserve earlier valid transactions in this wave by rebuilding their CoW
                    // pages cleanly from `wave.base_root` before propagating `err` to the failing tx.
                    let tx_id = shared.next_tx_id.fetch_add(1, Ordering::Relaxed);
                    let mut rebuild = PageAlloc::new_pooled(
                        &*shared.data_io,
                        &shared.cache,
                        &shared.page_pool,
                        tx_id,
                    );
                    rebuild.skip_hashes = true;
                    let mut rebuilt = StoreCore::apply_ops_staged(
                        &mut rebuild,
                        wave.base_root,
                        &wave.combined_ops,
                    );
                    if let Err(StoreError::CorruptPage { .. }) = rebuilt {
                        rebuild.rollback();
                        let keys = wave
                            .combined_ops
                            .iter()
                            .flat_map(|op| match op {
                                KvOp::Put { key, .. } | KvOp::Delete { key } => {
                                    [Some(key.as_slice()), None]
                                }
                                KvOp::DeleteRange { start, end } => {
                                    [Some(start.as_slice()), Some(end.as_slice())]
                                }
                            })
                            .flatten();
                        if let Ok(flat) = btree_flatten_if_high(&mut rebuild, wave.base_root, keys)
                            && flat != wave.base_root
                        {
                            rebuilt =
                                StoreCore::apply_ops_staged(&mut rebuild, flat, &wave.combined_ops);
                        }
                    }
                    if let Ok(rebuilt_root) = rebuilt {
                        wave.cur_root = rebuilt_root;
                        wave.staged = Some(rebuild.into_staged());
                    } else {
                        rebuild.rollback();
                        // `wave.staged` remains `None`; callers MUST immediately fail/abort the
                        // wave without draining further waiters or passing the baton.
                    }
                }
                Err(err)
            }
        }
    }

    /// Drain consecutive coalesceable `Unvalidated` waiters at the front of `combiner.queue`
    /// directly onto `wave` with zero context switches!
    fn drain_unvalidated_into_wave(&self, wave: &mut WaveState, combiner: &BranchCombiner) {
        if wave.staged.is_none() || !combiner.has_waiters() {
            return;
        }
        let mut drained_ops: Vec<KvOp> = Vec::new();
        let mut drained_lens: Vec<usize> = Vec::new();
        let mut drained_slots: Vec<Arc<WaitSlot>> = Vec::new();
        let mut failed_precheck: Vec<(Arc<WaitSlot>, StoreError)> = Vec::new();
        let mut drained_txs = 0usize;
        let mut drained_wal_bytes = 0u64;
        let mut first_msg: Option<String> = None;

        {
            let mut q = combiner.state.lock();
            while wave.tx_count + drained_txs < MAX_COALESCE_BATCH {
                let Some(front) = q.queue.front() else {
                    break;
                };
                if !matches!(front, QueuedReq::Unvalidated { .. }) {
                    break;
                }
                let Some(QueuedReq::Unvalidated {
                    ops,
                    message,
                    stop,
                    slot,
                }) = q.queue.pop_front()
                else {
                    unreachable!();
                };

                if !is_coalesceable_batch(&ops, &message)
                    || (wave.combined_ops.len() + drained_ops.len() + ops.len() > MAX_COALESCE_OPS
                        && wave.tx_count + drained_txs > 0)
                {
                    q.queue.push_front(QueuedReq::Unvalidated {
                        ops,
                        message,
                        stop,
                        slot,
                    });
                    break;
                }

                match precheck_coalesce_ops(&ops, stop.as_deref()) {
                    Ok(op_bytes) => {
                        if wave
                            .approx_wal_bytes
                            .saturating_add(drained_wal_bytes)
                            .saturating_add(op_bytes)
                            > u32::MAX as u64 - 1024
                        {
                            q.queue.push_front(QueuedReq::Unvalidated {
                                ops,
                                message,
                                stop,
                                slot,
                            });
                            break;
                        }
                        q.spin_bypasses = 0;
                        if wave.message.is_empty() && first_msg.is_none() && !message.is_empty() {
                            first_msg = Some(message);
                        }
                        drained_lens.push(ops.len());
                        drained_ops.extend(ops);
                        drained_slots.push(slot);
                        drained_txs += 1;
                        drained_wal_bytes = drained_wal_bytes.saturating_add(op_bytes);
                    }
                    Err(e) => {
                        q.spin_bypasses = 0;
                        // Defer waking this invalid follower until after `combiner.state` drops.
                        failed_precheck.push((slot, e));
                    }
                }
            }
            let next_fast = if q.queue.is_empty() {
                COMBINER_ACTIVE
            } else {
                COMBINER_ACTIVE_WAITERS
            };
            combiner.fast.store(next_fast, Ordering::Release);
        }

        for (slot, err) in failed_precheck {
            slot.complete(WaiterOutcome::Done(Err(err)));
        }

        if drained_txs == 0 {
            return;
        }

        let base_off = wave.combined_ops.len();
        let msg_ref = first_msg.as_deref().unwrap_or("");
        match self.apply_ops_into_wave(wave, &drained_ops, msg_ref, drained_wal_bytes) {
            Ok(()) => {
                // Replace the single coarse slice pushed by `apply_ops_into_wave` with exact
                // per-transaction slices so commit listeners see every coalesced transaction.
                wave.op_ranges.pop();
                let mut cur = base_off;
                for len in drained_lens {
                    wave.op_ranges.push((cur, cur + len));
                    cur += len;
                }
                wave.tx_count += drained_txs - 1;
                wave.followers.extend(drained_slots);
            }
            Err(err) => {
                for slot in drained_slots {
                    slot.complete(WaiterOutcome::Done(Err(clone_store_error(&err))));
                }
                if wave.staged.is_none() {
                    // Rebuild of prior ops also failed: fail existing followers with the exact
                    // underlying error so callers never see a stale or panicked wave.
                    wave.fail_followers(&err);
                }
            }
        }
    }

    /// Finalize `wave` under `write_state` + `dag.write()` + `Flusher`, waking all `wave.followers`
    /// with the exact outcome. Does NOT release `LeaderGuard` — caller decides whether to keep
    /// Level 5 (for a following solo commit) or release/handoff immediately!
    fn finalize_wave(&self, mut wave: WaveState) -> Result<StagedCommitOut> {
        let shared = &*self.shared;
        let staged = match wave.staged.take() {
            Some(s) => s,
            None => {
                let err = StoreError::Io(std::io::Error::other(
                    "coalesced commit wave lost staged pages",
                ));
                wave.fail_followers(&err);
                return Err(err);
            }
        };
        let alloc =
            PageAlloc::from_staged(&*shared.data_io, &shared.cache, &shared.page_pool, staged);
        let branch = std::mem::take(&mut wave.branch);
        let message = std::mem::take(&mut wave.message);
        let combined_ops = std::mem::take(&mut wave.combined_ops);
        let op_ranges = std::mem::take(&mut wave.op_ranges);
        let res = self.stamp_prepared_alloc(
            &branch,
            wave.base_head,
            wave.base_parent_ts,
            wave.cur_root,
            &combined_ops,
            &op_ranges,
            message,
            alloc,
        );
        // Drop `base_pin` before waking followers.
        wave.base_pin = None;
        match res {
            Ok(mut out) => {
                // Deliver unsynced WAL tap frames and kick the background WAL flusher BEFORE
                // waking followers so no follower observes an un-tapped commit in nosync mode
                // or polls `WalSyncFuture` before the flusher has been notified in sync mode.
                if let Some(frame) = out.unsynced_tap.take() {
                    shared.flusher.emit_tapped_frames(&[frame]);
                }
                if shared.config.sync_wal_on_commit {
                    shared.flusher.flush();
                    out.flushed_early = true;
                }
                wave.complete_followers(&out);
                Ok(out)
            }
            Err(err) => {
                wave.fail_followers(&err);
                Err(err)
            }
        }
    }

    /// When a `Validated` baton-holder rejects itself (e.g. `SerializationFailure` / `Stopped`),
    /// preserve any earlier accepted transactions in `wave` by either passing the baton to the
    /// next queued `Validated` thread or finalizing `wave` cleanly.
    fn continue_or_finalize_wave(
        &self,
        mut wave: WaveState,
        combiner: &BranchCombiner,
        leader_guard: &mut LeaderGuard<'_>,
    ) -> Option<PostFinalize> {
        let branch_id = wave.branch_id;
        if wave.tx_count == 0 || wave.staged.is_none() {
            drop(wave);
            leader_guard.release_now();
            return None;
        }
        self.drain_unvalidated_into_wave(&mut wave, combiner);
        if wave.staged.is_none() {
            drop(wave);
            leader_guard.release_now();
            return None;
        }
        if wave.tx_count < MAX_COALESCE_BATCH
            && wave.combined_ops.len() < MAX_COALESCE_OPS
            && let Some(slot) = combiner.try_pop_spinning_validated()
        {
            leader_guard.disarm();
            slot.complete(WaiterOutcome::Baton(Some(Box::new(wave))));
            return None;
        }
        let res = self.finalize_wave(wave);
        leader_guard.release_now();
        match res {
            Ok(out) => Some(PostFinalize {
                need: out.need,
                unsynced_tap: out.unsynced_tap,
                sync: self.shared.config.sync_wal_on_commit && !out.flushed_early,
                branch_id,
            }),
            Err(_) => None,
        }
    }

    fn run_post_finalize(&self, post: PostFinalize) -> Result<()> {
        let shared = &*self.shared;
        if let Some(frame) = post.unsynced_tap {
            shared.flusher.emit_tapped_frames(&[frame]);
        }
        if post.sync {
            shared.flusher.flush();
        }
        shared.maybe_auto_checkpoint(post.need)?;
        let data_write_tier = shared.write_tier_for_branch_id(post.branch_id);
        if data_write_tier == WriteTier::Protected {
            shared.writeback.note_protected_write();
        }
        shared.writeback.throttle(data_write_tier);
        Ok(())
    }

    /// Parallel cross-branch CoW commit path with same-branch leader/follower flat-combined CoW
    /// batch coalescing for linear `WriteBatch` commits (`second_parent.is_none()`).
    ///
    /// Holds `prep_gate.read()` (Level 4) + per-branch `BranchCombiner` leadership (Level 5) while
    /// executing validation, CoW B+Tree construction (`apply_ops_staged`), WAL pre-encoding,
    /// `PageCache` dirty insertion, and notification prep **off** the global `write_state` mutex.
    ///
    /// - Single-client uncontended path: zero queue allocation, zero `Condvar`, zero `WaveState`.
    /// - Multi-client same-branch contention:
    ///   - Unvalidated followers (`commit` / `commit_with_elr`) are drained directly by the active
    ///     leader into ONE shared `PageAlloc` CoW B+Tree generation (zero intermediate wakeups!).
    ///   - Validated followers (`stage_commit` / `commit_validated`) receive the in-flight
    ///     `WaveState` via baton-passing so each `!Send` `validate` closure executes on its own
    ///     thread against an exact staged-page overlay of all prior accepted txns in the wave,
    ///     preserving 100% Hermitage `SERIALIZABLE` / `REPEATABLE READ` / `READ COMMITTED`!
    /// - Leadership is ALWAYS released / handed off BEFORE waiting on `WalSyncFuture`.
    fn stage_batch_parallel<E, V, const HAS_VALIDATE: bool>(
        &self,
        batch: WriteBatch,
        validate: V,
        on_applied: impl FnOnce(),
    ) -> std::result::Result<(CommitId, WalSyncFuture), E>
    where
        E: From<StoreError>,
        V: FnOnce(&ReadSnapshot, &mut Vec<KvOp>) -> std::result::Result<(), E>,
    {
        crate::worker_guard::check_blocking_allowed("wal_stage_commit")?;
        crate::worker_guard::disarm_offload_demote();
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        let shared = &*self.shared;
        // Fail closed immediately in memory before waiting on `prep_gate` / `BranchCombiner`.
        shared.check_writable()?;

        let WriteBatch {
            branch,
            branch_id: expected_branch_id,
            second_parent: _,
            mut ops,
            lookup_index: _,
            mut message,
            mut stop,
        } = batch;
        let sync = shared.config.sync_wal_on_commit;

        let mut extra_posts: Vec<PostFinalize> = Vec::new();
        let stage_res: std::result::Result<(StagedCommitOut, u64), E> = (|| {
            // Level 4: shared preparation gate (excludes checkpoint finalize, GC snapshots,
            // branch deletes/resets/restores/merges, audit, and role transitions).
            let _prep = shared.prep_gate.read();
            shared.check_writable()?;

            // Resolve per-branch `BranchCombiner` (zero HashMap / Arc overhead on default branch;
            // `other_combiner` drops AFTER `_leader_guard`).
            let other_combiner: Option<Arc<BranchCombiner>>;
            let branch_id: u64;
            let combiner: &BranchCombiner = if branch == shared.default_branch_name {
                branch_id = shared.default_branch_id;
                if expected_branch_id.is_some_and(|exp| exp != branch_id) {
                    return Err(StoreError::BranchNotFound(branch).into());
                }
                &shared.default_branch_combiner
            } else {
                branch_id = shared.dag.read().branch(&branch)?.id;
                if expected_branch_id.is_some_and(|exp| exp != branch_id) {
                    return Err(StoreError::BranchNotFound(branch).into());
                }
                let comb = {
                    let mut map = shared.branch_combiners.lock();
                    Arc::clone(
                        map.entry(branch_id)
                            .or_insert_with(|| Arc::new(BranchCombiner::default())),
                    )
                };
                other_combiner = Some(comb);
                other_combiner.as_ref().unwrap()
            };

            // Try to claim Level-5 leadership lock-free (1 atomic CAS on 1-client fast path!),
            // or enqueue behind the active leader.
            let mut incoming_wave: Option<WaveState> = None;
            let mut reusable_slot: Option<ReusableWaitSlot> = None;
            while !combiner.try_acquire_fast() {
                // Only `Validated` waiters need to spin (for syscall-free baton handoff).
                // `Unvalidated` waiters are drained directly by the active leader regardless of
                // whether they are parked, so parking avoids burning cores and lets the leader
                // coalesce full waves in L1 cache!
                let permit = if HAS_VALIDATE {
                    combiner.try_claim_spin()
                } else {
                    None
                };
                let spinning = permit.is_some();
                let slot_guard = match reusable_slot.as_ref() {
                    Some(g) => {
                        g.arc().reset_for_wait(spinning);
                        g
                    }
                    None => {
                        reusable_slot = Some(ReusableWaitSlot::take(spinning));
                        reusable_slot.as_ref().unwrap()
                    }
                };
                let enqueued = {
                    let mut q = combiner.state.lock();
                    loop {
                        if combiner.try_acquire_fast() {
                            break false;
                        }
                        match combiner.fast.compare_exchange(
                            COMBINER_ACTIVE,
                            COMBINER_ACTIVE_WAITERS,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        ) {
                            Ok(_) | Err(COMBINER_ACTIVE_WAITERS) => {
                                if HAS_VALIDATE {
                                    q.queue.push_back(QueuedReq::Validated {
                                        slot: Arc::clone(slot_guard.arc()),
                                    });
                                } else {
                                    q.queue.push_back(QueuedReq::Unvalidated {
                                        ops: std::mem::take(&mut ops),
                                        message: std::mem::take(&mut message),
                                        stop: stop.take(),
                                        slot: Arc::clone(slot_guard.arc()),
                                    });
                                }
                                break true;
                            }
                            Err(COMBINER_FREE) | Err(COMBINER_FREE_WAITERS) => continue,
                            Err(_) => unreachable!(),
                        }
                    }
                };
                if !enqueued {
                    drop(permit);
                    break;
                }
                match slot_guard.arc().wait(permit) {
                    WaiterOutcome::Done(res) => {
                        let out = res?;
                        return Ok((out, branch_id));
                    }
                    WaiterOutcome::Baton(maybe_wave) => {
                        incoming_wave = maybe_wave.map(|w| *w);
                        break;
                    }
                    WaiterOutcome::BatonUnvalidated {
                        ops: my_ops,
                        message: my_msg,
                        stop: my_stop,
                    } => {
                        ops = my_ops;
                        message = my_msg;
                        stop = my_stop;
                        break;
                    }
                    WaiterOutcome::Retry => continue,
                    WaiterOutcome::RetryUnvalidated {
                        ops: my_ops,
                        message: my_msg,
                        stop: my_stop,
                    } => {
                        ops = my_ops;
                        message = my_msg;
                        stop = my_stop;
                        continue;
                    }
                    WaiterOutcome::Pending => unreachable!("WaitSlot::wait returned Pending"),
                }
            }
            drop(reusable_slot);

            // We now own Level-5 leadership (`fast != COMBINER_FREE`)! `LeaderGuard` guarantees
            // release or handoff on every exit path, including panic unwinds.
            let mut leader_guard = LeaderGuard::new(combiner);

            // Fast path when uncontended and unvalidated (`store.commit` / `store.put` with 1
            // client): ZERO `WaveState` / `Arc` / `Condvar` / mutex overhead!
            if !HAS_VALIDATE && incoming_wave.is_none() && !combiner.has_waiters() {
                let (head, parent_ts, base_root) = {
                    let dag = shared.dag.read();
                    let b = dag.branch(&branch)?;
                    let head = b.head;
                    let head_node = dag.commit(head)?;
                    (head, head_node.timestamp_ms, head_node.root_page)
                };
                let can_coalesce =
                    !shared.branch_has_quota(branch_id) && is_coalesceable_batch(&ops, &message);
                if !can_coalesce {
                    let stop_ref = stop.as_ref().map(|s| &**s as &dyn Fn() -> bool);
                    let out = self.commit_solo_prepared(
                        &branch, branch_id, head, parent_ts, base_root, &ops, message, stop_ref,
                    )?;
                    leader_guard.release_now();
                    return Ok((out, branch_id));
                }
                // Match contended path semantics: check `stop_if` upfront before allocating pages.
                if stop.as_deref().is_some_and(|s| s()) {
                    return Err(StoreError::Stopped.into());
                }
                let tx_id = shared.next_tx_id.fetch_add(1, Ordering::Relaxed);
                let mut alloc = PageAlloc::new_pooled(
                    &*shared.data_io,
                    &shared.cache,
                    &shared.page_pool,
                    tx_id,
                );
                alloc.skip_hashes = true;
                alloc.stop = stop.as_ref().map(|s| &**s as &dyn Fn() -> bool);
                let mut applied = StoreCore::apply_ops_staged(&mut alloc, base_root, &ops);
                if let Err(StoreError::CorruptPage { .. }) = applied {
                    alloc.rollback();
                    let keys = ops
                        .iter()
                        .flat_map(|op| match op {
                            KvOp::Put { key, .. } | KvOp::Delete { key } => {
                                [Some(key.as_slice()), None]
                            }
                            KvOp::DeleteRange { start, end } => {
                                [Some(start.as_slice()), Some(end.as_slice())]
                            }
                        })
                        .flatten();
                    if let Ok(flat) = btree_flatten_if_high(&mut alloc, base_root, keys)
                        && flat != base_root
                    {
                        applied = StoreCore::apply_ops_staged(&mut alloc, flat, &ops);
                    }
                }
                if applied.is_err() {
                    alloc.rollback();
                }
                let new_root = applied?;

                // Still zero waiters after `apply_ops_staged`? Stamp straight away!
                if !combiner.has_waiters() {
                    let out = self.stamp_prepared_alloc(
                        &branch,
                        head,
                        parent_ts,
                        new_root,
                        &ops,
                        &[(0, ops.len())],
                        message,
                        alloc,
                    )?;
                    leader_guard.release_now();
                    return Ok((out, branch_id));
                }

                let op_wal_bytes = precheck_coalesce_ops(&ops, None)?;
                let ops_len = ops.len();
                // Waiters arrived while we applied our ops — promote directly into a `WaveState`!
                let mut wave = WaveState {
                    core: Arc::clone(&self.shared.core),
                    branch,
                    branch_id,
                    base_head: head,
                    base_parent_ts: parent_ts,
                    base_root,
                    cur_root: new_root,
                    base_pin: None,
                    staged: Some(alloc.into_staged()),
                    combined_ops: ops,
                    op_ranges: vec![(0, ops_len)],
                    message,
                    tx_count: 1,
                    approx_wal_bytes: 64u64.saturating_add(op_wal_bytes),
                    followers: Vec::new(),
                    staged_step: 1,
                };
                self.drain_unvalidated_into_wave(&mut wave, combiner);
                if wave.staged.is_some()
                    && wave.tx_count < MAX_COALESCE_BATCH
                    && wave.combined_ops.len() < MAX_COALESCE_OPS
                    && let Some(slot) = combiner.try_pop_spinning_validated()
                {
                    let my_slot_guard = ReusableWaitSlot::take(false);
                    wave.followers.push(Arc::clone(my_slot_guard.arc()));
                    leader_guard.disarm();
                    slot.complete(WaiterOutcome::Baton(Some(Box::new(wave))));
                    match my_slot_guard.arc().wait(None) {
                        WaiterOutcome::Done(res) => return Ok((res?, branch_id)),
                        _ => unreachable!("follower slot only completes with Done"),
                    }
                }
                let out = self.finalize_wave(wave)?;
                leader_guard.release_now();
                return Ok((out, branch_id));
            }

            // General / validated / contended path!
            let mut single_head_info: Option<(CommitId, u64, PageId)> = None;
            let mut single_pin: Option<ReadSnapshot> = None;
            if HAS_VALIDATE {
                if let Some(wave) = incoming_wave.as_mut() {
                    if wave.base_pin.is_none() {
                        let dag = shared.dag.read();
                        wave.base_pin = Some(self.shared.pin(&dag, wave.base_head)?);
                    }
                    let vres = if wave.tx_count == 0 {
                        validate(wave.base_pin.as_ref().unwrap(), &mut ops)
                    } else if let Some(staged_pages) = wave.staged.as_mut() {
                        let staged_cid = CommitId(STAGED_COMMIT_BASE | wave.staged_step);
                        let base_pin = wave.base_pin.as_ref().unwrap();
                        let staged_snap = ReadSnapshot {
                            shared: Arc::clone(&self.shared),
                            commit_id: staged_cid,
                            root_page: wave.cur_root,
                            pin: Arc::clone(&base_pin.pin),
                            levels_above: OnceLock::new(),
                        };
                        let _page_guard = StagedPageOverlayGuard::enter(
                            shared.cache.cache_store_id(),
                            &mut staged_pages.staged,
                        );
                        let branch_cow = if branch == "main" {
                            std::borrow::Cow::Borrowed("main")
                        } else {
                            std::borrow::Cow::Owned(branch.clone())
                        };
                        let _ctx_guard = StagedCommitCtxGuard::enter(StagedCommitCtx {
                            store_id: self.shared.store_id,
                            branch_name: branch_cow,
                            base_head: wave.base_head,
                            staged_commit_id: staged_cid,
                            staged_root_page: wave.cur_root,
                        });
                        validate(&staged_snap, &mut ops)
                    } else {
                        Err(StoreError::Io(std::io::Error::other(
                            "coalesced commit wave lost staged pages",
                        ))
                        .into())
                    };
                    if let Err(err) = vres {
                        if let Some(post) = self.continue_or_finalize_wave(
                            incoming_wave.take().unwrap(),
                            combiner,
                            &mut leader_guard,
                        ) {
                            extra_posts.push(post);
                        }
                        return Err(err);
                    }
                } else {
                    let (head, parent_ts, root, snap) = {
                        let dag = shared.dag.read();
                        let b = dag.branch(&branch)?;
                        let head = b.head;
                        let head_node = dag.commit(head)?;
                        let snap = self.shared.pin(&dag, head)?;
                        (head, head_node.timestamp_ms, head_node.root_page, snap)
                    };
                    validate(&snap, &mut ops)?;
                    single_pin = Some(snap);
                    single_head_info = Some((head, parent_ts, root));
                }
            }

            let has_quota = shared.branch_has_quota(branch_id);
            let can_coalesce = !has_quota && is_coalesceable_batch(&ops, &message);

            if !can_coalesce {
                drop(single_pin);
                // If an earlier wave was in progress, finalize it first while STILL holding Level 5
                // so nothing can commit between `wave` (which we just validated against!) and us.
                if let Some(wave) = incoming_wave.take() {
                    let prev_out = self.finalize_wave(wave)?;
                    extra_posts.push(PostFinalize {
                        need: prev_out.need,
                        unsynced_tap: prev_out.unsynced_tap,
                        sync: sync && !prev_out.flushed_early,
                        branch_id,
                    });
                    single_head_info = None;
                }
                let (head, parent_ts, root) = match single_head_info {
                    Some(info) => info,
                    None => {
                        let dag = shared.dag.read();
                        let b = dag.branch(&branch)?;
                        let head = b.head;
                        let head_node = dag.commit(head)?;
                        (head, head_node.timestamp_ms, head_node.root_page)
                    }
                };
                let stop_ref = stop.as_ref().map(|s| &**s as &dyn Fn() -> bool);
                let out = self.commit_solo_prepared(
                    &branch, branch_id, head, parent_ts, root, &ops, message, stop_ref,
                )?;
                leader_guard.release_now();
                return Ok((out, branch_id));
            }

            // Pre-check `stop` and `MAX_KEY_LEN` BEFORE mutating the shared `WaveState`.
            let op_wal_bytes = match precheck_coalesce_ops(&ops, stop.as_deref()) {
                Ok(b) => b,
                Err(e) => {
                    if let Some(wave) = incoming_wave.take()
                        && let Some(post) =
                            self.continue_or_finalize_wave(wave, combiner, &mut leader_guard)
                    {
                        extra_posts.push(post);
                    }
                    return Err(e.into());
                }
            };

            // If we have no incoming wave AND no waiters right now, take the fast zero-WaveState
            // path (and promote only if waiters arrive mid-apply)!
            if incoming_wave.is_none() && !combiner.has_waiters() {
                let (head, parent_ts, base_root) = match single_head_info {
                    Some(info) => info,
                    None => {
                        let dag = shared.dag.read();
                        let b = dag.branch(&branch)?;
                        let head = b.head;
                        let head_node = dag.commit(head)?;
                        (head, head_node.timestamp_ms, head_node.root_page)
                    }
                };
                let tx_id = shared.next_tx_id.fetch_add(1, Ordering::Relaxed);
                let mut alloc = PageAlloc::new_pooled(
                    &*shared.data_io,
                    &shared.cache,
                    &shared.page_pool,
                    tx_id,
                );
                alloc.skip_hashes = true;
                let mut applied = StoreCore::apply_ops_staged(&mut alloc, base_root, &ops);
                if let Err(StoreError::CorruptPage { .. }) = applied {
                    alloc.rollback();
                    let keys = ops
                        .iter()
                        .flat_map(|op| match op {
                            KvOp::Put { key, .. } | KvOp::Delete { key } => {
                                [Some(key.as_slice()), None]
                            }
                            KvOp::DeleteRange { start, end } => {
                                [Some(start.as_slice()), Some(end.as_slice())]
                            }
                        })
                        .flatten();
                    if let Ok(flat) = btree_flatten_if_high(&mut alloc, base_root, keys)
                        && flat != base_root
                    {
                        applied = StoreCore::apply_ops_staged(&mut alloc, flat, &ops);
                    }
                }
                if applied.is_err() {
                    alloc.rollback();
                }
                let new_root = applied?;

                if !combiner.has_waiters() {
                    drop(single_pin);
                    let out = self.stamp_prepared_alloc(
                        &branch,
                        head,
                        parent_ts,
                        new_root,
                        &ops,
                        &[(0, ops.len())],
                        message,
                        alloc,
                    )?;
                    leader_guard.release_now();
                    return Ok((out, branch_id));
                }

                let ops_len = ops.len();
                incoming_wave = Some(WaveState {
                    core: Arc::clone(&self.shared.core),
                    branch: branch.clone(),
                    branch_id,
                    base_head: head,
                    base_parent_ts: parent_ts,
                    base_root,
                    cur_root: new_root,
                    base_pin: single_pin.take(),
                    staged: Some(alloc.into_staged()),
                    combined_ops: ops,
                    op_ranges: vec![(0, ops_len)],
                    message,
                    tx_count: 1,
                    approx_wal_bytes: 64u64.saturating_add(op_wal_bytes),
                    followers: Vec::new(),
                    staged_step: 1,
                });
            } else {
                // Flush incoming wave first if adding this tx would exceed batch/op/WAL caps.
                if let Some(wave) = incoming_wave.as_ref()
                    && (wave.tx_count >= MAX_COALESCE_BATCH
                        || (wave.combined_ops.len() + ops.len() > MAX_COALESCE_OPS
                            && wave.tx_count > 0)
                        || wave.approx_wal_bytes.saturating_add(op_wal_bytes)
                            > u32::MAX as u64 - 1024)
                {
                    let prev = incoming_wave.take().unwrap();
                    let prev_out = self.finalize_wave(prev)?;
                    extra_posts.push(PostFinalize {
                        need: prev_out.need,
                        unsynced_tap: prev_out.unsynced_tap,
                        sync: sync && !prev_out.flushed_early,
                        branch_id,
                    });
                    single_head_info = None;
                    single_pin = None;
                }
                let mut wave = match incoming_wave.take() {
                    Some(w) => w,
                    None => {
                        if let Some((head, parent_ts, base_root)) = single_head_info {
                            let tx_id = shared.next_tx_id.fetch_add(1, Ordering::Relaxed);
                            let mut alloc = PageAlloc::new_pooled(
                                &*shared.data_io,
                                &shared.cache,
                                &shared.page_pool,
                                tx_id,
                            );
                            alloc.skip_hashes = true;
                            WaveState {
                                core: Arc::clone(&self.shared.core),
                                branch: branch.clone(),
                                branch_id,
                                base_head: head,
                                base_parent_ts: parent_ts,
                                base_root,
                                cur_root: base_root,
                                base_pin: single_pin.take(),
                                staged: Some(alloc.into_staged()),
                                combined_ops: Vec::new(),
                                op_ranges: Vec::new(),
                                message: String::new(),
                                tx_count: 0,
                                approx_wal_bytes: 64,
                                followers: Vec::new(),
                                staged_step: 0,
                            }
                        } else {
                            self.new_wave(branch.clone(), branch_id, false)?
                        }
                    }
                };
                if !HAS_VALIDATE && wave.tx_count == 0 && combiner.has_waiters() {
                    // Drain waiting unvalidated peers BEFORE applying so `wave`'s first (and
                    // often only) `apply_ops_staged` pass receives ALL coalesced ops at once on a
                    // fresh `PageAlloc` (enabling sorted bulk `put_run` when >= 128 puts accumulate
                    // with zero repeated overflow-page risk!).
                    let mut combined = std::mem::take(&mut ops);
                    let mut tx_lens: Vec<usize> = vec![combined.len()];
                    let mut total_wal_bytes = op_wal_bytes;
                    let mut drained_slots: Vec<Arc<WaitSlot>> = Vec::new();
                    let mut failed_precheck: Vec<(Arc<WaitSlot>, StoreError)> = Vec::new();
                    let mut drained_txs = 0usize;
                    let mut first_msg = message;
                    {
                        let mut q = combiner.state.lock();
                        while 1 + drained_txs < MAX_COALESCE_BATCH {
                            let Some(front) = q.queue.front() else {
                                break;
                            };
                            if !matches!(front, QueuedReq::Unvalidated { .. }) {
                                break;
                            }
                            let Some(QueuedReq::Unvalidated {
                                ops: f_ops,
                                message: f_msg,
                                stop: f_stop,
                                slot,
                            }) = q.queue.pop_front()
                            else {
                                unreachable!();
                            };
                            if !is_coalesceable_batch(&f_ops, &f_msg)
                                || combined.len() + f_ops.len() > MAX_COALESCE_OPS
                            {
                                q.queue.push_front(QueuedReq::Unvalidated {
                                    ops: f_ops,
                                    message: f_msg,
                                    stop: f_stop,
                                    slot,
                                });
                                break;
                            }
                            match precheck_coalesce_ops(&f_ops, f_stop.as_deref()) {
                                Ok(f_bytes) => {
                                    if wave
                                        .approx_wal_bytes
                                        .saturating_add(total_wal_bytes)
                                        .saturating_add(f_bytes)
                                        > u32::MAX as u64 - 1024
                                    {
                                        q.queue.push_front(QueuedReq::Unvalidated {
                                            ops: f_ops,
                                            message: f_msg,
                                            stop: f_stop,
                                            slot,
                                        });
                                        break;
                                    }
                                    q.spin_bypasses = 0;
                                    if first_msg.is_empty() && !f_msg.is_empty() {
                                        first_msg = f_msg;
                                    }
                                    tx_lens.push(f_ops.len());
                                    combined.extend(f_ops);
                                    drained_slots.push(slot);
                                    drained_txs += 1;
                                    total_wal_bytes = total_wal_bytes.saturating_add(f_bytes);
                                }
                                Err(e) => {
                                    q.spin_bypasses = 0;
                                    failed_precheck.push((slot, e));
                                }
                            }
                        }
                        let next_fast = if q.queue.is_empty() {
                            COMBINER_ACTIVE
                        } else {
                            COMBINER_ACTIVE_WAITERS
                        };
                        combiner.fast.store(next_fast, Ordering::Release);
                    }
                    for (slot, err) in failed_precheck {
                        slot.complete(WaiterOutcome::Done(Err(err)));
                    }
                    if let Err(err) =
                        self.apply_ops_into_wave(&mut wave, &combined, &first_msg, total_wal_bytes)
                    {
                        for slot in drained_slots {
                            slot.complete(WaiterOutcome::Done(Err(clone_store_error(&err))));
                        }
                        if wave.staged.is_none() {
                            wave.fail_followers(&err);
                        }
                        if let Some(post) =
                            self.continue_or_finalize_wave(wave, combiner, &mut leader_guard)
                        {
                            extra_posts.push(post);
                        }
                        return Err(err.into());
                    }
                    wave.op_ranges.pop();
                    let mut cur = 0usize;
                    for len in tx_lens {
                        wave.op_ranges.push((cur, cur + len));
                        cur += len;
                    }
                    wave.tx_count += drained_txs;
                    wave.followers.extend(drained_slots);
                } else if let Err(err) =
                    self.apply_ops_into_wave(&mut wave, &ops, &message, op_wal_bytes)
                {
                    if wave.staged.is_none() {
                        wave.fail_followers(&err);
                    }
                    if let Some(post) =
                        self.continue_or_finalize_wave(wave, combiner, &mut leader_guard)
                    {
                        extra_posts.push(post);
                    }
                    return Err(err.into());
                }
                incoming_wave = Some(wave);
            }

            let mut wave = incoming_wave.take().expect("wave populated above");
            self.drain_unvalidated_into_wave(&mut wave, combiner);

            if wave.staged.is_some()
                && wave.tx_count < MAX_COALESCE_BATCH
                && wave.combined_ops.len() < MAX_COALESCE_OPS
                && let Some(slot) = combiner.try_pop_spinning_validated()
            {
                let my_slot_guard = ReusableWaitSlot::take(false);
                wave.followers.push(Arc::clone(my_slot_guard.arc()));
                leader_guard.disarm();
                slot.complete(WaiterOutcome::Baton(Some(Box::new(wave))));
                match my_slot_guard.arc().wait(None) {
                    WaiterOutcome::Done(res) => return Ok((res?, branch_id)),
                    _ => unreachable!("follower slot only completes with Done"),
                }
            }

            let out = self.finalize_wave(wave)?;
            leader_guard.release_now();
            Ok((out, branch_id))
        })();

        // Run any deferred post-finalize side effects (e.g. from earlier waves flushed before a
        // rollover, a solo commit, or a rejected follower) AFTER `prep_gate.read()` has dropped!
        let mut first_post_err: Option<StoreError> = None;
        for post in extra_posts {
            if let Err(err) = self.run_post_finalize(post)
                && first_post_err.is_none()
            {
                first_post_err = Some(err);
            }
        }
        if stage_res.is_ok()
            && let Some(err) = first_post_err
        {
            return Err(err.into());
        }

        let (out, branch_id) = stage_res?;
        on_applied();
        if out.is_finalizer {
            self.run_post_finalize(PostFinalize {
                need: out.need,
                unsynced_tap: out.unsynced_tap,
                sync: sync && !out.flushed_early,
                branch_id,
            })?;
        } else {
            let data_write_tier = shared.write_tier_for_branch_id(branch_id);
            shared.writeback.throttle(data_write_tier);
        }
        Ok((
            out.commit,
            WalSyncFuture {
                store: self.clone(),
                commit: Some(out.commit),
                catalog_version: out.catalog_version,
                lsn: out.lsn,
                term: out.term,
                id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
                done: false,
            },
        ))
    }

    /// Tell the listeners about all commits up to `up_to_lsn`, in order.
    fn drain_pending_notifies(&self, up_to_lsn: u64, force_resync: bool) {
        if !self.shared.has_listeners() {
            return;
        }
        let dispatch = self.shared.dispatch.lock();
        {
            let mut pending = self.shared.pending_notifies.lock();
            let later = pending.split_off(&up_to_lsn.saturating_add(1));
            let ready = std::mem::replace(&mut *pending, later)
                .into_values()
                .flatten();
            dispatch.queue.borrow_mut().extend(ready.map(|mut p| {
                if force_resync {
                    p.written_keys.clear();
                    p.deleted_ranges.clear();
                    p.full_branch_invalidation = true;
                }
                p
            }));
        }
        if dispatch.running.replace(true) {
            // A listener made this commit. The loop below, further up the stack, goes on with it.
            return;
        }
        struct Running<'a>(&'a Cell<bool>);
        impl Drop for Running<'_> {
            fn drop(&mut self) {
                self.0.set(false);
            }
        }
        let _running = Running(&dispatch.running);
        loop {
            let Some(item) = dispatch.queue.borrow_mut().pop_front() else {
                return;
            };
            self.call_listeners(item);
        }
    }

    fn call_listeners(&self, item: PendingNotify) {
        // Copied, so that a listener can register others.
        let listeners = self.shared.commit_listeners.read().clone();
        for cb in &listeners {
            cb(&item.branch, item.commit_id);
        }
        let ev = CommitEvent {
            branch: item.branch,
            commit_id: item.commit_id,
            timestamp_ms: item.timestamp_ms,
            written_keys: item.written_keys,
            deleted_ranges: item.deleted_ranges,
            full_branch_invalidation: item.full_branch_invalidation,
            rewound: item.rewound,
        };
        let listeners = self.shared.commit_event_listeners.read().clone();
        for cb in &listeners {
            cb(&ev);
        }
        let listeners = self.shared.commit_store_event_listeners.read().clone();
        for cb in &listeners {
            cb(self, &ev);
        }
    }

    fn execute_wal_op(&self, op: WalOp) -> Result<Option<CommitId>> {
        let staged = self.stage(op, |_| Ok::<_, StoreError>(()), || {})?;
        let commit = staged.commit;
        staged.wait()?;
        Ok(commit)
    }

    // ---- Lock-Free Parallel MVCC Read API ----

    pub fn read_branch(&self, branch: &str) -> Result<ReadSnapshot> {
        if has_staged_overlay() {
            let staged = STAGED_COMMIT_CTX.with(|cell| {
                let ctx = cell.borrow();
                let ctx = ctx.as_ref()?;
                if ctx.store_id == self.shared.store_id && ctx.branch_name == branch {
                    Some((ctx.base_head, ctx.staged_commit_id, ctx.staged_root_page))
                } else {
                    None
                }
            });
            if let Some((base_head, staged_cid, staged_root)) = staged {
                let mut snap = {
                    let dag = self.shared.dag.read();
                    self.shared.pin(&dag, base_head)?
                };
                snap.commit_id = staged_cid;
                snap.root_page = staged_root;
                return Ok(snap);
            }
        }
        let dag = self.shared.dag.read();
        let head = dag.branch(branch)?.head;
        self.shared.pin(&dag, head)
    }

    /// Snapshot of the branch head plus the exact catalog version it corresponds to.
    pub fn read_branch_versioned(&self, branch: &str) -> Result<(ReadSnapshot, u64)> {
        if has_staged_overlay() {
            let staged = STAGED_COMMIT_CTX.with(|cell| {
                let ctx = cell.borrow();
                let ctx = ctx.as_ref()?;
                if ctx.store_id == self.shared.store_id && ctx.branch_name == branch {
                    Some((ctx.base_head, ctx.staged_commit_id, ctx.staged_root_page))
                } else {
                    None
                }
            });
            if let Some((base_head, staged_cid, staged_root)) = staged {
                let dag = self.shared.dag.read();
                let cat_ver = dag.branch(branch)?.catalog.get();
                let mut snap = self.shared.pin(&dag, base_head)?;
                snap.commit_id = staged_cid;
                snap.root_page = staged_root;
                return Ok((snap, cat_ver));
            }
        }
        // Writers bump the version while holding the DAG lock exclusively.
        let dag = self.shared.dag.read();
        let b = dag.branch(branch)?;
        Ok((self.shared.pin(&dag, b.head)?, b.catalog.get()))
    }

    pub fn read_commit(&self, commit: CommitId) -> Result<ReadSnapshot> {
        if commit.0 >= STAGED_COMMIT_BASE && has_staged_overlay() {
            let staged = STAGED_COMMIT_CTX.with(|cell| {
                let ctx = cell.borrow();
                let ctx = ctx.as_ref()?;
                if ctx.store_id == self.shared.store_id && ctx.staged_commit_id == commit {
                    Some((ctx.base_head, ctx.staged_root_page))
                } else {
                    None
                }
            });
            if let Some((base_head, staged_root)) = staged {
                let mut snap = {
                    let dag = self.shared.dag.read();
                    self.shared.pin(&dag, base_head)?
                };
                snap.commit_id = commit;
                snap.root_page = staged_root;
                return Ok(snap);
            }
        }
        let dag = self.shared.dag.read();
        self.shared.pin(&dag, commit)
    }

    pub fn read_snapshot(&self, snapshot_name: &str) -> Result<ReadSnapshot> {
        let dag = self.shared.dag.read();
        let commit = dag
            .snapshots
            .get(snapshot_name)
            .ok_or_else(|| StoreError::SnapshotNotFound(snapshot_name.to_string()))?
            .commit;
        self.shared.pin(&dag, commit)
    }

    pub fn read_branch_as_of(&self, branch: &str, timestamp_ms: u64) -> Result<ReadSnapshot> {
        let dag = self.shared.dag.read();
        let commit = dag.commit_at(branch, timestamp_ms)?;
        self.shared.pin(&dag, commit)
    }

    fn head_root(&self, branch: &str) -> Result<PageId> {
        if has_staged_overlay() {
            let staged = STAGED_COMMIT_CTX.with(|cell| {
                let ctx = cell.borrow();
                let ctx = ctx.as_ref()?;
                if ctx.store_id == self.shared.store_id && ctx.branch_name == branch {
                    Some(ctx.staged_root_page)
                } else {
                    None
                }
            });
            if let Some(staged_root) = staged {
                return Ok(staged_root);
            }
        }
        if branch == "main" {
            return Ok(self.shared.main_root_page.load(Ordering::Acquire));
        }
        let dag = self.shared.dag.read();
        Ok(dag.commit(dag.branch(branch)?.head)?.root_page)
    }

    /// Lock-free parallel point lookup (zero `pinned_readers` Mutex contention across threads!).
    pub fn get(&self, branch: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let _reading = self.shared.point_reads.enter();
        let root_page = self.head_root(branch)?;
        btree_get(
            &*self.shared.data_io,
            &self.shared.cache,
            root_page,
            key,
            None,
        )
    }

    /// Zero-copy lock-free point lookup passing `&[u8]` straight from the 4KB leaf page!
    pub fn get_with<R>(
        &self,
        branch: &str,
        key: &[u8],
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<Option<R>> {
        let _reading = self.shared.point_reads.enter();
        let root_page = self.head_root(branch)?;
        btree_get_with(&*self.shared.data_io, &self.shared.cache, root_page, key, f)
    }

    /// Zero-copy lock-free streaming prefix scan on a branch's current head!
    pub fn for_each_prefix_on<E>(
        &self,
        branch: &str,
        prefix: &[u8],
        mut f: impl FnMut(&[u8], &[u8]) -> std::result::Result<bool, E>,
    ) -> std::result::Result<(), std::result::Result<StoreError, E>> {
        let snap = self.read_branch(branch).map_err(Ok)?;
        let end = next_prefix(prefix);
        let _ = btree_for_each_range(
            &*self.shared.data_io,
            &self.shared.cache,
            snap.root_page,
            if prefix.is_empty() {
                None
            } else {
                Some(prefix)
            },
            end.as_deref(),
            None,
            &mut f,
        )?;
        Ok(())
    }

    /// [`ReadSnapshot::parallel_for_each_prefix`] of what the branch has now.
    pub fn parallel_for_each_prefix_on<Acc, E, Init, Fold>(
        &self,
        branch: &str,
        prefix: &[u8],
        init: Init,
        fold: Fold,
    ) -> std::result::Result<Vec<Acc>, std::result::Result<StoreError, E>>
    where
        Acc: Send,
        E: Send,
        Init: Fn() -> Acc + Sync,
        Fold: Fn(&mut Acc, &[u8], &[u8]) -> std::result::Result<bool, E> + Sync,
    {
        self.read_branch(branch)
            .map_err(Ok)?
            .parallel_for_each_prefix(prefix, init, fold)
    }

    // ---- Write API ----

    /// Register a reactive commit listener invoked after durable WAL `fsync` whenever a branch advances.
    pub fn on_commit(&self, cb: impl Fn(&str, CommitId) + Send + Sync + 'static) {
        self.shared.commit_listeners.write().push(Arc::new(cb));
        self.shared
            .has_commit_listeners
            .store(true, Ordering::Release);
    }

    /// Register a listener invoked after a branch is deleted.
    pub fn on_branch_delete(&self, cb: impl Fn(&str) + Send + Sync + 'static) {
        let mut listeners = self.shared.branch_delete_listeners.write();
        listeners.push(Arc::new(cb));
    }

    /// Register a rich durable commit listener receiving written keys and branch invalidation metadata.
    pub fn on_commit_event(&self, cb: impl Fn(&CommitEvent) + Send + Sync + 'static) {
        self.shared
            .commit_event_listeners
            .write()
            .push(Arc::new(cb));
        self.shared
            .has_commit_event_listeners
            .store(true, Ordering::Release);
    }

    /// Register a store-aware durable commit listener (receives `&KvistStore` with zero `Arc` cycle!).
    pub fn on_commit_event_with_store(
        &self,
        cb: impl Fn(&KvistStore, &CommitEvent) + Send + Sync + 'static,
    ) {
        self.shared
            .commit_store_event_listeners
            .write()
            .push(Arc::new(cb));
        self.shared
            .has_commit_event_listeners
            .store(true, Ordering::Release);
    }

    /// Access the store's shared Convex-style reactive `ReadSet` registry.
    pub fn reactive(&self) -> &Arc<ReactiveRegistry> {
        &self.shared.reactive
    }

    /// Lookup commit metadata (timestamp, parents, message) for `commit`.
    pub fn commit_node(&self, commit: CommitId) -> Result<CommitNode> {
        self.shared.dag.read().commit_cloned(commit)
    }

    /// Lookup a commit's timestamp in milliseconds since Unix epoch.
    pub fn commit_timestamp_ms(&self, commit: CommitId) -> Option<u64> {
        self.shared
            .dag
            .read()
            .commit(commit)
            .ok()
            .map(|c| c.timestamp_ms)
    }

    /// Allocate a SQL transaction identifier before the commit is stamped.
    /// Shared by all sessions and branches. This is a compatibility value,
    /// not a visibility token: it can wrap or be reused after recovery.
    pub fn next_sql_xid(&self) -> u32 {
        loop {
            let xid = self.shared.sql_xid_seq.fetch_add(1, Ordering::Relaxed) as u32;
            if xid >= 3 {
                return xid;
            }
        }
    }

    /// Lock-free unique monotonic implicit rowid for tables without an explicit PRIMARY KEY.
    #[inline]
    pub fn next_implicit_rowid(&self) -> u64 {
        self.shared
            .implicit_rowid_seq
            .fetch_add(1, Ordering::Relaxed)
    }

    /// Take the next value of a counter, never below `floor` (its persisted position).
    /// Values are unique across all sessions on `branch`, committed or not.
    pub fn counter_next(&self, branch: &str, key: &[u8], floor: u64) -> u64 {
        let mut map = self.shared.counters.lock();
        let next = map
            .entry((branch.to_string(), key.to_vec()))
            .or_insert(floor);
        let v = (*next).max(floor);
        *next = v + 1;
        v
    }

    /// Change the state of a SQL sequence for all sessions on `branch` at once, whatever becomes
    /// of their transactions. `initial` is used if it has none yet. The caller has to persist the
    /// new state with its next commit. If `f` fails, nothing changes.
    pub fn update_sequence<R, E: From<StoreError>>(
        &self,
        branch: &str,
        key: &[u8],
        initial: SequenceState,
        f: impl FnOnce(&mut SequenceState) -> std::result::Result<R, E>,
    ) -> std::result::Result<R, E> {
        let (branch_id, head) = {
            let dag = self.shared.dag.read();
            let b = dag.branch(branch)?;
            (b.id, b.head)
        };
        let change = |current: Option<SequenceState>| -> std::result::Result<_, E> {
            let mut state = current.unwrap_or(initial);
            let result = f(&mut state)?;
            state.descends = initial.descends;
            state.changed_by(branch_id);
            Ok((state, result))
        };
        // Only a commit can have changed what is stored.
        let mut map = self.shared.sequences.lock();
        if let Some(live) = map.get_mut(branch).and_then(|m| m.get_mut(key))
            && live.1 == head
        {
            let (state, result) = change(Some(live.0))?;
            live.0 = state;
            return Ok(result);
        }
        drop(map);
        let stored = self.get(branch, key)?;
        let stored = stored.and_then(|raw| SequenceState::decode(&raw));
        let mut map = self.shared.sequences.lock();
        let states = map.entry(branch.to_string()).or_default();
        let live = states.get(key).map(|l| l.0);
        let (state, result) = change(combined(live, stored))?;
        states.insert(key.to_vec(), (state, head));
        Ok(result)
    }

    /// The state of a SQL sequence, unless it still has its initial one.
    pub fn sequence_state(&self, branch: &str, key: &[u8]) -> Result<Option<SequenceState>> {
        let stored = self.get(branch, key)?;
        let stored = stored.and_then(|raw| SequenceState::decode(&raw));
        let map = self.shared.sequences.lock();
        let live = map.get(branch).and_then(|states| states.get(key));
        Ok(combined(live.map(|l| l.0), stored))
    }

    /// Identifies a session to `lock_row` and `advisory_lock`.
    pub fn new_lock_owner() -> u64 {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        NEXT.fetch_add(1, Ordering::Relaxed)
    }

    /// Acquire an exclusive per-row lock for `READ COMMITTED` EvalPlanQual updates, waiting as long
    /// as `keep_waiting` allows. `owner` must not hold the lock already.
    /// Released automatically when the returned `RowLockGuard` is dropped (on `COMMIT`/`ROLLBACK`).
    pub fn lock_row<E: From<StoreError>>(
        &self,
        branch_id: u64,
        key: &[u8],
        owner: u64,
        keep_waiting: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<RowLockGuard, E> {
        let key = LockKey::new(branch_id, key);
        self.shared.locks.lock(key, owner, keep_waiting)
    }

    /// Like `lock_row`, but without blocking the thread.
    pub fn lock_row_async(&self, branch_id: u64, key: &[u8], owner: u64) -> RowLockFuture {
        let table = Arc::clone(&self.shared.locks);
        RowLockFuture::new(table, LockKey::new(branch_id, key), owner)
    }

    /// Like `lock_row`, but returns `None` instead of waiting.
    pub fn try_lock_row(&self, branch_id: u64, key: &[u8], owner: u64) -> Option<RowLockGuard> {
        let key = LockKey::new(branch_id, key);
        self.shared.locks.try_lock(&key, owner)
    }

    /// Note whether `owner` is changing a row that it has locked, see `is_row_changed_by_other`.
    pub fn set_row_changing(&self, branch_id: u64, key: &[u8], owner: u64, is_changing: bool) {
        let key = LockKey::new(branch_id, key);
        self.shared.locks.set_changing(&key, owner, is_changing);
    }

    /// Has a transaction of someone other than `owner` changed the row, and not ended yet? Not if
    /// it only locked the row.
    pub fn is_row_changed_by_other(&self, branch_id: u64, key: &[u8], owner: u64) -> bool {
        let key = LockKey::new(branch_id, key);
        self.shared.locks.is_changed_by_other(&key, owner)
    }

    /// Lock the table that `key` stands for, waiting as long as `keep_waiting` allows. Unlike a row,
    /// an owner may lock it more than once.
    pub fn lock_table<E: From<StoreError>>(
        &self,
        branch_id: u64,
        key: &[u8],
        owner: u64,
        mode: TableLockMode,
        keep_waiting: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<TableLockGuard, E> {
        let key = LockKey::new(branch_id, key);
        self.shared.locks.lock_table(key, owner, mode, keep_waiting)
    }

    /// Like `lock_table`, but returns `None` instead of waiting.
    pub fn try_lock_table(
        &self,
        branch_id: u64,
        key: &[u8],
        owner: u64,
        mode: TableLockMode,
    ) -> Option<TableLockGuard> {
        let key = LockKey::new(branch_id, key);
        self.shared.locks.try_lock_table(key, owner, mode)
    }

    /// Keys of all rows of a branch that someone other than `owner` has locked.
    pub fn rows_locked_by_others(&self, branch_id: u64, owner: u64) -> Vec<Vec<u8>> {
        self.shared.locks.locked_by_others(branch_id, owner)
    }

    /// Take an advisory lock for the session, or for the transaction (`for_tx`). Waits as long as
    /// `keep_waiting` allows.
    pub fn advisory_lock<E: From<StoreError>>(
        &self,
        key: &AdvisoryKey,
        owner: u64,
        for_tx: bool,
        keep_waiting: impl FnMut() -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        (self.shared.locks).lock_advisory(key, owner, for_tx, keep_waiting)
    }

    pub fn try_advisory_lock(&self, key: &AdvisoryKey, owner: u64, for_tx: bool) -> bool {
        self.shared.locks.try_lock_advisory(key, owner, for_tx)
    }

    /// Release a session lock once. Returns whether `owner` had it.
    pub fn advisory_unlock(&self, key: &AdvisoryKey, owner: u64) -> bool {
        self.shared.locks.unlock_advisory(key, owner)
    }

    pub fn advisory_unlock_all(&self, owner: u64) {
        self.shared.locks.unlock_advisory_session(owner);
    }

    /// The advisory locks that `owner` took for its transaction, and how often.
    pub fn advisory_locks_of_xact(&self, owner: u64) -> Vec<(AdvisoryKey, u32)> {
        self.shared.locks.advisory_of_tx(owner)
    }

    /// Release what `owner` took for its transaction, except what `advisory_locks_of_xact`
    /// returned earlier.
    pub fn advisory_unlock_xact(&self, owner: u64, keep: &[(AdvisoryKey, u32)]) {
        self.shared.locks.unlock_advisory_tx(owner, keep);
    }

    pub fn commit(&self, batch: WriteBatch) -> Result<CommitId> {
        self.commit_with_elr(batch, || {})
    }

    /// Commit `batch`. `on_applied` runs as soon as the writes are visible, before they are on disk.
    pub fn commit_with_elr(
        &self,
        batch: WriteBatch,
        on_applied: impl FnOnce(),
    ) -> Result<CommitId> {
        if batch.second_parent.is_none() {
            let (commit, staged) = self.stage_batch_parallel::<StoreError, _, false>(
                batch,
                |_, _| Ok(()),
                on_applied,
            )?;
            staged.wait()?;
            Ok(commit)
        } else {
            self.commit_validated(batch, |_, _| Ok(()), on_applied)
        }
    }

    /// Commit `batch` only if `validate` accepts it. `validate` sees the current branch head and
    /// may rewrite the batch; no other commit can land between the check and the apply.
    pub fn commit_validated<E: From<StoreError>>(
        &self,
        batch: WriteBatch,
        validate: impl FnOnce(&ReadSnapshot, &mut Vec<KvOp>) -> std::result::Result<(), E>,
        on_applied: impl FnOnce(),
    ) -> std::result::Result<CommitId, E> {
        let (commit, staged) = self.stage_commit(batch, validate, on_applied)?;
        staged.wait()?;
        Ok(commit)
    }

    /// Like `commit_validated`, but returns as soon as the writes are visible. Wait for the future
    /// before telling anyone that the commit succeeded.
    pub fn stage_commit<E: From<StoreError>>(
        &self,
        batch: WriteBatch,
        validate: impl FnOnce(&ReadSnapshot, &mut Vec<KvOp>) -> std::result::Result<(), E>,
        on_applied: impl FnOnce(),
    ) -> std::result::Result<(CommitId, WalSyncFuture), E> {
        if batch.second_parent.is_none() {
            return self.stage_batch_parallel::<E, _, true>(batch, validate, on_applied);
        }
        let expect_branch = batch.branch_id.map(|id| (batch.branch.clone(), id));
        let wal_op = WalOp::CommitMergeBatch {
            branch: batch.branch,
            second_parent: batch.second_parent.unwrap(),
            ops: batch.ops,
            timestamp_ms: 0,
            message: batch.message,
        };
        let check = |op: &mut WalOp| {
            if let Some((name, id)) = expect_branch
                && self.branch_id(&name) != Some(id)
            {
                return Err(StoreError::BranchNotFound(name).into());
            }
            match op {
                WalOp::CommitBatch { branch, ops, .. }
                | WalOp::CommitMergeBatch { branch, ops, .. } => {
                    validate(&self.read_branch(branch)?, ops)
                }
                _ => Ok(()),
            }
        };
        let stop = batch.stop.as_ref().map(|stop| &**stop as &dyn Fn() -> bool);
        let staged = self.stage_unless(stop, wal_op, check, on_applied)?;
        let commit = staged.commit.expect("a batch always makes a commit");
        Ok((commit, staged))
    }

    pub fn put(
        &self,
        branch: &str,
        key: impl Into<Vec<u8>>,
        value: impl Into<Vec<u8>>,
    ) -> Result<CommitId> {
        let mut b = WriteBatch::new(branch);
        b.put(key, value);
        self.commit(b)
    }

    pub fn delete(&self, branch: &str, key: impl Into<Vec<u8>>) -> Result<CommitId> {
        let mut b = WriteBatch::new(branch);
        b.delete(key);
        self.commit(b)
    }

    // ---- Branching / Snapshot / Time-Travel / Diff / Merge API ----

    /// Resolve the source commit and create `name` atomically under `write_state`, so a concurrent
    /// commit + vacuum cannot prune the source commit between lookup and creation.
    fn create_branch_from(
        &self,
        name: &str,
        find: impl FnOnce() -> Result<CommitId>,
    ) -> Result<CommitId> {
        #[cfg(test)]
        run_before_branch_create_hook();
        let op = WalOp::CreateBranch {
            name: name.to_string(),
            from_commit: CommitId(0),
            timestamp_ms: 0,
        };
        let staged = self.stage(
            op,
            |op| {
                if let WalOp::CreateBranch {
                    from_commit,
                    timestamp_ms,
                    ..
                } = op
                {
                    *from_commit = find()?;
                    *timestamp_ms = self.shared.clock.now_ms();
                }
                Ok::<_, StoreError>(())
            },
            || {},
        )?;
        let cid = staged.commit;
        staged.wait()?;
        Ok(cid.unwrap())
    }

    pub fn create_branch(&self, name: &str, from_branch: &str) -> Result<CommitId> {
        self.create_branch_from(name, || {
            Ok(self.shared.dag.read().branch(from_branch)?.head)
        })
    }

    pub fn create_branch_at_time(
        &self,
        name: &str,
        from_branch: &str,
        timestamp_ms: u64,
    ) -> Result<CommitId> {
        self.create_branch_from(name, || self.commit_at_time(from_branch, timestamp_ms))
    }

    fn commit_at_time(&self, branch: &str, timestamp_ms: u64) -> Result<CommitId> {
        let dag = self.shared.dag.read();
        let found = dag.commit_at(branch, timestamp_ms)?;
        // `commit_at` falls back to the oldest commit, which is usually an empty database.
        let oldest_ms = dag.commit(found)?.timestamp_ms;
        if oldest_ms > timestamp_ms {
            return Err(StoreError::BeforeHistory {
                branch: branch.to_string(),
                oldest_ms,
            });
        }
        Ok(found)
    }

    pub fn create_branch_at_commit(
        &self,
        name: &str,
        from_commit: CommitId,
        ts: u64,
    ) -> Result<CommitId> {
        let cid = self.execute_wal_op(WalOp::CreateBranch {
            name: name.to_string(),
            from_commit,
            timestamp_ms: ts,
        })?;
        Ok(cid.unwrap())
    }

    pub fn delete_branch(&self, name: &str) -> Result<()> {
        self.delete_branch_if_id(name, None)
    }

    /// Current persisted/in-memory implicit rowid watermark (for keyless tables).
    pub fn implicit_rowid_floor(&self) -> u64 {
        self.shared.implicit_rowid_seq.load(Ordering::Acquire)
    }

    /// Advance the implicit rowid watermark to at least `floor` (e.g. after archive restore)
    /// so subsequent keyless-table inserts can never collide with imported rowids.
    pub fn advance_implicit_rowid_floor(&self, floor: u64) {
        self.shared
            .implicit_rowid_seq
            .fetch_max(floor, Ordering::AcqRel);
        let mut dag = self.shared.dag.write();
        if floor > dag.next_implicit_rowid {
            dag.next_implicit_rowid = floor;
        }
    }

    /// Atomically delete `name` only if its immutable branch ID matches `expected_branch_id`
    /// (when `Some`), preventing concurrent delete+recreate races from deleting a replacement.
    pub fn delete_branch_if_id(&self, name: &str, expected_branch_id: Option<u64>) -> Result<()> {
        let staged = self.stage(
            WalOp::DeleteBranch {
                name: name.to_string(),
            },
            |_op| {
                if let Some(exp) = expected_branch_id {
                    let dag = self.shared.dag.read();
                    let info = dag.branch(name)?;
                    if info.id != exp {
                        return Err(StoreError::BranchNotFound(name.to_string()));
                    }
                }
                Ok(())
            },
            || {},
        )?;
        staged.wait()?;
        let listeners = self.shared.branch_delete_listeners.read().clone();
        for cb in &listeners {
            cb(name);
        }
        Ok(())
    }

    /// Atomically publish `source`'s final B+Tree root as ONE single commit on `target`.
    /// When `create_target` is false and `keep_parent` is true, preserves `target`'s prior head
    /// as the commit parent so child-branch LCA/merge and pre-restore PITR remain intact.
    pub fn publish_branch_root(
        &self,
        target: &str,
        expected_target_id: Option<u64>,
        source: &str,
        create_target: bool,
        keep_parent: bool,
        message: impl Into<String>,
    ) -> Result<CommitId> {
        let staged = self.stage(
            WalOp::PublishBranchRoot {
                target: target.to_string(),
                source: source.to_string(),
                create_target,
                keep_parent,
                timestamp_ms: 0,
                message: message.into(),
            },
            |_op| {
                if !create_target && let Some(exp) = expected_target_id {
                    let dag = self.shared.dag.read();
                    let info = dag.branch(target)?;
                    if info.id != exp {
                        return Err(StoreError::BranchNotFound(target.to_string()));
                    }
                }
                Ok(())
            },
            || {},
        )?;
        let cid = staged.commit;
        staged.wait()?;
        Ok(cid.unwrap())
    }

    pub fn reset_branch(&self, name: &str, to_commit: CommitId) -> Result<()> {
        let message = format!("reset branch {name}");
        self.restore_commit(name, None, message, || Ok(to_commit))?;
        Ok(())
    }

    pub fn reset_branch_to_branch(&self, name: &str, source_branch: &str) -> Result<()> {
        self.reset_branch_to_branch_if_id(name, None, source_branch)
    }

    /// Atomically reset `name` to `source_branch`'s head only if `name`'s immutable branch ID
    /// matches `expected_target_id` (when `Some`), checked under `write_state`.
    pub fn reset_branch_to_branch_if_id(
        &self,
        name: &str,
        expected_target_id: Option<u64>,
        source_branch: &str,
    ) -> Result<()> {
        let message = format!("reset branch {name} to {source_branch}");
        self.restore_commit(name, expected_target_id, message, || {
            Ok(self.shared.dag.read().branch(source_branch)?.head)
        })?;
        Ok(())
    }

    pub fn create_snapshot(&self, name: &str, branch: &str) -> Result<CommitId> {
        #[cfg(test)]
        run_before_branch_create_hook();
        let op = WalOp::CreateSnapshot {
            name: name.to_string(),
            commit: CommitId(0),
            timestamp_ms: 0,
        };
        let staged = self.stage(
            op,
            |op| {
                if let WalOp::CreateSnapshot {
                    commit,
                    timestamp_ms,
                    ..
                } = op
                {
                    *commit = self.shared.dag.read().branch(branch)?.head;
                    *timestamp_ms = self.shared.clock.now_ms();
                }
                Ok::<_, StoreError>(())
            },
            || {},
        )?;
        let cid = staged.commit;
        staged.wait()?;
        Ok(cid.unwrap())
    }

    pub fn delete_snapshot(&self, name: &str) -> Result<()> {
        self.execute_wal_op(WalOp::DeleteSnapshot {
            name: name.to_string(),
        })?;
        Ok(())
    }

    pub fn restore_snapshot(&self, snapshot: &str, target_branch: &str) -> Result<CommitId> {
        self.restore_snapshot_if_id(snapshot, target_branch, None)
    }

    /// Atomically restore `snapshot` onto `target_branch` only if its immutable branch ID matches
    /// `expected_target_id` (when `Some`), validated under `write_state`.
    ///
    /// This is a new commit, like all restores: what it undoes stays in the history.
    pub fn restore_snapshot_if_id(
        &self,
        snapshot: &str,
        target_branch: &str,
        expected_target_id: Option<u64>,
    ) -> Result<CommitId> {
        let find = || {
            let dag = self.shared.dag.read();
            let found = dag.snapshots.get(snapshot).map(|s| s.commit);
            found.ok_or_else(|| StoreError::SnapshotNotFound(snapshot.to_string()))
        };
        let message = format!("restore snapshot {snapshot}");
        self.restore_commit(target_branch, expected_target_id, message, find)
    }

    /// Give `target_branch` the content that `source_branch` had at `timestamp_ms`.
    pub fn restore_branch_at_time(
        &self,
        target_branch: &str,
        expected_target_id: Option<u64>,
        source_branch: &str,
        timestamp_ms: u64,
    ) -> Result<CommitId> {
        let message = format!("restore {source_branch} at {timestamp_ms}");
        self.restore_commit(target_branch, expected_target_id, message, || {
            self.commit_at_time(source_branch, timestamp_ms)
        })
    }

    /// `find` runs under `write_state`, so that the commit it finds cannot be pruned meanwhile.
    fn restore_commit(
        &self,
        branch: &str,
        expected_id: Option<u64>,
        message: String,
        find: impl FnOnce() -> Result<CommitId>,
    ) -> Result<CommitId> {
        let op = WalOp::RestoreCommit {
            branch: branch.to_string(),
            commit: CommitId(0),
            timestamp_ms: 0,
            message,
        };
        let staged = self.stage(
            op,
            |op| {
                let id = self.shared.dag.read().branch(branch)?.id;
                if expected_id.is_some_and(|expected| expected != id) {
                    return Err(StoreError::BranchNotFound(branch.to_string()));
                }
                if let WalOp::RestoreCommit { commit, .. } = op {
                    *commit = find()?;
                }
                Ok(())
            },
            || {},
        )?;
        let cid = staged.commit;
        staged.wait()?;
        Ok(cid.expect("a restore always makes a commit"))
    }

    pub fn diff_branches(
        &self,
        branch_a: &str,
        branch_b: &str,
    ) -> Result<(Vec<DiffEntry>, DiffStats)> {
        self.diff_snapshots(
            &self.read_branch(branch_a)?,
            &self.read_branch(branch_b)?,
            DiffRange::default(),
        )
    }

    pub fn diff_commits(&self, a: CommitId, b: CommitId) -> Result<(Vec<DiffEntry>, DiffStats)> {
        self.diff_snapshots(
            &self.read_commit(a)?,
            &self.read_commit(b)?,
            DiffRange::default(),
        )
    }

    /// The keys in `range` that differ. Reads only the parts of both trees that can hold them.
    pub fn diff_snapshots(
        &self,
        a: &ReadSnapshot,
        b: &ReadSnapshot,
        range: DiffRange<'_>,
    ) -> Result<(Vec<DiffEntry>, DiffStats)> {
        btree_diff(
            &*self.shared.data_io,
            &self.shared.cache,
            a.root_page,
            b.root_page,
            range,
        )
    }

    /// Call `found` for each key in `range` that differs, in order, until it returns `false`. For
    /// differences that may be too many for [`Self::diff_snapshots`], which collects all of them.
    pub fn for_each_difference<E: From<StoreError>>(
        &self,
        a: &ReadSnapshot,
        b: &ReadSnapshot,
        range: DiffRange<'_>,
        found: impl FnMut(Difference<'_>) -> std::result::Result<bool, E>,
    ) -> std::result::Result<(), E> {
        btree_for_each_difference(
            &*self.shared.data_io,
            &self.shared.cache,
            a.root_page,
            b.root_page,
            range,
            found,
        )
    }

    /// The commit a merge between two branches would use as its base.
    pub fn merge_base(&self, a: &str, b: &str) -> Result<CommitId> {
        let dag = self.shared.dag.read();
        dag.find_lca(dag.branch(a)?.head, dag.branch(b)?.head)
    }

    pub fn preview_merge(
        &self,
        source: &str,
        target: &str,
    ) -> Result<(CommitId, Vec<DiffEntry>, Vec<MergeConflict>)> {
        let (lca, base, tgt, src) = {
            let dag = self.shared.dag.read();
            let src_head = dag.branch(source)?.head;
            let tgt_head = dag.branch(target)?.head;
            let lca = dag.find_lca(tgt_head, src_head)?;
            (
                lca,
                self.shared.pin(&dag, lca)?,
                self.shared.pin(&dag, tgt_head)?,
                self.shared.pin(&dag, src_head)?,
            )
        };

        let (diff_tgt, _) = self.diff_snapshots(&base, &tgt, DiffRange::default())?;
        let (diff_src, _) = self.diff_snapshots(&base, &src, DiffRange::default())?;

        let mut tgt_map = HashMap::new();
        for d in diff_tgt {
            match d {
                DiffEntry::Added { key, value } => {
                    tgt_map.insert(key, Some(value));
                }
                DiffEntry::Removed { key, .. } => {
                    tgt_map.insert(key, None);
                }
                DiffEntry::Modified { key, new_value, .. } => {
                    tgt_map.insert(key, Some(new_value));
                }
            }
        }
        let mut conflicts = Vec::new();
        for d in &diff_src {
            let (k, base_v, src_v) = match d {
                DiffEntry::Added { key, value } => (key, None, Some(value.clone())),
                DiffEntry::Removed { key, old_value } => (key, Some(old_value.clone()), None),
                DiffEntry::Modified {
                    key,
                    old_value,
                    new_value,
                } => (key, Some(old_value.clone()), Some(new_value.clone())),
            };
            if let Some(tgt_v) = tgt_map.get(k)
                && tgt_v != &src_v
            {
                conflicts.push(MergeConflict {
                    key: k.clone(),
                    base: base_v,
                    target: tgt_v.clone(),
                    source: src_v,
                });
            }
        }
        Ok((lca, diff_src, conflicts))
    }

    /// Note: KV-level merges can leave index entries out of sync with rows, which `IndexCount` trusts.
    pub fn merge_branch(
        &self,
        source: &str,
        target: &str,
        strategy: MergeStrategy,
    ) -> Result<MergeReport> {
        let (_, diff_src, conflicts) = self.preview_merge(source, target)?;
        if !conflicts.is_empty() && strategy == MergeStrategy::AbortOnConflict {
            return Err(StoreError::MergeConflict {
                count: conflicts.len(),
            });
        }
        let new_commit = self
            .execute_wal_op(WalOp::MergeBranch {
                source: source.to_string(),
                target: target.to_string(),
                strategy,
                timestamp_ms: 0,
            })?
            .unwrap();
        Ok(MergeReport {
            new_commit,
            applied: diff_src.len(),
            conflicts,
        })
    }

    /// Merge exactly these two commits. `None` if either branch has moved on since.
    pub fn merge_branch_at(
        &self,
        (source, source_head): (&str, CommitId),
        (target, target_head): (&str, CommitId),
        strategy: MergeStrategy,
    ) -> Result<Option<CommitId>> {
        let op = WalOp::MergeBranch {
            source: source.to_string(),
            target: target.to_string(),
            strategy,
            timestamp_ms: 0,
        };
        let mut moved = false;
        let check = |_: &mut WalOp| {
            moved = self.branch_head(source)? != source_head
                || self.branch_head(target)? != target_head;
            match moved {
                true => Err(StoreError::MergeConflict { count: 0 }),
                false => Ok(()),
            }
        };
        let res = self.stage(op, check, || {});
        if moved {
            return Ok(None);
        }
        let staged = res?;
        let commit = staged.commit;
        staged.wait()?;
        Ok(commit)
    }

    // ---- Introspection, Checkpointing & Epoch GC ----

    /// Process-local unique identifier for this open store instance.
    pub fn store_id(&self) -> u64 {
        self.shared.store_id
    }

    pub fn branch_info(&self, branch: &str) -> Option<BranchInfo> {
        self.shared.dag.read().branches.get(branch).cloned()
    }

    pub fn list_branches(&self) -> Vec<BranchInfo> {
        self.shared.dag.read().branches.values().cloned().collect()
    }

    pub fn list_snapshots(&self) -> Vec<SnapshotInfo> {
        self.shared.dag.read().snapshots.values().cloned().collect()
    }

    pub fn commit_history(&self, branch: &str, limit: usize) -> Result<Vec<CommitNode>> {
        let dag = self.shared.dag.read();
        let mut out = Vec::new();
        let mut cur = Some(dag.branch(branch)?.head);
        while let Some(cid) = cur {
            if out.len() >= limit {
                break;
            }
            let node = dag.commit_cloned(cid)?;
            cur = node.parent;
            out.push(node);
        }
        Ok(out)
    }

    /// Number of commits in the history of `branch`, and the newest one. Counts up to `limit`.
    pub fn commit_count(&self, branch: &str, limit: usize) -> Result<(usize, CommitNode)> {
        let dag = self.shared.dag.read();
        let head_id = dag.branch(branch)?.head;
        let head = dag.commit_cloned(head_id)?;
        let mut count = 1;
        let mut cur = head.parent;
        while let Some(cid) = cur.filter(|_| count < limit) {
            let node = dag.commit(cid)?;
            cur = dag.effective_parent(node);
            count += 1;
        }
        Ok((count, head))
    }

    /// Id of `branch`, or `None` if it does not exist. Ids are never reused.
    pub fn branch_id(&self, branch: &str) -> Option<u64> {
        let dag = self.shared.dag.read();
        dag.branches.get(branch).map(|b| b.id)
    }

    /// Changes whenever a branch is deleted: a cheap way to skip looking up [`Self::branch_id`].
    pub fn branch_deletes(&self) -> u64 {
        self.shared.branch_deletes.load(Ordering::Acquire)
    }

    /// True if `commit` is the head of `branch`, was that before a restore, or is an ancestor.
    pub fn branch_contains_commit(&self, branch: &str, commit: CommitId) -> Result<bool> {
        let dag = self.shared.dag.read();
        if dag.is_doomed(commit) {
            return Ok(false);
        }
        let mut stack = vec![dag.branch(branch)?.head];
        let mut seen = HashSet::new();
        while let Some(cid) = stack.pop() {
            if cid == commit {
                return Ok(true);
            }
            // Parents always have lower ids, so nothing below `commit` can lead back to it.
            if cid < commit || !seen.insert(cid) {
                continue;
            }
            let node = dag.commit(cid)?;
            stack.extend(dag.effective_parent(node));
            stack.extend(dag.effective_second_parent(node));
            stack.extend(dag.undone.get(&cid));
        }
        Ok(false)
    }

    /// The newest `limit` commits of all branches, newest first.
    pub fn latest_commits(&self, limit: usize) -> Vec<CommitNode> {
        self.shared.dag.read().latest_commits(limit)
    }

    /// Time of the oldest commit that is still kept. Ignores commits without a time.
    pub fn oldest_commit_ms(&self) -> Option<u64> {
        self.shared.dag.read().oldest_commit_ms()
    }

    pub fn branch_head(&self, branch: &str) -> Result<CommitId> {
        if has_staged_overlay() {
            let staged = STAGED_COMMIT_CTX.with(|cell| {
                let ctx = cell.borrow();
                let ctx = ctx.as_ref()?;
                if ctx.store_id == self.shared.store_id && ctx.branch_name == branch {
                    Some(ctx.staged_commit_id)
                } else {
                    None
                }
            });
            if let Some(staged_cid) = staged {
                return Ok(staged_cid);
            }
        }
        Ok(self.shared.dag.read().branch(branch)?.head)
    }

    /// Wait until everything that is visible now is on disk. Commits are visible a bit earlier.
    pub fn wait_durable(&self) -> Result<()> {
        crate::worker_guard::check_blocking_allowed("wal_sync")?;
        // A writer holds this until its commit is in the log.
        drop(self.shared.write_state.lock());
        self.shared.sync_wal()
    }

    #[cfg(test)]
    pub(crate) fn check_cache(&self) {
        crate::cache::tests::check_cache(&self.shared.cache);
    }

    pub fn checkpoint(&self) -> Result<()> {
        crate::worker_guard::check_blocking_allowed("checkpoint")?;
        let running = self.shared.checkpoint_lock.lock();
        drop(self.shared.checkpoint(&running)?);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn is_checkpoint_locked(&self) -> bool {
        self.shared.checkpoint_lock.is_locked()
    }

    // ---- PacificA Role / Term Fencing & Compact WAL Streaming ----

    /// Active PacificA role (`Primary`, `Standby`, or `Fenced`).
    pub fn role(&self) -> StoreRole {
        *self.shared.role.read()
    }

    /// Returns `true` when the store is in `Standby` or `Fenced` mode (rejecting all writes).
    pub fn is_in_recovery(&self) -> bool {
        self.role().is_in_recovery()
    }

    /// Monotonic counter incremented on every role transition.
    pub fn role_epoch(&self) -> u64 {
        self.shared.role_epoch.load(Ordering::Acquire)
    }

    /// Active PacificA term persisted in the superblock.
    pub fn term(&self) -> u64 {
        self.shared.current_term.load(Ordering::Acquire)
    }

    /// Highest fenced term persisted in the superblock.
    pub fn fenced_term(&self) -> u64 {
        self.shared.fenced_term.load(Ordering::Acquire)
    }

    /// Persisted cluster identifier (`0` for standalone/legacy databases).
    pub fn cluster_id(&self) -> u128 {
        *self.shared.cluster_id.read()
    }

    /// Current WAL LSN (highest record appended or checkpointed).
    pub fn current_lsn(&self) -> u64 {
        self.shared.write_state.lock().wal.current_lsn()
    }

    /// Persist `cluster_id` into the dual-superblock. Refuses changing an already-set non-zero
    /// cluster identifier to a different value.
    pub fn set_cluster_id(&self, cluster_id: u128) -> Result<()> {
        crate::worker_guard::check_blocking_allowed("role_transition")?;
        let _role_tx = self.shared.role_transition_lock.lock();
        let _running = self.shared.checkpoint_lock.lock();
        let mut excl = self.shared.lock_exclusive_write();
        let ws = &mut *excl.ws;
        if let Some(e) = self.shared.poisoned.get() {
            return Err(StoreError::Poisoned(e.clone()));
        }
        if self.shared.read_only_handle {
            return Err(StoreError::ReadOnly);
        }
        if ws.superblock.cluster_id != 0 && ws.superblock.cluster_id != cluster_id {
            return Err(StoreError::CorruptSuperblock(format!(
                "cluster_id mismatch: store has {}, cannot set {}",
                ws.superblock.cluster_id, cluster_id
            )));
        }
        if ws.superblock.cluster_id == cluster_id {
            return Ok(());
        }
        let term = ws.superblock.term;
        let fenced_term = ws.superblock.fenced_term;
        let role = ws.superblock.role;
        self.shared
            .persist_superblock_metadata(ws, cluster_id, term, fenced_term, role)?;
        *self.shared.cluster_id.write() = cluster_id;
        Ok(())
    }

    /// Atomically promote this store to `Primary { term: new_term }`.
    ///
    /// Refuses if `new_term <= current_term` or `new_term <= fenced_term`. Durably fsyncs both
    /// superblock slots BEFORE enabling writes in memory. Checkpoints any uncheckpointed older-term
    /// WAL records so all subsequent active WAL records carry `new_term`.
    pub fn promote_to_primary(&self, new_term: u64) -> Result<()> {
        crate::worker_guard::check_blocking_allowed("role_transition")?;
        let _role_tx = self.shared.role_transition_lock.lock();
        let _running = self.shared.checkpoint_lock.lock();
        let mut excl = self.shared.lock_exclusive_write();
        let ws = &mut *excl.ws;
        if let Some(e) = self.shared.poisoned.get() {
            return Err(StoreError::Poisoned(e.clone()));
        }
        if self.shared.read_only_handle {
            return Err(StoreError::ReadOnly);
        }
        let current_term = ws.superblock.term;
        let fenced_term = ws.superblock.fenced_term;
        if new_term <= current_term || new_term <= fenced_term {
            return Err(StoreError::Fenced {
                current_term: new_term,
                fenced_term: current_term.max(fenced_term),
            });
        }
        // If this store previously aborted unsynced ELR writes while fenced, fail closed:
        // caller must reopen from disk so aborted in-memory mutations are never resurrected.
        if self.shared.flusher.needs_checkpoint_after_fence() {
            let msg =
                "cannot promote store after fencing aborted unsynced writes; reopen to recover";
            self.shared.mark_poisoned(msg.into());
            return Err(StoreError::Poisoned(msg.into()));
        }
        // Drain any already-appended local WAL records before advancing term (propagating real I/O
        // errors rather than swallowing them).
        match self.shared.sync_wal() {
            Ok(()) => {}
            Err(StoreError::Fenced { .. }) => {
                // Already fenced cleanly with no unsynced records.
            }
            Err(e) => return Err(e),
        }
        let cluster_id = ws.superblock.cluster_id;
        let has_older_wal = ws.wal.write_offset() > 0 || ws.on_disk_superblock.dag_meta_page == 0;
        if has_older_wal {
            let prev = (ws.superblock.term, ws.superblock.role);
            ws.superblock.term = new_term;
            ws.superblock.role = SuperblockRole::Primary;
            let res = self.shared.checkpoint_inner(ws, None);
            if res.is_err() {
                (ws.superblock.term, ws.superblock.role) = prev;
                return self.shared.poison_on_err(res);
            }
        } else {
            self.shared.persist_superblock_metadata(
                ws,
                cluster_id,
                new_term,
                fenced_term,
                SuperblockRole::Primary,
            )?;
        }
        ws.wal.set_term(new_term);
        self.shared.flusher.unfence();
        self.shared.writeback.unfence();
        self.shared.set_role_in_memory(
            StoreRole::Primary { term: new_term },
            new_term,
            fenced_term,
        );
        Ok(())
    }

    /// Atomically demote this store to `Standby { term: new_term }`.
    ///
    /// Refuses stale terms (`new_term < current_term` or `new_term < fenced_term`). Rejects new
    /// writes immediately in memory (without waiting behind online checkpoints), then durably
    /// persists both superblock slots.
    pub fn demote_to_standby(&self, new_term: u64) -> Result<()> {
        crate::worker_guard::check_blocking_allowed("role_transition")?;
        let _role_tx = self.shared.role_transition_lock.lock();
        if let Some(e) = self.shared.poisoned.get() {
            return Err(StoreError::Poisoned(e.clone()));
        }
        if self.shared.read_only_handle {
            return Err(StoreError::ReadOnly);
        }
        let prev_term = self.shared.current_term.load(Ordering::Acquire);
        let prev_fenced = self.shared.fenced_term.load(Ordering::Acquire);
        if new_term < prev_term || new_term < prev_fenced {
            return Err(StoreError::Fenced {
                current_term: new_term,
                fenced_term: prev_term.max(prev_fenced),
            });
        }
        // Fail-closed in memory FIRST (before waiting for `checkpoint_lock`) so no concurrent
        // writer or online `write_in_advance()` checkpoint can commit stale-term writes.
        self.shared.set_role_in_memory(
            StoreRole::Standby { term: new_term },
            new_term,
            prev_fenced,
        );
        let aborted_unsynced = if new_term > prev_term {
            self.shared.flusher.fence(prev_term, new_term)
        } else {
            false
        };
        // Fence writeback during the demotion transition so racing writers that just released
        // `write_state` exit immediately instead of blocking behind superblock sync; cleared on
        // drop unless poisoned.
        self.shared.writeback.fence();
        struct UnfenceWriteback<'a>(&'a Writeback);
        impl Drop for UnfenceWriteback<'_> {
            fn drop(&mut self) {
                self.0.unfence();
            }
        }
        let _unfence_wb = UnfenceWriteback(&self.shared.writeback);

        let _running = self.shared.checkpoint_lock.lock();
        let mut excl = self.shared.lock_exclusive_write();
        let ws = &mut *excl.ws;
        let cluster_id = ws.superblock.cluster_id;
        let fenced_term = ws.superblock.fenced_term;
        let had_dirty_fence =
            aborted_unsynced || self.shared.flusher.needs_checkpoint_after_fence();
        if !had_dirty_fence && new_term == prev_term {
            match self.shared.sync_wal() {
                Ok(()) | Err(StoreError::Fenced { .. }) => {}
                Err(e) => return Err(e),
            }
        }
        self.shared.persist_superblock_metadata(
            ws,
            cluster_id,
            new_term,
            fenced_term,
            SuperblockRole::Standby,
        )?;
        ws.wal.set_term(new_term);
        if had_dirty_fence {
            // Unsynced ELR writes were discarded: poison this in-memory handle so it cannot
            // resurrect aborted writes or write past a WAL hole; reopening recovers cleanly.
            let msg = "store demoted after aborting unsynced writes; reopen to recover cleanly";
            self.shared.mark_poisoned(msg.into());
            return Ok(());
        }
        self.shared.flusher.unfence();
        Ok(())
    }

    /// Immediately fence this store at `new_term`: aborts in-flight and future writes fail-closed
    /// (without waiting behind online checkpoints) and durably persists `fenced_term` to both
    /// superblock slots.
    pub fn fence(&self, new_term: u64) -> Result<()> {
        crate::worker_guard::check_blocking_allowed("role_transition")?;
        let _role_tx = self.shared.role_transition_lock.lock();
        if let Some(e) = self.shared.poisoned.get() {
            return Err(StoreError::Poisoned(e.clone()));
        }
        if self.shared.read_only_handle {
            return Err(StoreError::ReadOnly);
        }
        let prev_term = self.shared.current_term.load(Ordering::Acquire);
        let prev_fenced = self.shared.fenced_term.load(Ordering::Acquire);
        if new_term < prev_term || new_term < prev_fenced {
            return Err(StoreError::Fenced {
                current_term: new_term,
                fenced_term: prev_term.max(prev_fenced),
            });
        }
        // Fail-closed in memory and abort all in-flight flushes IMMEDIATELY before waiting on
        // `checkpoint_lock` or touching disk.
        self.shared.set_role_in_memory(
            StoreRole::Fenced {
                fenced_term: new_term,
            },
            prev_term,
            new_term,
        );
        let aborted_unsynced = self.shared.flusher.fence(prev_term, new_term);
        self.shared.writeback.fence();

        let _running = self.shared.checkpoint_lock.lock();
        let mut excl = self.shared.lock_exclusive_write();
        let ws = &mut *excl.ws;
        let cluster_id = ws.superblock.cluster_id;
        let current_term = ws.superblock.term;
        self.shared.persist_superblock_metadata(
            ws,
            cluster_id,
            current_term,
            new_term,
            SuperblockRole::Fenced,
        )?;
        if aborted_unsynced || self.shared.flusher.needs_checkpoint_after_fence() {
            // Unsynced in-memory ELR mutations were aborted; poison this handle so they can never
            // be resurrected by an in-place checkpoint or promote without a clean reopen.
            self.shared.mark_poisoned(
                "store fenced while unsynced writes were in flight; reopen to recover".into(),
            );
        }
        Ok(())
    }

    /// Register a callback invoked with durably flushed compact WAL frames.
    pub fn register_wal_tap(&self, tap: WalTap) -> u64 {
        self.shared.flusher.register_tap(tap)
    }

    /// Remove a previously registered WAL frame tap.
    pub fn unregister_wal_tap(&self, id: u64) {
        self.shared.flusher.unregister_tap(id);
    }

    /// Register a callback invoked whenever the store transitions PacificA roles.
    pub fn register_role_listener(&self, listener: RoleListener) -> u64 {
        static NEXT_ROLE_LISTENER_ID: AtomicU64 = AtomicU64::new(1);
        let id = NEXT_ROLE_LISTENER_ID.fetch_add(1, Ordering::Relaxed);
        self.shared.role_listeners.write().push((id, listener));
        id
    }

    /// Remove a previously registered role listener.
    pub fn unregister_role_listener(&self, id: u64) {
        self.shared
            .role_listeners
            .write()
            .retain(|(lid, _)| *lid != id);
    }

    /// Read contiguous active WAL frames strictly after `after_lsn` from the on-disk WAL.
    ///
    /// Returns `Ok(None)` if `after_lsn` is behind the last checkpoint (so the standby must catch
    /// up via 4KB CoW page sync first), or `Ok(Some(frames))` containing all active synced frames
    /// with `lsn > after_lsn` (possibly empty when `after_lsn >= flusher.synced_lsn()`).
    pub fn read_wal_frames_since(&self, after_lsn: u64) -> Result<Option<Vec<WalFrame>>> {
        // Ensure all committed records up to this moment are on disk in `wal_io`.
        self.wait_durable()?;
        let ws = self.shared.write_state.lock();
        let ckpt_lsn = ws.superblock.wal_checkpoint_lsn;
        let current_lsn = ws.wal.current_lsn();
        if after_lsn > current_lsn {
            return Ok(None);
        }
        if after_lsn < ckpt_lsn {
            return Ok(None);
        }
        // Only require and read records up to `durable_lsn`: a concurrent ELR commit appended
        // between `wait_durable()` returning and `write_state.lock()` has advanced `current_lsn`
        // before the background flusher writes it to `wal_io`. Treating that in-flight tail as
        // missing would spuriously return `Ok(None)` and fence S3 WAL fallback or drop KWAL.
        let durable_lsn = self.shared.flusher.synced_lsn().min(current_lsn);
        if after_lsn >= durable_lsn {
            return Ok(Some(Vec::new()));
        }
        let mut reader = WalReader::new(&*self.shared.wal_io, ckpt_lsn)?;
        let mut frames = Vec::new();
        let mut expected_lsn = after_lsn + 1;
        while expected_lsn <= durable_lsn {
            let Some((rec, raw)) = reader.next_record_with_raw()? else {
                break;
            };
            if rec.lsn <= after_lsn {
                continue;
            }
            if rec.lsn != expected_lsn {
                return Ok(None);
            }
            frames.push(WalFrame {
                term: rec.term,
                lsn: rec.lsn,
                commit_id: 0,
                bytes: raw,
            });
            expected_lsn += 1;
        }
        if expected_lsn <= durable_lsn {
            return Ok(None);
        }
        Ok(Some(frames))
    }

    /// Apply a contiguous batch of compact WAL frames on a writable `Standby` store and durably
    /// `fsync` them to the standby's local WAL before returning `(flush_lsn, latest_commit_id)`.
    ///
    /// Strictly fences stale terms (`frame.term < standby.term` or `frame.term < fenced_term`)
    /// and verifies every frame's checksum before mutating state.
    pub fn apply_replicated_wal_frames(&self, frames: &[WalFrame]) -> Result<(u64, u64)> {
        crate::worker_guard::check_blocking_allowed("wal_replicate")?;
        let _running = self.shared.checkpoint_lock.lock();
        let (flush_lsn, latest_commit_id, need) = {
            let mut excl = self.shared.lock_exclusive_write();
            let ws = &mut *excl.ws;
            if let Some(e) = self.shared.poisoned.get() {
                return Err(StoreError::Poisoned(e.clone()));
            }
            if self.shared.read_only_handle {
                return Err(StoreError::ReadOnly);
            }
            let mut standby_term = match *self.shared.role.read() {
                StoreRole::Standby { term } => term,
                StoreRole::Primary { term } => {
                    return Err(StoreError::Fenced {
                        current_term: term,
                        fenced_term: term,
                    });
                }
                StoreRole::Fenced { fenced_term } => {
                    return Err(StoreError::Fenced {
                        current_term: ws.superblock.term,
                        fenced_term,
                    });
                }
            };
            let fenced_term = ws.superblock.fenced_term;

            // 1. Validate every frame (magic, checksum, WalOp decoding, term fencing, LSN contiguity)
            //    before mutating any in-memory B+Tree or disk state.
            let mut decoded = Vec::with_capacity(frames.len());
            let mut expected_lsn = ws.wal.current_lsn() + 1;
            let mut max_frame_term = standby_term;
            for frame in frames {
                let (rec, consumed) = decode_wal_frame(&frame.bytes)?;
                if consumed != frame.bytes.len() {
                    return Err(StoreError::CorruptWal {
                        offset: 0,
                        reason: "trailing bytes in replicated WAL frame".into(),
                    });
                }
                if rec.lsn != frame.lsn || rec.term != frame.term {
                    return Err(StoreError::CorruptWal {
                        offset: 0,
                        reason: format!(
                            "WAL frame metadata mismatch: header=({}, {}) vs frame=({}, {})",
                            rec.lsn, rec.term, frame.lsn, frame.term
                        ),
                    });
                }
                if rec.term < standby_term || rec.term < fenced_term {
                    return Err(StoreError::Fenced {
                        current_term: rec.term,
                        fenced_term: standby_term.max(fenced_term),
                    });
                }
                if rec.lsn < expected_lsn {
                    // Already durably applied (idempotent retry after fencing check).
                    continue;
                }
                if rec.lsn != expected_lsn {
                    return Err(StoreError::CorruptWal {
                        offset: 0,
                        reason: format!(
                            "replicated WAL LSN gap: expected {expected_lsn}, got {}",
                            rec.lsn
                        ),
                    });
                }
                if rec.term < max_frame_term {
                    return Err(StoreError::Fenced {
                        current_term: rec.term,
                        fenced_term: max_frame_term,
                    });
                }
                max_frame_term = rec.term;
                expected_lsn += 1;
                decoded.push((rec, &frame.bytes));
            }

            if decoded.is_empty() {
                let latest_cid = self.shared.dag.read().next_commit_id.saturating_sub(1);
                return Ok((ws.wal.current_lsn(), latest_cid));
            }

            // 2. If any frame advances the standby's term, durably persist the higher term in
            //    both superblocks BEFORE applying frames so a crash never regresses fencing.
            if max_frame_term > standby_term {
                standby_term = max_frame_term;
                let cluster_id = ws.superblock.cluster_id;
                self.shared.persist_superblock_metadata(
                    ws,
                    cluster_id,
                    standby_term,
                    fenced_term,
                    SuperblockRole::Standby,
                )?;
                self.shared.set_role_in_memory(
                    StoreRole::Standby { term: standby_term },
                    standby_term,
                    fenced_term,
                );
            }

            // 3. Append all verified raw frames to the standby WAL and fsync BEFORE reporting durable.
            let start_off = ws.wal.write_offset();
            let total_bytes: usize = decoded.iter().map(|(_, b)| b.len()).sum();
            let mut raw_buf = Vec::with_capacity(total_bytes);
            let mut last_commit = 0u64;
            let mut max_wal_rowid = 0u64;
            for (rec, raw) in &decoded {
                if let WalOp::CommitBatch { ops, .. } | WalOp::CommitMergeBatch { ops, .. } =
                    &rec.op
                {
                    for kv in ops {
                        if let KvOp::Put { key, .. } = kv {
                            let stripped = strip_database_prefix(key);
                            if stripped.len() == 14 && stripped[0] == 0x02 && stripped[5] == 0x02 {
                                let pk = (u64::from_be_bytes(stripped[6..14].try_into().unwrap())
                                    ^ (1u64 << 63)) as i64;
                                if pk > 0 && (pk as u64) < (1u64 << 62) {
                                    max_wal_rowid =
                                        max_wal_rowid.max((pk as u64).saturating_add(1));
                                }
                            }
                        }
                    }
                }
                let applied = self.shared.poison_on_err(self.shared.apply_op_locked(
                    ws,
                    &rec.op,
                    Limits::default(),
                ))?;
                if let Some(cid) = applied {
                    last_commit = last_commit.max(cid.0);
                }
                raw_buf.extend_from_slice(raw);
                ws.wal.advance_raw(rec.lsn, rec.term, raw.len());
            }
            if max_wal_rowid > 0 {
                self.shared
                    .implicit_rowid_seq
                    .fetch_max(max_wal_rowid, Ordering::Relaxed);
            }
            let write_res = self
                .shared
                .wal_io
                .write_at(start_off, &raw_buf)
                .and_then(|()| self.shared.wal_io.sync());
            self.shared.poison_on_err(write_res)?;
            let flush_lsn = ws.wal.current_lsn();
            self.shared.flusher.mark_synced(flush_lsn);
            let latest_cid =
                last_commit.max(self.shared.dag.read().next_commit_id.saturating_sub(1));
            (
                flush_lsn,
                latest_cid,
                ws.checkpoint_need(
                    &self.shared.config,
                    self.shared.page_pool.pages_in_use_approx(),
                ),
            )
        };
        drop(_running);
        self.shared.maybe_auto_checkpoint(need)?;
        self.shared.writeback.throttle(WriteTier::Protected);
        Ok((flush_lsn, latest_commit_id))
    }

    pub fn gc_pages(&self, prune_unreachable_commits: bool) -> Result<usize> {
        let policy = prune_unreachable_commits.then_some(HistoryPolicy::KeepAll);
        let report = self.shared.collect_garbage(policy)?;
        Ok(report.pages_freed)
    }

    /// Change [`StoreConfig::history_retention`] on an open store.
    pub fn set_history_retention(&self, keep: Option<Duration>) {
        let policy = match keep {
            Some(duration) => HistoryPolicy::Window(duration),
            None => HistoryPolicy::KeepAll,
        };
        self.set_history_policy(policy);
    }

    /// Change the active [`HistoryPolicy`] on an open store.
    pub fn set_history_policy(&self, policy: HistoryPolicy) {
        *self.shared.history_policy.write() = policy;
    }

    /// Set the writeback dirty-page priority tier for `branch`.
    ///
    /// Branches default to [`WriteTier::Protected`] when unset. Keyed by immutable
    /// [`BranchInfo::id`] and cleaned up automatically when `branch` is deleted.
    pub fn set_branch_write_tier(&self, branch: &str, tier: WriteTier) -> Result<()> {
        self.set_branch_write_tier_if_id(branch, None, tier)
    }

    /// Atomically set the writeback priority tier for `branch` only if its immutable
    /// [`BranchInfo::id`] matches `expected_branch_id` (when `Some`).
    ///
    /// Holds `dag.read()` across the tier map update so a concurrent `DeleteBranch` cannot race
    /// and leave a deleted branch ID leaked in `standard_branches`.
    pub fn set_branch_write_tier_if_id(
        &self,
        branch: &str,
        expected_branch_id: Option<u64>,
        tier: WriteTier,
    ) -> Result<()> {
        let promoted = {
            let dag = self.shared.dag.read();
            let branch_id = dag.branch(branch)?.id;
            if let Some(exp) = expected_branch_id
                && branch_id != exp
            {
                return Err(StoreError::BranchNotFound(branch.to_string()));
            }
            let mut tiers = self.shared.standard_branches.lock();
            let changed = match tier {
                WriteTier::Standard => {
                    tiers.insert(branch_id);
                    false
                }
                WriteTier::Protected => tiers.remove(&branch_id),
            };
            self.shared
                .standard_branch_count
                .store(tiers.len(), Ordering::Release);
            changed
        };
        if promoted {
            self.shared.writeback.abort_waiters();
        }
        Ok(())
    }

    /// Return the active [`WriteTier`] for `branch`.
    pub fn branch_write_tier(&self, branch: &str) -> Result<WriteTier> {
        let branch_id = self.shared.dag.read().branch(branch)?.id;
        if self.shared.standard_branch_count.load(Ordering::Acquire) == 0 {
            return Ok(WriteTier::Protected);
        }
        if self.shared.standard_branches.lock().contains(&branch_id) {
            Ok(WriteTier::Standard)
        } else {
            Ok(WriteTier::Protected)
        }
    }

    /// Lock-free hint of whether writeback backpressure would block a commit for `tier`.
    #[inline]
    pub fn would_throttle(&self, tier: WriteTier) -> bool {
        self.shared.writeback.would_throttle(tier)
    }

    /// Lock-free hint of whether writeback backpressure would block a commit on `branch_id`
    /// (also honoring `hint_tier` if the caller already knows it is [`WriteTier::Standard`]).
    ///
    /// In the common case (`dirty < standard_limit` or `dirty >= limit`) this does two relaxed
    /// atomic loads with no locks. Only when dirty pages are in the middle `[standard_limit, limit)`
    /// band AND a `Protected` write occurred within the active window does it check the branch tier.
    #[inline]
    pub fn would_throttle_for_branch(&self, branch_id: Option<u64>, hint_tier: WriteTier) -> bool {
        match self.shared.writeback.throttle_state() {
            Some(would) => would,
            None => {
                matches!(hint_tier, WriteTier::Standard)
                    || (self.shared.standard_branch_count.load(Ordering::Acquire) > 0
                        && branch_id
                            .is_some_and(|id| self.shared.standard_branches.lock().contains(&id)))
            }
        }
    }

    /// Set the default per-branch CoW delta byte quota for branches without an explicit override.
    /// `None` disables the default quota (unlimited).
    ///
    /// Acquires `prep_gate.write()` (Level 4) before updating `quotas` (Level 10) so active
    /// same-branch coalescing waves drain cleanly before the new quota takes effect.
    pub fn set_default_branch_quota(&self, max_bytes: Option<u64>) {
        let _prep = self.shared.prep_gate.write();
        let mut q = self.shared.quotas.lock();
        let was_active = q.default_limit.is_some() || !q.overrides.is_empty();
        q.default_limit = max_bytes;
        let now_active = q.default_limit.is_some() || !q.overrides.is_empty();
        if !was_active || !now_active {
            q.estimated_delta.clear();
        }
        self.shared
            .has_branch_quotas
            .store(now_active, Ordering::Release);
    }

    /// Set an explicit per-branch CoW delta byte quota override for `branch`.
    ///
    /// `Some(bytes)` enforces `bytes` for `branch`; `None` explicitly exempts `branch` from the
    /// default quota (unlimited). Cleaned up automatically when `branch` is deleted.
    ///
    /// Acquires `prep_gate.write()` (Level 4) → `dag.read()` (Level 8) → `quotas.lock()` (Level
    /// 10) to linearize quota activation against all in-flight same-branch coalescing waves.
    pub fn set_branch_quota(&self, branch: &str, max_bytes: Option<u64>) -> Result<()> {
        let _prep = self.shared.prep_gate.write();
        let dag = self.shared.dag.read();
        let branch_id = dag.branch(branch)?.id;
        let mut q = self.shared.quotas.lock();
        let was_active = q.default_limit.is_some() || !q.overrides.is_empty();
        q.overrides.insert(branch_id, max_bytes);
        if !was_active {
            q.estimated_delta.clear();
        }
        self.shared.has_branch_quotas.store(true, Ordering::Release);
        Ok(())
    }

    /// Return the exact CoW delta bytes currently allocated by live writes on `branch` relative to
    /// its fork base (or total live tree bytes for the default branch).
    pub fn branch_delta_bytes(&self, branch: &str) -> Result<u64> {
        let (branch_id, head, base_cid, head_snap, base_snap) = {
            let dag = self.shared.dag.read();
            let b = dag.branch(branch)?;
            let head_snap = self.shared.pin(&dag, b.head)?;
            let base_cid = dag.find_fork_base(b, None);
            let base_snap = match base_cid {
                Some(cid) => Some(self.shared.pin(&dag, cid)?),
                None => None,
            };
            (b.id, b.head, base_cid, head_snap, base_snap)
        };
        let base_root = base_snap.as_ref().map_or(0, ReadSnapshot::root_page);
        let exact_pages = btree_count_exclusive_pages(
            &*self.shared.data_io,
            &self.shared.cache,
            None,
            head_snap.root_page,
            base_root,
        )?;
        let exact_bytes = exact_pages.saturating_mul(PAGE_SIZE as u64);
        if self.shared.has_branch_quotas.load(Ordering::Acquire) {
            let dag = self.shared.dag.read();
            if let Some(b) = dag.branches.get(branch)
                && b.id == branch_id
                && b.head == head
                && dag.find_fork_base(b, None) == base_cid
            {
                self.shared
                    .quotas
                    .lock()
                    .estimated_delta
                    .insert(branch_id, exact_bytes);
            }
        }
        Ok(exact_bytes)
    }

    /// Return the active [`HistoryPolicy`] of this store.
    pub fn history_policy(&self) -> HistoryPolicy {
        self.shared.history_policy.read().clone()
    }

    /// Total number of commits currently in the DAG (cheap shared lock, never blocks on `write_state`).
    pub fn total_commit_count(&self) -> usize {
        self.shared.dag.read().commit_count()
    }

    /// Monotonic counter bumped whenever tiered thinning drops commits or restore edges.
    pub fn history_prune_epoch(&self) -> u64 {
        self.shared.history_prune_epoch.load(Ordering::Acquire)
    }

    /// Drop history according to the active [`HistoryPolicy`] and make its pages reusable.
    pub fn vacuum(&self) -> Result<VacuumReport> {
        let policy = self.history_policy();
        self.shared.collect_garbage(Some(policy))
    }

    /// Write a checkpoint, if there is anything new, and read it for a backup or a replica.
    pub fn read_checkpoint(&self) -> Result<CheckpointReader<'_>> {
        crate::worker_guard::check_blocking_allowed("read_checkpoint")?;
        let no_gc = self.shared.gc_lock.read();
        let running = self.shared.checkpoint_lock.lock();
        let mut excl = self.shared.lock_exclusive_write();
        // Later checkpoints make `freed_meta` reusable, so the free list of this one must have it.
        if self.shared.cache.dirty_count() > 0
            || excl.ws.wal.write_offset() > 0
            || !excl.ws.freed_meta.is_empty()
        {
            drop(excl);
            excl = self.shared.checkpoint(&running)?;
        }
        let branch_heads = self
            .shared
            .dag
            .read()
            .branches
            .iter()
            .map(|(name, b)| (name.clone(), b.head))
            .collect();
        Ok(CheckpointReader {
            data_io: &*self.shared.data_io,
            superblock: excl.ws.superblock.clone(),
            branch_heads,
            damage_is_unused: Cell::new(false),
            _no_gc: no_gc,
        })
    }

    /// Check the trees of all commits and account for every page of the data file. Reads all of
    /// it, and blocks writers meanwhile: this is for tests and for looking into damaged databases.
    pub fn audit(&self) -> Result<PageAudit> {
        crate::worker_guard::check_blocking_allowed("audit")?;
        let shared = &*self.shared;
        let _no_gc = shared.gc_lock.read();
        // A checkpoint in progress has pages that nothing refers to yet.
        let _checkpoint = shared.checkpoint_lock.lock();
        let excl = shared.lock_exclusive_write();
        let ws = &*excl.ws;
        let dag = shared.dag.read();
        let (io, cache) = (&*shared.data_io, &shared.cache);
        let mut live = HashSet::new();
        collect_reachable_pages(io, cache, ws.superblock.dag_meta_page, &mut live)?;
        let roots = dag.all_root_pages();
        let mut trees = TreeCheck::default();
        for root in roots {
            trees.check(io, cache, root)?;
        }
        live.extend(trees.pages);
        let bad = |page_id, reason: &str| {
            Err(StoreError::CorruptPage {
                page_id,
                reason: reason.into(),
            })
        };
        let (free_pages_snapshot, end) = shared
            .page_pool
            .read_locked(|pool| (pool.free_pages.to_vec(), pool.next_page_id));
        let mut free = HashSet::new();
        for &pid in free_pages_snapshot.iter().chain(&ws.freed_meta) {
            if live.contains(&pid) {
                return bad(pid, "a page in use is on the free list");
            }
            if !free.insert(pid) {
                return bad(pid, "a page is on the free list twice");
            }
        }
        let mut audit = PageAudit {
            live: live.len(),
            free: free.len(),
            ..PageAudit::default()
        };
        if let Some(&pid) = live.union(&free).find(|&&p| p >= end) {
            return bad(pid, "a page in use was never allocated");
        }
        for pid in (FIRST_DATA_PAGE..end).filter(|p| !live.contains(p) && !free.contains(p)) {
            match cache.get(io, pid) {
                Ok(p) if p.kind() == PageKind::Meta => audit.old_metadata += 1,
                _ => audit.leaked.push(pid),
            }
        }
        Ok(audit)
    }

    /// Current relaxed moving average of data-page `pread` latency in nanoseconds (`0` if no
    /// cold page has been read yet).
    pub fn page_read_ewma_ns(&self) -> u64 {
        self.shared.cache.page_read_ewma_ns()
    }

    pub fn stats(&self) -> StoreStats {
        // One lock at a time, held only to copy a few numbers: polling must not slow down writers.
        let (checkpoint_generation, wal_bytes, wal_lsn, freed_meta_len) = {
            let ws = self.shared.write_state.lock();
            (
                ws.superblock.generation,
                ws.wal.write_offset(),
                ws.wal.current_lsn(),
                ws.freed_meta.len(),
            )
        };
        let (next_page_id, free_pages) = self
            .shared
            .page_pool
            .read_locked(|pool| (pool.next_page_id, pool.free_pages.len() + freed_meta_len));
        let (branches, snapshots, commits, history_floor_ms) = {
            let dag = self.shared.dag.read();
            (
                dag.branches.len(),
                dag.snapshots.len(),
                dag.commit_count(),
                dag.history_floor_ms,
            )
        };
        let history_policy = self.history_policy();
        let (cache_hits, cache_misses, cached_pages) = self.shared.cache.stats();
        StoreStats {
            branches,
            snapshots,
            commits,
            next_page_id,
            free_pages,
            dirty_pages: self.shared.cache.dirty_count(),
            cache_hits,
            cache_misses,
            cached_pages,
            wal_bytes,
            wal_lsn,
            checkpoint_generation,
            history_floor_ms,
            history_policy,
            online_checkpoints: self.shared.online_checkpoints.load(Ordering::Relaxed),
        }
    }
}

/// Compute the exclusive upper bound for a prefix scan.
pub fn next_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    for i in (0..end.len()).rev() {
        if end[i] < 0xFF {
            end[i] += 1;
            end.truncate(i + 1);
            return Some(end);
        }
    }
    None
}

#[cfg(test)]
mod vacuum_skip_tests {
    use super::*;
    use crate::dag::{RetentionTier, TieredRetention};
    use crate::io::SimIo;

    struct MutableClock(AtomicU64);

    impl MutableClock {
        fn new(ms: u64) -> Self {
            Self(AtomicU64::new(ms))
        }
        fn set(&self, ms: u64) {
            self.0.store(ms, Ordering::SeqCst);
        }
        fn advance(&self, delta: u64) {
            self.0.fetch_add(delta, Ordering::SeqCst);
        }
    }

    impl Clock for MutableClock {
        fn now_ms(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn open_store(
        data: Arc<SimIo>,
        wal: Arc<SimIo>,
        clock: Arc<MutableClock>,
        policy: HistoryPolicy,
    ) -> KvistStore {
        let cfg = StoreConfig {
            cache_pages: Some(512),
            sync_wal_on_commit: false,
            auto_checkpoint_wal_bytes: 0,
            background_checkpoints: false,
            online_checkpoint: OnlineCheckpoint::EARLY,
            max_replay_steps: 100,
            history_retention: None,
            history_policy: Some(policy),
            max_branch_bytes: None,
            ..StoreConfig::default()
        };
        KvistStore::open_with_io(data, wal, clock, cfg).unwrap()
    }

    /// Returns `true` if `store.vacuum()` took the fast-skip path (verified by holding `dag.read()`
    /// across the call if `expect_skip`, or checking whether `gc.pruned.lsn` moved to current LSN).
    fn last_pruned_lsn(store: &KvistStore) -> Option<u64> {
        store.shared.gc_lock.read().pruned.as_ref().map(|p| p.lsn)
    }

    fn current_lsn(store: &KvistStore) -> u64 {
        store.shared.write_state.lock().wal.current_lsn()
    }

    #[test]
    fn vacuum_fast_skip_avoids_dag_write_after_commits_and_invalidates_conservatively() {
        const SEC: u64 = 1_000;
        const MIN: u64 = 60 * SEC;
        const HOUR: u64 = 60 * MIN;

        let policies = [
            HistoryPolicy::KeepAll,
            HistoryPolicy::Window(Duration::from_secs(24 * 3600)),
            HistoryPolicy::Tiered(TieredRetention::default_pitr()),
        ];

        for policy in policies {
            let data = Arc::new(SimIo::new());
            let wal = Arc::new(SimIo::new());
            let clock = Arc::new(MutableClock::new(10 * 24 * HOUR));
            let store = open_store(data.clone(), wal.clone(), clock.clone(), policy.clone());

            store.put("main", "k", "v0").unwrap();
            // First vacuum after open always runs a full walk.
            store.vacuum().unwrap();
            let lsn_after_first = last_pruned_lsn(&store).unwrap();
            assert_eq!(lsn_after_first, current_lsn(&store));

            // Add monotonic commits within full_window / retention window.
            for i in 1..=20u32 {
                clock.advance(SEC);
                store.put("main", "k", format!("v{i}")).unwrap();
            }
            assert!(current_lsn(&store) > lsn_after_first);

            // Hold `dag.read()` on this thread while calling `vacuum()`: if `vacuum()` tried to
            // acquire `dag.write()`, this would deadlock. Returning cleanly proves zero `dag.write()`.
            {
                let _dag_reader = store.shared.dag.read();
                let rep = store.vacuum().unwrap();
                assert_eq!(rep.commits_removed, 0);
            }
            // Fast skip did NOT run a full prune, so `gc.pruned.lsn` stayed at `lsn_after_first`.
            assert_eq!(last_pruned_lsn(&store), Some(lsn_after_first), "{policy:?}");

            // Helper: verify the next vacuum does a full walk (updates `last_pruned_lsn`).
            let assert_full_walk = |s: &KvistStore, why: &str| {
                let before = last_pruned_lsn(s);
                s.vacuum().unwrap();
                let after = last_pruned_lsn(s);
                assert_eq!(
                    after,
                    Some(current_lsn(s)),
                    "{policy:?}: expected full walk after {why} (before={before:?})"
                );
            };

            // 1. CreateBranch invalidates skip.
            clock.advance(SEC);
            store.create_branch("dev", "main").unwrap();
            assert_full_walk(&store, "CreateBranch");

            // 2. CreateSnapshot invalidates skip.
            clock.advance(SEC);
            store.create_snapshot("s1", "main").unwrap();
            assert_full_walk(&store, "CreateSnapshot");

            // 3. MergeBranch invalidates skip.
            clock.advance(SEC);
            store.put("dev", "k_dev", "1").unwrap();
            clock.advance(SEC);
            store
                .merge_branch("dev", "main", MergeStrategy::SourceWins)
                .unwrap();
            assert_full_walk(&store, "MergeBranch");

            // 4. CommitMergeBatch invalidates skip.
            clock.advance(SEC);
            store.put("dev", "k_dev2", "2").unwrap();
            let dev_head = store.branch_head("dev").unwrap();
            let mut wb = WriteBatch::new("main").with_second_parent(dev_head);
            wb.put("k_merge", "m");
            clock.advance(SEC);
            store.commit(wb).unwrap();
            assert_full_walk(&store, "CommitMergeBatch");

            // 5. ResetBranch invalidates skip.
            let old_head = store.branch_head("main").unwrap();
            clock.advance(SEC);
            store.put("main", "k", "after").unwrap();
            clock.advance(SEC);
            store.reset_branch("main", old_head).unwrap();
            assert_full_walk(&store, "ResetBranch");

            // 6. RestoreSnapshot invalidates skip.
            clock.advance(SEC);
            store.restore_snapshot("s1", "main").unwrap();
            assert_full_walk(&store, "RestoreSnapshot");

            // 7. RestoreCommit (restore_branch_at_time) invalidates skip.
            let restore_ts = clock.now_ms();
            clock.advance(SEC);
            store.put("main", "k", "before_pitr").unwrap();
            clock.advance(SEC);
            store
                .restore_branch_at_time("main", None, "main", restore_ts)
                .unwrap();
            assert_full_walk(&store, "RestoreCommit");

            // 8. PublishBranchRoot invalidates skip.
            clock.advance(SEC);
            store
                .publish_branch_root("dev", None, "main", false, false, "publish")
                .unwrap();
            assert_full_walk(&store, "PublishBranchRoot");

            // 9. DeleteSnapshot invalidates skip.
            clock.advance(SEC);
            store.delete_snapshot("s1").unwrap();
            assert_full_walk(&store, "DeleteSnapshot");

            // 10. DeleteBranch invalidates skip.
            clock.advance(SEC);
            store.delete_branch("dev").unwrap();
            assert_full_walk(&store, "DeleteBranch");

            // 11. Released pin that was active during a prune invalidates skip and reclaims it.
            clock.advance(SEC);
            store.create_branch("pinned_br", "main").unwrap();
            clock.advance(SEC);
            store.put("pinned_br", "k_pin", "v").unwrap();
            let pin = store.read_branch("pinned_br").unwrap();
            clock.advance(SEC);
            store.delete_branch("pinned_br").unwrap();
            assert_full_walk(&store, "DeleteBranch with active pin");
            drop(pin);
            clock.advance(SEC);
            store.put("main", "k", "after_unpin").unwrap();
            assert_full_walk(&store, "released pin");

            // 12. Backwards clock before vacuum invalidates skip (for Window / Tiered).
            if !matches!(policy, HistoryPolicy::KeepAll) {
                clock.advance(10 * SEC);
                store.put("main", "k", "fwd").unwrap();
                store.vacuum().unwrap();
                let back = clock.now_ms() - 5 * SEC;
                clock.set(back);
                store.put("main", "k", "back_commit").unwrap();
                assert_full_walk(&store, "backwards clock");
                clock.advance(10 * SEC);
                store.vacuum().unwrap();
            }

            // 13. Policy change invalidates skip.
            store.set_history_policy(HistoryPolicy::Window(Duration::from_secs(1)));
            store.put("main", "k", "pol").unwrap();
            assert_full_walk(&store, "policy change");
            store.set_history_policy(policy.clone());
            store.vacuum().unwrap();

            // 14. Reopen resets in-memory GcState -> full walk.
            drop(store);
            let reopened = open_store(data, wal, clock, policy.clone());
            assert!(last_pruned_lsn(&reopened).is_none());
            reopened.vacuum().unwrap();
            assert_eq!(last_pruned_lsn(&reopened), Some(current_lsn(&reopened)));
        }
    }

    #[test]
    fn vacuum_fast_skip_wakes_at_expiry_and_on_stale_branch_head() {
        const SEC: u64 = 1_000;
        const MIN: u64 = 60 * SEC;

        let data = Arc::new(SimIo::new());
        let wal = Arc::new(SimIo::new());
        let clock = Arc::new(MutableClock::new(100 * MIN));
        let policy = HistoryPolicy::Tiered(TieredRetention {
            full_window: Duration::from_millis(5 * MIN),
            tiers: vec![RetentionTier {
                max_age: Duration::from_millis(60 * MIN),
                interval: Duration::from_millis(MIN),
            }],
            preserve_ddl: true,
        });
        let store = open_store(data, wal, clock.clone(), policy);

        // Seed 10 commits inside minute 0.
        for i in 0..10u32 {
            clock.advance(2 * SEC);
            store.put("main", "k", format!("v{i}")).unwrap();
        }
        store.vacuum().unwrap();
        let lsn0 = last_pruned_lsn(&store).unwrap();

        // Commits at t = 2m: still inside 5m full_window -> MUST skip without dag.write().
        clock.advance(2 * MIN);
        store.put("main", "k", "m2").unwrap();
        {
            let _r = store.shared.dag.read();
            assert_eq!(store.vacuum().unwrap().commits_removed, 0);
        }
        assert_eq!(last_pruned_lsn(&store), Some(lsn0));

        // Advance past 5m full_window: first burst enters 1m tier -> MUST wake up and thin!
        clock.advance(4 * MIN);
        store.put("main", "k", "m6").unwrap();
        let rep = store.vacuum().unwrap();
        assert!(
            rep.commits_removed >= 8,
            "expected thinning after 5m: {rep:?}"
        );
        assert_eq!(last_pruned_lsn(&store), Some(current_lsn(&store)));
    }

    #[test]
    fn vacuum_fast_skip_randomized_verified_against_full_prune() {
        use rand::{Rng, SeedableRng, rngs::StdRng};

        for seed in 0..25u64 {
            let mut rng = StdRng::seed_from_u64(seed ^ 0x51C1_F00D);
            let data = Arc::new(SimIo::new());
            let wal = Arc::new(SimIo::new());
            let clock = Arc::new(MutableClock::new(10_000_000));
            let policy = match seed % 3 {
                0 => HistoryPolicy::KeepAll,
                1 => HistoryPolicy::Window(Duration::from_millis(200)),
                _ => HistoryPolicy::Tiered(TieredRetention {
                    full_window: Duration::from_millis(60),
                    tiers: vec![
                        RetentionTier {
                            max_age: Duration::from_millis(200),
                            interval: Duration::from_millis(30),
                        },
                        RetentionTier {
                            max_age: Duration::from_millis(500),
                            interval: Duration::from_millis(80),
                        },
                    ],
                    preserve_ddl: seed % 2 == 0,
                }),
            };
            let store = open_store(data, wal, clock.clone(), policy);
            let mut branches = vec!["main".to_string()];
            let mut snaps = Vec::new();
            let mut pins = Vec::new();
            let mut bseq = 0u32;
            let mut sseq = 0u32;

            for step in 0..120u32 {
                // Mix small forward steps, jumps, and occasional backwards clock steps.
                match rng.random_range(0..20) {
                    0 => {
                        let back = clock.now_ms().saturating_sub(rng.random_range(1..25));
                        clock.set(back);
                    }
                    1..3 => clock.advance(rng.random_range(40..120)),
                    _ => clock.advance(rng.random_range(1..12)),
                }

                let b = branches[rng.random_range(0..branches.len())].clone();
                match rng.random_range(0..100) {
                    0..55 => {
                        let key = format!("k{}", rng.random_range(0..20));
                        let msg = if rng.random_bool(0.05) {
                            "CREATE TABLE t"
                        } else {
                            ""
                        };
                        let mut wb = WriteBatch::new(&b).with_message(msg);
                        wb.put(key, format!("v{step}"));
                        store.commit(wb).unwrap();
                    }
                    55..62 if branches.len() < 6 => {
                        bseq += 1;
                        let nb = format!("b{bseq}");
                        store.create_branch(&nb, &b).unwrap();
                        branches.push(nb);
                    }
                    62..67 if branches.len() > 1 => {
                        let idx = rng.random_range(1..branches.len());
                        let vic = branches.remove(idx);
                        store.delete_branch(&vic).unwrap();
                    }
                    67..71 if snaps.len() < 4 => {
                        sseq += 1;
                        let ns = format!("s{sseq}");
                        store.create_snapshot(&ns, &b).unwrap();
                        snaps.push(ns);
                    }
                    71..74 if !snaps.is_empty() => {
                        let idx = rng.random_range(0..snaps.len());
                        let s = snaps.remove(idx);
                        store.delete_snapshot(&s).unwrap();
                    }
                    74..77 if !snaps.is_empty() => {
                        let s = &snaps[rng.random_range(0..snaps.len())];
                        let _ = store.restore_snapshot(s, &b);
                    }
                    77..80 if pins.len() < 3 => {
                        pins.push(store.read_branch(&b).unwrap());
                    }
                    80..83 if !pins.is_empty() => {
                        let idx = rng.random_range(0..pins.len());
                        pins.remove(idx);
                    }
                    83..86 if branches.len() >= 2 => {
                        let other = &branches[rng.random_range(0..branches.len())];
                        if other != &b {
                            let _ = store.merge_branch(other, &b, MergeStrategy::SourceWins);
                        }
                    }
                    _ => {
                        // Every skip is verified by `assert_skip_drops_nothing` in debug/test!
                        store.vacuum().unwrap();
                    }
                }
            }
            drop(pins);
            store.vacuum().unwrap();
            assert_eq!(store.audit().unwrap().leaked, [], "seed={seed}");
        }
    }

    #[test]
    fn vacuum_fast_skip_ignores_transient_live_reader_pins() {
        const SEC: u64 = 1_000;
        const HOUR: u64 = 3600 * SEC;

        let policies = [
            HistoryPolicy::KeepAll,
            HistoryPolicy::Window(Duration::from_secs(24 * 3600)),
            HistoryPolicy::Tiered(TieredRetention::default_pitr()),
        ];

        for policy in policies {
            let data = Arc::new(SimIo::new());
            let wal = Arc::new(SimIo::new());
            let clock = Arc::new(MutableClock::new(10 * 24 * HOUR));
            let store = open_store(data, wal, clock.clone(), policy.clone());

            store.put("main", "k", "v0").unwrap();
            let snap_old = store.read_branch("main").unwrap();
            for i in 1..=5u32 {
                clock.advance(SEC);
                store.put("main", "k", format!("v{i}")).unwrap();
            }
            let snap_head = store.read_branch("main").unwrap();

            // Cold vacuum runs while both live readers are active. Neither commit depends on the
            // pin to survive, so `Pruned::pinned` must stay empty.
            store.vacuum().unwrap();
            let lsn_after_cold = last_pruned_lsn(&store).unwrap();
            assert!(
                store
                    .shared
                    .gc_lock
                    .read()
                    .pruned
                    .as_ref()
                    .unwrap()
                    .pinned
                    .is_empty(),
                "{policy:?}: live in-window pins should not populate Pruned::pinned"
            );

            // Both transient readers finish and new commits land.
            drop(snap_old);
            drop(snap_head);
            for i in 6..=10u32 {
                clock.advance(SEC);
                store.put("main", "k", format!("v{i}")).unwrap();
            }

            // Next vacuum MUST skip without taking `dag.write()`.
            {
                let _dag_reader = store.shared.dag.read();
                let rep = store.vacuum().unwrap();
                assert_eq!(rep.commits_removed, 0);
            }
            assert_eq!(
                last_pruned_lsn(&store),
                Some(lsn_after_cold),
                "{policy:?}: releasing transient live pins must not defeat skip"
            );
        }
    }

    #[test]
    fn vacuum_fast_skip_samples_clock_after_waiting_for_checkpoint_lock() {
        const SEC: u64 = 1_000;
        const HOUR: u64 = 3600 * SEC;

        let data = Arc::new(SimIo::new());
        let wal = Arc::new(SimIo::new());
        let clock = Arc::new(MutableClock::new(10 * 24 * HOUR));
        let store = open_store(
            data,
            wal,
            clock.clone(),
            HistoryPolicy::Tiered(TieredRetention::default_pitr()),
        );

        store.put("main", "k", "v0").unwrap();
        store.vacuum().unwrap();
        let lsn_after_cold = last_pruned_lsn(&store).unwrap();

        // Hold `checkpoint_lock` so a concurrent `vacuum()` blocks before `write_state`.
        let ckpt_guard = store.shared.checkpoint_lock.lock();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        std::thread::scope(|s| {
            let store_ref = &store;
            let handle = s.spawn(move || {
                let _ = entered_tx.send(());
                store_ref.vacuum().unwrap()
            });
            entered_rx.recv().unwrap();
            // Advance clock and commit while `vacuum()` is already inside `collect_garbage`
            // waiting on `checkpoint_lock`.
            std::thread::sleep(Duration::from_millis(10));
            clock.advance(5 * SEC);
            store.put("main", "k", "v_during_wait").unwrap();
            drop(ckpt_guard);
            let rep = handle.join().unwrap();
            assert_eq!(rep.commits_removed, 0);
        });
        assert_eq!(
            last_pruned_lsn(&store),
            Some(lsn_after_cold),
            "commits arriving while vacuum waited on checkpoint_lock must not defeat skip"
        );
    }
}

#[cfg(test)]
mod offlock_prune_tests {
    use super::*;
    use crate::dag::{RetentionTier, TieredRetention};
    use crate::io::SimIo;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    struct MutableClock(AtomicU64);

    impl MutableClock {
        fn new(ms: u64) -> Self {
            Self(AtomicU64::new(ms))
        }
        fn advance(&self, delta: u64) {
            self.0.fetch_add(delta, Ordering::SeqCst);
        }
    }

    impl Clock for MutableClock {
        fn now_ms(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    struct PowerCutIo {
        disk: Arc<SimIo>,
        left: Arc<AtomicUsize>,
    }

    impl PowerCutIo {
        fn step(&self) -> Result<()> {
            let dec = |n: usize| n.checked_sub(1);
            match self
                .left
                .try_update(Ordering::SeqCst, Ordering::SeqCst, dec)
            {
                Ok(_) => Ok(()),
                Err(_) => Err(std::io::Error::other("power cut").into()),
            }
        }
    }

    impl StorageIo for PowerCutIo {
        fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
            self.disk.read_at(o, b)
        }
        fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
            let res = self.step();
            if res.is_ok() || (!b.is_empty() && self.left.load(Ordering::SeqCst) == 0) {
                self.disk.write_at(o, b)?;
            }
            res
        }
        fn sync(&self) -> Result<()> {
            self.step()?;
            self.disk.sync()
        }
        fn len(&self) -> Result<u64> {
            self.disk.len()
        }
        fn truncate(&self, len: u64) -> Result<()> {
            self.step()?;
            self.disk.truncate(len)
        }
    }

    fn open_store(
        data: Arc<dyn StorageIo>,
        wal: Arc<dyn StorageIo>,
        clock: Arc<MutableClock>,
        policy: HistoryPolicy,
    ) -> KvistStore {
        let cfg = StoreConfig {
            cache_pages: Some(256),
            sync_wal_on_commit: false,
            auto_checkpoint_wal_bytes: 0,
            background_checkpoints: false,
            online_checkpoint: OnlineCheckpoint::EARLY,
            max_replay_steps: 100,
            history_retention: None,
            history_policy: Some(policy),
            max_branch_bytes: None,
            ..StoreConfig::default()
        };
        KvistStore::open_with_io(data, wal, clock, cfg).unwrap()
    }

    #[test]
    fn operations_between_chunks_see_exact_post_prune_state() {
        for is_tiered in [false, true] {
            let data = Arc::new(SimIo::new());
            let wal = Arc::new(SimIo::new());
            let clock = Arc::new(MutableClock::new(100_000));
            let policy = if is_tiered {
                HistoryPolicy::Tiered(TieredRetention {
                    full_window: Duration::from_millis(50),
                    tiers: vec![RetentionTier {
                        max_age: Duration::from_millis(200),
                        interval: Duration::from_millis(40),
                    }],
                    preserve_ddl: true,
                })
            } else {
                HistoryPolicy::Window(Duration::from_millis(100))
            };
            let store = open_store(data, wal, clock.clone(), policy);

            // Seed 24 commits spaced 10 ms apart so chunk size 4 produces several chunks.
            let mut commit_ids = Vec::new();
            let mut commit_times = Vec::new();
            for i in 0..24u32 {
                clock.advance(10);
                let cid = store
                    .put("main", format!("k{}", i % 5), format!("v{i}"))
                    .unwrap();
                commit_ids.push(cid);
                commit_times.push(clock.now_ms());
                if i == 10 {
                    store.create_branch("feat", "main").unwrap();
                    store.put("feat", "f", "feat_val").unwrap();
                }
                if i == 16 {
                    store.create_snapshot("keep_snap", "main").unwrap();
                }
            }
            // Add a recent restore so `undone` is exercised too.
            let restore_target_ts = commit_times[20];
            clock.advance(10);
            store
                .restore_branch_at_time("main", None, "main", restore_target_ts)
                .unwrap();

            // Advance clock so early commits (0..10) expire beyond `max_age` / `window`.
            clock.advance(250);
            let recent_surviving_ts = clock.now_ms();
            let recent_cid = store.put("main", "recent", "ok").unwrap();
            let dropped_cid = commit_ids[2];
            let dropped_ts = commit_times[2];
            let expected_lca = store.merge_base("main", "feat").unwrap();

            let chunks_seen = Arc::new(AtomicUsize::new(0));
            let mid_as_of_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
            let mid_recent_parent: Arc<Mutex<Option<Option<CommitId>>>> =
                Arc::new(Mutex::new(None));

            {
                let s = store.clone();
                let chunks_seen = Arc::clone(&chunks_seen);
                let mid_as_of_err = Arc::clone(&mid_as_of_err);
                let mid_recent_parent = Arc::clone(&mid_recent_parent);
                *store.shared.prune_chunk_hook.lock() = Some(Arc::new(move |idx| {
                    chunks_seen.fetch_add(1, Ordering::SeqCst);
                    if idx == 1 {
                        // Between two chunks (`pending_prune` is active!):
                        // 1. Doomed commit is treated as gone everywhere.
                        assert!(matches!(
                            s.read_commit(dropped_cid),
                            Err(StoreError::CommitNotFound(_))
                        ));
                        assert!(matches!(
                            s.create_branch_at_commit("bad_br", dropped_cid, recent_surviving_ts),
                            Err(StoreError::CommitNotFound(_))
                        ));
                        assert!(matches!(
                            s.reset_branch("feat", dropped_cid),
                            Err(StoreError::CommitNotFound(_))
                        ));
                        assert!(matches!(
                            s.commit_node(dropped_cid),
                            Err(StoreError::CommitNotFound(_))
                        ));
                        assert_eq!(s.commit_timestamp_ms(dropped_cid), None);
                        assert!(!s.branch_contains_commit("main", dropped_cid).unwrap());

                        // 2. Time travel & restore to dropped time fail with `HistoryPruned`.
                        let err = s
                            .read_branch_as_of("main", dropped_ts)
                            .err()
                            .expect("dropped time must fail between chunks");
                        assert!(
                            matches!(err, StoreError::HistoryPruned { .. }),
                            "unexpected error: {err:?}"
                        );
                        *mid_as_of_err.lock() = Some(format!("{err:?}"));
                        assert!(matches!(
                            s.restore_branch_at_time("feat", None, "main", dropped_ts),
                            Err(StoreError::HistoryPruned { .. })
                        ));

                        // 3. Surviving reads, rewired parent, and merge_base match post-prune.
                        assert_eq!(
                            s.read_branch_as_of("main", recent_surviving_ts)
                                .unwrap()
                                .commit_id(),
                            recent_cid
                        );
                        let node = s.commit_node(recent_cid).unwrap();
                        *mid_recent_parent.lock() = Some(node.parent);
                        assert_eq!(s.merge_base("main", "feat").unwrap(), expected_lca);

                        // 4. Live writes, branch creation, snapshot, restore, and merge succeed
                        //    between chunks!
                        s.put("main", "during_chunk", "yes").unwrap();
                        s.create_branch("mid_br", "main").unwrap();
                        s.create_snapshot("mid_snap", "main").unwrap();
                        s.merge_branch("feat", "main", MergeStrategy::SourceWins)
                            .unwrap();
                        s.restore_branch_at_time("mid_br", None, "main", recent_surviving_ts)
                            .unwrap();
                    }
                }));
            }

            let rep = store.vacuum().unwrap();
            *store.shared.prune_chunk_hook.lock() = None;
            assert!(
                chunks_seen.load(Ordering::SeqCst) >= 2,
                "expected multiple apply chunks (is_tiered={is_tiered})"
            );
            assert!(rep.commits_removed >= 8, "{rep:?}");

            // Time travel to dropped time AFTER vacuum gives the exact same error as mid-apply.
            let after_err = store
                .read_branch_as_of("main", dropped_ts)
                .err()
                .expect("dropped time must fail after vacuum");
            assert_eq!(
                Some(format!("{after_err:?}")),
                *mid_as_of_err.lock(),
                "mid-chunk HistoryPruned error must match post-prune error"
            );
            assert_eq!(
                Some(store.commit_node(recent_cid).unwrap().parent),
                *mid_recent_parent.lock(),
                "mid-chunk rewired parent must match post-prune parent"
            );

            // All mid-chunk writes survived cleanly and audit has 0 leaks.
            assert_eq!(
                store.get("main", b"during_chunk").unwrap().as_deref(),
                Some(b"yes".as_slice())
            );
            assert_eq!(
                store.get("main", b"f").unwrap().as_deref(),
                Some(b"feat_val".as_slice())
            );
            assert_eq!(
                store.get("mid_br", b"recent").unwrap().as_deref(),
                Some(b"ok".as_slice())
            );
            assert!(store.read_snapshot("mid_snap").is_ok());
            assert_eq!(store.audit().unwrap().leaked, []);

            // Follow-up vacuum also runs cleanly.
            store.delete_branch("mid_br").unwrap();
            store.vacuum().unwrap();
            assert_eq!(store.audit().unwrap().leaked, []);
        }
    }

    #[test]
    fn crash_after_every_chunk_and_post_apply_checkpoint_recovers_cleanly() {
        // Part A: simulated crash after every apply chunk, with WAL ops written between chunks!
        let mut total_chunks = 0usize;
        for crash_chunk in 0.. {
            let data = Arc::new(SimIo::new());
            let wal = Arc::new(SimIo::new());
            let clock = Arc::new(MutableClock::new(100_000));
            let policy = HistoryPolicy::Window(Duration::from_millis(60));
            let store = open_store(data.clone(), wal.clone(), clock.clone(), policy.clone());

            for i in 0..20u32 {
                clock.advance(10);
                store
                    .put("main", format!("k{}", i % 6), format!("v{i}"))
                    .unwrap();
                if i == 8 {
                    store.create_branch("dev", "main").unwrap();
                    store.put("dev", "dev_k", "dev_v").unwrap();
                }
            }
            store.checkpoint().unwrap();
            clock.advance(200);
            store.put("main", "fresh", "1").unwrap();
            let lca_before = store.merge_base("main", "dev").unwrap();

            let hit = Arc::new(AtomicBool::new(false));
            let crashed_data = Arc::new(Mutex::new(None::<(Vec<u8>, Vec<u8>)>));
            {
                let s = store.clone();
                let data_c = Arc::clone(&data);
                let wal_c = Arc::clone(&wal);
                let hit = Arc::clone(&hit);
                let crashed_data = Arc::clone(&crashed_data);
                *store.shared.prune_chunk_hook.lock() = Some(Arc::new(move |idx| {
                    if idx == crash_chunk {
                        hit.store(true, Ordering::SeqCst);
                        // Commit new ops to WAL between chunks!
                        s.put("main", "between", format!("c{idx}")).unwrap();
                        s.create_branch("br_mid", "main").unwrap();
                        s.merge_branch("dev", "main", MergeStrategy::SourceWins)
                            .unwrap();
                        s.wait_durable().unwrap();
                        // Snapshot durable disk+WAL image right here (simulated power cut).
                        let mut rng = StdRng::seed_from_u64(crash_chunk as u64 + 77);
                        let d_clone = Arc::new(SimIo::with_contents({
                            let mut b = vec![0u8; data_c.len().unwrap() as usize];
                            data_c.read_at(0, &mut b).unwrap();
                            b
                        }));
                        let w_clone = Arc::new(SimIo::with_contents({
                            let mut b = vec![0u8; wal_c.len().unwrap() as usize];
                            wal_c.read_at(0, &mut b).unwrap();
                            b
                        }));
                        d_clone.simulate_crash(&mut rng);
                        w_clone.simulate_crash(&mut rng);
                        let mut db = vec![0u8; d_clone.len().unwrap() as usize];
                        d_clone.read_at(0, &mut db).unwrap();
                        let mut wb = vec![0u8; w_clone.len().unwrap() as usize];
                        w_clone.read_at(0, &mut wb).unwrap();
                        *crashed_data.lock() = Some((db, wb));
                    }
                }));
            }

            store.vacuum().unwrap();
            *store.shared.prune_chunk_hook.lock() = None;
            if !hit.load(Ordering::SeqCst) {
                break;
            }
            total_chunks += 1;

            let (db, wb) = crashed_data.lock().take().unwrap();
            let rec = open_store(
                Arc::new(SimIo::with_contents(db)),
                Arc::new(SimIo::with_contents(wb)),
                clock.clone(),
                policy,
            );
            assert_eq!(
                rec.get("main", b"between").unwrap().unwrap(),
                format!("c{crash_chunk}").into_bytes()
            );
            assert_eq!(rec.get("main", b"dev_k").unwrap().unwrap(), b"dev_v");
            assert_eq!(rec.get("br_mid", b"fresh").unwrap().unwrap(), b"1");
            assert_eq!(rec.merge_base("br_mid", "dev").unwrap(), lca_before);
            assert_eq!(rec.audit().unwrap().leaked, []);
            rec.vacuum().unwrap();
            assert_eq!(rec.audit().unwrap().leaked, []);
        }
        assert!(
            total_chunks >= 3,
            "expected >=3 chunks tested, got {total_chunks}"
        );

        // Part B: power cut at every disk write/sync of the post-apply checkpoints.
        let mut ckpt_cuts = 0usize;
        for cut_after in 0.. {
            let data = Arc::new(SimIo::new());
            let wal = Arc::new(SimIo::new());
            let left = Arc::new(AtomicUsize::new(usize::MAX));
            let clock = Arc::new(MutableClock::new(100_000));
            let policy = HistoryPolicy::Window(Duration::from_millis(50));
            let store = open_store(
                Arc::new(PowerCutIo {
                    disk: Arc::clone(&data),
                    left: Arc::clone(&left),
                }),
                Arc::new(PowerCutIo {
                    disk: Arc::clone(&wal),
                    left: Arc::clone(&left),
                }),
                clock.clone(),
                policy.clone(),
            );
            for i in 0..18u32 {
                clock.advance(10);
                store
                    .put("main", format!("k{}", i % 5), format!("v{i}"))
                    .unwrap();
            }
            store.create_snapshot("s0", "main").unwrap();
            store.checkpoint().unwrap();
            clock.advance(200);
            store.put("main", "last", "ok").unwrap();
            store.wait_durable().unwrap();

            left.store(cut_after, Ordering::SeqCst);
            let done = store.vacuum().is_ok();
            drop(store);
            let mut rng = StdRng::seed_from_u64(cut_after as u64 * 17 + 3);
            data.simulate_crash(&mut rng);
            wal.simulate_crash(&mut rng);

            let rec = open_store(data, wal, clock, policy);
            assert_eq!(rec.get("main", b"last").unwrap().unwrap(), b"ok");
            assert!(rec.read_snapshot("s0").is_ok());
            rec.audit().unwrap();
            rec.vacuum().unwrap();
            assert_eq!(rec.audit().unwrap().leaked, []);
            ckpt_cuts = cut_after;
            if done {
                break;
            }
        }
        assert!(
            ckpt_cuts >= 6,
            "expected >=6 checkpoint cuts, got {ckpt_cuts}"
        );
    }

    #[test]
    fn preview_branch_creation_during_planning_succeeds_without_retry() {
        let data = Arc::new(SimIo::new());
        let wal = Arc::new(SimIo::new());
        let clock = Arc::new(MutableClock::new(100_000));
        let policy = HistoryPolicy::Window(Duration::from_millis(50));
        let store = open_store(data, wal, clock.clone(), policy);

        for i in 0..20u32 {
            clock.advance(10);
            store.put("main", "k", format!("v{i}")).unwrap();
        }
        clock.advance(200);
        store.put("main", "k", "latest").unwrap();

        let attempts = Arc::new(AtomicUsize::new(0));
        {
            let s = store.clone();
            let attempts = Arc::clone(&attempts);
            *store.shared.prune_after_plan_hook.lock() = Some(Arc::new(move |attempt| {
                attempts.fetch_add(1, Ordering::SeqCst);
                // Create preview branches from `main` AND commit during planning!
                s.create_branch(&format!("preview_{attempt}"), "main")
                    .unwrap();
                s.put("main", "k", format!("during_plan_{attempt}"))
                    .unwrap();
            }));
        }

        let rep = store.vacuum().unwrap();
        *store.shared.prune_after_plan_hook.lock() = None;
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "preview branch from live head must NOT cause plan retry"
        );
        assert!(rep.commits_removed >= 15, "{rep:?}");
        assert_eq!(store.shared.gc_lock.read().aborted_vacuums_total, 0);
        assert_eq!(store.audit().unwrap().leaked, []);
    }

    #[test]
    fn conflicted_plans_defer_for_10_vacuums_then_fallback_succeeds() {
        let data = Arc::new(SimIo::new());
        let wal = Arc::new(SimIo::new());
        let clock = Arc::new(MutableClock::new(100_000));
        let policy = HistoryPolicy::Window(Duration::from_millis(50));
        let store = open_store(data, wal, clock.clone(), policy);

        let mut old_commits = Vec::new();
        for i in 0..20u32 {
            clock.advance(10);
            old_commits.push(store.put("main", "k", format!("v{i}")).unwrap());
        }
        clock.advance(200);
        store.put("main", "k", "latest").unwrap();

        // Each time planning finishes, pin a doomed commit right before Chunk 0 validation so all
        // 3 plan retries conflict and the vacuum defers (up to 10 consecutive vacuums).
        let pinned_in_hook: Arc<Mutex<Vec<ReadSnapshot>>> = Arc::new(Mutex::new(Vec::new()));
        let victim_idx = Arc::new(AtomicUsize::new(0));
        let attempts_total = Arc::new(AtomicUsize::new(0));
        {
            let s = store.clone();
            let pinned_in_hook = Arc::clone(&pinned_in_hook);
            let victim_idx = Arc::clone(&victim_idx);
            let attempts_total = Arc::clone(&attempts_total);
            let victims = old_commits[1..16].to_vec();
            *store.shared.prune_after_plan_hook.lock() = Some(Arc::new(move |_| {
                attempts_total.fetch_add(1, Ordering::SeqCst);
                let i = victim_idx.fetch_add(1, Ordering::SeqCst) % victims.len();
                if let Ok(snap) = s.read_commit(victims[i]) {
                    pinned_in_hook.lock().push(snap);
                }
            }));
        }

        for round in 1..=MAX_CONSECUTIVE_ABORTED_VACUUMS {
            let rep = store.vacuum().unwrap();
            // Drop temporary pins after the deferred vacuum returns so the next vacuum plans
            // against the same droppable commits (and the 11th locked fallback can prune them).
            pinned_in_hook.lock().clear();
            assert_eq!(rep.commits_removed, 0, "round {round} should defer");
            let gc = store.shared.gc_lock.read();
            assert_eq!(gc.consecutive_aborted_vacuums, round);
            assert_eq!(gc.aborted_vacuums_total, u64::from(round));
        }
        assert_eq!(
            attempts_total.load(Ordering::SeqCst),
            MAX_PLAN_RETRIES * MAX_CONSECUTIVE_ABORTED_VACUUMS as usize
        );

        // 11th vacuum takes the locked fallback directly (does NOT call `prune_after_plan_hook`),
        // drops the expired commits, and resets `consecutive_aborted_vacuums` to 0.
        let before_11 = attempts_total.load(Ordering::SeqCst);
        let rep = store.vacuum().unwrap();
        *store.shared.prune_after_plan_hook.lock() = None;
        assert_eq!(
            attempts_total.load(Ordering::SeqCst),
            before_11,
            "11th vacuum should use locked fallback"
        );
        assert!(rep.commits_removed >= 15, "{rep:?}");
        assert_eq!(store.shared.gc_lock.read().consecutive_aborted_vacuums, 0);
        assert_eq!(store.audit().unwrap().leaked, []);
    }
}

#[cfg(test)]
mod online_shrink_tests {
    use super::*;
    use crate::io::{SimClock, SimIo};

    /// Point 2: a tiny free tail (`< 256` pages AND `< 1%` of file) must not trigger an extra
    /// shrink checkpoint, while crossing either threshold shrinks and truncates cleanly.
    #[test]
    fn shrink_threshold_skips_tiny_tail_and_shrinks_once_threshold_crossed() {
        let data = Arc::new(SimIo::new());
        let wal = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(1_000_000));
        let store = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            clock.clone(),
            StoreConfig {
                history_retention: Some(Duration::ZERO),
                auto_checkpoint_wal_bytes: 0,
                ..StoreConfig::default()
            },
        )
        .unwrap();

        // Grow file past ~1,000 pages so a handful of tail pages is both < 256 pages and < 1%.
        let mut big = WriteBatch::new("main");
        for i in 0..270u32 {
            big.put(format!("keep/{i:04}"), vec![1u8; 16_000]);
        }
        store.commit(big).unwrap();
        store.checkpoint().unwrap();
        store.vacuum().unwrap();
        let base_pages = store.stats().next_page_id;
        assert!(
            base_pages >= 1_000,
            "expected >= 1000 pages, got {base_pages}"
        );

        // Allocate 4 tail pages via a failed batch (`4 < 256` and `4 * 100 < base_pages`),
        // checkpoint so they are on disk, then vacuum: shrink must skip the extra checkpoint!
        let mut tiny = WriteBatch::new("main");
        tiny.put("tiny/1", vec![2u8; 12_000]);
        tiny.put(vec![0xFF; 5_000], "too long");
        assert!(store.commit(tiny).is_err());
        store.checkpoint().unwrap();
        let gen_before = store.stats().checkpoint_generation;
        let rep_tiny = store.vacuum().unwrap();
        assert_eq!(
            rep_tiny.pages_truncated, 0,
            "tiny tail should skip extra shrink: {rep_tiny:?}"
        );
        assert_eq!(
            store.stats().checkpoint_generation,
            gen_before,
            "tiny tail must not pay an extra checkpoint"
        );
        assert_eq!(store.audit().unwrap().leaked, []);

        // Now allocate > 300 tail pages (>= 256 = 1 MiB) and vacuum: must shrink and truncate!
        let mut large_tail = WriteBatch::new("main");
        for i in 0..80u32 {
            large_tail.put(format!("drop/{i:04}"), vec![3u8; 16_000]);
        }
        large_tail.put(vec![0xFF; 5_000], "too long");
        assert!(store.commit(large_tail).is_err());
        store.checkpoint().unwrap();
        let rep_big = store.vacuum().unwrap();
        assert!(
            rep_big.pages_truncated >= 256,
            "tail >= 1 MiB must shrink: {rep_big:?}"
        );
        assert!(data.len().unwrap() <= store.stats().next_page_id * PAGE_SIZE as u64);
        assert_eq!(store.audit().unwrap().leaked, []);
    }

    /// Point 3 / Condition 4: concurrent unpinned point reads, pinned snapshots, AS OF reads,
    /// `read_ahead`, and `read_checkpoint` while `vacuum` evicts garbage pages off `write_state`
    /// and immediately reuses them.
    #[test]
    fn point_reads_snapshots_and_read_ahead_during_offlock_garbage_eviction() {
        let data = Arc::new(SimIo::new());
        let wal = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(1_000_000));
        let store = KvistStore::open_with_io(
            data,
            wal,
            clock.clone(),
            StoreConfig {
                cache_pages: Some(128),
                history_retention: Some(Duration::ZERO),
                online_checkpoint: OnlineCheckpoint::EARLY,
                ..StoreConfig::default()
            },
        )
        .unwrap();

        for i in 0..64u32 {
            store
                .put("main", format!("k/{i:03}"), format!("v0/{i:03}"))
                .unwrap();
        }
        store.create_snapshot("pinned_snap", "main").unwrap();

        let stop = AtomicBool::new(false);
        std::thread::scope(|sc| {
            // Writers continuously overwrite keys (generating garbage pages to free and reuse).
            for w in 0..2u32 {
                let (store, stop, clock) = (&store, &stop, &clock);
                sc.spawn(move || {
                    for round in 1..=120u32 {
                        clock.advance(5);
                        let mut wb = WriteBatch::new("main");
                        for i in 0..16u32 {
                            let k = (w * 32 + i) % 64;
                            wb.put(
                                format!("k/{k:03}"),
                                format!("v{round}/{k:03}-{}", "x".repeat(400)),
                            );
                        }
                        store.commit(wb).unwrap();
                    }
                    stop.store(true, Ordering::Relaxed);
                });
            }
            // Unpinned point readers (`get` & `get_with`).
            for r in 0..2u32 {
                let (store, stop) = (&store, &stop);
                sc.spawn(move || {
                    let mut i = r;
                    while !stop.load(Ordering::Relaxed) {
                        let key = format!("k/{:03}", i % 64);
                        let v1 = store.get("main", key.as_bytes()).unwrap().unwrap();
                        assert!(v1.starts_with(b"v"));
                        let ok = store
                            .get_with("main", key.as_bytes(), |b| b.starts_with(b"v"))
                            .unwrap()
                            .unwrap();
                        assert!(ok);
                        i = i.wrapping_add(1);
                    }
                });
            }
            // Pinned readers (`read_branch`, `read_snapshot`, `read_branch_as_of`, `read_ahead`,
            // `read_checkpoint`).
            sc.spawn(|| {
                let keys: Vec<Vec<u8>> = (0..16u32)
                    .map(|i| format!("k/{i:03}").into_bytes())
                    .collect();
                let key_refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
                while !stop.load(Ordering::Relaxed) {
                    let snap = store.read_branch("main").unwrap();
                    let _ahead = snap.read_ahead(key_refs.clone());
                    for k in &keys {
                        assert!(snap.get(k).unwrap().unwrap().starts_with(b"v"));
                    }
                    let saved = store.read_snapshot("pinned_snap").unwrap();
                    assert_eq!(saved.get(b"k/000").unwrap().unwrap(), b"v0/000");
                    let _ = store.read_branch_as_of("main", clock.now_ms());
                    let _ckpt = store.read_checkpoint().unwrap();
                }
            });
            // Repeated vacuums freeing and immediately reusing pages while readers run.
            sc.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    store.vacuum().unwrap();
                }
            });
        });
        store.vacuum().unwrap();
        assert_eq!(store.audit().unwrap().leaked, []);
    }

    /// Condition 5: concurrent `vacuum`, `checkpoint`, `create_branch`/`delete_branch`, commits,
    /// reads, and `drop(store)` must never deadlock.
    #[test]
    fn concurrent_vacuum_checkpoint_branch_delete_and_close_never_deadlock() {
        struct StopOnDrop<'a>(&'a AtomicBool);
        impl Drop for StopOnDrop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            for round in 0..3u32 {
                let data = Arc::new(SimIo::new());
                let wal = Arc::new(SimIo::new());
                let clock = Arc::new(SimClock::new(1_000_000 + u64::from(round) * 10_000));
                let store = KvistStore::open_with_io(
                    data,
                    wal,
                    clock.clone(),
                    StoreConfig {
                        cache_pages: Some(128),
                        history_retention: Some(Duration::ZERO),
                        online_checkpoint: OnlineCheckpoint::EARLY,
                        ..StoreConfig::default()
                    },
                )
                .unwrap();
                for i in 0..25u32 {
                    store
                        .put("main", format!("base/{i}"), vec![1u8; 4_000])
                        .unwrap();
                }
                let stop = AtomicBool::new(false);
                std::thread::scope(|sc| {
                    // Branch create / write / delete loop.
                    sc.spawn(|| {
                        let _guard = StopOnDrop(&stop);
                        for b in 0..20u32 {
                            let name = format!("tmp-{b}");
                            store.create_branch(&name, "main").unwrap();
                            for j in 0..4u32 {
                                clock.advance(5);
                                store
                                    .put(&name, format!("k/{j}"), vec![2u8; 6_000])
                                    .unwrap();
                            }
                            store.delete_branch(&name).unwrap();
                        }
                    });
                    // Concurrent vacuums.
                    sc.spawn(|| {
                        let _guard = StopOnDrop(&stop);
                        while !stop.load(Ordering::Relaxed) {
                            store.vacuum().unwrap();
                        }
                    });
                    // Concurrent checkpoints + checkpoint readers.
                    sc.spawn(|| {
                        let _guard = StopOnDrop(&stop);
                        while !stop.load(Ordering::Relaxed) {
                            store.checkpoint().unwrap();
                            let _ = store.read_checkpoint().unwrap();
                        }
                    });
                    // Concurrent point reads & main commits.
                    sc.spawn(|| {
                        let _guard = StopOnDrop(&stop);
                        let mut i = 0u32;
                        while !stop.load(Ordering::Relaxed) {
                            clock.advance(1);
                            let _ = store.put("main", format!("m/{}", i % 16), vec![3u8; 2_000]);
                            let _ = store.get("main", b"base/0");
                            i = i.wrapping_add(1);
                        }
                    });
                });
                assert_eq!(store.audit().unwrap().leaked, []);
                // Explicit close (`drop(store)`) while background threads shut down.
                drop(store);
            }
            let _ = done_tx.send(());
        });
        match done_rx.recv_timeout(Duration::from_secs(30)) {
            Ok(()) => handle.join().unwrap(),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                if let Err(payload) = handle.join() {
                    std::panic::resume_unwind(payload);
                }
                panic!("worker thread exited without signaling completion");
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("deadlock across vacuum + checkpoint + branch delete + close");
            }
        }
    }

    /// Deterministic regression test: force a commit + vacuum (with zero history retention) right
    /// before `create_branch`, `create_branch_at_time`, and `create_snapshot` acquire `write_state`,
    /// pruning the prior head. All three must resolve the commit under `write_state` instead of
    /// failing with `CommitNotFound`.
    #[test]
    fn create_branch_and_snapshot_survive_commit_and_vacuum_race() {
        let data = Arc::new(SimIo::new());
        let wal = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(1_000_000));
        let store = KvistStore::open_with_io(
            data,
            wal,
            clock.clone(),
            StoreConfig {
                cache_pages: Some(128),
                history_retention: Some(Duration::ZERO),
                ..StoreConfig::default()
            },
        )
        .unwrap();

        let c1 = store.put("main", b"k".to_vec(), b"v1".to_vec()).unwrap();
        store.checkpoint().unwrap();

        // 1. `create_branch`: hook advances `main` to `c2` and vacuums `c1` away before lock.
        {
            let st = store.clone();
            let clk = clock.clone();
            set_before_branch_create_hook(move || {
                clk.advance(10);
                st.put("main", b"k".to_vec(), b"v2".to_vec()).unwrap();
                clk.advance(10);
                st.vacuum().unwrap();
                assert!(
                    matches!(st.read_commit(c1), Err(StoreError::CommitNotFound(_))),
                    "expected c1 ({c1:?}) to be pruned by zero-retention vacuum"
                );
            });
        }
        let b_head = store.create_branch("feat", "main").unwrap();
        assert_eq!(b_head, store.branch_head("main").unwrap());
        assert_eq!(
            store.get("feat", b"k").unwrap().as_deref(),
            Some(&b"v2"[..])
        );
        store.delete_branch("feat").unwrap();

        // 2. `create_snapshot`: hook advances `main` to `c3` and vacuums `c2` away before lock.
        let c2 = store.branch_head("main").unwrap();
        {
            let st = store.clone();
            let clk = clock.clone();
            set_before_branch_create_hook(move || {
                clk.advance(10);
                st.put("main", b"k".to_vec(), b"v3".to_vec()).unwrap();
                clk.advance(10);
                st.vacuum().unwrap();
                assert!(
                    matches!(st.read_commit(c2), Err(StoreError::CommitNotFound(_))),
                    "expected c2 ({c2:?}) to be pruned by zero-retention vacuum"
                );
            });
        }
        let s_cid = store.create_snapshot("snap1", "main").unwrap();
        assert_eq!(s_cid, store.branch_head("main").unwrap());
        assert_eq!(
            store
                .read_snapshot("snap1")
                .unwrap()
                .get(b"k")
                .unwrap()
                .as_deref(),
            Some(&b"v3"[..])
        );
        store.delete_snapshot("snap1").unwrap();

        // 3. `create_branch_at_time`: hook prunes `c3` at `t3`; call resolves under `write_state`
        //    and reports `HistoryPruned` cleanly instead of `CommitNotFound`.
        let t3 = clock.now_ms();
        let c3 = store.branch_head("main").unwrap();
        {
            let st = store.clone();
            let clk = clock.clone();
            set_before_branch_create_hook(move || {
                clk.advance(10);
                st.put("main", b"k".to_vec(), b"v4".to_vec()).unwrap();
                clk.advance(10);
                st.vacuum().unwrap();
                assert!(
                    matches!(st.read_commit(c3), Err(StoreError::CommitNotFound(_))),
                    "expected c3 ({c3:?}) to be pruned by zero-retention vacuum"
                );
            });
        }
        let err = store.create_branch_at_time("pitr", "main", t3).unwrap_err();
        assert!(
            matches!(err, StoreError::HistoryPruned { .. }),
            "expected HistoryPruned after pruned timestamp, got {err:?}"
        );

        // 4. Deleted source branch during race returns `BranchNotFound` cleanly.
        store.create_branch("src", "main").unwrap();
        {
            let st = store.clone();
            set_before_branch_create_hook(move || {
                st.delete_branch("src").unwrap();
            });
        }
        let err = store.create_branch("child", "src").unwrap_err();
        assert!(
            matches!(err, StoreError::BranchNotFound(ref n) if n == "src"),
            "expected BranchNotFound(\"src\"), got {err:?}"
        );
    }
}

#[cfg(test)]
thread_local! {
    static BEFORE_BRANCH_CREATE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn set_before_branch_create_hook(f: impl FnOnce() + 'static) {
    BEFORE_BRANCH_CREATE_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(f)));
}

#[cfg(test)]
fn run_before_branch_create_hook() {
    if let Some(f) = BEFORE_BRANCH_CREATE_HOOK.with(|slot| slot.borrow_mut().take()) {
        f();
    }
}
