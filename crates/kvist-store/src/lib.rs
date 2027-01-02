//! KvistDB Copy-on-Write branching storage engine.
//!
//! Features:
//! - 4KB slotted Copy-on-Write B+Tree with linked overflow pages and 128-bit Merkle-lite subtree hashes
//! - Bounded clock page cache with write-back checkpointing
//! - Sequential checksummed WAL with multi-writer Group Commit
//! - Atomic dual-superblock checkpoints (zero in-place overwrites)
//! - 64-bit Commit / Branch / Snapshot DAG with zero-replay `AS OF` time-travel
//! - O(delta) structural `diff` and 3-way `merge` with conflict detection
//! - Epoch-based free-page reclamation and retention-based history `vacuum()`
//! - Deterministic Simulation Testing (DST) harness for power-cut and torn-write fault injection

pub mod btree;
mod busy_cores;
pub mod cache;
mod checkpoint;
#[cfg(test)]
mod crash_tests;
pub mod dag;
pub mod dst;
pub mod error;
mod flush;
mod gc;
pub mod io;
mod locks;
mod memory;
pub mod page;
pub mod reactive;
mod read_ahead;
pub mod store;
pub mod superblock;
mod table_locks;
pub mod wal;
pub mod worker_guard;
mod writeback;

pub use btree::{
    BTreeCursor, DiffEntry, DiffRange, DiffStats, DiffValue, Difference, MergeConflict,
    SampleRangeStats, Shorten, ValueReader,
};
pub use busy_cores::{busy_cores, scans_parts, with_single_scan_thread};
pub use cache::{Hit, share_part_of_memory};
pub use dag::{
    BranchInfo, CatalogVersion, CommitId, CommitNode, HistoryPolicy, MergeStrategy, RetentionTier,
    SnapshotInfo, TieredRetention, is_ddl_message,
};
pub use error::{Result, StoreError};
pub use flush::{WalFrame, WalTap};
pub use io::{
    Clock, DirLock, OsFileIo, SimClock, SimFaultConfig, SimFaultStats, SimIo, StorageIo,
    SystemClock,
};
pub use locks::{
    AdvisoryKey, BranchLocksSnapshot, HeldAdvisoryLock, HeldRowLock, HeldTableLock, LOCK_POLL,
    LockWaitKind, LockWaitSnapshot, RowLockFuture, RowLockGuard, SessionActivityState,
    SessionRegistration, SessionSnapshot,
};
pub use page::{PAGE_SIZE, PageId};
pub use reactive::{CommitEvent, KeyRange, ReactiveRegistry, ReadSet, RegisterSummary};
pub use read_ahead::{PagesAhead, pages_read};
pub use store::{
    CheckpointReader, DATABASE_KEY_PREFIX, KvistStore, MergeReport, OnlineCheckpoint, PageAudit,
    ReadSnapshot, SEQUENCE_KEY_PREFIX, SequenceState, StoreConfig, StoreStats, VacuumReport,
    WalSyncFuture, WriteBatch, next_prefix, strip_database_prefix,
};
pub use superblock::{FIRST_DATA_PAGE, StoreRole, SuperblockRole};
pub use table_locks::{TableLockGuard, TableLockMode};
pub use wal::KvOp;
pub use worker_guard::{
    BailReason, INLINE_COLD_READ_CAP_NS, INLINE_COLD_READ_MAX_AVG_NS, INLINE_MAX_COLD_PAGES,
    INLINE_MAX_DURATION, OffloadDemoteGuard, ThreadInlineFaultInjectGuard, WorkerBlockGuard,
    WorkerBlockMode, assert_blocking_allowed, check_blocking_allowed, check_inline_time,
    check_page_read_allowed, clear_offload_demote, disarm_offload_demote, enter_blocking_allowed,
    enter_inline_guard, enter_inline_guard_no_clock, enter_offload_demote, enter_panic_on_block,
    enter_thread_inline_fault_inject, is_inline_attempt, is_offload_demote_disarmed,
    mark_offload_triggered, mark_tokio_worker_thread, maybe_demote_offload_thread,
    maybe_inject_inline_offload, offload_triggered, record_page_read_ns,
    set_inline_fault_inject_every, worker_block_mode,
};
pub use writeback::{DEFAULT_PROTECTED_ACTIVE_WINDOW, DEFAULT_STANDARD_DIRTY_LIMIT_PCT, WriteTier};

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;

    use super::*;

    #[test]
    fn a_recreated_branch_is_not_the_old_one() {
        // The clock never moves: ids must not depend on it.
        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SimClock::new(1_000));
        let open = || {
            let cfg = StoreConfig::default();
            KvistStore::open_with_io(data.clone(), wal.clone(), clock.clone(), cfg).unwrap()
        };
        let store = open();
        store.create_branch("a", "main").unwrap();
        let old = store.branch_id("a");
        store.delete_branch("a").unwrap();
        store.create_branch("a", "main").unwrap();
        let new = store.branch_id("a");
        assert_ne!(old, new);

        let mut stale = WriteBatch::new("a").for_branch_id(old);
        stale.put("k", "v");
        assert!(store.commit(stale).is_err());
        assert_eq!(store.get("a", b"k").unwrap(), None);

        // Same id after replaying the WAL, and after a checkpoint.
        let main = store.branch_id("main");
        drop(store);
        let store = open();
        assert_eq!((store.branch_id("a"), store.branch_id("main")), (new, main));
        store.checkpoint().unwrap();
        drop(store);
        let store = open();
        assert_eq!((store.branch_id("a"), store.branch_id("main")), (new, main));
        store.delete_branch("a").unwrap();
        store.create_branch("a", "main").unwrap();
        assert!(store.branch_id("a") > new);
    }

    #[test]
    fn rough_range_sizes_are_close() {
        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SimClock::new(1_000));
        let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
        let mut n = 0u32;
        for size in [0u32, 10, 1_000, 60_000] {
            let mut wb = WriteBatch::new("main");
            for i in n..size {
                wb.put(i.to_be_bytes(), vec![7; 20 + i as usize % 60]);
            }
            n = size;
            store.commit(wb).unwrap();
            let snap = store.read_branch("main").unwrap();
            for (lo, hi) in [
                (0, size),
                (size / 3, size / 2),
                (5, 9),
                (size / 2, size),
                (9, 5),
            ] {
                let exact = u64::from(hi.min(size).saturating_sub(lo));
                let got = (snap.rough_range_size(Some(&lo.to_be_bytes()), Some(&hi.to_be_bytes())))
                    .unwrap();
                assert!(
                    (exact / 3..=exact * 3).contains(&got),
                    "{lo}..{hi} of {size}: {got}"
                );
            }
            let all = snap.rough_range_size(None, None).unwrap();
            assert!((u64::from(size) / 3..=u64::from(size) * 3).contains(&all));
        }
    }

    #[test]
    fn split_keys_are_spread_over_the_range() {
        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SimClock::new(1_000));
        let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
        let mut n = 0u32;
        for size in [0u32, 10, 1_000, 60_000] {
            let mut wb = WriteBatch::new("main");
            for i in n..size {
                wb.put(i.to_be_bytes(), vec![7; 20 + i as usize % 60]);
            }
            n = size;
            store.commit(wb).unwrap();
            let snap = store.read_branch("main").unwrap();
            for (lo, hi) in [(0, size), (size / 3, size / 2), (5, 9), (size / 2, size)] {
                let keys =
                    (snap.split_keys(Some(&lo.to_be_bytes()), Some(&hi.to_be_bytes()), 8)).unwrap();
                let got: Vec<u32> = (keys.iter())
                    .map(|k| {
                        let mut key = [0; 4];
                        key[..k.len()].copy_from_slice(k);
                        u32::from_be_bytes(key)
                    })
                    .collect();
                assert!(
                    got.is_sorted() && got.iter().all(|k| (lo..=hi).contains(k)),
                    "{got:?}"
                );
                if hi - lo > 5_000 {
                    assert!(got.len() >= 7, "{lo}..{hi}: {got:?}");
                    let middle = (got[got.len() / 2] - lo) * 100 / (hi - lo);
                    assert!((25..=75).contains(&middle), "{lo}..{hi}: {got:?}");
                }
            }
        }
    }

    /// Before version 0.3, deleting could leave leaves next to internal pages.
    #[test]
    fn rough_range_size_counts_leaves_next_to_internal_pages() {
        use btree::btree_rough_range_size;
        use page::{LeafValueOwned, Page};
        let (io, cache) = (
            SimIo::new(),
            cache::PageCache::new(cache::CacheBudget::new(64)),
        );
        let key = |i: u32| i.to_be_bytes().to_vec();
        let leaf = |pid: PageId, keys: std::ops::Range<u32>| {
            let entries: Vec<_> = keys
                .map(|i| (key(i), LeafValueOwned::Inline(vec![1])))
                .collect();
            cache.put_dirty(pid, Page::rebuild_leaf(1, &entries));
        };
        leaf(10, 0..100);
        leaf(11, 100..200);
        leaf(12, 200..300);
        cache.put_dirty(13, Page::rebuild_internal(1, &[(key(100), 10)], 11));
        cache.put_dirty(14, Page::rebuild_internal(1, &[(key(200), 13)], 12));
        let size = |from: u32, to: u32| {
            btree_rough_range_size(&io, &cache, 14, Some(&key(from)), Some(&key(to))).unwrap()
        };
        assert_eq!(size(0, 300), 300);
        assert_eq!(size(199, 300), 101);
        assert_eq!(size(210, 290), 80);
        assert_eq!(size(50, 60), 10);
    }

    #[test]
    fn basic_crud_branching_pitr_diff_merge() {
        let data_io = Arc::new(SimIo::new());
        let wal_io = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(10_000));
        let store = KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            clock.clone(),
            StoreConfig::default(),
        )
        .unwrap();

        let mut wb = WriteBatch::new("main").with_message("seed");
        for i in 0..500u32 {
            wb.put(format!("user:{i:05}"), format!("alice-{i}"));
        }
        let c1 = store.commit(wb).unwrap();
        let t1 = clock.now_ms();
        clock.advance(5_000);

        store.create_branch("feat", "main").unwrap();

        // Diverge both branches
        store
            .put("feat", b"user:00010".to_vec(), b"feat-edit".to_vec())
            .unwrap();
        store
            .put("feat", b"user:99999".to_vec(), b"new-on-feat".to_vec())
            .unwrap();
        store
            .put("main", b"user:00020".to_vec(), b"main-edit".to_vec())
            .unwrap();

        // O(delta) diff should skip almost all subtrees
        let (diffs, stats) = store.diff_branches("main", "feat").unwrap();
        assert_eq!(diffs.len(), 3);
        assert!(stats.subtrees_skipped > 0);

        // Clean 3-way merge with zero conflicts!
        let report = store
            .merge_branch("feat", "main", MergeStrategy::AbortOnConflict)
            .unwrap();
        assert!(report.conflicts.is_empty());
        assert_eq!(
            store.get("main", b"user:00010").unwrap(),
            Some(b"feat-edit".to_vec())
        );
        assert_eq!(
            store.get("main", b"user:00020").unwrap(),
            Some(b"main-edit".to_vec())
        );
        assert_eq!(
            store.get("main", b"user:99999").unwrap(),
            Some(b"new-on-feat".to_vec())
        );

        // Zero-replay PITR back to t1 sees original pre-merge state!
        let pitr = store.read_branch_as_of("main", t1).unwrap();
        assert_eq!(pitr.commit_id(), c1);
        assert_eq!(pitr.get(b"user:00010").unwrap(), Some(b"alice-10".to_vec()));
        assert_eq!(pitr.get(b"user:99999").unwrap(), None);

        // Conflict detection test
        store
            .put("feat", b"user:00001".to_vec(), b"feat-v2".to_vec())
            .unwrap();
        store
            .put("main", b"user:00001".to_vec(), b"main-v2".to_vec())
            .unwrap();
        let err = store
            .merge_branch("feat", "main", MergeStrategy::AbortOnConflict)
            .unwrap_err();
        assert!(matches!(err, StoreError::MergeConflict { count: 1 }));
    }

    #[test]
    fn overflow_values_and_epoch_gc() {
        let data_io = Arc::new(SimIo::new());
        let wal_io = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(1000));
        let store = KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            clock.clone(),
            StoreConfig::default(),
        )
        .unwrap();

        let big = vec![0x42u8; 20_000]; // Spans 5 overflow pages
        store.put("main", b"blob".to_vec(), big.clone()).unwrap();
        assert_eq!(store.get("main", b"blob").unwrap(), Some(big.clone()));

        store.create_branch("tmp", "main").unwrap();
        store
            .put("tmp", b"blob2".to_vec(), vec![0x77u8; 16_000])
            .unwrap();
        store.checkpoint().unwrap();

        // Pin a reader on `tmp` before deleting `tmp` — GC must NOT reclaim pinned pages!
        let pinned = store.read_branch("tmp").unwrap();
        store.delete_branch("tmp").unwrap();
        let _ = store.gc_pages(true).unwrap();
        assert_eq!(pinned.get(b"blob2").unwrap(), Some(vec![0x77u8; 16_000]));

        // Release pinned reader -> GC now reclaims `tmp`'s pages!
        drop(pinned);
        let reclaimed = store.gc_pages(true).unwrap();
        assert!(reclaimed > 0, "expected reclaimed pages after reader drop");
        assert_eq!(store.get("main", b"blob").unwrap(), Some(big));
    }

    /// Commits that arrive while the disk is busy share the next fsync. The disk stays busy until
    /// all of them are there, so the result does not depend on how fast anything runs.
    #[test]
    fn concurrent_group_commit_reduces_fsyncs() {
        struct BusyIo {
            disk: SimIo,
            busy: parking_lot::Mutex<bool>,
            free: parking_lot::Condvar,
        }
        impl StorageIo for BusyIo {
            fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
                self.disk.read_at(offset, buf)
            }
            fn write_at(&self, offset: u64, buf: &[u8]) -> Result<()> {
                self.disk.write_at(offset, buf)
            }
            fn sync(&self) -> Result<()> {
                self.free.wait_while(&mut self.busy.lock(), |busy| *busy);
                self.disk.sync()
            }
            fn len(&self) -> Result<u64> {
                self.disk.len()
            }
            fn truncate(&self, len: u64) -> Result<()> {
                self.disk.truncate(len)
            }
        }

        let wal = Arc::new(BusyIo {
            disk: SimIo::new(),
            busy: false.into(),
            free: parking_lot::Condvar::new(),
        });
        let config = StoreConfig {
            auto_checkpoint_wal_bytes: 0,
            ..StoreConfig::default()
        };
        let clock = Arc::new(SimClock::new(1000));
        let store =
            KvistStore::open_with_io(Arc::new(SimIo::new()), wal.clone(), clock, config).unwrap();

        let (threads, per_thread) = (16, 50);
        let before = wal.disk.sync_count();
        *wal.busy.lock() = true;
        let commits: Vec<WalSyncFuture> = thread::scope(|scope| {
            let writers: Vec<_> = (0..threads)
                .map(|t| {
                    let store = &store;
                    scope.spawn(move || {
                        let commit = |i| {
                            let mut batch = WriteBatch::new("main");
                            batch.put(format!("t{t:02}:k{i:04}"), format!("v{i}"));
                            let any = |_: &ReadSnapshot, _: &mut Vec<KvOp>| Ok::<_, StoreError>(());
                            store.stage_commit(batch, any, || {}).unwrap().1
                        };
                        (0..per_thread).map(commit).collect::<Vec<_>>()
                    })
                })
                .collect();
            (writers.into_iter())
                .flat_map(|w| w.join().unwrap())
                .collect()
        });
        assert_eq!(wal.disk.sync_count(), before, "the disk is busy");
        *wal.busy.lock() = false;
        wal.free.notify_all();
        for commit in commits {
            commit.wait().unwrap();
        }

        // One for the first commits, and one for all that came while it was running.
        let syncs = wal.disk.sync_count() - before;
        assert!((1..=2).contains(&syncs), "{syncs} fsyncs");
        // They really are on disk.
        wal.disk.drop_unsynced();
        let mut buf = vec![0; wal.disk.len().unwrap() as usize];
        wal.disk.read_at(0, &mut buf).unwrap();
        let found = buf.windows(4).filter(|w| w == b":k00").count();
        assert_eq!(found, threads * per_thread);
    }

    #[test]
    fn parallel_mvcc_readers_and_streaming_cursor() {
        let data_io = Arc::new(SimIo::new());
        let wal_io = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(1000));
        let store =
            KvistStore::open_with_io(data_io, wal_io, clock, StoreConfig::default()).unwrap();

        let mut wb = WriteBatch::new("main");
        for i in 0..2_000u32 {
            wb.put(format!("row:{i:05}"), format!("payload-{i}"));
        }
        store.commit(wb).unwrap();

        // Stream via BTreeCursor in 128-entry chunks (O(log N) memory)
        let snap = store.read_branch("main").unwrap();
        let mut cursor = snap.cursor_prefix(b"row:").unwrap();
        let mut streamed = 0usize;
        loop {
            let chunk = cursor.next_batch(128).unwrap();
            if chunk.is_empty() {
                break;
            }
            streamed += chunk.len();
        }
        assert_eq!(streamed, 2_000);

        // 8 parallel MVCC readers hitting the 16-shard cache concurrently with a writer!
        let mut handles = Vec::new();
        for t in 0..8u32 {
            let s = store.clone();
            handles.push(thread::spawn(move || {
                let r = s.read_branch("main").unwrap();
                for i in 0..500u32 {
                    let k = format!("row:{:05}", (t * 250 + i) % 2_000);
                    assert!(r.get(k.as_bytes()).unwrap().is_some());
                }
            }));
        }
        // Concurrent writer while readers run
        store
            .put("main", b"row:99999".to_vec(), b"new".to_vec())
            .unwrap();
        for h in handles {
            h.join().unwrap();
        }

        // Delete 90% of keys to trigger B+Tree underflow leaf rebalancing!
        let mut del = WriteBatch::new("main");
        for i in 0..1_800u32 {
            del.delete(format!("row:{i:05}"));
        }
        store.commit(del).unwrap();
        let remaining = store
            .read_branch("main")
            .unwrap()
            .range(None, None)
            .unwrap();
        assert_eq!(remaining.len(), 201); // 200 remaining + row:99999
    }

    #[test]
    fn dst_crash_and_torn_write_fuzz_suite() {
        // Full 100,000-op suite in --release; fast 6,000-op crash/torn-write suite in debug builds.
        #[cfg(debug_assertions)]
        let (seeds, ops_per_seed) = (10u64, 600usize);
        #[cfg(not(debug_assertions))]
        let (seeds, ops_per_seed) = (50u64, 2_000usize);

        let mut total_crashes = 0usize;
        let mut crashes = Vec::new();
        let mut total_diffs = 0usize;
        let mut total_merges = 0usize;
        let mut total_reclaimed = 0usize;
        for seed in 1..=seeds {
            let rep = dst::run_dst(seed * 0x517c_c1b7, ops_per_seed);
            assert!(rep.crashes_survived > 0, "{rep:?}");
            assert!(rep.diffs_verified > 0, "{rep:?}");
            total_crashes += rep.crashes_survived;
            crashes.push((rep.seed, rep.crashes_survived, rep.crashes_in_recovery));
            total_diffs += rep.diffs_verified;
            total_merges += rep.merges;
            total_reclaimed += rep.pages_reclaimed;
        }
        // Not for each seed: threads decide how much a recovery has to write.
        assert!(
            crashes.iter().any(|c| c.2 > 0),
            "no crash in a recovery (seed, crashes, crashes in a recovery): {crashes:?}"
        );
        println!(
            "DST {}-op suite PASSED: {total_crashes} crashes/torn writes survived, {total_diffs} O(delta) diffs verified, {total_merges} 3-way merges verified, {total_reclaimed} pages reclaimed",
            seeds as usize * ops_per_seed
        );
    }

    #[test]
    fn a_dst_seed_always_does_the_same_operations() {
        for seed in 1..=6 {
            let run = || {
                let rep = dst::run_dst(seed, 300);
                let crashes = rep.crashes_survived;
                (crashes, rep.checkpoints, rep.merges, rep.diffs_verified)
            };
            assert_eq!(run(), run(), "seed {seed}");
        }
    }

    /// 1,000,000-op parallel Deterministic Simulation Testing (DST) crash & torn-write audit!
    /// Run in release mode: `cargo test --release -p kvist-store dst_one_million_ops -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn dst_one_million_ops_crash_and_torn_write_audit() {
        let seeds: Vec<u64> = (1..=10).map(|s| s * 0x9e37_79b9).collect();
        let reports: Vec<dst::DstReport> = std::thread::scope(|s| {
            let handles: Vec<_> = seeds
                .into_iter()
                .map(|seed| s.spawn(move || dst::run_dst(seed, 100_000)))
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let total_ops: usize = reports.iter().map(|r| r.total_ops).sum();
        let total_crashes: usize = reports.iter().map(|r| r.crashes_survived).sum();
        let total_diffs: usize = reports.iter().map(|r| r.diffs_verified).sum();
        let total_merges: usize = reports.iter().map(|r| r.merges).sum();
        let total_reclaimed: usize = reports.iter().map(|r| r.pages_reclaimed).sum();
        eprintln!(
            "1,000,000-OP DST AUDIT PASS: ops={total_ops}, crashes_survived={total_crashes}, diffs={total_diffs}, merges={total_merges}, pages_reclaimed={total_reclaimed}"
        );
        assert_eq!(total_ops, 1_000_000);
        assert!(total_crashes >= 40_000);
    }

    #[test]
    fn wal_write_error_retains_bytes_and_recovers_cleanly() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct FailOnceWalIo {
            inner: Arc<SimIo>,
            fail_next_write: AtomicBool,
        }
        impl StorageIo for FailOnceWalIo {
            fn read_at(&self, offset: u64, buf: &mut [u8]) -> Result<usize> {
                self.inner.read_at(offset, buf)
            }
            fn write_at(&self, offset: u64, buf: &[u8]) -> Result<()> {
                if self.fail_next_write.swap(false, Ordering::SeqCst) {
                    return Err(StoreError::Io(std::io::Error::other(
                        "injected WAL write failure",
                    )));
                }
                self.inner.write_at(offset, buf)
            }
            fn sync(&self) -> Result<()> {
                self.inner.sync()
            }
            fn len(&self) -> Result<u64> {
                self.inner.len()
            }
            fn truncate(&self, len: u64) -> Result<()> {
                self.inner.truncate(len)
            }
        }

        let data_io = Arc::new(SimIo::new());
        let wal_raw = Arc::new(SimIo::new());
        let wal_io = Arc::new(FailOnceWalIo {
            inner: wal_raw.clone(),
            fail_next_write: AtomicBool::new(false),
        });
        let clock = Arc::new(SimClock::new(1000));
        let store = KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            clock.clone(),
            StoreConfig {
                auto_checkpoint_wal_bytes: 0,
                ..StoreConfig::default()
            },
        )
        .unwrap();

        store.put("main", b"k0".to_vec(), b"v0".to_vec()).unwrap();

        // Inject one WAL write error: commit MUST fail (never falsely acknowledged!).
        wal_io.fail_next_write.store(true, Ordering::SeqCst);
        let err = store.put("main", b"k1".to_vec(), b"v1".to_vec());
        assert!(err.is_err(), "expected WAL write failure to return Err");

        // Subsequent commits retry the retained bytes cleanly so there is NO hole in the WAL!
        store.put("main", b"k2".to_vec(), b"v2".to_vec()).unwrap();
        store.put("main", b"k3".to_vec(), b"v3".to_vec()).unwrap();

        // Drop store (must cleanly shut down flusher thread!) and reopen from WAL.
        drop(store);
        let reopened =
            KvistStore::open_with_io(data_io, wal_raw, clock, StoreConfig::default()).unwrap();
        assert_eq!(reopened.get("main", b"k0").unwrap(), Some(b"v0".to_vec()));
        assert_eq!(reopened.get("main", b"k2").unwrap(), Some(b"v2".to_vec()));
        assert_eq!(reopened.get("main", b"k3").unwrap(), Some(b"v3".to_vec()));
    }

    #[test]
    fn skip_hashes_merge_does_not_hide_branch_diffs() {
        let data_io = Arc::new(SimIo::new());
        let wal_io = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(1000));
        let store =
            KvistStore::open_with_io(data_io, wal_io, clock, StoreConfig::default()).unwrap();

        // Seed enough keys to create a multi-level B+Tree (internal nodes + leaves)
        let mut wb = WriteBatch::new("main");
        for i in 0..400u32 {
            wb.put(
                format!("k:{i:04}"),
                format!("val-{i:04}-padding-0123456789"),
            );
        }
        store.commit(wb).unwrap();

        store.create_branch("dev", "main").unwrap();
        store.create_branch("x", "main").unwrap();

        // Normal commit on `dev` (uses skip_hashes=true -> Hash128(0, 0) on modified leaf/parents)
        store
            .put("dev", b"k:0010".to_vec(), b"dev-changed".to_vec())
            .unwrap();
        // Touch a different key on `x` and merge `x` into BOTH `main` and `dev`
        store
            .put("x", b"k:0390".to_vec(), b"x-changed".to_vec())
            .unwrap();
        store
            .merge_branch("x", "main", MergeStrategy::AbortOnConflict)
            .unwrap();
        store
            .merge_branch("x", "dev", MergeStrategy::AbortOnConflict)
            .unwrap();

        let (diffs, _) = store.diff_branches("main", "dev").unwrap();
        assert_eq!(
            diffs.len(),
            1,
            "diff_branches must still detect k:0010 after merge_branch; got {diffs:?}"
        );
        assert!(matches!(
            &diffs[0],
            DiffEntry::Modified { key, new_value, .. }
                if key == b"k:0010" && new_value == b"dev-changed"
        ));
    }

    #[test]
    fn reentrant_commit_listener_does_not_deadlock() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let data_io = Arc::new(SimIo::new());
        let wal_io = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(1000));
        let store =
            KvistStore::open_with_io(data_io, wal_io, clock, StoreConfig::default()).unwrap();

        let fired = Arc::new(AtomicBool::new(false));
        let fired_cb = Arc::clone(&fired);
        store.on_commit_event_with_store(move |s, _ev| {
            if !fired_cb.swap(true, Ordering::SeqCst) {
                s.put("main", b"from_listener".to_vec(), b"ok".to_vec())
                    .unwrap();
            }
        });

        store
            .put("main", b"trigger".to_vec(), b"1".to_vec())
            .unwrap();
        assert!(fired.load(Ordering::SeqCst));
        assert_eq!(
            store.get("main", b"from_listener").unwrap(),
            Some(b"ok".to_vec())
        );
    }

    #[test]
    fn exclusive_page_count_matches_naive_set_difference() {
        use std::collections::HashSet;

        use btree::{
            PageAlloc, btree_count_exclusive_pages, btree_delete, btree_put,
            collect_reachable_pages,
        };

        let io = SimIo::new();
        let cache = cache::PageCache::new(cache::CacheBudget::new(2048));
        let mut next_page_id = FIRST_DATA_PAGE;
        let mut free_pages = Vec::new();

        // Build a base tree with multiple levels and overflow blobs.
        let base_root = {
            let mut alloc = PageAlloc::new(&io, &cache, &mut next_page_id, &mut free_pages, 1);
            let mut root = 0;
            for i in 0..400u32 {
                let val = if i % 40 == 0 {
                    vec![(i & 0xFF) as u8; 10_000]
                } else {
                    vec![0xAA; 200]
                };
                root = btree_put(&mut alloc, root, format!("k:{i:04}").as_bytes(), &val).unwrap();
            }
            alloc.finish_batch(root).unwrap();
            root
        };

        let mut base_pages = HashSet::new();
        collect_reachable_pages(&io, &cache, base_root, &mut base_pages).unwrap();

        let assert_exact =
            |cand_root: PageId, staged: Option<&cache::FxHashMap<PageId, page::Page>>| {
                let fast =
                    btree_count_exclusive_pages(&io, &cache, staged, cand_root, base_root).unwrap();
                if staged.is_none() {
                    let mut cand_pages = HashSet::new();
                    collect_reachable_pages(&io, &cache, cand_root, &mut cand_pages).unwrap();
                    let naive = cand_pages.difference(&base_pages).count() as u64;
                    assert_eq!(fast, naive, "exclusive page count mismatch");
                }
                fast
            };

        // Identical root -> 0 exclusive pages.
        assert_exact(base_root, None);

        // Diverge with inserts, updates (including replacing/keeping overflow), and deletes.
        let mut alloc = PageAlloc::new(&io, &cache, &mut next_page_id, &mut free_pages, 2);
        alloc.skip_hashes = true;
        let mut cand = base_root;
        // Update inline key in a leaf that also holds an unchanged overflow key (k:0000).
        cand = btree_put(&mut alloc, cand, b"k:0001", &vec![0xBB; 250]).unwrap();
        // Replace one overflow key with a new overflow value.
        cand = btree_put(&mut alloc, cand, b"k:0040", &vec![0xCC; 12_000]).unwrap();
        // Insert new keys and a new overflow key.
        for i in 400..460u32 {
            cand = btree_put(
                &mut alloc,
                cand,
                format!("k:{i:04}").as_bytes(),
                &vec![0xDD; 300],
            )
            .unwrap();
        }
        cand = btree_put(&mut alloc, cand, b"k:9999", &vec![0xEE; 15_000]).unwrap();
        // Delete some keys from the base tree (triggers leaf edits & rebalancing).
        for i in 100..220u32 {
            cand = btree_delete(&mut alloc, cand, format!("k:{i:04}").as_bytes())
                .unwrap()
                .0;
        }
        // Check while still staged (before finish_batch).
        let staged_count = assert_exact(cand, Some(&alloc.staged));
        alloc.finish_batch(cand).unwrap();
        let flushed_count = assert_exact(cand, None);
        assert_eq!(staged_count, flushed_count);
        assert!(flushed_count > 0);
    }

    #[test]
    fn exclusive_page_count_prunes_shared_zero_entry_internal_pages() {
        use std::collections::HashSet;

        use btree::{btree_count_exclusive_pages, collect_reachable_pages};
        use page::{LeafValueOwned, Page};

        let io = SimIo::new();
        let cache = cache::PageCache::new(cache::CacheBudget::new(64));
        let key = |i: u32| i.to_be_bytes().to_vec();

        // Build a 3-level base tree where child 0 of the root is a 0-entry internal page (pid 12)
        // pointing via `extra()` to leaf pid 10 (keys 0..10), and child 1 is leaf pid 11 (keys 100..110).
        let leaf0: Vec<_> = (0..10u32)
            .map(|i| (key(i), LeafValueOwned::Inline(vec![1])))
            .collect();
        let leaf1: Vec<_> = (100..110u32)
            .map(|i| (key(i), LeafValueOwned::Inline(vec![2])))
            .collect();
        cache.put_dirty(10, Page::rebuild_leaf(1, &leaf0));
        cache.put_dirty(11, Page::rebuild_leaf(1, &leaf1));
        cache.put_dirty(12, Page::rebuild_internal(1, &[], 10)); // 0-entry internal page!
        cache.put_dirty(13, Page::rebuild_internal(1, &[], 11));
        let base_root = 14;
        cache.put_dirty(base_root, Page::rebuild_internal(1, &[(key(100), 12)], 13));

        // Candidate modifies only the right leaf (new leaf 20, new internal 21, new root 22),
        // keeping the 0-entry internal page 12 (and leaf 10) shared with base_root.
        let mut leaf1_mod = leaf1.clone();
        leaf1_mod.push((key(110), LeafValueOwned::Inline(vec![3])));
        cache.put_dirty(20, Page::rebuild_leaf(2, &leaf1_mod));
        cache.put_dirty(21, Page::rebuild_internal(2, &[], 20));
        let cand_root = 22;
        cache.put_dirty(cand_root, Page::rebuild_internal(2, &[(key(100), 12)], 21));

        let mut base_pages = HashSet::new();
        collect_reachable_pages(&io, &cache, base_root, &mut base_pages).unwrap();
        let mut cand_pages = HashSet::new();
        collect_reachable_pages(&io, &cache, cand_root, &mut cand_pages).unwrap();
        let naive = cand_pages.difference(&base_pages).count() as u64;

        let fast = btree_count_exclusive_pages(&io, &cache, None, cand_root, base_root).unwrap();
        assert_eq!(fast, 3, "only pages 20, 21, 22 should be exclusive");
        assert_eq!(fast, naive);
    }

    #[test]
    fn find_fork_base_handles_legacy_branch_id_ordering() {
        use dag::DagState;

        let mut dag = DagState::initial(1_000);
        let c2 = dag.add_commit(Some(CommitId(1)), None, 10, 2_000, "seed".into());
        dag.branches.get_mut("main").unwrap().head = c2;
        // Simulate legacy pre-`branch_id` decode where alphabetically earlier `"agent"` got id=1
        // and default branch `"main"` got id=2.
        dag.branches.get_mut("main").unwrap().id = 2;
        dag.branches.insert(
            "agent".into(),
            BranchInfo {
                name: "agent".into(),
                head: c2,
                created_head: Some(c2),
                created_at_ms: 2_000,
                id: 1,
                catalog: CatalogVersion::default(),
            },
        );
        dag.next_branch_id = 3;

        let agent = dag.branch("agent").unwrap();
        assert_eq!(dag.find_fork_base(agent, None), Some(c2));
        let main = dag.branch("main").unwrap();
        assert_eq!(dag.find_fork_base(main, None), None);
    }

    #[test]
    fn parallel_fold_in_range_lone_worker_eager_merge_and_errors() {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

        let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
        let clock = Arc::new(SimClock::new(1_000));
        let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
        let mut wb = WriteBatch::new("main");
        for i in 0..4_000u32 {
            wb.put(i.to_be_bytes(), vec![(i % 251) as u8; 48]);
        }
        store.commit(wb).unwrap();
        let snap = store.read_branch("main").unwrap();

        // 1. Lone worker: folds all parts into ONE accumulator (`init` once, `merge` never).
        let inits = AtomicUsize::new(0);
        let mut merges = 0usize;
        let lone = with_single_scan_thread(|| {
            snap.parallel_fold_in_range(
                (None, None),
                None,
                1,
                || {
                    inits.fetch_add(1, Relaxed);
                    Vec::<u32>::new()
                },
                |acc, k, _| -> std::result::Result<(), u32> {
                    acc.push(u32::from_be_bytes(k.try_into().unwrap()));
                    Ok(())
                },
                |dst, src| {
                    merges += 1;
                    dst.extend(src);
                    Ok(())
                },
            )
            .unwrap()
            .unwrap()
        });
        assert_eq!(inits.load(Relaxed), 1, "lone worker must allocate one Acc");
        assert_eq!(merges, 0, "lone worker must never merge");
        let expected: Vec<u32> = (0..4_000u32).collect();
        assert_eq!(lone, expected);

        // 2. Multi-thread eager prefix merge: merges strictly in ascending key order.
        let inits_mt = AtomicUsize::new(0);
        let mut merges_mt = 0usize;
        let multi = snap
            .parallel_fold_in_range(
                (None, None),
                None,
                1,
                || {
                    inits_mt.fetch_add(1, Relaxed);
                    Vec::<u32>::new()
                },
                |acc, k, _| -> std::result::Result<(), u32> {
                    acc.push(u32::from_be_bytes(k.try_into().unwrap()));
                    Ok(())
                },
                |dst, src| {
                    merges_mt += 1;
                    if let (Some(&last), Some(&first)) = (dst.last(), src.first()) {
                        assert!(
                            last < first,
                            "eager merge out of key order: {last} >= {first}"
                        );
                    }
                    dst.extend(src);
                    Ok(())
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(multi, expected);
        assert!(
            inits_mt.load(Relaxed) > 1,
            "debug scan should use multiple parts"
        );
        assert!(merges_mt >= 1, "multi-part scan must merge parts");

        // 3. Earliest error in key order wins even when a later part also fails.
        let err_fn = |_acc: &mut usize, k: &[u8], _: &[u8]| -> std::result::Result<(), u32> {
            let n = u32::from_be_bytes(k.try_into().unwrap());
            if n == 500 || n == 3_500 {
                return Err(n);
            }
            Ok(())
        };
        let err_lone = with_single_scan_thread(|| {
            snap.parallel_fold_in_range(
                (None, None),
                None,
                1,
                || 0usize,
                err_fn,
                |a, b| {
                    *a += b;
                    Ok(())
                },
            )
        });
        assert!(matches!(err_lone, Err(Err(500))));
        let err_mt = snap.parallel_fold_in_range(
            (None, None),
            None,
            1,
            || 0usize,
            err_fn,
            |a, b| {
                *a += b;
                Ok(())
            },
        );
        assert!(matches!(err_mt, Err(Err(500))));

        // 4. Error raised during `merge` stops cleanly and propagates.
        let mut merge_calls = 0usize;
        let err_merge = snap.parallel_fold_in_range(
            (None, None),
            None,
            1,
            || 0usize,
            |acc, _, _| -> std::result::Result<(), &'static str> {
                *acc += 1;
                Ok(())
            },
            |dst, src| {
                merge_calls += 1;
                if merge_calls == 2 {
                    return Err("merge-boom");
                }
                *dst += src;
                Ok(())
            },
        );
        assert!(matches!(err_merge, Err(Err("merge-boom"))));
    }

    #[test]
    fn parallel_scans_drop_worker_guard_before_returning() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct WorkerGuard(Arc<AtomicUsize>);
        impl Drop for WorkerGuard {
            fn drop(&mut self) {
                std::thread::yield_now();
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }

        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SimClock::new(1000)),
            StoreConfig::default(),
        )
        .unwrap();
        let mut batch = WriteBatch::new("main");
        for i in 0u32..10_000 {
            batch.put(format!("k{i:06}").into_bytes(), vec![b'x'; 80]);
        }
        store.commit(batch).unwrap();
        let snap = store.read_branch("main").unwrap();

        let make_guard = |live: &Arc<AtomicUsize>| {
            live.fetch_add(1, Ordering::AcqRel);
            WorkerGuard(Arc::clone(live))
        };

        for round in 0..32 {
            let live = Arc::new(AtomicUsize::new(0));
            let res = snap.parallel_for_each_in_range_with_worker(
                (None, None),
                None,
                1,
                || make_guard(&live),
                || 0usize,
                |acc, _, _| -> std::result::Result<bool, usize> {
                    *acc += 1;
                    if round % 2 == 1 && *acc == 200 {
                        return Err(200);
                    }
                    Ok(true)
                },
            );
            assert_eq!(
                live.load(Ordering::Acquire),
                0,
                "parallel_for_each_in_range_with_worker returned before worker guard dropped (round {round}, ok={})",
                res.is_ok()
            );

            let live2 = Arc::new(AtomicUsize::new(0));
            let res2 = snap.parallel_fold_in_range_with_worker(
                (None, None),
                None,
                1,
                || make_guard(&live2),
                || 0usize,
                |acc, _, _| -> std::result::Result<(), usize> {
                    *acc += 1;
                    if round % 2 == 1 && *acc == 200 {
                        return Err(200);
                    }
                    Ok(())
                },
                |a, b| {
                    *a += b;
                    if round % 4 == 3 && *a > 2_000 {
                        return Err(999);
                    }
                    Ok(())
                },
            );
            assert_eq!(
                live2.load(Ordering::Acquire),
                0,
                "parallel_fold_in_range_with_worker returned before worker guard dropped (round {round}, ok={})",
                res2.is_ok()
            );
        }

        // Worker panic must also drop the guard before `parallel_*_with_worker` unwinds.
        let live_panic = Arc::new(AtomicUsize::new(0));
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = snap.parallel_fold_in_range_with_worker(
                (None, None),
                None,
                1,
                || make_guard(&live_panic),
                || 0usize,
                |acc, _, _| -> std::result::Result<(), ()> {
                    *acc += 1;
                    if *acc == 100 {
                        panic!("simulated worker panic");
                    }
                    Ok(())
                },
                |a, b| {
                    *a += b;
                    Ok(())
                },
            );
        }));
        assert!(panicked.is_err());
        assert_eq!(
            live_panic.load(Ordering::Acquire),
            0,
            "worker guard must drop even on worker panic"
        );
    }

    #[test]
    fn count_in_range_and_contains_key_match_exact_range_including_overflow() {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();

        let empty = store.read_branch("main").unwrap();
        assert_eq!(
            empty.count_in_range::<()>((None, None), || Ok(())).unwrap(),
            0
        );
        assert!(!empty.contains_key(b"a").unwrap());

        // Populate enough keys to span many leaves, mixing inline and multi-page overflow values.
        let mut wb = WriteBatch::new("main");
        for i in 0..2_500u32 {
            let mut k = b"p/".to_vec();
            k.extend_from_slice(&i.to_be_bytes());
            let v = if i % 100 == 0 {
                vec![b'X'; 9_000]
            } else {
                format!("val-{i}").into_bytes()
            };
            wb.put(k, v);
        }
        for i in 0..200u32 {
            let mut k = b"q/".to_vec();
            k.extend_from_slice(&i.to_be_bytes());
            wb.put(k, b"other".to_vec());
        }
        store.commit(wb).unwrap();

        let snap = store.read_branch("main").unwrap();
        let p_end = next_prefix(b"p/").unwrap();
        assert_eq!(
            snap.count_in_range::<()>((Some(b"p/".as_slice()), Some(p_end.as_slice())), || Ok(()))
                .unwrap(),
            2_500
        );
        assert_eq!(
            snap.count_in_range::<()>((None, None), || Ok(())).unwrap(),
            2_700
        );

        // Partial subranges (including empty and reversed bounds) match `range().len()`.
        for (lo, hi) in [
            (0u32, 0u32),
            (0, 1),
            (17, 18),
            (17, 999),
            (500, 2_500),
            (2_499, 2_500),
            (1_000, 500),
        ] {
            let mut s = b"p/".to_vec();
            s.extend_from_slice(&lo.to_be_bytes());
            let mut e = b"p/".to_vec();
            e.extend_from_slice(&hi.to_be_bytes());
            let expected = if lo >= hi {
                0
            } else {
                snap.range(Some(&s), Some(&e)).unwrap().len() as u64
            };
            let got = snap
                .count_in_range::<()>((Some(s.as_slice()), Some(e.as_slice())), || Ok(()))
                .unwrap();
            assert_eq!(got, expected, "range [{lo}, {hi})");
        }

        // `contains_key` matches both inline and overflow keys without false positives.
        for i in [0u32, 100, 1_234, 2_499] {
            let mut k = b"p/".to_vec();
            k.extend_from_slice(&i.to_be_bytes());
            assert!(snap.contains_key(&k).unwrap(), "missing key {i}");
        }
        let mut absent = b"p/".to_vec();
        absent.extend_from_slice(&2_500u32.to_be_bytes());
        assert!(!snap.contains_key(&absent).unwrap());

        // `for_each_key_in_range` visits exact keys (including overflow values) in order.
        let mut streamed = Vec::new();
        snap.for_each_key_in_range::<()>((Some(b"p/".as_slice()), Some(p_end.as_slice())), |k| {
            streamed.push(k.to_vec());
            Ok(true)
        })
        .unwrap();
        assert_eq!(streamed.len(), 2_500);
        assert!(streamed.windows(2).all(|w| w[0] < w[1]));
        let mut early = 0usize;
        let finished = snap
            .for_each_key_in_range::<()>((Some(b"p/".as_slice()), Some(p_end.as_slice())), |_| {
                early += 1;
                Ok(early < 7)
            })
            .unwrap();
        assert!(!finished);
        assert_eq!(early, 7);

        // `tick` error propagates unchanged.
        let mut ticks = 0usize;
        let err = snap.count_in_range((None, None), || {
            ticks += 1;
            if ticks == 3 { Err("cancelled") } else { Ok(()) }
        });
        assert!(matches!(err, Err(Err("cancelled"))));
    }
}
