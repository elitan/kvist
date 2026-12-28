use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::time::{Duration, Instant};

use kvist_store::{
    KvistStore, SimClock, SimIo, StorageIo, StoreConfig, StoreError, WriteBatch, WriteTier,
};
use parking_lot::{Condvar, Mutex};

/// StorageIo wrapper over `SimIo` whose `sync()` can be paused/resumed deterministically.
struct GateIo {
    disk: SimIo,
    paused: Mutex<bool>,
    gate: Condvar,
    sync_started: AtomicUsize,
    sync_completed: AtomicUsize,
}

impl GateIo {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            disk: SimIo::new(),
            paused: Mutex::new(false),
            gate: Condvar::new(),
            sync_started: AtomicUsize::new(0),
            sync_completed: AtomicUsize::new(0),
        })
    }

    fn pause(&self) {
        *self.paused.lock() = true;
    }

    fn resume(&self) {
        *self.paused.lock() = false;
        self.gate.notify_all();
    }

    fn sync_started(&self) -> usize {
        self.sync_started.load(Ordering::Acquire)
    }
}

impl StorageIo for GateIo {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
        self.disk.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, buf: &[u8]) -> kvist_store::Result<()> {
        self.disk.write_at(offset, buf)
    }

    fn sync(&self) -> kvist_store::Result<()> {
        self.sync_started.fetch_add(1, Ordering::AcqRel);
        let mut paused = self.paused.lock();
        while *paused {
            self.gate.wait(&mut paused);
        }
        drop(paused);
        let res = self.disk.sync();
        self.sync_completed.fetch_add(1, Ordering::AcqRel);
        res
    }

    fn len(&self) -> kvist_store::Result<u64> {
        self.disk.len()
    }

    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.disk.truncate(len)
    }
}

fn open_gated_store(
    data: Arc<GateIo>,
    cache_pages: usize,
    standard_dirty_limit_pct: u8,
) -> KvistStore {
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    KvistStore::open_with_io(
        data,
        wal,
        clock,
        StoreConfig {
            cache_pages: Some(cache_pages),
            sync_wal_on_commit: false,
            auto_checkpoint_wal_bytes: 0,
            background_checkpoints: false,
            standard_dirty_limit_pct,
            protected_write_active_window: Duration::from_secs(10),
            ..StoreConfig::default()
        },
    )
    .unwrap()
}

/// Write a batch with an 8 KiB overflow value so each commit reliably dirties multiple pages.
fn write_overflow_batch(
    store: &KvistStore,
    branch: &str,
    key: &str,
    byte: u8,
) -> kvist_store::Result<()> {
    let mut wb = WriteBatch::new(branch);
    wb.put(key.as_bytes(), vec![byte; 8 * 1024]);
    store.commit(wb)?;
    Ok(())
}

#[test]
fn noisy_neighbor_standard_pauses_outside_write_state_while_protected_commits_smoothly() {
    let data = GateIo::new();
    // Ceiling = 40 dirty pages; Standard 50% watermark = 20 dirty pages.
    let store = open_gated_store(Arc::clone(&data), 40, 50);
    store.create_branch("preview", "main").unwrap();
    store
        .set_branch_write_tier("preview", WriteTier::Standard)
        .unwrap();
    assert_eq!(
        store.branch_write_tier("main").unwrap(),
        WriteTier::Protected
    );
    assert_eq!(
        store.branch_write_tier("preview").unwrap(),
        WriteTier::Standard
    );

    // Activate Protected recent-write window with a small commit on `main`.
    store.put("main", b"main:init", b"ok").unwrap();
    store.checkpoint().unwrap();
    assert_eq!(store.stats().dirty_pages, 0);

    // Pause data-file syncs so background writeback cannot drain dirty pages yet.
    data.pause();

    let preview_commits_done = Arc::new(AtomicUsize::new(0));
    let preview_finished = Arc::new(AtomicBool::new(false));
    let (done_tx, done_rx) = channel();

    let writer_store = store.clone();
    let writer_commits = Arc::clone(&preview_commits_done);
    let writer_finished = Arc::clone(&preview_finished);
    let handle = std::thread::spawn(move || {
        // Each 8 KiB overflow commit dirties ~4-5 pages; 10 commits easily cross 20 dirty pages
        // (50% of 40) while staying well below 40 (100%).
        for i in 0..10u32 {
            write_overflow_batch(
                &writer_store,
                "preview",
                &format!("p:{i:04}"),
                (i + 1) as u8,
            )
            .unwrap();
            writer_commits.fetch_add(1, Ordering::Release);
        }
        writer_finished.store(true, Ordering::Release);
        let _ = done_tx.send(());
    });

    // Wait until dirty pages cross the 50% watermark (20 pages) and preview pauses in throttle().
    let deadline = Instant::now() + Duration::from_secs(5);
    while store.stats().dirty_pages < 20 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        store.stats().dirty_pages >= 20,
        "expected preview to dirty >= 20 pages, got {}",
        store.stats().dirty_pages
    );
    // Give preview a brief moment to settle in Writeback::throttle() and confirm it is blocked.
    assert!(
        done_rx.recv_timeout(Duration::from_millis(120)).is_err(),
        "preview (Standard) must pause at the 50% watermark while writeback is paused"
    );
    let paused_at_commits = preview_commits_done.load(Ordering::Acquire);
    assert!(
        paused_at_commits < 10,
        "preview must not finish all 10 commits while blocked at 50% (completed {paused_at_commits})"
    );
    assert!(!preview_finished.load(Ordering::Acquire));

    // CRITICAL: `main` (Protected) MUST keep committing smoothly through the 50%..100% headroom
    // with low latency, proving `preview` is waiting OUTSIDE `write_state`!
    let t0 = Instant::now();
    for i in 0..8u32 {
        store
            .put("main", format!("main:oltp:{i}"), format!("val:{i}"))
            .unwrap();
    }
    let main_elapsed = t0.elapsed();
    assert!(
        main_elapsed < Duration::from_secs(1),
        "Protected `main` commits stalled for {main_elapsed:?}"
    );
    // Preview must STILL be paused while main committed in the 50%..100% headroom.
    assert_eq!(
        preview_commits_done.load(Ordering::Acquire),
        paused_at_commits,
        "Standard writer must stay paused while dirty pages remain >= 50%"
    );

    // Unblock writeback: dirty pages drain below 50%, preview wakes up and finishes with 0 lost writes!
    data.resume();
    done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("Standard writer must wake and finish once writeback drains dirty pages");
    handle.join().unwrap();

    // Verify zero lost writes on BOTH branches and zero leaked pages.
    for i in 0..8u32 {
        assert_eq!(
            store
                .get("main", format!("main:oltp:{i}").as_bytes())
                .unwrap(),
            Some(format!("val:{i}").into_bytes())
        );
    }
    for i in 0..10u32 {
        assert_eq!(
            store
                .get("preview", format!("p:{i:04}").as_bytes())
                .unwrap(),
            Some(vec![(i + 1) as u8; 8 * 1024])
        );
    }
    assert!(store.audit().unwrap().leaked.is_empty());
}

#[test]
fn standard_waiter_exits_cleanly_on_store_fence_and_demote() {
    for mode in ["fence", "demote", "promote_tier"] {
        let data = GateIo::new();
        let store = open_gated_store(Arc::clone(&data), 40, 50);
        store.create_branch("preview", "main").unwrap();
        store
            .set_branch_write_tier("preview", WriteTier::Standard)
            .unwrap();
        store.put("main", b"main:seed", b"1").unwrap();
        store.checkpoint().unwrap();

        data.pause();
        let (tx, rx) = channel();
        let writer_store = store.clone();
        let handle = std::thread::spawn(move || {
            let mut last_res = Ok(());
            for i in 0..10u32 {
                last_res =
                    write_overflow_batch(&writer_store, "preview", &format!("k:{i}"), i as u8);
                if last_res.is_err() {
                    break;
                }
            }
            let _ = tx.send(last_res);
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        while store.stats().dirty_pages < 20 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            rx.recv_timeout(Duration::from_millis(80)).is_err(),
            "mode={mode}: expected Standard writer to pause at 50%"
        );

        match mode {
            "fence" => {
                // Fence runs in its own thread because `persist_superblock_metadata` syncs `data`
                // AFTER calling `writeback.fence()` — the Standard waiter MUST wake BEFORE `data`
                // even unpauses!
                let fence_store = store.clone();
                let fence_handle = std::thread::spawn(move || fence_store.fence(2));
                let res = rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("Standard writer must exit immediately on store.fence() even while data sync is paused");
                assert!(
                    matches!(res, Err(StoreError::Fenced { fenced_term: 2, .. })),
                    "expected subsequent Standard commit to see Fenced, got {res:?}"
                );
                data.resume();
                fence_handle.join().unwrap().unwrap();
            }
            "demote" => {
                let demote_store = store.clone();
                let demote_handle = std::thread::spawn(move || demote_store.demote_to_standby(2));
                let res = rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("Standard writer must exit immediately on store.demote_to_standby()");
                assert!(
                    matches!(res, Err(StoreError::ReadOnly)),
                    "expected subsequent Standard commit to see ReadOnly, got {res:?}"
                );
                data.resume();
                demote_handle.join().unwrap().unwrap();
            }
            "promote_tier" => {
                // Promoting the branch to Protected unblocks the waiting writer immediately.
                store
                    .set_branch_write_tier("preview", WriteTier::Protected)
                    .unwrap();
                // Resume data so remaining writes (which may exceed 100%) also finish cleanly.
                data.resume();
                let res = rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("promoted branch writer must unblock cleanly");
                assert!(
                    res.is_ok(),
                    "promoted branch should finish cleanly: {res:?}"
                );
            }
            _ => unreachable!(),
        }
        handle.join().unwrap();
    }
}

#[test]
fn default_standalone_branches_use_full_100_percent_headroom_and_delete_clears_tier() {
    let data = GateIo::new();
    // Ceiling = 40 dirty pages; no branch marked Standard.
    let store = open_gated_store(Arc::clone(&data), 40, 50);
    store.create_branch("dev", "main").unwrap();
    store.put("main", b"main:seed", b"1").unwrap();
    store.checkpoint().unwrap();

    data.pause();
    // Without marking `dev` as Standard, it keeps 100% headroom (>50%, <100%) without pausing!
    for i in 0..6u32 {
        write_overflow_batch(&store, "dev", &format!("d:{i}"), i as u8).unwrap();
    }
    let dirty = store.stats().dirty_pages;
    assert!(
        (20..40).contains(&dirty),
        "expected standalone branch to commit past 50% (20..40 dirty pages), got {dirty}"
    );
    data.resume();

    // Marking `dev` Standard, deleting it, and recreating `dev` must NOT inherit stale tier state.
    let old_id = store.branch_id("dev").unwrap();
    store
        .set_branch_write_tier_if_id("dev", Some(old_id), WriteTier::Standard)
        .unwrap();
    assert_eq!(store.branch_write_tier("dev").unwrap(), WriteTier::Standard);
    store.delete_branch("dev").unwrap();
    store.create_branch("dev", "main").unwrap();
    assert_eq!(
        store.branch_write_tier("dev").unwrap(),
        WriteTier::Protected
    );
    // Stale `old_id` must be rejected and must NOT corrupt the replacement branch's tier.
    assert!(matches!(
        store.set_branch_write_tier_if_id("dev", Some(old_id), WriteTier::Standard),
        Err(StoreError::BranchNotFound(_))
    ));
    assert_eq!(
        store.branch_write_tier("dev").unwrap(),
        WriteTier::Protected
    );
}

#[test]
fn idle_main_preview_branch_does_not_stall_at_50_percent_and_wakes_writeback_eagerly() {
    let data = GateIo::new();
    // Ceiling = 40 dirty pages, 50% watermark = 20 pages.
    let store = open_gated_store(Arc::clone(&data), 40, 50);
    // Create preview WITHOUT writing to `main` (metadata-only CreateBranch must not mark main active!).
    store.create_branch("preview", "main").unwrap();
    store
        .set_branch_write_tier("preview", WriteTier::Standard)
        .unwrap();
    store.checkpoint().unwrap();

    let syncs_before = data.sync_started();
    data.pause();

    // Preview writes past 50% (to ~25..32 dirty pages) while `main` is completely idle:
    // must NOT stall below 100%, yet MUST wake background writeback eagerly!
    for i in 0..6u32 {
        write_overflow_batch(&store, "preview", &format!("idle:{i}"), i as u8).unwrap();
    }
    let dirty = store.stats().dirty_pages;
    assert!(
        (20..40).contains(&dirty),
        "expected idle-main preview to commit past 50% without stalling, got {dirty} dirty pages"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    while data.sync_started() <= syncs_before && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        data.sync_started() > syncs_before,
        "expected Standard branch to wake background writeback eagerly at 50% even when main is idle"
    );
    data.resume();
}
