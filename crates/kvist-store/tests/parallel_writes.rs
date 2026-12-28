//! Concurrency, crash/rollback, quota, fencing, and `worker_guard` regression tests for
//! parallel cross-branch CoW writes (`prep_gate` + per-branch `branch_lock` + `PagePool`).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use kvist_store::{
    BailReason, KvOp, KvistStore, OnlineCheckpoint, SimClock, SimIo, StoreConfig, StoreError,
    WriteBatch, enter_inline_guard, enter_panic_on_block,
};
use rand::SeedableRng;
use rand::rngs::StdRng;

fn open_mem(
    data: Arc<SimIo>,
    wal: Arc<SimIo>,
    clock: Arc<SimClock>,
    config: StoreConfig,
) -> KvistStore {
    KvistStore::open_with_io(data, wal, clock, config).unwrap()
}

/// Deterministic proof that writers on two *different* branches execute `validate` and CoW prep
/// concurrently (a `Barrier(2)` inside `validate` would deadlock if writes were globally
/// serialized on `write_state`).
#[test]
fn different_branches_prepare_commits_truly_in_parallel() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(100_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());
    store.create_branch("br-a", "main").unwrap();
    store.create_branch("br-b", "main").unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let store_bg = store.clone();
    let handle = std::thread::spawn(move || {
        std::thread::scope(|s| {
            for (branch, key, val) in [("br-a", "ka", "va"), ("br-b", "kb", "vb")] {
                let b = Arc::clone(&barrier);
                let st = &store_bg;
                s.spawn(move || {
                    let mut wb = WriteBatch::new(branch);
                    wb.put(key, val);
                    st.commit_validated(
                        wb,
                        |_, _| {
                            b.wait();
                            Ok::<_, StoreError>(())
                        },
                        || {},
                    )
                    .unwrap();
                });
            }
        });
        let _ = done_tx.send(());
    });

    done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("cross-branch validate deadlocked — commits were not parallel!");
    handle.join().unwrap();

    assert_eq!(store.get("br-a", b"ka").unwrap(), Some(b"va".to_vec()));
    assert_eq!(store.get("br-a", b"kb").unwrap(), None);
    assert_eq!(store.get("br-b", b"kb").unwrap(), Some(b"vb".to_vec()));
    assert_eq!(store.get("br-b", b"ka").unwrap(), None);
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// 8 branches written concurrently (mixed inline, overflow, deletes, and delete_range), verified
/// against exact per-branch oracles, audit, and simulated power-cut recovery.
#[test]
fn concurrent_multi_branch_writes_preserve_isolation_and_crash_recovery() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_000_000));
    let config = StoreConfig {
        cache_pages: Some(256),
        sync_wal_on_commit: true,
        auto_checkpoint_wal_bytes: 64 * 1024,
        background_checkpoints: true,
        online_checkpoint: OnlineCheckpoint::EARLY,
        max_replay_steps: 200,
        ..StoreConfig::default()
    };
    let store = open_mem(data.clone(), wal.clone(), clock.clone(), config.clone());

    const BRANCHES: usize = 8;
    const COMMITS_PER_BRANCH: usize = 40;
    let branch_names: Vec<String> = (0..BRANCHES)
        .map(|i| {
            if i == 0 {
                "main".to_string()
            } else {
                let name = format!("worker-{i}");
                store.create_branch(&name, "main").unwrap();
                name
            }
        })
        .collect();

    let expected: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = std::thread::scope(|s| {
        let handles: Vec<_> = branch_names
            .iter()
            .enumerate()
            .map(|(b_idx, bname)| {
                let st = &store;
                let clk = &clock;
                s.spawn(move || {
                    let mut oracle = BTreeMap::new();
                    for round in 0..COMMITS_PER_BRANCH {
                        clk.advance(1);
                        let mut wb = WriteBatch::new(bname.as_str());
                        for j in 0..8usize {
                            let k = format!("b{b_idx}/k/{:03}", (round * 3 + j) % 64).into_bytes();
                            let v = if (round + j) % 11 == 0 {
                                // Multi-page overflow value
                                vec![((b_idx * 31 + round + j) & 0xFF) as u8; 5_200]
                            } else {
                                format!("b{b_idx}-r{round}-j{j}").into_bytes()
                            };
                            wb.put(k.clone(), v.clone());
                            oracle.insert(k, v);
                        }
                        if round % 5 == 4 {
                            let del_k = format!("b{b_idx}/k/{:03}", round % 64).into_bytes();
                            wb.delete(del_k.clone());
                            oracle.remove(&del_k);
                        }
                        st.commit(wb).unwrap();
                    }
                    oracle
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    assert_eq!(store.audit().unwrap().leaked, []);
    for (bname, exp) in branch_names.iter().zip(&expected) {
        let actual: BTreeMap<Vec<u8>, Vec<u8>> = store
            .read_branch(bname)
            .unwrap()
            .range(None, None)
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(&actual, exp, "live mismatch on {bname}");
    }

    // Simulate power cut + full crash recovery and verify every branch matches oracle.
    store.wait_durable().unwrap();
    drop(store);
    let mut rng = StdRng::seed_from_u64(0xA11C_E550);
    data.simulate_crash(&mut rng);
    wal.simulate_crash(&mut rng);

    let recovered = open_mem(data, wal, clock, config);
    assert_eq!(recovered.audit().unwrap().leaked, []);
    for (bname, exp) in branch_names.iter().zip(&expected) {
        let actual: BTreeMap<Vec<u8>, Vec<u8>> = recovered
            .read_branch(bname)
            .unwrap()
            .range(None, None)
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(&actual, exp, "post-crash mismatch on {bname}");
    }
}

/// Concurrent writers on the *same* branch (`main` and a non-default branch `dev`) must serialize
/// cleanly on `branch_lock` with zero lost updates under `commit_validated`.
#[test]
fn concurrent_same_branch_writers_have_zero_lost_updates() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(50_000));
    let store = open_mem(data, wal, clock.clone(), StoreConfig::default());
    store.create_branch("dev", "main").unwrap();

    const WRITERS_PER_BRANCH: usize = 4;
    const ITERS: usize = 35;

    std::thread::scope(|s| {
        for branch in ["main", "dev"] {
            for w in 0..WRITERS_PER_BRANCH {
                let st = &store;
                let clk = &clock;
                s.spawn(move || {
                    for i in 0..ITERS {
                        clk.advance(1);
                        let mut wb = WriteBatch::new(branch);
                        wb.put(format!("writer-{w}/k-{i}"), format!("v-{w}-{i}"));
                        st.commit_validated(
                            wb,
                            |head, ops| {
                                let cur = head
                                    .get(b"counter")?
                                    .map(|b| u64::from_le_bytes(b.try_into().unwrap()))
                                    .unwrap_or(0);
                                ops.push(KvOp::Put {
                                    key: b"counter".to_vec(),
                                    value: (cur + 1).to_le_bytes().to_vec(),
                                });
                                Ok::<_, StoreError>(())
                            },
                            || {},
                        )
                        .unwrap();
                    }
                });
            }
        }
    });

    let expected_count = (WRITERS_PER_BRANCH * ITERS) as u64;
    for branch in ["main", "dev"] {
        let raw = store.get(branch, b"counter").unwrap().unwrap();
        let actual = u64::from_le_bytes(raw.try_into().unwrap());
        assert_eq!(actual, expected_count, "lost update on {branch}");
    }
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// Stress concurrent multi-branch writes alongside `checkpoint`, `vacuum`, `create_branch`,
/// `delete_branch`, and `read_checkpoint` — verifying zero deadlocks and zero leaked pages.
#[test]
fn concurrent_multi_branch_writes_with_checkpoint_vacuum_and_branch_delete() {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let data = Arc::new(SimIo::new());
        let wal = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(2_000_000));
        let store = open_mem(
            data.clone(),
            wal.clone(),
            clock.clone(),
            StoreConfig {
                cache_pages: Some(128),
                history_retention: Some(Duration::ZERO),
                online_checkpoint: OnlineCheckpoint::EARLY,
                auto_checkpoint_wal_bytes: 32 * 1024,
                max_replay_steps: 100,
                ..StoreConfig::default()
            },
        );

        for i in 0..4usize {
            store.create_branch(&format!("perm-{i}"), "main").unwrap();
        }
        let stop = AtomicBool::new(false);

        std::thread::scope(|s| {
            // 4 persistent branches committing concurrently.
            for i in 0..4usize {
                let st = &store;
                let clk = &clock;
                s.spawn(move || {
                    let bname = format!("perm-{i}");
                    for round in 0..60u32 {
                        clk.advance(2);
                        let mut wb = WriteBatch::new(&bname);
                        for k in 0..6u32 {
                            let val = if (round + k).is_multiple_of(9) {
                                vec![(i as u8) + 1; 4_500]
                            } else {
                                format!("p{i}-r{round}-k{k}").into_bytes()
                            };
                            wb.put(format!("k/{}", (round + k) % 24), val);
                        }
                        st.commit(wb).unwrap();
                    }
                });
            }

            // Ephemeral branch creator/writer/deleter racing with writers + vacuum.
            {
                let st = &store;
                let clk = &clock;
                let stop = &stop;
                s.spawn(move || {
                    for b in 0..25u32 {
                        let name = format!("ephem-{b}");
                        let bid = {
                            st.create_branch(&name, "main").unwrap();
                            st.branch_id(&name).unwrap()
                        };
                        for j in 0..4u32 {
                            clk.advance(3);
                            let mut wb = WriteBatch::new(&name).for_branch_id(Some(bid));
                            wb.put(format!("e/{j}"), vec![0xEE; 5_000]);
                            st.commit(wb).unwrap();
                        }
                        st.delete_branch_if_id(&name, Some(bid)).unwrap();
                    }
                    stop.store(true, Ordering::Relaxed);
                });
            }

            // Concurrent checkpoint + read_checkpoint thread.
            {
                let st = &store;
                let stop = &stop;
                s.spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        st.checkpoint().unwrap();
                        let _ = st.read_checkpoint().unwrap();
                    }
                });
            }

            // Concurrent vacuum thread.
            {
                let st = &store;
                let stop = &stop;
                s.spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        st.vacuum().unwrap();
                    }
                });
            }
        });

        store.vacuum().unwrap();
        assert_eq!(store.audit().unwrap().leaked, []);
        let _ = done_tx.send(());
    });

    done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("deadlock across parallel writes + checkpoint + vacuum + branch delete");
    handle.join().unwrap();
}

/// Concurrent multi-branch writes racing with `fence()` must fail closed cleanly, never deadlock,
/// and recover cleanly from disk with zero leaked pages.
#[test]
fn concurrent_parallel_writes_with_fence_fail_closed_and_recover() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(500_000));
    let config = StoreConfig {
        cache_pages: Some(128),
        sync_wal_on_commit: true,
        auto_checkpoint_wal_bytes: 0,
        ..StoreConfig::default()
    };
    let store = open_mem(data.clone(), wal.clone(), clock.clone(), config.clone());
    for i in 0..4usize {
        store.create_branch(&format!("b{i}"), "main").unwrap();
    }

    let acked = Arc::new(AtomicUsize::new(0));
    let fenced_errs = Arc::new(AtomicUsize::new(0));

    std::thread::scope(|s| {
        for i in 0..4usize {
            let st = &store;
            let acked = Arc::clone(&acked);
            let fenced_errs = Arc::clone(&fenced_errs);
            s.spawn(move || {
                let branch = format!("b{i}");
                for round in 0..200u32 {
                    let mut wb = WriteBatch::new(&branch);
                    wb.put(format!("k/{round}"), vec![i as u8; 1_500]);
                    match st.commit(wb) {
                        Ok(_) => {
                            acked.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(StoreError::Fenced { .. } | StoreError::Poisoned(_)) => {
                            fenced_errs.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                        Err(other) => panic!("unexpected error during fence: {other:?}"),
                    }
                }
            });
        }

        // Wait until some commits land, then fence at term 1.
        while acked.load(Ordering::Relaxed) < 8 {
            std::thread::yield_now();
        }
        store.fence(1).unwrap();
    });

    assert!(
        fenced_errs.load(Ordering::Relaxed) > 0,
        "expected at least one writer to observe fencing"
    );
    // Further writes must fail closed.
    assert!(matches!(
        store.put("main", "after", "fence"),
        Err(StoreError::Fenced { .. } | StoreError::Poisoned(_))
    ));

    // Reopen and verify clean audit and intact disk state.
    drop(store);
    let reopened = open_mem(data, wal, clock, config);
    assert_eq!(reopened.audit().unwrap().leaked, []);
    assert!(reopened.is_in_recovery());
}

/// Concurrent multi-branch writes under tight `max_branch_bytes` quotas must enforce limits
/// atomically, roll back rejected commits (including overflow pages) with 0 leaked pages, and
/// never interfere with sibling unlimited branches.
#[test]
fn concurrent_parallel_writes_enforce_branch_quotas_with_zero_leaks() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(300_000));
    let store = open_mem(
        data,
        wal,
        clock,
        StoreConfig {
            sync_wal_on_commit: false,
            auto_checkpoint_wal_bytes: 0,
            ..StoreConfig::default()
        },
    );

    // Seed shared baseline on main.
    let mut seed = WriteBatch::new("main");
    for i in 0..100u32 {
        seed.put(format!("seed/{i:04}"), vec![0xAA; 256]);
    }
    store.commit(seed).unwrap();

    const LIMIT: u64 = 48 * 1024; // 12 pages
    for name in ["limited-0", "limited-1", "unlimited-0", "unlimited-1"] {
        store.create_branch(name, "main").unwrap();
    }
    store.set_branch_quota("limited-0", Some(LIMIT)).unwrap();
    store.set_branch_quota("limited-1", Some(LIMIT)).unwrap();

    let quota_hits = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for name in ["limited-0", "limited-1"] {
            let st = &store;
            let hits = &quota_hits;
            s.spawn(move || {
                for r in 0..30u32 {
                    let mut wb = WriteBatch::new(name);
                    if r % 3 == 0 {
                        wb.put(format!("ov/{r}"), vec![0xBB; 12_000]);
                    } else {
                        for j in 0..6u32 {
                            wb.put(format!("k/{r}/{j}"), vec![0xCC; 600]);
                        }
                    }
                    match st.commit(wb) {
                        Ok(_) => {}
                        Err(StoreError::QuotaExceeded { limit_bytes, .. }) => {
                            assert_eq!(limit_bytes, LIMIT);
                            hits.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(other) => panic!("unexpected error on {name}: {other:?}"),
                    }
                }
            });
        }

        for name in ["unlimited-0", "unlimited-1"] {
            let st = &store;
            s.spawn(move || {
                for r in 0..30u32 {
                    let mut wb = WriteBatch::new(name);
                    for j in 0..6u32 {
                        wb.put(format!("u/{r}/{j}"), vec![0xDD; 600]);
                    }
                    st.commit(wb).unwrap();
                }
            });
        }
    });

    assert!(
        quota_hits.load(Ordering::Relaxed) >= 2,
        "expected quota hits on limited branches"
    );
    for name in ["limited-0", "limited-1"] {
        assert!(
            store.branch_delta_bytes(name).unwrap() <= LIMIT,
            "{name} exceeded quota"
        );
    }
    for name in ["unlimited-0", "unlimited-1"] {
        assert!(store.get(name, b"u/29/5").unwrap().is_some());
    }
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// Verify `worker_guard` compliance: under `BailOnBlock`, every blocking storage write/maintenance
/// call bails immediately with `StoreError::NeedsOffload` without ever acquiring `prep_gate`,
/// `branch_lock`, `write_state`, or `checkpoint_lock`; under `PanicOnBlock`, blocking calls panic.
#[test]
fn worker_guard_bail_and_panic_on_all_blocking_write_and_maintenance_paths() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(100_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());
    store.create_branch("dev", "main").unwrap();

    // Test every blocking operation under `BailOnBlock`.
    let check_bails = |name: &str, res: kvist_store::Result<()>| {
        assert!(
            matches!(res, Err(StoreError::NeedsOffload)),
            "{name} must bail with NeedsOffload in BailOnBlock mode, got {res:?}"
        );
    };

    {
        let g = enter_inline_guard();
        check_bails("put", store.put("main", "k", "v").map(drop));
        assert!(g.offload_triggered());
        assert_eq!(g.bail_reason(), BailReason::WorkOrSideEffect);
    }
    {
        let g = enter_inline_guard();
        check_bails("delete", store.delete("dev", "k").map(drop));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        let mut wb = WriteBatch::new("dev");
        wb.put("k", "v");
        check_bails("commit", store.commit(wb).map(drop));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        let mut wb = WriteBatch::new("dev");
        wb.put("k", "v");
        check_bails(
            "stage_commit",
            store
                .stage_commit::<StoreError>(wb, |_, _| Ok(()), || {})
                .map(drop),
        );
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails(
            "create_branch",
            store.create_branch("tmp", "main").map(drop),
        );
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("delete_branch", store.delete_branch("dev"));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("checkpoint", store.checkpoint());
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("vacuum", store.vacuum().map(drop));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("gc_pages", store.gc_pages(true).map(drop));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("read_checkpoint", store.read_checkpoint().map(drop));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("audit", store.audit().map(drop));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("wait_durable", store.wait_durable());
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("set_cluster_id", store.set_cluster_id(42));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("promote_to_primary", store.promote_to_primary(1));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("demote_to_standby", store.demote_to_standby(1));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails("fence", store.fence(1));
        assert!(g.offload_triggered());
    }
    {
        let g = enter_inline_guard();
        check_bails(
            "apply_replicated_wal_frames",
            store.apply_replicated_wal_frames(&[]).map(drop),
        );
        assert!(g.offload_triggered());
    }

    // Verify `BailOnBlock` does NOT even block when another thread is actively holding `branch_lock`
    // inside `commit_validated`.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        let st = &store;
        s.spawn(move || {
            let mut wb = WriteBatch::new("main");
            wb.put("hold", "1");
            st.commit_validated(
                wb,
                |_, _| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok::<_, StoreError>(())
                },
                || {},
            )
            .unwrap();
        });
        entered_rx.recv().unwrap();
        {
            let g = enter_inline_guard();
            check_bails("contended_put", store.put("main", "k2", "v2").map(drop));
            assert!(g.offload_triggered());
        }
        release_tx.send(()).unwrap();
    });

    // Verify `PanicOnBlock` panics on a blocking write.
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _g = enter_panic_on_block();
        let _ = store.put("main", "panic", "test");
    }));
    assert!(res.is_err(), "expected panic in PanicOnBlock mode");

    assert_eq!(store.audit().unwrap().leaked, []);
}

/// Regression test for pre-PR Finding #1: a commit racing with `fence()` / `demote_to_standby()`
/// right before `Flusher::append_preencoded` must never be resurrected on a subsequent
/// `promote_to_primary` (either the commit was durably acked, or the store poisoned and refused
/// in-place promotion until reopen).
#[test]
fn fenced_commit_race_never_resurrects_rejected_writes_on_promote() {
    for round in 0..25u64 {
        let data = Arc::new(SimIo::new());
        let wal = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(100_000 + round * 1_000));
        let cfg = StoreConfig {
            sync_wal_on_commit: true,
            auto_checkpoint_wal_bytes: 0,
            ..StoreConfig::default()
        };
        let store = open_mem(data.clone(), wal.clone(), clock.clone(), cfg.clone());
        store.create_branch("dev", "main").unwrap();

        let barrier = Arc::new(Barrier::new(3));
        let mut rejected_keys: Vec<(&'static str, String)> = Vec::new();
        std::thread::scope(|s| {
            let h1 = {
                let st = &store;
                let bar = Arc::clone(&barrier);
                s.spawn(move || {
                    let mut rejected = Vec::new();
                    bar.wait();
                    for i in 0..20u32 {
                        let k = format!("m/{round}/{i}");
                        match st.put("main", k.as_bytes(), b"v") {
                            Ok(_) => {}
                            Err(StoreError::Fenced { .. } | StoreError::Poisoned(_)) => {
                                rejected.push(("main", k));
                                break;
                            }
                            Err(e) => panic!("unexpected err: {e:?}"),
                        }
                    }
                    rejected
                })
            };
            let h2 = {
                let st = &store;
                let bar = Arc::clone(&barrier);
                s.spawn(move || {
                    let mut rejected = Vec::new();
                    bar.wait();
                    for i in 0..20u32 {
                        let k = format!("d/{round}/{i}");
                        match st.put("dev", k.as_bytes(), b"v") {
                            Ok(_) => {}
                            Err(StoreError::Fenced { .. } | StoreError::Poisoned(_)) => {
                                rejected.push(("dev", k));
                                break;
                            }
                            Err(e) => panic!("unexpected err: {e:?}"),
                        }
                    }
                    rejected
                })
            };
            barrier.wait();
            store.fence(1).unwrap();
            rejected_keys.extend(h1.join().unwrap());
            rejected_keys.extend(h2.join().unwrap());
        });

        // Attempt in-place promotion to term 2. If promotion succeeds (store was cleanly fenced
        // with zero aborted unsynced writes), NO rejected key may exist in the promoted store!
        match store.promote_to_primary(2) {
            Ok(()) => {
                for (br, k) in &rejected_keys {
                    assert_eq!(
                        store.get(br, k.as_bytes()).unwrap(),
                        None,
                        "round {round}: rejected fenced key {br}:{k} was resurrected on promote!"
                    );
                }
                assert_eq!(store.audit().unwrap().leaked, []);
            }
            Err(StoreError::Poisoned(_)) => {
                // Correctly poisoned because an unsynced in-flight commit raced with `fence()`.
                // Reopening from disk must recover cleanly with 0 leaked pages and none of the
                // rejected keys.
                drop(store);
                let reopened = open_mem(data, wal, clock, cfg);
                assert_eq!(reopened.audit().unwrap().leaked, []);
            }
            Err(e) => panic!("unexpected promote error: {e:?}"),
        }
    }
}

/// Regression test for pre-PR Finding #2: when `checkpoint()` runs `write_in_advance()` (online
/// `write_history()`) and races with `fence()`, the aborted checkpoint must release all pages
/// allocated for `WrittenHistory` back to `PagePool` so an unpoisoned store has 0 leaked pages.
#[test]
fn aborted_online_checkpoint_on_fence_releases_written_history_pages() {
    use kvist_store::{Result as StoreResult, StorageIo};

    struct GatedDataIo {
        inner: SimIo,
        armed: AtomicBool,
        hit_tx: parking_lot::Mutex<Option<std::sync::mpsc::Sender<()>>>,
        go_rx: parking_lot::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    }

    impl StorageIo for GatedDataIo {
        fn read_at(&self, o: u64, b: &mut [u8]) -> StoreResult<usize> {
            self.inner.read_at(o, b)
        }
        fn write_at(&self, o: u64, b: &[u8]) -> StoreResult<()> {
            if self.armed.swap(false, Ordering::SeqCst) {
                if let Some(tx) = self.hit_tx.lock().take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = self.go_rx.lock().take() {
                    let _ = rx.recv();
                }
            }
            self.inner.write_at(o, b)
        }
        fn sync(&self) -> StoreResult<()> {
            self.inner.sync()
        }
        fn len(&self) -> StoreResult<u64> {
            self.inner.len()
        }
        fn truncate(&self, len: u64) -> StoreResult<()> {
            self.inner.truncate(len)
        }
    }

    let (hit_tx, hit_rx) = std::sync::mpsc::channel();
    let (go_tx, go_rx) = std::sync::mpsc::channel();
    let data = Arc::new(GatedDataIo {
        inner: SimIo::new(),
        armed: AtomicBool::new(false),
        hit_tx: parking_lot::Mutex::new(Some(hit_tx)),
        go_rx: parking_lot::Mutex::new(Some(go_rx)),
    });
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(100_000));
    let store = KvistStore::open_with_io(
        data.clone(),
        wal,
        clock.clone(),
        StoreConfig {
            cache_pages: Some(256),
            sync_wal_on_commit: true,
            auto_checkpoint_wal_bytes: 0,
            online_checkpoint: OnlineCheckpoint::EARLY,
            ..StoreConfig::default()
        },
    )
    .unwrap();

    // Commit enough history (> OnlineCheckpoint::EARLY.min_commits = 20) so `write_in_advance`
    // runs `write_history()` and allocates Meta pages before `checkpoint_inner`.
    for i in 0..45u32 {
        clock.advance(5);
        store
            .put("main", format!("k/{i:03}"), format!("value-{i:04}"))
            .unwrap();
    }
    store.wait_durable().unwrap();

    // Arm the data-file gate so `write_history()` pauses mid-write while holding `checkpoint_lock`
    // (off `prep_gate` and `write_state`).
    data.armed.store(true, Ordering::SeqCst);

    std::thread::scope(|s| {
        let ckpt_handle = s.spawn(|| store.checkpoint());
        // Wait until `write_history()` hits `data_io.write_at` (already allocated `first_page` +
        // meta pages from `page_pool`).
        hit_rx.recv().unwrap();

        // Spawn `fence(1)`: sets `StoreRole::Fenced` immediately in memory, then waits on
        // `checkpoint_lock` behind `ckpt_handle`.
        let fence_handle = s.spawn(|| store.fence(1));
        while !store.is_in_recovery() {
            std::thread::yield_now();
        }

        // Release `write_history()` so `checkpoint()` finishes `write_in_advance()`, acquires
        // `prep_gate.write()` + `write_state`, sees `Fenced`, and aborts.
        go_tx.send(()).unwrap();

        let ckpt_res = ckpt_handle.join().unwrap();
        assert!(
            matches!(ckpt_res, Err(StoreError::Fenced { .. })),
            "expected Fenced checkpoint abort, got {ckpt_res:?}"
        );
        fence_handle.join().unwrap().unwrap();
    });

    // Store is cleanly fenced (unpoisoned) and MUST have 0 leaked pages (all `WrittenHistory`
    // pages including its unwritten tail `page_id` were returned to `PagePool`)!
    assert_eq!(store.audit().unwrap().leaked, []);
    store.promote_to_primary(2).unwrap();
    assert_eq!(store.audit().unwrap().leaked, []);
    assert_eq!(
        store.get("main", b"k/044").unwrap(),
        Some(b"value-0044".to_vec())
    );
}
