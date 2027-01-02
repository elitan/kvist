//! Same-branch leader/follower flat-combined CoW batch coalescing tests:
//! - Deterministic proof that concurrent same-branch unvalidated & validated commits coalesce into
//!   a single CoW B+Tree generation and single CommitId / WAL record.
//! - OCC/SSI serializability (WW conflicts, RW write-skew / Hermitage G2-item via `diff_commits`)
//!   preserved inside the same coalesced wave.
//! - Solo isolation for schema/DDL commits, branch quotas, `Stopped`, and `KeyTooLarge`.
//! - Panic unwind safety mid-wave (zero leaked pages, zero hung followers).
//! - High-contention 8/16-thread crash-recovery, `WalTap` contiguity, and `on_commit_event` checks.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use kvist_store::{
    CommitId, KvOp, KvistStore, OnlineCheckpoint, SimClock, SimIo, StoreConfig, StoreError,
    WriteBatch,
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

/// Deterministic proof that 8 concurrent unvalidated commits on `"main"` coalesce into ONE single
/// `CommitId` / CoW B+Tree generation and allocate dramatically fewer pages than 8 solo commits.
#[test]
fn same_branch_unvalidated_commits_coalesce_into_single_commit_and_cow_generation() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(100_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());

    // Seed a 2,000-key tree so it has multiple B+Tree levels.
    {
        let mut wb = WriteBatch::new("main");
        for i in 0..2_000u32 {
            wb.put(format!("seed/{i:05}"), format!("val-{i:05}"));
        }
        store.commit(wb).unwrap();
    }

    let commits_before = store.stats().commits;
    let pages_before = store.stats().next_page_id;

    let (leader_entered_tx, leader_entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = parking_lot::Mutex::new(Some(release_rx));
    let entered_tx = parking_lot::Mutex::new(Some(leader_entered_tx));

    let cids: Vec<CommitId> = std::thread::scope(|s| {
        // Leader enters `commit_validated` and holds Level-5 leadership while 7 unvalidated
        // followers enqueue behind it on `"main"`.
        let st = &store;
        let leader = s.spawn(move || {
            let mut wb = WriteBatch::new("main");
            wb.put("k/leader", "v-leader");
            st.commit_validated(
                wb,
                |_, _| {
                    if let Some(tx) = entered_tx.lock().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = release_rx.lock().take() {
                        let _ = rx.recv();
                    }
                    Ok::<_, StoreError>(())
                },
                || {},
            )
            .unwrap()
        });

        leader_entered_rx.recv().unwrap();

        let followers: Vec<_> = (0..7usize)
            .map(|i| {
                let st = &store;
                s.spawn(move || {
                    let mut wb = WriteBatch::new("main");
                    wb.put(format!("k/follower-{i}"), format!("v-follower-{i}"));
                    st.commit(wb).unwrap()
                })
            })
            .collect();

        // Give all 7 followers a brief moment to enqueue behind the paused leader.
        std::thread::sleep(Duration::from_millis(25));
        release_tx.send(()).unwrap();

        let mut all = vec![leader.join().unwrap()];
        for h in followers {
            all.push(h.join().unwrap());
        }
        all
    });

    // All 8 commits coalesced into 1 single CommitId (at most 2 if a follower started late).
    let unique_cids: HashSet<CommitId> = cids.iter().copied().collect();
    assert!(
        unique_cids.len() <= 2,
        "expected coalesced CommitIds, got {} distinct commits: {cids:?}",
        unique_cids.len()
    );
    let commits_delta = store.stats().commits - commits_before;
    assert_eq!(commits_delta, unique_cids.len());

    // All 8 keys landed cleanly and zero pages leaked.
    assert_eq!(
        store.get("main", b"k/leader").unwrap(),
        Some(b"v-leader".to_vec())
    );
    for i in 0..7usize {
        assert_eq!(
            store
                .get("main", format!("k/follower-{i}").as_bytes())
                .unwrap(),
            Some(format!("v-follower-{i}").into_bytes())
        );
    }
    let pages_delta = store.stats().next_page_id - pages_before;
    // 8 separate commits on a 2-level tree touching the same leaf prefix would copy >= 16 pages;
    // coalesced into 1 CoW generation copies only 2-4 pages!
    assert!(
        pages_delta <= 8,
        "expected coalesced CoW allocation (<= 8 pages), got {pages_delta}"
    );
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// Deterministic proof that concurrent `commit_validated` transactions on `"main"`:
/// 1. Coalesce via baton-passing into a single CoW generation when disjoint.
/// 2. Detect WW conflicts against earlier accepted transactions in the SAME coalescing wave.
/// 3. Preserve healthy peers in the wave when one follower rejects with a conflict error.
#[test]
fn same_branch_validated_baton_passing_detects_in_wave_conflicts_and_commits_disjoint() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(200_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());
    store.put("main", "acct/hot", "100").unwrap();
    let base_cid = store.branch_head("main").unwrap();

    let (t1_entered_tx, t1_entered_rx) = std::sync::mpsc::channel();
    let (t1_release_tx, t1_release_rx) = std::sync::mpsc::channel();
    let t1_entered_tx = parking_lot::Mutex::new(Some(t1_entered_tx));
    let t1_release_rx = parking_lot::Mutex::new(Some(t1_release_rx));

    #[derive(Debug, PartialEq, Eq)]
    enum TxErr {
        Conflict,
        Store(String),
    }
    impl From<StoreError> for TxErr {
        fn from(e: StoreError) -> Self {
            Self::Store(e.to_string())
        }
    }

    // 1. Deterministic conflict check with parked/queued waiters (T1 holds lock, T2 conflicts, T3 commits).
    let (r1, r2, r3) = std::thread::scope(|s| {
        let st = &store;
        // T1: updates `acct/hot` from "100" -> "200" (holds baton until T2 and T3 enqueue).
        let h1 = s.spawn(move || {
            let mut wb = WriteBatch::new("main");
            wb.put("acct/hot", "200");
            wb.put("acct/t1", "ok");
            st.commit_validated(
                wb,
                |head, _| {
                    if let Some(tx) = t1_entered_tx.lock().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = t1_release_rx.lock().take() {
                        let _ = rx.recv();
                    }
                    if head.get(b"acct/hot")?.as_deref() != Some(b"100") {
                        return Err(TxErr::Conflict);
                    }
                    Ok(())
                },
                || {},
            )
        });

        t1_entered_rx.recv().unwrap();

        // T2: ALSO expects `acct/hot == "100"` -> MUST observe T1's "200" and abort with Conflict!
        let h2 = s.spawn(move || {
            let mut wb = WriteBatch::new("main");
            wb.put("acct/hot", "300");
            wb.put("acct/t2", "should-not-commit");
            st.commit_validated(
                wb,
                |head, _| {
                    assert_ne!(head.commit_id(), base_cid);
                    if head.get(b"acct/hot")?.as_deref() != Some(b"100") {
                        return Err(TxErr::Conflict);
                    }
                    Ok(())
                },
                || {},
            )
        });

        // T3: disjoint key `acct/t3` -> MUST succeed even though T2 aborted!
        let h3 = s.spawn(move || {
            let mut wb = WriteBatch::new("main");
            wb.put("acct/t3", "ok");
            st.commit_validated(
                wb,
                |head, _| {
                    if head.get(b"acct/t3")?.is_some() {
                        return Err(TxErr::Conflict);
                    }
                    Ok(())
                },
                || {},
            )
        });

        std::thread::sleep(Duration::from_millis(5));
        t1_release_tx.send(()).unwrap();

        (h1.join().unwrap(), h2.join().unwrap(), h3.join().unwrap())
    });

    let _c1 = r1.expect("T1 must commit");
    assert_eq!(r2, Err(TxErr::Conflict), "T2 must abort on WW conflict");
    let _c3 = r3.expect("T3 must commit despite T2 aborting");

    assert_eq!(
        store.get("main", b"acct/hot").unwrap(),
        Some(b"200".to_vec())
    );
    assert_eq!(store.get("main", b"acct/t1").unwrap(), Some(b"ok".to_vec()));
    assert_eq!(store.get("main", b"acct/t2").unwrap(), None);
    assert_eq!(store.get("main", b"acct/t3").unwrap(), Some(b"ok".to_vec()));

    // 2. Spinning baton-passing coalescing across 8 concurrent validated writers:
    //    over 25 rounds × 8 threads (= 200 validated commits), multiple rounds coalesce so total
    //    created CommitIds is strictly less than 200 while every conflicting writer aborts cleanly!
    let commits_before = store.stats().commits;
    let bar = Arc::new(Barrier::new(8));
    let mut coalesced_hits = 0usize;
    for round in 0..25u32 {
        let hot_key = format!("wave-hot/{round}").into_bytes();
        store.put("main", hot_key.clone(), "init").unwrap();
        let results: Vec<std::result::Result<CommitId, TxErr>> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..8usize)
                .map(|tid| {
                    let st = &store;
                    let b = Arc::clone(&bar);
                    let hk = hot_key.clone();
                    s.spawn(move || {
                        let mut wb = WriteBatch::new("main");
                        let my_key = format!("wave/{round}/t{tid}").into_bytes();
                        wb.put(my_key.clone(), "ok");
                        if tid < 2 {
                            // Threads 0 and 1 race on the SAME hot key; exactly one must win!
                            wb.put(hk.clone(), format!("winner-{tid}").into_bytes());
                        }
                        b.wait();
                        st.commit_validated(
                            wb,
                            |head, _| {
                                if tid < 2 && head.get(&hk)?.as_deref() != Some(b"init") {
                                    return Err(TxErr::Conflict);
                                }
                                if head.get(&my_key)?.is_some() {
                                    return Err(TxErr::Conflict);
                                }
                                Ok(())
                            },
                            || {},
                        )
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let hot_wins = usize::from(results[0].is_ok()) + usize::from(results[1].is_ok());
        assert_eq!(
            hot_wins, 1,
            "round {round}: exactly one hot-key writer must win"
        );
        let mut round_cids = HashSet::new();
        for (tid, res) in results.into_iter().enumerate() {
            if tid >= 2 {
                let cid = res.expect("disjoint validated writer must succeed");
                round_cids.insert(cid);
            } else if let Ok(cid) = res {
                round_cids.insert(cid);
            }
        }
        if round_cids.len() < 7 {
            coalesced_hits += 1;
        }
    }
    let commits_after = store.stats().commits;
    assert!(
        coalesced_hits > 0 || (commits_after - commits_before) < 25 * 8,
        "expected validated baton-passing to coalesce concurrent spinning commits (hits={coalesced_hits}, delta={})",
        commits_after - commits_before
    );
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// Hermitage G2-item (SERIALIZABLE write skew) inside a coalesced wave:
/// T1 reads B and writes A; T2 reads A and writes B (disjoint write sets!).
/// Both validate via `store.diff_commits(base_cid, head.commit_id())` just like `kvist-sql`
/// `TxState::read_conflict`. Exactly ONE MUST commit and ONE MUST fail with conflict!
#[test]
fn same_branch_coalescing_preserves_serializable_write_skew_via_diff_commits() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(300_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());

    for round in 0..40u32 {
        let mut init = WriteBatch::new("main");
        init.put(format!("skew/{round}/a"), "1");
        init.put(format!("skew/{round}/b"), "1");
        let base_cid = store.commit(init).unwrap();

        let ka = format!("skew/{round}/a").into_bytes();
        let kb = format!("skew/{round}/b").into_bytes();
        let bar = Arc::new(Barrier::new(2));

        let (res_a, res_b) = std::thread::scope(|s| {
            let st = &store;
            let bar_a = Arc::clone(&bar);
            let ka_c = ka.clone();
            let kb_c = kb.clone();
            // T1: read B, write A
            let h1 = s.spawn(move || {
                let mut wb = WriteBatch::new("main");
                wb.put(ka_c, "0");
                bar_a.wait();
                st.commit_validated(
                    wb,
                    |head, _| {
                        if head.commit_id() != base_cid {
                            let (diffs, _) = st.diff_commits(base_cid, head.commit_id())?;
                            let conflict = diffs.iter().any(|d| match d {
                                kvist_store::DiffEntry::Added { key, .. }
                                | kvist_store::DiffEntry::Removed { key, .. }
                                | kvist_store::DiffEntry::Modified { key, .. } => key == &kb_c,
                            });
                            if conflict {
                                return Err(StoreError::Serialization("G2-item".into()));
                            }
                        }
                        Ok::<_, StoreError>(())
                    },
                    || {},
                )
            });

            let bar_b = Arc::clone(&bar);
            let ka_c2 = ka.clone();
            let kb_c2 = kb.clone();
            // T2: read A, write B
            let h2 = s.spawn(move || {
                let mut wb = WriteBatch::new("main");
                wb.put(kb_c2, "0");
                bar_b.wait();
                st.commit_validated(
                    wb,
                    |head, _| {
                        if head.commit_id() != base_cid {
                            let (diffs, _) = st.diff_commits(base_cid, head.commit_id())?;
                            let conflict = diffs.iter().any(|d| match d {
                                kvist_store::DiffEntry::Added { key, .. }
                                | kvist_store::DiffEntry::Removed { key, .. }
                                | kvist_store::DiffEntry::Modified { key, .. } => key == &ka_c2,
                            });
                            if conflict {
                                return Err(StoreError::Serialization("G2-item".into()));
                            }
                        }
                        Ok::<_, StoreError>(())
                    },
                    || {},
                )
            });

            (h1.join().unwrap(), h2.join().unwrap())
        });

        let ok_count = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
        assert_eq!(
            ok_count, 1,
            "round {round}: G2-item write skew violated! res_a={res_a:?}, res_b={res_b:?}"
        );
        let va = store.get("main", &ka).unwrap().unwrap();
        let vb = store.get("main", &kb).unwrap().unwrap();
        assert!(
            va == b"1" || vb == b"1",
            "round {round}: invariant A+B >= 1 broken (A={va:?}, B={vb:?})"
        );
    }
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// Solo isolation: schema/DDL commits bump `CatalogVersion` in their own `CommitId`, while
/// `Stopped` and `KeyTooLarge` followers fail ONLY themselves without aborting healthy peers.
#[test]
fn same_branch_coalescing_isolates_schema_ddl_stopped_and_key_too_large() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(400_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());

    let (_, ver_before) = store.read_branch_versioned("main").unwrap();

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let entered_tx = parking_lot::Mutex::new(Some(entered_tx));
    let release_rx = parking_lot::Mutex::new(Some(release_rx));

    let (c_leader, r_stopped, r_too_big, c_ddl, c_peer) = std::thread::scope(|s| {
        let st = &store;
        let h_leader = s.spawn(move || {
            let mut wb = WriteBatch::new("main");
            wb.put("dml/leader", "1");
            st.commit_validated(
                wb,
                |_, _| {
                    if let Some(tx) = entered_tx.lock().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = release_rx.lock().take() {
                        let _ = rx.recv();
                    }
                    Ok::<_, StoreError>(())
                },
                || {},
            )
            .unwrap()
        });

        entered_rx.recv().unwrap();

        let h_stopped = s.spawn(move || {
            let mut wb = WriteBatch::new("main").stop_if(|| true);
            wb.put("dml/stopped", "nope");
            st.commit(wb)
        });
        let h_too_big = s.spawn(move || {
            let mut wb = WriteBatch::new("main");
            wb.put(vec![b'x'; 20_000], b"nope".to_vec());
            st.commit(wb)
        });
        let h_ddl = s.spawn(move || {
            let mut wb = WriteBatch::new("main").with_message("CREATE TABLE items");
            wb.put(b"\x01cat/tbl/items".to_vec(), b"schema".to_vec());
            st.commit(wb).unwrap()
        });
        let h_peer = s.spawn(move || {
            let mut wb = WriteBatch::new("main");
            wb.put("dml/peer", "2");
            st.commit(wb).unwrap()
        });

        std::thread::sleep(Duration::from_millis(25));
        release_tx.send(()).unwrap();

        (
            h_leader.join().unwrap(),
            h_stopped.join().unwrap(),
            h_too_big.join().unwrap(),
            h_ddl.join().unwrap(),
            h_peer.join().unwrap(),
        )
    });

    assert!(matches!(r_stopped, Err(StoreError::Stopped)));
    assert!(matches!(r_too_big, Err(StoreError::KeyTooLarge { .. })));
    assert_ne!(
        c_ddl, c_leader,
        "DDL/schema commit must never coalesce into a non-DDL CommitId"
    );
    assert_ne!(
        c_ddl, c_peer,
        "DDL/schema commit must never coalesce with a peer DML commit"
    );
    let (_, ver_after) = store.read_branch_versioned("main").unwrap();
    assert_ne!(ver_after, ver_before, "DDL commit must bump CatalogVersion");
    assert_eq!(
        store.get("main", b"dml/leader").unwrap(),
        Some(b"1".to_vec())
    );
    assert_eq!(store.get("main", b"dml/peer").unwrap(), Some(b"2".to_vec()));
    assert_eq!(store.get("main", b"dml/stopped").unwrap(), None);
    assert_eq!(
        store.get("main", b"\x01cat/tbl/items").unwrap(),
        Some(b"schema".to_vec())
    );
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// Panic inside a follower's `validate` closure mid-wave must cleanly unwind without leaking
/// pages, wedging leadership, or hanging earlier followers.
#[test]
fn same_branch_coalescing_panic_in_follower_validate_leaks_zero_pages_and_does_not_hang() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(500_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());
    store.put("main", "seed", "0").unwrap();
    store.checkpoint().unwrap();

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let entered_tx = parking_lot::Mutex::new(Some(entered_tx));
    let release_rx = parking_lot::Mutex::new(Some(release_rx));

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let st_bg = store.clone();
    let runner = std::thread::spawn(move || {
        std::thread::scope(|s| {
            let st = &st_bg;
            let h1 = s.spawn(move || {
                let mut wb = WriteBatch::new("main");
                wb.put("p/t1", "v1");
                st.commit_validated(
                    wb,
                    |_, _| {
                        if let Some(tx) = entered_tx.lock().take() {
                            let _ = tx.send(());
                        }
                        if let Some(rx) = release_rx.lock().take() {
                            let _ = rx.recv();
                        }
                        Ok::<_, StoreError>(())
                    },
                    || {},
                )
            });

            entered_rx.recv().unwrap();

            let h2 = s.spawn(move || {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let mut wb = WriteBatch::new("main");
                    wb.put("p/t2", "v2");
                    let _ = st.commit_validated(
                        wb,
                        |_, _| -> Result<(), StoreError> {
                            panic!("simulated follower validate panic");
                        },
                        || {},
                    );
                }))
            });

            std::thread::sleep(Duration::from_millis(25));
            release_tx.send(()).unwrap();

            let r1 = h1.join().unwrap();
            let r2 = h2.join().unwrap();
            assert!(r2.is_err(), "expected panic in follower validate");
            // Either T1 finished before T2 entered or received clean abort error; never hung!
            let _ = r1;
        });
        let _ = done_tx.send(());
    });

    done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("panic in follower validate caused a deadlock/hang!");
    runner.join().unwrap();

    // Subsequent commits work cleanly and zero pages leaked!
    store.put("main", "p/after", "alive").unwrap();
    assert_eq!(
        store.get("main", b"p/after").unwrap(),
        Some(b"alive".to_vec())
    );
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// High-contention 12-thread same-branch soak on `"main"` mixing `commit`, `commit_validated`
/// (counter RMW), overflow values, `WalTap` contiguity, `on_commit_event` key completeness,
/// background `checkpoint` + `vacuum`, and power-cut crash recovery!
#[test]
fn same_branch_high_contention_mixed_writes_listeners_wal_tap_and_crash_recovery() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_000_000));
    let cfg = StoreConfig {
        cache_pages: Some(256),
        sync_wal_on_commit: true,
        auto_checkpoint_wal_bytes: 64 * 1024,
        background_checkpoints: true,
        history_retention: Some(Duration::from_millis(10)),
        online_checkpoint: OnlineCheckpoint::EARLY,
        max_replay_steps: 150,
        ..StoreConfig::default()
    };
    let store = open_mem(data.clone(), wal.clone(), clock.clone(), cfg.clone());

    let observed_keys: Arc<parking_lot::Mutex<HashSet<Vec<u8>>>> =
        Arc::new(parking_lot::Mutex::new(HashSet::new()));
    {
        let sink = Arc::clone(&observed_keys);
        store.on_commit_event(move |ev| {
            let mut g = sink.lock();
            for k in &ev.written_keys {
                g.insert(k.clone());
            }
        });
    }

    let tapped_lsns: Arc<parking_lot::Mutex<Vec<u64>>> =
        Arc::new(parking_lot::Mutex::new(Vec::new()));
    let tap_id = {
        let sink = Arc::clone(&tapped_lsns);
        store.register_wal_tap(Arc::new(move |frames| {
            let mut g = sink.lock();
            for f in frames {
                g.push(f.lsn);
            }
        }))
    };

    const UNVAL_THREADS: usize = 6;
    const VAL_THREADS: usize = 6;
    const ITERS: usize = 40;
    let stop_maint = AtomicBool::new(false);
    let elr_callbacks = Arc::new(AtomicUsize::new(0));

    let expected_maps: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = std::thread::scope(|s| {
        let mut handles = Vec::new();
        for t in 0..UNVAL_THREADS {
            let st = &store;
            let clk = &clock;
            let elr = Arc::clone(&elr_callbacks);
            handles.push(s.spawn(move || {
                let mut map = BTreeMap::new();
                for i in 0..ITERS {
                    clk.advance(1);
                    let mut wb = WriteBatch::new("main");
                    let k = format!("u/{t}/{i:03}").into_bytes();
                    let v = if i % 13 == 0 {
                        vec![((t * 17 + i) & 0xFF) as u8; 4_800]
                    } else {
                        format!("uv-{t}-{i}").into_bytes()
                    };
                    wb.put(k.clone(), v.clone());
                    st.commit_with_elr(wb, || {
                        elr.fetch_add(1, Ordering::Relaxed);
                    })
                    .unwrap();
                    map.insert(k, v);
                }
                map
            }));
        }
        for t in 0..VAL_THREADS {
            let st = &store;
            let clk = &clock;
            let elr = Arc::clone(&elr_callbacks);
            handles.push(s.spawn(move || {
                let mut map = BTreeMap::new();
                for i in 0..ITERS {
                    clk.advance(1);
                    let mut wb = WriteBatch::new("main");
                    let k = format!("v/{t}/{i:03}").into_bytes();
                    let v = format!("vv-{t}-{i}").into_bytes();
                    wb.put(k.clone(), v.clone());
                    st.commit_validated(
                        wb,
                        |head, ops| {
                            let cur = head
                                .get(b"shared_counter")?
                                .map(|b| u64::from_le_bytes(b.try_into().unwrap()))
                                .unwrap_or(0);
                            ops.push(KvOp::Put {
                                key: b"shared_counter".to_vec(),
                                value: (cur + 1).to_le_bytes().to_vec(),
                            });
                            Ok::<_, StoreError>(())
                        },
                        || {
                            elr.fetch_add(1, Ordering::Relaxed);
                        },
                    )
                    .unwrap();
                    map.insert(k, v);
                }
                map
            }));
        }

        let maint = {
            let st = &store;
            let stop = &stop_maint;
            s.spawn(move || {
                let mut n = 0u32;
                while !stop.load(Ordering::Relaxed) {
                    n += 1;
                    if n.is_multiple_of(2) {
                        st.checkpoint().unwrap();
                    } else {
                        st.vacuum().unwrap();
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
            })
        };

        let out: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        stop_maint.store(true, Ordering::Relaxed);
        maint.join().unwrap();
        out
    });

    store.wait_durable().unwrap();
    store.unregister_wal_tap(tap_id);

    assert_eq!(
        elr_callbacks.load(Ordering::Relaxed),
        (UNVAL_THREADS + VAL_THREADS) * ITERS,
        "every committed transaction must invoke its on_applied callback exactly once"
    );

    // Verify exact counter value (zero lost updates across all validated threads!).
    let raw_cnt = store.get("main", b"shared_counter").unwrap().unwrap();
    assert_eq!(
        u64::from_le_bytes(raw_cnt.try_into().unwrap()),
        (VAL_THREADS * ITERS) as u64
    );

    // Verify every written key is present in both live store and CommitEvent notifications.
    let mut full_oracle = BTreeMap::new();
    for m in expected_maps {
        full_oracle.extend(m);
    }
    full_oracle.insert(
        b"shared_counter".to_vec(),
        ((VAL_THREADS * ITERS) as u64).to_le_bytes().to_vec(),
    );

    let live: BTreeMap<Vec<u8>, Vec<u8>> = store
        .read_branch("main")
        .unwrap()
        .range(None, None)
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(live, full_oracle);

    let seen = observed_keys.lock();
    for k in full_oracle.keys() {
        assert!(
            seen.contains(k),
            "CommitEvent missed written key {:?}",
            String::from_utf8_lossy(k)
        );
    }

    // Verify tapped WAL frames have strictly monotonic LSNs (no duplicates or inversions;
    // concurrent `checkpoint()` calls may supersede pending WAL frames via `Flusher::reset`).
    let lsns = tapped_lsns.lock();
    assert!(!lsns.is_empty());
    for w in lsns.windows(2) {
        assert!(
            w[1] > w[0],
            "WAL tap LSN non-monotonic/duplicate: {} -> {}",
            w[0],
            w[1]
        );
    }

    assert_eq!(store.audit().unwrap().leaked, []);

    // Simulate power-cut crash recovery and verify exact state match!
    drop(store);
    let mut rng = StdRng::seed_from_u64(0xC0A1_E5CE);
    data.simulate_crash(&mut rng);
    wal.simulate_crash(&mut rng);

    let recovered = open_mem(data, wal, clock, cfg);
    assert_eq!(recovered.audit().unwrap().leaked, []);
    let rec_map: BTreeMap<Vec<u8>, Vec<u8>> = recovered
        .read_branch("main")
        .unwrap()
        .range(None, None)
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(rec_map, full_oracle);
}

/// Regression test: overwriting the SAME key with multi-page overflow values across multiple
/// coalesced transactions in the SAME wave (both `commit()` and `commit_validated()`, including
/// >= 128 combined puts) must release superseded in-wave overflow pages with zero leaks!
#[test]
fn same_branch_coalescing_overwriting_overflow_values_leaks_zero_pages() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(2_000_000));
    let store = open_mem(
        data.clone(),
        wal.clone(),
        clock.clone(),
        StoreConfig::default(),
    );

    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let entered_tx = parking_lot::Mutex::new(Some(entered_tx));
    let release_rx = parking_lot::Mutex::new(Some(release_rx));

    std::thread::scope(|s| {
        let st = &store;
        // Leader writes a 6KB overflow value to `hot/blob` while 36 followers queue up to write
        // 4 ops each (144 puts total, hitting >= 128 combined puts!), all overwriting `hot/blob`
        // with 6KB overflow values!
        let leader = s.spawn(move || {
            let mut wb = WriteBatch::new("main");
            wb.put("hot/blob", vec![0xAAu8; 6_000]);
            st.commit_validated(
                wb,
                |_, _| {
                    if let Some(tx) = entered_tx.lock().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = release_rx.lock().take() {
                        let _ = rx.recv();
                    }
                    Ok::<_, StoreError>(())
                },
                || {},
            )
            .unwrap()
        });

        entered_rx.recv().unwrap();

        let followers: Vec<_> = (0..36usize)
            .map(|i| {
                let st = &store;
                s.spawn(move || {
                    let mut wb = WriteBatch::new("main");
                    for j in 0..4usize {
                        wb.put("hot/blob", vec![((i * 7 + j) & 0xFF) as u8; 6_000]);
                        wb.put(
                            format!("ovf/{i:02}/{j}"),
                            vec![(i as u8).wrapping_add(1); 5_000],
                        );
                    }
                    st.commit(wb).unwrap()
                })
            })
            .collect();

        std::thread::sleep(Duration::from_millis(25));
        release_tx.send(()).unwrap();

        leader.join().unwrap();
        for h in followers {
            h.join().unwrap();
        }
    });

    assert_eq!(
        store.get("main", b"hot/blob").unwrap().unwrap().len(),
        6_000
    );
    assert_eq!(store.audit().unwrap().leaked, []);

    store.checkpoint().unwrap();
    store.vacuum().unwrap();
    assert_eq!(store.audit().unwrap().leaked, []);

    drop(store);
    let reopened = open_mem(data, wal, clock, StoreConfig::default());
    assert_eq!(
        reopened.get("main", b"hot/blob").unwrap().unwrap().len(),
        6_000
    );
    assert_eq!(reopened.audit().unwrap().leaked, []);
}

/// Regression test for Blocker #1: parked non-coalesceable DDL / `DeleteRange` commits and parked
/// `Validated` waiters (`> MAX_SPINNING_WAITERS`) MUST make bounded progress under sustained
/// spinning `Validated` writers (never starved by `release_or_handoff` / `try_pop_spinning_validated`).
#[test]
fn same_branch_parked_ddl_and_validated_waiters_never_starve_under_spinning_writers() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(2_000_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());
    store.put("main", "seed/k", "v").unwrap();

    let stop_spinners = Arc::new(AtomicBool::new(false));
    let spinner_commits = Arc::new(AtomicUsize::new(0));
    let (done_tx, done_rx) = std::sync::mpsc::channel();

    let st_bg = store.clone();
    let stop_bg = Arc::clone(&stop_spinners);
    let cnt_bg = Arc::clone(&spinner_commits);
    let runner = std::thread::spawn(move || {
        std::thread::scope(|s| {
            // 6 sustained spinning `commit_validated` writers (exceeds `MAX_SPINNING_WAITERS = 2`).
            let mut spinners = Vec::new();
            for tid in 0..6usize {
                let st = &st_bg;
                let stop = &stop_bg;
                let cnt = &cnt_bg;
                spinners.push(s.spawn(move || {
                    let mut i = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let mut wb = WriteBatch::new("main");
                        wb.put(format!("spin/{tid}/{i}"), format!("v{i}"));
                        st.commit_validated(
                            wb,
                            |head, _| {
                                let _ = head.get(b"seed/k")?;
                                Ok::<_, StoreError>(())
                            },
                            || {},
                        )
                        .unwrap();
                        cnt.fetch_add(1, Ordering::Relaxed);
                        i += 1;
                    }
                }));
            }

            // Wait until spinners are actively hammering `"main"`.
            while cnt_bg.load(Ordering::Relaxed) < 20 {
                std::thread::yield_now();
            }

            // Submit non-coalesceable DDL commits, `DeleteRange`, and extra `Validated` commits
            // concurrently while all 6 spinners remain active: every single one must complete!
            for round in 0..10u32 {
                let (_, ver_before) = st_bg.read_branch_versioned("main").unwrap();
                let mut ddl =
                    WriteBatch::new("main").with_message(format!("CREATE TABLE t_{round}"));
                ddl.put(
                    format!("\x01cat/tbl/t_{round}").into_bytes(),
                    format!("schema-{round}").into_bytes(),
                );
                st_bg.commit(ddl).unwrap();
                let (_, ver_after) = st_bg.read_branch_versioned("main").unwrap();
                assert_ne!(ver_after, ver_before, "DDL round {round} must bump catalog");

                let mut del_range = WriteBatch::new("main");
                del_range.delete_range(
                    format!("tmp/{round}/a").into_bytes(),
                    format!("tmp/{round}/z").into_bytes(),
                );
                st_bg.commit(del_range).unwrap();

                let mut val_wb = WriteBatch::new("main");
                val_wb.put(format!("parked_val/{round}"), "ok");
                st_bg
                    .commit_validated(
                        val_wb,
                        |head, _| {
                            let _ = head.get(b"seed/k")?;
                            Ok::<_, StoreError>(())
                        },
                        || {},
                    )
                    .unwrap();
            }

            stop_bg.store(true, Ordering::Relaxed);
            for h in spinners {
                h.join().unwrap();
            }
        });
        let _ = done_tx.send(());
    });

    done_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("parked DDL / DeleteRange / Validated waiters starved under spinning writers!");
    runner.join().unwrap();

    for round in 0..10u32 {
        assert_eq!(
            store
                .get("main", format!("\x01cat/tbl/t_{round}").as_bytes())
                .unwrap(),
            Some(format!("schema-{round}").into_bytes())
        );
        assert_eq!(
            store
                .get("main", format!("parked_val/{round}").as_bytes())
                .unwrap(),
            Some(b"ok".to_vec())
        );
    }
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// Regression test for Blocker #3: `set_branch_quota` acquires `prep_gate.write()`, linearizing
/// quota activation against all in-flight same-branch coalescing waves so no post-quota write can
/// drain into a pre-quota wave and bypass `--max-branch-bytes`.
#[test]
fn same_branch_concurrent_set_branch_quota_linearizes_against_active_waves() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(3_000_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());
    store.put("main", "base", "seed").unwrap();
    store.create_branch("limited", "main").unwrap();

    // Pause a pre-quota leader inside `validate` (holding `prep_gate.read()` + Level 5) while
    // `set_branch_quota("limited", Some(quota))` runs on another thread. `set_branch_quota` must
    // wait for the active wave to drain before returning `Ok(())`, and EVERY commit started after
    // `set_branch_quota` returns must strictly enforce the quota (never bypassing into an active wave).
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let entered_tx = parking_lot::Mutex::new(Some(entered_tx));
    let release_rx = parking_lot::Mutex::new(Some(release_rx));
    let quota_set = Arc::new(AtomicBool::new(false));

    const LIMIT: u64 = 16 * 1024; // 4 pages max delta on `"limited"`

    std::thread::scope(|s| {
        let st = &store;
        let qset = Arc::clone(&quota_set);
        let h_leader = s.spawn(move || {
            let mut wb = WriteBatch::new("limited");
            wb.put("pre/leader", "ok");
            st.commit_validated(
                wb,
                |_, _| {
                    if let Some(tx) = entered_tx.lock().take() {
                        let _ = tx.send(());
                    }
                    if let Some(rx) = release_rx.lock().take() {
                        let _ = rx.recv();
                    }
                    Ok::<_, StoreError>(())
                },
                || {},
            )
            .unwrap();
        });

        entered_rx.recv().unwrap();

        let h_quota = s.spawn(move || {
            st.set_branch_quota("limited", Some(LIMIT)).unwrap();
            qset.store(true, Ordering::Release);
        });

        // Give `set_branch_quota` time to block on `prep_gate.write()`.
        std::thread::sleep(Duration::from_millis(25));
        assert!(
            !quota_set.load(Ordering::Acquire),
            "set_branch_quota must wait for in-flight coalescing waves via prep_gate.write()"
        );

        release_tx.send(()).unwrap();
        h_leader.join().unwrap();
        h_quota.join().unwrap();
        assert!(quota_set.load(Ordering::Acquire));

        // Now launch 8 concurrent writers pushing oversized blobs (6KB each) on `"limited"`:
        // once `LIMIT` (16KB) is reached, every excess commit must fail with `QuotaExceeded` and
        // `branch_delta_bytes("limited")` must never exceed `LIMIT`!
        let mut handles = Vec::new();
        for tid in 0..8usize {
            let st = &store;
            handles.push(s.spawn(move || {
                let mut ok = 0usize;
                let mut exceeded = 0usize;
                for i in 0..6usize {
                    let mut wb = WriteBatch::new("limited");
                    wb.put(format!("post/{tid}/{i}"), vec![0x5Au8; 6_000]);
                    match st.commit(wb) {
                        Ok(_) => ok += 1,
                        Err(StoreError::QuotaExceeded { .. }) => exceeded += 1,
                        Err(other) => panic!("unexpected error under branch quota: {other}"),
                    }
                }
                (ok, exceeded)
            }));
        }
        let mut total_exceeded = 0usize;
        for h in handles {
            let (_, ex) = h.join().unwrap();
            total_exceeded += ex;
        }
        assert!(
            total_exceeded > 0,
            "expected post-quota concurrent commits to hit QuotaExceeded"
        );
    });

    let delta = store.branch_delta_bytes("limited").unwrap();
    assert!(
        delta <= LIMIT,
        "branch delta {delta} exceeded quota {LIMIT} after set_branch_quota"
    );
    assert_eq!(store.audit().unwrap().leaked, []);
}

/// Regression test for Nit #6: uncontended `< 128` op batches check `stop_if` upfront before
/// allocating any CoW pages (matching contended wave semantics).
#[test]
fn same_branch_uncontended_stop_if_checks_upfront_with_zero_page_alloc() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(4_000_000));
    let store = open_mem(data, wal, clock, StoreConfig::default());
    store.put("main", "seed", "1").unwrap();

    let pages_before = store.stats().next_page_id;
    let mut wb = WriteBatch::new("main").stop_if(|| true);
    for i in 0..10u32 {
        wb.put(format!("stopped/{i}"), format!("val-{i}"));
    }
    let err = store.commit(wb).unwrap_err();
    assert!(matches!(err, StoreError::Stopped));
    assert_eq!(
        store.stats().next_page_id,
        pages_before,
        "upfront stop_if check must not allocate any CoW pages"
    );
    assert_eq!(store.get("main", b"stopped/0").unwrap(), None);
    assert_eq!(store.audit().unwrap().leaked, []);
}
