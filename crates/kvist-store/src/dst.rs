//! Deterministic Simulation Testing (DST) harness for `KvistStore`.
//!
//! Fuzzes randomized KV writes (including >4KB overflow values), deletes, range scans,
//! branching, snapshots, PITR time-travel, O(delta) diffs, 3-way merges, checkpoints,
//! epoch GC, and **sudden power cuts with torn writes** against a simple `BTreeMap` oracle.
//! After a vacuum or a crash, every page of the data file must be in use or free, never both.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::btree::DiffEntry;
use crate::dag::MergeStrategy;
use crate::error::Result;
use crate::io::{Clock, SimClock, SimFaultConfig, SimFaultStats, SimIo, StorageIo};
use crate::store::{KvistStore, OnlineCheckpoint, StoreConfig, WriteBatch};

/// Short enough that every vacuum drops something.
const HISTORY_RETENTION: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub struct DstReport {
    pub seed: u64,
    pub total_ops: usize,
    pub crashes_survived: usize,
    /// Crashes before the recovery from the previous one was done.
    pub crashes_in_recovery: usize,
    pub checkpoints: usize,
    pub merges: usize,
    pub diffs_verified: usize,
    pub pages_reclaimed: usize,
}

/// The power goes out again after a number of writes and syncs, counted over both files.
struct PowerCut {
    disk: Arc<SimIo>,
    left: Arc<AtomicUsize>,
}

impl PowerCut {
    fn step(&self) -> Result<()> {
        let dec = |n: usize| n.checked_sub(1);
        match (self.left).try_update(Ordering::Relaxed, Ordering::Relaxed, dec) {
            Ok(_) => Ok(()),
            Err(_) => Err(std::io::Error::other("power cut").into()),
        }
    }
}

impl StorageIo for PowerCut {
    fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
        self.disk.read_at(o, b)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
        self.step()?;
        self.disk.write_at(o, b)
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

/// An audit reads the trees of all commits. In long runs that gets slow, so only some steps do it
/// after this one.
const AUDIT_ALWAYS: usize = 3_000;

/// Every tree must be sound, and no page may be lost or used twice.
fn audit(store: &KvistStore, ctx: &str) {
    let audit = (store.audit()).unwrap_or_else(|e| panic!("{ctx}: audit: {e}"));
    assert!(audit.leaked.is_empty(), "{ctx}: {audit:?}");
}

/// Run a simulation with `seed` for `num_ops` randomized operations. The operations are always the
/// same for a seed. The order of the writes to disk is not: the store has threads of its own.
/// Panics with exact seed & op index if any invariant ever diverges from the oracle.
pub fn run_dst(seed: u64, num_ops: usize) -> DstReport {
    let mut rng = StdRng::seed_from_u64(seed);
    let data_io = Arc::new(SimIo::new());
    let wal_io = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));

    let config = StoreConfig {
        cache_pages: Some(128), // Small cache forces heavy eviction + disk reads!
        sync_wal_on_commit: true,
        auto_checkpoint_wal_bytes: 32 * 1024, // Frequent checkpoints
        background_checkpoints: false,
        history_retention: Some(HISTORY_RETENTION),
        history_policy: None,
        max_branch_bytes: None,
        online_checkpoint: OnlineCheckpoint::EARLY,
        max_replay_steps: 150,
        ..StoreConfig::default()
    };

    let mut store = KvistStore::open_with_io(
        data_io.clone(),
        wal_io.clone(),
        clock.clone(),
        config.clone(),
    )
    .expect("open initial store");

    // Reference oracle: branch_name -> BTreeMap<key, val>, snapshot_name -> BTreeMap<key, val>
    // Sorted, since a seed picks branches and snapshots by their position.
    let mut oracle_branches: BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
    oracle_branches.insert("main".into(), BTreeMap::new());
    let mut oracle_snapshots: BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();

    let mut next_branch_num = 1usize;
    let mut next_snap_num = 1usize;
    let mut vacuums = 0usize;
    let mut report = DstReport {
        seed,
        total_ops: num_ops,
        crashes_survived: 0,
        crashes_in_recovery: 0,
        checkpoints: 0,
        merges: 0,
        diffs_verified: 0,
        pages_reclaimed: 0,
    };

    let key_space = 250usize;

    for step in 0..num_ops {
        clock.advance(rng.random_range(1..50));
        let branch_names: Vec<String> = oracle_branches.keys().cloned().collect();
        let active_branch = branch_names[rng.random_range(0..branch_names.len())].clone();

        let action: u8 = rng.random_range(0..100);
        match action {
            // 0..45: Batched Put / Delete (including large overflow values!)
            0..45 => {
                let batch_len = rng.random_range(1..=12);
                let mut wb = WriteBatch::new(&active_branch);
                let oracle_map = oracle_branches.get_mut(&active_branch).unwrap();
                for _ in 0..batch_len {
                    let k_idx = rng.random_range(0..key_space);
                    let key = format!("k/{:04}/sub", k_idx).into_bytes();
                    if rng.random_bool(0.75) {
                        let val_len = if rng.random_bool(0.08) {
                            // Overflow value spanning multiple 4KB pages!
                            rng.random_range(1200..9500)
                        } else {
                            rng.random_range(0..120)
                        };
                        let mut val = vec![0u8; val_len];
                        rng.fill(&mut val[..]);
                        wb.put(key.clone(), val.clone());
                        oracle_map.insert(key, val);
                    } else {
                        wb.delete(key.clone());
                        oracle_map.remove(&key);
                    }
                }
                store
                    .commit(wb)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step}: commit failed: {e}"));
            }
            // 45..55: Create branch
            45..55 if oracle_branches.len() < 12 => {
                let new_name = format!("br-{next_branch_num}");
                next_branch_num += 1;
                store
                    .create_branch(&new_name, &active_branch)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step}: create_branch: {e}"));
                let cloned = oracle_branches.get(&active_branch).unwrap().clone();
                oracle_branches.insert(new_name, cloned);
            }
            // 55..62: Delete non-main branch
            55..62 if oracle_branches.len() > 2 => {
                let removable: Vec<String> = oracle_branches
                    .keys()
                    .filter(|b| b.as_str() != "main")
                    .cloned()
                    .collect();
                if !removable.is_empty() {
                    let victim = &removable[rng.random_range(0..removable.len())];
                    store
                        .delete_branch(victim)
                        .unwrap_or_else(|e| panic!("seed={seed} step={step}: delete_branch: {e}"));
                    oracle_branches.remove(victim);
                }
            }
            // 62..68: Create snapshot
            62..68 if oracle_snapshots.len() < 8 => {
                let snap = format!("snap-{next_snap_num}");
                next_snap_num += 1;
                store
                    .create_snapshot(&snap, &active_branch)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step}: create_snapshot: {e}"));
                let cloned = oracle_branches.get(&active_branch).unwrap().clone();
                oracle_snapshots.insert(snap, cloned);
            }
            // 68..70: Delete a snapshot
            68..70 if !oracle_snapshots.is_empty() => {
                let snaps: Vec<String> = oracle_snapshots.keys().cloned().collect();
                let snap = &snaps[rng.random_range(0..snaps.len())];
                store
                    .delete_snapshot(snap)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step}: delete_snapshot: {e}"));
                oracle_snapshots.remove(snap);
            }
            // 70..73: Restore snapshot onto a branch
            70..73 if !oracle_snapshots.is_empty() => {
                let snaps: Vec<String> = oracle_snapshots.keys().cloned().collect();
                let snap = &snaps[rng.random_range(0..snaps.len())];
                store
                    .restore_snapshot(snap, &active_branch)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step}: restore_snapshot: {e}"));
                let restored = oracle_snapshots.get(snap).unwrap().clone();
                oracle_branches.insert(active_branch, restored);
            }
            // 73..81: Verify O(delta) diff between two branches against oracle
            73..81 if oracle_branches.len() >= 2 => {
                let b1 = &branch_names[rng.random_range(0..branch_names.len())];
                let b2 = &branch_names[rng.random_range(0..branch_names.len())];
                let (diffs, _stats) = store
                    .diff_branches(b1, b2)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step}: diff: {e}"));
                let m1 = oracle_branches.get(b1).unwrap();
                let m2 = oracle_branches.get(b2).unwrap();
                let mut reconstructed = m1.clone();
                for d in diffs {
                    match d {
                        DiffEntry::Added { key, value } => {
                            assert!(
                                !reconstructed.contains_key(&key),
                                "seed={seed} step={step}: diff Added existing key"
                            );
                            reconstructed.insert(key, value);
                        }
                        DiffEntry::Removed { key, old_value } => {
                            let prev = reconstructed.remove(&key);
                            assert_eq!(
                                prev.as_ref(),
                                Some(&old_value),
                                "seed={seed} step={step}: diff Removed mismatch"
                            );
                        }
                        DiffEntry::Modified {
                            key,
                            old_value,
                            new_value,
                        } => {
                            let prev = reconstructed.insert(key, new_value);
                            assert_eq!(
                                prev.as_ref(),
                                Some(&old_value),
                                "seed={seed} step={step}: diff Modified mismatch"
                            );
                        }
                    }
                }
                assert_eq!(
                    &reconstructed, m2,
                    "seed={seed} step={step}: diff reconstruction failed ({b1} -> {b2})"
                );
                report.diffs_verified += 1;
            }
            // 81..87: 3-way merge (SourceWins so we can deterministically verify merge result)
            81..87 if oracle_branches.len() >= 2 => {
                let b1 = &branch_names[rng.random_range(0..branch_names.len())];
                let b2 = &branch_names[rng.random_range(0..branch_names.len())];
                if b1 != b2 {
                    let (lca, _, _) = store
                        .preview_merge(b1, b2)
                        .unwrap_or_else(|e| panic!("seed={seed} step={step}: preview_merge: {e}"));
                    // Read base state at LCA before merging
                    let base_entries: BTreeMap<Vec<u8>, Vec<u8>> = store
                        .read_commit(lca)
                        .unwrap()
                        .range(None, None)
                        .unwrap()
                        .into_iter()
                        .collect();
                    let src_map = oracle_branches.get(b1).unwrap().clone();
                    let mut tgt_map = oracle_branches.get(b2).unwrap().clone();
                    // Apply source's delta from base onto target (SourceWins)
                    let mut all_keys: Vec<Vec<u8>> =
                        base_entries.keys().chain(src_map.keys()).cloned().collect();
                    all_keys.sort();
                    all_keys.dedup();
                    for k in all_keys {
                        let bv = base_entries.get(&k);
                        let sv = src_map.get(&k);
                        if bv != sv {
                            match sv {
                                Some(v) => {
                                    tgt_map.insert(k, v.clone());
                                }
                                None => {
                                    tgt_map.remove(&k);
                                }
                            }
                        }
                    }
                    store
                        .merge_branch(b1, b2, MergeStrategy::SourceWins)
                        .unwrap_or_else(|e| panic!("seed={seed} step={step}: merge: {e}"));
                    oracle_branches.insert(b2.clone(), tgt_map);
                    report.merges += 1;
                }
            }
            // 87..90: Vacuum. Must not change merge bases or time travel within the retention.
            87..90 => {
                let now = clock.now_ms();
                let window = HISTORY_RETENTION.as_millis() as u64;
                let times: Vec<u64> = (0..4)
                    .map(|_| now - rng.random_range(0..=window))
                    .chain([now - window])
                    .collect();
                let observe = || {
                    let mut seen = Vec::new();
                    for a in &branch_names {
                        for b in &branch_names {
                            seen.push(store.merge_base(a, b).unwrap());
                        }
                        for &t in &times {
                            seen.push(store.read_branch_as_of(a, t).unwrap().commit_id());
                        }
                    }
                    seen
                };
                let before = observe();
                let vacuumed = store
                    .vacuum()
                    .unwrap_or_else(|e| panic!("seed={seed} step={step}: vacuum: {e}"));
                assert_eq!(before, observe(), "seed={seed} step={step}: vacuum");
                if step < AUDIT_ALWAYS || vacuums.is_multiple_of(20) {
                    audit(&store, &format!("seed={seed} step={step}: vacuum"));
                }
                vacuums += 1;
                report.pages_reclaimed += vacuumed.pages_freed;
                report.checkpoints += 1;
            }
            // 90..92: Explicit checkpoint + Epoch GC
            90..92 => {
                let reclaimed = store
                    .gc_pages(true)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step}: gc_pages: {e}"));
                report.pages_reclaimed += reclaimed;
                report.checkpoints += 1;
            }
            // 92..97: CRASH + TORN WRITE + FULL RECOVERY!
            92..97 => {
                let merge_bases = |store: &KvistStore| -> Vec<_> {
                    (branch_names.iter())
                        .flat_map(|a| branch_names.iter().map(move |b| (a, b)))
                        .map(|(a, b)| store.merge_base(a, b).unwrap())
                        .collect()
                };
                let bases_before = merge_bases(&store);
                // How many numbers a crash takes depends on what the background threads had written,
                // which must not change the steps after it.
                let mut crash_rng = StdRng::seed_from_u64(rng.random());
                // Inject simulated power loss with torn un-synced writes on BOTH data & WAL!
                data_io.simulate_crash(&mut crash_rng);
                wal_io.simulate_crash(&mut crash_rng);
                drop(store);

                // The power can go out again, also in the middle of the recovery.
                while rng.random_bool(0.4) {
                    let left = Arc::new(AtomicUsize::new(rng.random_range(0..40)));
                    let io = |disk: &Arc<SimIo>| {
                        Arc::new(PowerCut {
                            disk: Arc::clone(disk),
                            left: Arc::clone(&left),
                        })
                    };
                    let store = KvistStore::open_with_io(
                        io(&data_io),
                        io(&wal_io),
                        clock.clone(),
                        config.clone(),
                    );
                    report.crashes_in_recovery += usize::from(store.is_err());
                    drop(store);
                    data_io.simulate_crash(&mut crash_rng);
                    wal_io.simulate_crash(&mut crash_rng);
                }

                store = KvistStore::open_with_io(
                    data_io.clone(),
                    wal_io.clone(),
                    clock.clone(),
                    config.clone(),
                )
                .unwrap_or_else(|e| panic!("seed={seed} step={step}: crash recovery failed: {e}"));
                report.crashes_survived += 1;
                if step < AUDIT_ALWAYS || report.crashes_survived.is_multiple_of(20) {
                    audit(&store, &format!("seed={seed} step={step}: post-crash"));
                }
                assert_eq!(
                    bases_before,
                    merge_bases(&store),
                    "seed={seed} step={step}: recovery moved a merge base"
                );
                // What `DagState::find_lca` relies on.
                for c in store.latest_commits(usize::MAX) {
                    assert!(
                        c.parent.max(c.second_parent) < Some(c.id),
                        "seed={seed} step={step}: parent is not older: {c:?}"
                    );
                }

                // Verify EVERY single committed branch and snapshot survived intact!
                for (bname, expected) in &oracle_branches {
                    let actual: BTreeMap<Vec<u8>, Vec<u8>> = store
                        .read_branch(bname)
                        .unwrap_or_else(|e| {
                            panic!(
                                "seed={seed} step={step}: post-crash missing branch {bname}: {e}"
                            )
                        })
                        .range(None, None)
                        .unwrap()
                        .into_iter()
                        .collect();
                    assert_eq!(
                        &actual, expected,
                        "seed={seed} step={step}: post-crash mismatch on branch {bname}"
                    );
                }
                for (sname, expected) in &oracle_snapshots {
                    let actual: BTreeMap<Vec<u8>, Vec<u8>> = store
                        .read_snapshot(sname)
                        .unwrap_or_else(|e| {
                            panic!("seed={seed} step={step}: post-crash missing snap {sname}: {e}")
                        })
                        .range(None, None)
                        .unwrap()
                        .into_iter()
                        .collect();
                    assert_eq!(
                        &actual, expected,
                        "seed={seed} step={step}: post-crash mismatch on snap {sname}"
                    );
                }
            }
            // 97..100: Point lookup + range scan verification
            _ => {
                let snap = store.read_branch(&active_branch).unwrap();
                let lo = rng.random_range(0..key_space);
                let hi = rng.random_range(lo..=key_space);
                let k_lo = format!("k/{:04}/sub", lo).into_bytes();
                let k_hi = format!("k/{:04}/sub", hi).into_bytes();
                let actual = snap.range(Some(&k_lo), Some(&k_hi)).unwrap();
                let expected: Vec<(Vec<u8>, Vec<u8>)> = oracle_branches
                    .get(&active_branch)
                    .unwrap()
                    .range(k_lo..k_hi)
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                assert_eq!(
                    actual, expected,
                    "seed={seed} step={step}: range scan mismatch on {active_branch}"
                );
            }
        }
    }

    // Final full-state audit across all branches!
    audit(&store, &format!("seed={seed}: final"));
    for (bname, expected) in &oracle_branches {
        let actual: BTreeMap<Vec<u8>, Vec<u8>> = store
            .read_branch(bname)
            .unwrap()
            .range(None, None)
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(
            &actual, expected,
            "seed={seed}: final mismatch on branch {bname}"
        );
    }

    report
}

/// Focused fsyncgate DST report summarizing injected disk faults and clean recoveries.
#[derive(Debug, Clone)]
pub struct FsyncgateDstReport {
    pub seed: u64,
    pub rounds: usize,
    pub acked_commits: usize,
    pub data_faults: SimFaultStats,
    pub wal_faults: SimFaultStats,
    pub wal_sync_data_calls: u64,
}

/// Deterministic simulation proving `Flusher`, `Writeback`, and checkpoint recovery survive Linux
/// fsyncgate (`sync_drop`), `short_write`, and `EIO`/`EROFS` faults without silent data loss.
pub fn run_fsyncgate_dst(seed: u64, rounds: usize) -> FsyncgateDstReport {
    let mut rng = StdRng::seed_from_u64(seed);
    let data_io = Arc::new(SimIo::new());
    let wal_io = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));

    let config = StoreConfig {
        cache_pages: Some(32), // Small cache triggers frequent Writeback flushes!
        sync_wal_on_commit: true,
        auto_checkpoint_wal_bytes: 16 * 1024,
        background_checkpoints: false,
        history_retention: Some(HISTORY_RETENTION),
        history_policy: None,
        max_branch_bytes: None,
        online_checkpoint: OnlineCheckpoint::EARLY,
        max_replay_steps: 100,
        ..StoreConfig::default()
    };

    // Linear history of states that have been applied to the in-memory DAG during the current
    // open session; `acked_idx` is the highest index whose commit returned `Ok`.
    let mut durable_state: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut total_acked = 0usize;

    for round in 0..rounds {
        data_io.set_faults(None);
        wal_io.set_faults(None);

        let store = KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            clock.clone(),
            config.clone(),
        )
        .unwrap_or_else(|e| panic!("seed={seed} round={round}: open failed: {e}"));

        // Verify the opened state matches what we verified at the end of the prior round.
        let opened: BTreeMap<Vec<u8>, Vec<u8>> = store
            .read_branch("main")
            .unwrap()
            .range(None, None)
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(
            opened, durable_state,
            "seed={seed} round={round}: open state"
        );

        let mut possible_states = vec![durable_state.clone()];
        let mut acked_idx = 0usize;

        // Alternate fault focus across rounds so WAL Flusher, data Writeback, and checkpoints all
        // experience `sync_drop`, `short_write`, `EIO`, and `EROFS`.
        let wal_cfg = SimFaultConfig {
            seed: seed.wrapping_mul(31).wrapping_add(round as u64 * 2 + 1),
            sync_drop_prob: if round % 3 != 1 { 0.06 } else { 0.02 },
            short_write_prob: 0.03,
            eio_prob: 0.015,
            erofs_prob: 0.015,
        };
        let data_cfg = SimFaultConfig {
            seed: seed.wrapping_mul(31).wrapping_add(round as u64 * 2 + 2),
            sync_drop_prob: if round % 3 != 0 { 0.07 } else { 0.02 },
            short_write_prob: 0.025,
            eio_prob: 0.01,
            erofs_prob: 0.01,
        };
        wal_io.set_faults(Some(wal_cfg));
        data_io.set_faults(Some(data_cfg));

        for step in 0..50 {
            clock.advance(rng.random_range(1..25));
            let prev_head = store.branch_head("main").unwrap();
            let mut next_state = possible_states.last().unwrap().clone();
            let mut wb = WriteBatch::new("main");
            let batch_len = rng.random_range(1..=10);
            for _ in 0..batch_len {
                let k = format!("k/{:03}", rng.random_range(0..80)).into_bytes();
                if rng.random_bool(0.8) {
                    let vlen = if rng.random_bool(0.15) {
                        rng.random_range(1_000..5_000)
                    } else {
                        rng.random_range(32..256)
                    };
                    let mut v = vec![0u8; vlen];
                    rng.fill(&mut v[..]);
                    wb.put(k.clone(), v.clone());
                    next_state.insert(k, v);
                } else {
                    wb.delete(k.clone());
                    next_state.remove(&k);
                }
            }

            let committed = store.commit(wb);
            // If the store was NOT poisoned before apply, the write may be visible in memory
            // (and queued in Flusher's retry buffer) even when WAL sync failed.
            match committed {
                Ok(_) => {
                    possible_states.push(next_state);
                    acked_idx = possible_states.len() - 1;
                    total_acked += 1;
                }
                Err(crate::error::StoreError::Poisoned(_)) => {
                    // Refused before applying: nothing changed; end this faulty round and recover.
                    break;
                }
                Err(_) => {
                    // May have applied to memory and failed in WAL sync or auto-checkpoint:
                    // check in-memory branch head (never hits faulty data_io).
                    if store.branch_head("main").unwrap() != prev_head {
                        possible_states.push(next_state);
                    }
                }
            }

            if step % 9 == 0 {
                if store.checkpoint().is_ok() {
                    acked_idx = possible_states.len() - 1;
                }
            } else if step % 7 == 0 && store.wait_durable().is_ok() {
                acked_idx = possible_states.len() - 1;
            }
        }

        // Disable fault injection before power-cut simulation + clean recovery.
        data_io.set_faults(None);
        wal_io.set_faults(None);
        drop(store);
        data_io.simulate_crash(&mut rng);
        wal_io.simulate_crash(&mut rng);

        let recovered_store = KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            clock.clone(),
            config.clone(),
        )
        .unwrap_or_else(|e| panic!("seed={seed} round={round}: recovery failed: {e}"));
        audit(
            &recovered_store,
            &format!("seed={seed} round={round}: post-fsyncgate"),
        );

        let recovered: BTreeMap<Vec<u8>, Vec<u8>> = recovered_store
            .read_branch("main")
            .unwrap()
            .range(None, None)
            .unwrap()
            .into_iter()
            .collect();
        let matched = possible_states
            .iter()
            .enumerate()
            .skip(acked_idx)
            .find(|(_, st)| **st == recovered)
            .map(|(idx, _)| idx);
        assert!(
            matched.is_some(),
            "seed={seed} round={round}: recovered state did not match any state >= acked_idx ({acked_idx} of {} states)",
            possible_states.len()
        );
        durable_state = recovered;
    }

    FsyncgateDstReport {
        seed,
        rounds,
        acked_commits: total_acked,
        data_faults: data_io.fault_stats(),
        wal_faults: wal_io.fault_stats(),
        wal_sync_data_calls: wal_io.sync_data_count(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::StorageIo;

    #[test]
    fn sim_io_sync_drop_drops_dirty_pages_so_naive_second_sync_lies() {
        let io = SimIo::new();
        io.write_at(0, b"initial").unwrap();
        io.sync().unwrap();

        io.set_faults(Some(SimFaultConfig {
            seed: 42,
            sync_drop_prob: 1.0,
            ..SimFaultConfig::default()
        }));
        io.write_at(0, b"updated").unwrap();
        assert!(io.sync().is_err(), "first sync must fail with sync_drop");

        // Disable faults and issue a naive second sync without re-writing: Linux fsyncgate!
        io.set_faults(None);
        io.sync().unwrap();
        let mut buf = [0u8; 7];
        io.read_at(0, &mut buf).unwrap();
        assert_eq!(
            &buf, b"initial",
            "sync_drop must have discarded unpersisted writes"
        );
    }

    #[test]
    fn fsyncgate_dst_survives_sync_drop_short_write_eio_and_erofs() {
        let mut data_sync_drops = 0u64;
        let mut wal_sync_drops = 0u64;
        let mut short_writes = 0u64;
        let mut eio_errors = 0u64;
        let mut erofs_errors = 0u64;
        let mut sync_data_calls = 0u64;
        let mut acked = 0usize;

        for seed in 1..=6u64 {
            let report = run_fsyncgate_dst(seed, 6);
            acked += report.acked_commits;
            data_sync_drops += report.data_faults.sync_drops;
            wal_sync_drops += report.wal_faults.sync_drops;
            short_writes += report.data_faults.short_writes + report.wal_faults.short_writes;
            eio_errors += report.data_faults.eio_errors + report.wal_faults.eio_errors;
            erofs_errors += report.data_faults.erofs_errors + report.wal_faults.erofs_errors;
            sync_data_calls += report.wal_sync_data_calls;
        }

        assert!(acked > 100, "too few acked commits: {acked}");
        assert!(data_sync_drops > 0, "data sync_drop never fired");
        assert!(wal_sync_drops > 0, "wal sync_drop never fired");
        assert!(short_writes > 0, "short_write never fired");
        assert!(eio_errors > 0, "EIO never fired");
        assert!(erofs_errors > 0, "EROFS never fired");
        assert!(
            sync_data_calls > 0,
            "Flusher never used sync_data on preallocated WAL"
        );
    }

    #[test]
    fn flusher_uses_full_sync_after_sync_drop_before_resuming_sync_data() {
        let data_io = Arc::new(SimIo::new());
        let wal_io = Arc::new(SimIo::new());
        let clock = Arc::new(SimClock::new(1_000));
        let store = KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            clock.clone(),
            StoreConfig {
                sync_wal_on_commit: true,
                auto_checkpoint_wal_bytes: 0,
                ..StoreConfig::default()
            },
        )
        .unwrap();

        // Force sync_drop on the very first WAL flush after open/checkpoint.
        wal_io.set_faults(Some(SimFaultConfig {
            seed: 7,
            sync_drop_prob: 1.0,
            ..SimFaultConfig::default()
        }));
        assert!(store.put("main", "k1", "v1").is_err());
        assert_eq!(wal_io.fault_stats().sync_drops, 1);

        // Clear faults and retry via wait_durable: retry must use full `sync()` (not `sync_data`),
        // because `allocated` and `synced_allocated` were both reset on error.
        wal_io.set_faults(None);
        let sync_data_before = wal_io.sync_data_count();
        store.wait_durable().unwrap();
        assert_eq!(
            wal_io.sync_data_count(),
            sync_data_before,
            "retry after sync_drop must use full sync(), not sync_data()"
        );

        // Next commit inside the now-durable preallocated WAL extent should use `sync_data()`.
        store.put("main", "k2", "v2").unwrap();
        assert!(
            wal_io.sync_data_count() > sync_data_before,
            "subsequent preallocated WAL commit should use sync_data()"
        );

        // Crash and recover: both k1 (rewritten after sync_drop) and k2 must survive!
        drop(store);
        data_io.drop_unsynced();
        wal_io.drop_unsynced();
        let reopened =
            KvistStore::open_with_io(data_io, wal_io, clock, StoreConfig::default()).unwrap();
        assert_eq!(reopened.get("main", b"k1").unwrap().unwrap(), b"v1");
        assert_eq!(reopened.get("main", b"k2").unwrap().unwrap(), b"v2");
    }

    #[test]
    fn dst_bulk_replace_crash_recovery() {
        for seed in 1..=6u64 {
            let mut rng = StdRng::seed_from_u64(seed + 42_000);
            let data_io = Arc::new(SimIo::new());
            let wal_io = Arc::new(SimIo::new());
            let clock = Arc::new(SimClock::new(1_700_000_000_000));
            let config = StoreConfig {
                cache_pages: Some(128),
                sync_wal_on_commit: true,
                auto_checkpoint_wal_bytes: 64 * 1024,
                background_checkpoints: false,
                history_retention: Some(HISTORY_RETENTION),
                history_policy: None,
                max_branch_bytes: None,
                online_checkpoint: OnlineCheckpoint::EARLY,
                max_replay_steps: 150,
                ..StoreConfig::default()
            };
            let mut store = KvistStore::open_with_io(
                data_io.clone(),
                wal_io.clone(),
                clock.clone(),
                config.clone(),
            )
            .unwrap();
            let mut oracle: BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>> =
                BTreeMap::from([("main".into(), BTreeMap::new())]);
            let row_key = |t: u32, i: u32| -> Vec<u8> {
                let mut k = Vec::with_capacity(9);
                k.push(0x02);
                k.extend_from_slice(&t.to_be_bytes());
                k.extend_from_slice(&i.to_be_bytes());
                k
            };

            for step in 0..40 {
                clock.advance(rng.random_range(10..800));
                let brs: Vec<String> = oracle.keys().cloned().collect();
                let br = brs[rng.random_range(0..brs.len())].clone();
                match rng.random_range(0..10) {
                    0..=5 => {
                        let t = rng.random_range(1..=3u32);
                        let prefix = [0x02u8]
                            .into_iter()
                            .chain(t.to_be_bytes())
                            .collect::<Vec<_>>();
                        let map = oracle.get_mut(&br).unwrap();
                        let existing: Vec<Vec<u8>> = map
                            .keys()
                            .filter(|k| k.starts_with(&prefix))
                            .cloned()
                            .collect();
                        let mut wb = WriteBatch::new(&br);
                        let mut dels = 0u32;
                        for k in existing {
                            if rng.random_bool(0.85) {
                                map.remove(&k);
                                wb.delete(k);
                                dels += 1;
                            }
                        }
                        for pad in 0..140u32.saturating_sub(dels) {
                            let k = row_key(t, 500_000 + pad);
                            map.remove(&k);
                            wb.delete(k);
                        }
                        let puts = [0u32, 30, 180][rng.random_range(0..3)];
                        let base = rng.random_range(0..100_000u32);
                        for i in 0..puts {
                            let k = row_key(t, base + i);
                            let len = if rng.random_bool(0.06) {
                                rng.random_range(1200..6000)
                            } else {
                                rng.random_range(8..64)
                            };
                            let mut v = vec![0u8; len];
                            rng.fill(&mut v[..]);
                            map.insert(k.clone(), v.clone());
                            wb.put(k, v);
                        }
                        store.commit(wb).unwrap();
                    }
                    6 if oracle.len() < 4 => {
                        let name = format!("br-{step}");
                        store.create_branch(&name, &br).unwrap();
                        oracle.insert(name, oracle[&br].clone());
                    }
                    7 if br != "main" => {
                        store.delete_branch(&br).unwrap();
                        oracle.remove(&br);
                    }
                    8 => {
                        store.vacuum().unwrap();
                    }
                    _ => {
                        // Sudden power cut + torn unsynced writes + crash recovery.
                        drop(store);
                        data_io.drop_unsynced();
                        wal_io.drop_unsynced();
                        store = KvistStore::open_with_io(
                            data_io.clone(),
                            wal_io.clone(),
                            clock.clone(),
                            config.clone(),
                        )
                        .unwrap();
                    }
                }
                audit(&store, &format!("bulk_dst seed={seed} step={step}"));
                for (name, map) in &oracle {
                    let found = store.read_branch(name).unwrap().range(None, None).unwrap();
                    let want: Vec<(Vec<u8>, Vec<u8>)> =
                        map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    assert_eq!(
                        found, want,
                        "bulk_dst seed={seed} step={step} branch={name}"
                    );
                }
            }
        }
    }

    /// Condition 5 DST extension: randomized branch create/delete, bulk insert + bulk delete
    /// (> 256-page tail to trigger online `shrink_data_file`), vacuum, checkpoint, and crash/reopen
    /// with oracle + `audit()` verification on every seed.
    #[test]
    fn dst_online_shrink_bulk_delete_branch_delete_and_crash_recovery() {
        for seed in 1..=4u64 {
            let mut rng = StdRng::seed_from_u64(0x5B00_0000 + seed);
            let data_io = Arc::new(SimIo::new());
            let wal_io = Arc::new(SimIo::new());
            let clock = Arc::new(SimClock::new(1_700_000_000_000));
            let config = StoreConfig {
                cache_pages: Some(128),
                sync_wal_on_commit: true,
                auto_checkpoint_wal_bytes: 32 * 1024,
                background_checkpoints: true,
                history_retention: Some(Duration::ZERO),
                online_checkpoint: OnlineCheckpoint::EARLY,
                max_replay_steps: 100,
                ..StoreConfig::default()
            };
            let mut store = KvistStore::open_with_io(
                data_io.clone(),
                wal_io.clone(),
                clock.clone(),
                config.clone(),
            )
            .unwrap();
            let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut truncated_total = 0usize;

            for round in 0..8u32 {
                // Build > 25 commits + a temporary branch with bulk data (> 300 pages), then
                // delete the branch so `vacuum` frees and online-shrinks the tail.
                for i in 0..25u32 {
                    clock.advance(5);
                    let k = format!("k/{round}/{i}").into_bytes();
                    let v = vec![(round + i) as u8; 64];
                    store.put("main", k.clone(), v.clone()).unwrap();
                    oracle.insert(k, v);
                }
                let br = format!("ephemeral-{round}");
                store.create_branch(&br, "main").unwrap();
                let mut bulk = WriteBatch::new(&br);
                for j in 0..75u32 {
                    bulk.put(format!("tmp/{j:03}"), vec![round as u8; 16_000]);
                }
                store.commit(bulk).unwrap();
                store.checkpoint().unwrap();
                store.delete_branch(&br).unwrap();
                clock.advance(10);

                let rep = store.vacuum().unwrap();
                truncated_total += rep.pages_truncated;
                audit(&store, &format!("seed={seed} round={round} post-vacuum"));

                // Crash + drop unsynced writes + reopen on half the rounds.
                if rng.random_bool(0.5) {
                    drop(store);
                    data_io.drop_unsynced();
                    wal_io.drop_unsynced();
                    store = KvistStore::open_with_io(
                        data_io.clone(),
                        wal_io.clone(),
                        clock.clone(),
                        config.clone(),
                    )
                    .unwrap();
                    audit(&store, &format!("seed={seed} round={round} post-crash"));
                    let got: BTreeMap<Vec<u8>, Vec<u8>> = store
                        .read_branch("main")
                        .unwrap()
                        .range(None, None)
                        .unwrap()
                        .into_iter()
                        .collect();
                    assert_eq!(got, oracle, "seed={seed} round={round}: oracle mismatch");
                }
            }
            assert!(
                truncated_total >= 256,
                "seed={seed}: expected online shrink truncation, got {truncated_total}"
            );
            drop(store);
        }
    }

    #[test]
    fn dst_delete_range_crash_recovery() {
        for seed in 1..=6u64 {
            let mut rng = StdRng::seed_from_u64(seed + 88_000);
            let data_io = Arc::new(SimIo::new());
            let wal_io = Arc::new(SimIo::new());
            let clock = Arc::new(SimClock::new(1_700_000_000_000));
            let config = StoreConfig {
                cache_pages: Some(128),
                sync_wal_on_commit: true,
                auto_checkpoint_wal_bytes: 32 * 1024,
                background_checkpoints: false,
                history_retention: Some(HISTORY_RETENTION),
                history_policy: None,
                max_branch_bytes: None,
                online_checkpoint: OnlineCheckpoint::EARLY,
                max_replay_steps: 150,
                ..StoreConfig::default()
            };
            let mut store = KvistStore::open_with_io(
                data_io.clone(),
                wal_io.clone(),
                clock.clone(),
                config.clone(),
            )
            .unwrap();
            let mut oracle: BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>> =
                BTreeMap::from([("main".into(), BTreeMap::new())]);
            let row_key = |t: u32, i: u32| -> Vec<u8> {
                let mut k = Vec::with_capacity(9);
                k.push(0x02);
                k.extend_from_slice(&t.to_be_bytes());
                k.extend_from_slice(&i.to_be_bytes());
                k
            };

            for step in 0..40 {
                clock.advance(rng.random_range(10..800));
                let brs: Vec<String> = oracle.keys().cloned().collect();
                let br = brs[rng.random_range(0..brs.len())].clone();
                match rng.random_range(0..10) {
                    0..=3 => {
                        let t = rng.random_range(1..=4u32);
                        let map = oracle.get_mut(&br).unwrap();
                        let mut wb = WriteBatch::new(&br);
                        let base = rng.random_range(0..1_000u32);
                        for i in 0..rng.random_range(5..=60u32) {
                            let k = row_key(t, base + i);
                            let len = if rng.random_bool(0.08) {
                                rng.random_range(1200..6000)
                            } else {
                                rng.random_range(8..64)
                            };
                            let mut v = vec![0u8; len];
                            rng.fill(&mut v[..]);
                            map.insert(k.clone(), v.clone());
                            wb.put(k, v);
                        }
                        store.commit(wb).unwrap();
                    }
                    4..=5 => {
                        let t = rng.random_range(1..=4u32);
                        let mut pfx = Vec::with_capacity(5);
                        pfx.push(0x02);
                        pfx.extend_from_slice(&t.to_be_bytes());
                        let end = crate::next_prefix(&pfx).unwrap();
                        let map = oracle.get_mut(&br).unwrap();
                        map.retain(|k, _| {
                            k.as_slice() < pfx.as_slice() || k.as_slice() >= end.as_slice()
                        });
                        let mut wb = WriteBatch::new(&br);
                        wb.delete_range(pfx, end);
                        if rng.random_bool(0.5) {
                            for i in 0..rng.random_range(1..=15u32) {
                                let k = row_key(t, 50_000 + i);
                                let v = vec![(i & 0xFF) as u8; if i == 3 { 4500 } else { 32 }];
                                map.insert(k.clone(), v.clone());
                                wb.put(k, v);
                            }
                        }
                        store.commit(wb).unwrap();
                    }
                    6 if oracle.len() < 4 => {
                        let name = format!("br-{step}");
                        store.create_branch(&name, &br).unwrap();
                        oracle.insert(name, oracle[&br].clone());
                    }
                    7 if br != "main" => {
                        store.delete_branch(&br).unwrap();
                        oracle.remove(&br);
                    }
                    8 => {
                        store.vacuum().unwrap();
                    }
                    _ => {
                        drop(store);
                        data_io.drop_unsynced();
                        wal_io.drop_unsynced();
                        store = KvistStore::open_with_io(
                            data_io.clone(),
                            wal_io.clone(),
                            clock.clone(),
                            config.clone(),
                        )
                        .unwrap();
                    }
                }
                audit(&store, &format!("delrange_dst seed={seed} step={step}"));
                for (name, map) in &oracle {
                    let found = store.read_branch(name).unwrap().range(None, None).unwrap();
                    let want: Vec<(Vec<u8>, Vec<u8>)> =
                        map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                    assert_eq!(
                        found, want,
                        "delrange_dst seed={seed} step={step} branch={name}"
                    );
                }
            }
        }
    }

    /// Seedable interaction test between `DeleteRange` (#438) and online vacuum shrink (#439):
    /// bulk-inserts > 256 pages under a table prefix, wipes them with `DeleteRange`, runs `vacuum`
    /// to trigger online `shrink_data_file`, drops unsynced writes (crash), reopens, and audits.
    #[test]
    fn dst_delete_range_online_shrink_and_crash_recovery() {
        for seed in 1..=3u64 {
            let mut rng = StdRng::seed_from_u64(0xD31E_0000 + seed);
            let data_io = Arc::new(SimIo::new());
            let wal_io = Arc::new(SimIo::new());
            let clock = Arc::new(SimClock::new(1_700_000_000_000));
            let config = StoreConfig {
                cache_pages: Some(128),
                sync_wal_on_commit: true,
                auto_checkpoint_wal_bytes: 32 * 1024,
                background_checkpoints: true,
                history_retention: Some(Duration::ZERO),
                online_checkpoint: OnlineCheckpoint::EARLY,
                max_replay_steps: 100,
                ..StoreConfig::default()
            };
            let mut store = KvistStore::open_with_io(
                data_io.clone(),
                wal_io.clone(),
                clock.clone(),
                config.clone(),
            )
            .unwrap();
            let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut truncated_total = 0usize;

            for round in 0..4u32 {
                // Keep live rows under prefix `0x02 / table 1` that survive every DeleteRange,
                // and vacuum once so low-numbered `free_pages` exist for `DeleteRange`'s 1-2 CoW
                // root/leaf pages (leaving table 2's bulk pages as a contiguous free tail).
                for i in 0..15u32 {
                    clock.advance(5);
                    let mut k = vec![0x02, 0, 0, 0, 1];
                    k.extend_from_slice(&(round * 100 + i).to_be_bytes());
                    let v = vec![(round + i) as u8; 64];
                    store.put("main", k.clone(), v.clone()).unwrap();
                    oracle.insert(k, v);
                }
                store.checkpoint().unwrap();
                clock.advance(10);
                store.vacuum().unwrap();

                // Populate > 300 pages under prefix `0x02 / table 2` and checkpoint so pages live
                // at the tail of `kvist.data`.
                let mut bulk = WriteBatch::new("main");
                for j in 0..80u32 {
                    let mut k = vec![0x02, 0, 0, 0, 2];
                    k.extend_from_slice(&j.to_be_bytes());
                    let mut v = vec![0u8; 16_000];
                    rng.fill(&mut v[..16]);
                    bulk.put(k, v);
                }
                store.commit(bulk).unwrap();
                store.checkpoint().unwrap();

                // Unlink the entire table-2 subtree in O(height) via DeleteRange.
                let pfx = vec![0x02, 0, 0, 0, 2];
                let end = crate::next_prefix(&pfx).unwrap();
                let mut del = WriteBatch::new("main");
                del.delete_range(pfx, end);
                store.commit(del).unwrap();
                clock.advance(10);

                // First vacuum frees table 2's unlinked pages into `free_pages`. One small commit
                // then relocates the live root from the file tail down into those low free pages,
                // so the second vacuum triggers online `shrink_data_file` across the freed tail.
                let rep1 = store.vacuum().unwrap();
                truncated_total += rep1.pages_truncated;
                clock.advance(5);
                let mut k = vec![0x02, 0, 0, 0, 1];
                k.extend_from_slice(&(round * 100 + 99).to_be_bytes());
                let v = vec![round as u8; 64];
                store.put("main", k.clone(), v.clone()).unwrap();
                oracle.insert(k, v);
                clock.advance(10);
                let rep2 = store.vacuum().unwrap();
                truncated_total += rep2.pages_truncated;
                audit(
                    &store,
                    &format!("delrange_shrink seed={seed} round={round} post-vacuum"),
                );

                // Crash + drop unsynced writes + reopen + verify exact oracle & structural audit.
                drop(store);
                data_io.drop_unsynced();
                wal_io.drop_unsynced();
                store = KvistStore::open_with_io(
                    data_io.clone(),
                    wal_io.clone(),
                    clock.clone(),
                    config.clone(),
                )
                .unwrap();
                audit(
                    &store,
                    &format!("delrange_shrink seed={seed} round={round} post-crash"),
                );
                let got: BTreeMap<Vec<u8>, Vec<u8>> = store
                    .read_branch("main")
                    .unwrap()
                    .range(None, None)
                    .unwrap()
                    .into_iter()
                    .collect();
                assert_eq!(
                    got, oracle,
                    "delrange_shrink seed={seed} round={round}: oracle mismatch"
                );
            }
            assert!(
                truncated_total >= 256,
                "delrange_shrink seed={seed}: expected online shrink truncation, got {truncated_total}"
            );
            drop(store);
        }
    }

    #[test]
    fn dst_mixed_protected_and_standard_write_tiers() {
        use crate::WriteTier;

        for seed in 1..=4u64 {
            let mut rng = StdRng::seed_from_u64(seed + 0x71E4_0000);
            let data_io = Arc::new(SimIo::new());
            let wal_io = Arc::new(SimIo::new());
            let clock = Arc::new(SimClock::new(1_700_000_000_000));
            let config = StoreConfig {
                cache_pages: Some(32), // Small dirty-page ceiling exercises 50% Standard watermark!
                sync_wal_on_commit: true,
                auto_checkpoint_wal_bytes: 32 * 1024,
                background_checkpoints: false,
                history_retention: Some(HISTORY_RETENTION),
                standard_dirty_limit_pct: 50,
                protected_write_active_window: Duration::from_secs(5),
                online_checkpoint: OnlineCheckpoint::EARLY,
                max_replay_steps: 120,
                ..StoreConfig::default()
            };

            let mut store = KvistStore::open_with_io(
                data_io.clone(),
                wal_io.clone(),
                clock.clone(),
                config.clone(),
            )
            .unwrap();
            let mut oracle: BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>> =
                BTreeMap::from([("main".into(), BTreeMap::new())]);
            let mut next_br = 1usize;

            for step in 0..250usize {
                clock.advance(rng.random_range(1..40));
                let branches: Vec<String> = oracle.keys().cloned().collect();
                let active = branches[rng.random_range(0..branches.len())].clone();
                match rng.random_range(0..100u8) {
                    0..55 => {
                        let mut wb = WriteBatch::new(&active);
                        let map = oracle.get_mut(&active).unwrap();
                        for _ in 0..rng.random_range(1..=6) {
                            let key = format!("k/{:03}", rng.random_range(0..120)).into_bytes();
                            if rng.random_bool(0.8) {
                                let len = if rng.random_bool(0.25) {
                                    rng.random_range(4096..8192)
                                } else {
                                    rng.random_range(16..128)
                                };
                                let mut val = vec![0u8; len];
                                rng.fill(&mut val[..]);
                                wb.put(key.clone(), val.clone());
                                map.insert(key, val);
                            } else {
                                wb.delete(key.clone());
                                map.remove(&key);
                            }
                        }
                        store.commit(wb).unwrap();
                    }
                    55..70 if oracle.len() < 6 => {
                        let name = format!("dev-{next_br}");
                        next_br += 1;
                        store.create_branch(&name, &active).unwrap();
                        store
                            .set_branch_write_tier(&name, WriteTier::Standard)
                            .unwrap();
                        let cloned = oracle.get(&active).unwrap().clone();
                        oracle.insert(name, cloned);
                    }
                    70..80 if oracle.len() > 2 => {
                        let victim: Vec<String> = oracle
                            .keys()
                            .filter(|b| b.as_str() != "main")
                            .cloned()
                            .collect();
                        let victim = &victim[rng.random_range(0..victim.len())];
                        store.delete_branch(victim).unwrap();
                        oracle.remove(victim);
                    }
                    80..90 if active != "main" => {
                        let tier = if rng.random_bool(0.7) {
                            WriteTier::Standard
                        } else {
                            WriteTier::Protected
                        };
                        store.set_branch_write_tier(&active, tier).unwrap();
                        assert_eq!(store.branch_write_tier(&active).unwrap(), tier);
                    }
                    90..95 => {
                        store.checkpoint().unwrap();
                    }
                    _ => {
                        drop(store);
                        data_io.drop_unsynced();
                        wal_io.drop_unsynced();
                        store = KvistStore::open_with_io(
                            data_io.clone(),
                            wal_io.clone(),
                            clock.clone(),
                            config.clone(),
                        )
                        .unwrap();
                        for b in oracle.keys().filter(|b| b.as_str() != "main") {
                            store.set_branch_write_tier(b, WriteTier::Standard).unwrap();
                        }
                    }
                }
                if step % 50 == 49 {
                    audit(&store, &format!("mixed_tiers seed={seed} step={step}"));
                }
            }

            for (b, expected) in &oracle {
                let got: BTreeMap<Vec<u8>, Vec<u8>> = store
                    .read_branch(b)
                    .unwrap()
                    .range(None, None)
                    .unwrap()
                    .into_iter()
                    .collect();
                assert_eq!(&got, expected, "mixed_tiers seed={seed} branch={b}");
            }
            audit(&store, &format!("mixed_tiers seed={seed} final"));
        }
    }
}
