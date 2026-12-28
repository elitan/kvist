use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use kvist_store::{
    HistoryPolicy, KvistStore, MergeStrategy, PAGE_SIZE, SimClock, SimIo, StoreConfig, StoreError,
    WriteBatch,
};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("kvist-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open_mem(config: StoreConfig) -> (KvistStore, Arc<SimIo>, Arc<SimIo>, Arc<SimClock>) {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(10_000));
    let store = KvistStore::open_with_io(data.clone(), wal.clone(), clock.clone(), config).unwrap();
    (store, data, wal, clock)
}

fn write_keys(
    store: &KvistStore,
    branch: &str,
    prefix: &str,
    range: std::ops::Range<u32>,
    val_len: usize,
) -> kvist_store::Result<()> {
    let mut wb = WriteBatch::new(branch);
    let payload = vec![0xABu8; val_len];
    for i in range {
        wb.put(format!("{prefix}:{i:06}"), payload.clone());
    }
    store.commit(wb)?;
    Ok(())
}

#[test]
fn quota_exceeded_rejects_cleanly_with_zero_leaks_and_sibling_isolation() {
    let (store, _, _, _) = open_mem(StoreConfig {
        sync_wal_on_commit: false,
        auto_checkpoint_wal_bytes: 0,
        ..StoreConfig::default()
    });

    write_keys(&store, "main", "seed", 0..100, 200).unwrap();
    store.create_branch("agent-1", "main").unwrap();
    store.create_branch("agent-2", "main").unwrap();

    let limit = 64 * 1024; // 16 pages
    store.set_branch_quota("agent-1", Some(limit)).unwrap();

    // Write small batches on agent-1 until it approaches the limit.
    let mut next_id = 0u32;
    let mut hit_quota = false;
    for _ in 0..40 {
        let head_before = store.branch_head("agent-1").unwrap();
        let stats_before = store.stats();
        let res = write_keys(&store, "agent-1", "a1", next_id..next_id + 10, 512);
        match res {
            Ok(()) => {
                next_id += 10;
            }
            Err(StoreError::QuotaExceeded {
                branch,
                used_bytes,
                limit_bytes,
            }) => {
                assert_eq!(branch, "agent-1");
                assert_eq!(limit_bytes, limit);
                assert!(
                    used_bytes > limit_bytes,
                    "used={used_bytes} limit={limit_bytes}"
                );
                // Branch head, WAL LSN, and WAL byte offset must be completely untouched.
                assert_eq!(store.branch_head("agent-1").unwrap(), head_before);
                let stats_after = store.stats();
                assert_eq!(stats_after.wal_lsn, stats_before.wal_lsn);
                assert_eq!(stats_after.wal_bytes, stats_before.wal_bytes);
                // Rejected keys must not be visible.
                assert_eq!(
                    store
                        .get("agent-1", format!("a1:{next_id:06}").as_bytes())
                        .unwrap(),
                    None
                );
                hit_quota = true;
                break;
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert!(hit_quota, "expected agent-1 to hit 64 KiB quota");
    assert!(store.branch_delta_bytes("agent-1").unwrap() <= limit);

    // Runaway agent repeatedly attempting both inline and large overflow writes must leak 0 pages.
    let head_before = store.branch_head("agent-1").unwrap();
    let wal_lsn_before = store.stats().wal_lsn;
    for attempt in 0..10u32 {
        let mut wb = WriteBatch::new("agent-1");
        wb.put(format!("overflow:{attempt}"), vec![0xCDu8; 32 * 1024]);
        let err = store.commit(wb).unwrap_err();
        assert!(matches!(err, StoreError::QuotaExceeded { .. }), "{err:?}");
    }
    assert_eq!(store.branch_head("agent-1").unwrap(), head_before);
    assert_eq!(store.stats().wal_lsn, wal_lsn_before);

    let audit = store.audit().unwrap();
    assert!(
        audit.leaked.is_empty(),
        "rejected commits leaked pages: {:?}",
        audit.leaked
    );

    // Sibling branches and main remain completely unaffected and writable.
    write_keys(&store, "main", "main_after", 0..50, 512).unwrap();
    write_keys(&store, "agent-2", "a2_after", 0..200, 1024).unwrap();
    assert!(
        store.get("agent-2", b"a2_after:000199").unwrap().is_some(),
        "sibling branch writes must succeed"
    );
    assert!(store.audit().unwrap().leaked.is_empty());
}

#[test]
fn cow_isolation_shared_main_pages_not_charged_to_fork() {
    let (store, _, _, _) = open_mem(StoreConfig {
        sync_wal_on_commit: false,
        auto_checkpoint_wal_bytes: 0,
        ..StoreConfig::default()
    });

    // Seed `main` with > 2 MiB of mixed inline keys and multi-page overflow blobs.
    write_keys(&store, "main", "row", 0..1_500, 1_024).unwrap();
    {
        let mut wb = WriteBatch::new("main");
        for i in 0..40u32 {
            wb.put(format!("blob:{i:04}"), vec![(i & 0xFF) as u8; 20_000]);
        }
        store.commit(wb).unwrap();
    }
    let main_bytes = store.branch_delta_bytes("main").unwrap();
    assert!(
        main_bytes >= 2 * 1024 * 1024,
        "expected main >= 2 MiB, got {main_bytes}"
    );

    // Fork `agent-1` from `main` with a 256 KiB delta quota.
    store.create_branch("agent-1", "main").unwrap();
    let quota = 256 * 1024;
    store.set_branch_quota("agent-1", Some(quota)).unwrap();

    // Immediately after forking, CoW delta must be 0 bytes despite 2+ MiB shared with `main`.
    assert_eq!(store.branch_delta_bytes("agent-1").unwrap(), 0);
    // All of `main`'s data is readable on `agent-1`.
    assert_eq!(
        store.get("agent-1", b"blob:0039").unwrap().unwrap().len(),
        20_000
    );
    assert_eq!(
        store.get("agent-1", b"row:001499").unwrap().unwrap().len(),
        1_024
    );

    // `agent-1` can write ~128 KiB of its own delta pages (including overflow blobs).
    write_keys(&store, "agent-1", "delta", 0..100, 800).unwrap();
    store
        .put("agent-1", b"delta_blob".to_vec(), vec![0x55u8; 24_000])
        .unwrap();
    let used = store.branch_delta_bytes("agent-1").unwrap();
    assert!(used > 0 && used <= quota, "used={used} quota={quota}");

    // Writing another ~256 KiB exceeds the 256 KiB delta quota and fails cleanly.
    let err = write_keys(&store, "agent-1", "too_much", 0..300, 1_024).unwrap_err();
    assert!(
        matches!(
            err,
            StoreError::QuotaExceeded {
                ref branch,
                used_bytes,
                limit_bytes,
            } if branch == "agent-1" && limit_bytes == quota && used_bytes > quota
        ),
        "expected QuotaExceeded, got {err:?}"
    );
    assert!(store.audit().unwrap().leaked.is_empty());
}

#[test]
fn delete_and_reuse_reclaims_delta_budget_via_slow_path() {
    let (store, _, _, _) = open_mem(StoreConfig {
        sync_wal_on_commit: false,
        auto_checkpoint_wal_bytes: 0,
        ..StoreConfig::default()
    });

    write_keys(&store, "main", "base", 0..200, 512).unwrap();
    store.create_branch("agent-1", "main").unwrap();
    let limit = 128 * 1024;
    store.set_branch_quota("agent-1", Some(limit)).unwrap();

    // Fill agent-1 near its 128 KiB quota (500-byte inline values pack cleanly into ~20 leaves).
    write_keys(&store, "agent-1", "tmp", 0..100, 500).unwrap();
    let used_before_delete = store.branch_delta_bytes("agent-1").unwrap();
    assert!(
        used_before_delete >= 64 * 1024 && used_before_delete <= limit,
        "used={used_before_delete}"
    );

    // Another ~100 KiB write must fail while the temporary keys exist.
    let err = write_keys(&store, "agent-1", "extra", 0..100, 500).unwrap_err();
    assert!(matches!(err, StoreError::QuotaExceeded { .. }));

    // Delete all temporary keys written on agent-1 so its live CoW delta shrinks.
    {
        let mut wb = WriteBatch::new("agent-1");
        for i in 0..100u32 {
            wb.delete(format!("tmp:{i:06}"));
        }
        store.commit(wb).unwrap();
    }
    let used_after_delete = store.branch_delta_bytes("agent-1").unwrap();
    assert!(
        used_after_delete < used_before_delete,
        "expected delta to shrink after delete: before={used_before_delete} after={used_after_delete}"
    );

    // Writing a new ~80 KiB batch now succeeds (lazy exact recomputation unblocks the branch).
    write_keys(&store, "agent-1", "reuse", 0..100, 500).unwrap();
    assert!(store.branch_delta_bytes("agent-1").unwrap() <= limit);
    assert!(store.get("agent-1", b"reuse:000099").unwrap().is_some());
    assert!(store.audit().unwrap().leaked.is_empty());
}

#[test]
fn restart_persistence_enforces_quota_accurately_across_reopen() {
    let dir = TempDir::new("branch-quota-restart");

    // Phase 1: open without quota, seed large `main`, fork `agent-1`, write ~100 KiB delta.
    {
        let store = KvistStore::open(dir.path(), StoreConfig::default()).unwrap();
        write_keys(&store, "main", "base", 0..600, 800).unwrap();
        store.create_branch("agent-1", "main").unwrap();
        write_keys(&store, "agent-1", "a1", 0..80, 500).unwrap();
        // Leave the latest commits in WAL (no explicit checkpoint) to also prove WAL replay works
        // even when `main` exceeds the new default `max_branch_bytes`.
        write_keys(&store, "agent-1", "a1_wal", 0..40, 500).unwrap();
    }

    // Phase 2: reopen with a 160 KiB default branch quota (much smaller than `main`!).
    let limit = 160 * 1024;
    {
        let store = KvistStore::open(
            dir.path(),
            StoreConfig {
                max_branch_bytes: Some(limit),
                ..StoreConfig::default()
            },
        )
        .unwrap();

        let delta = store.branch_delta_bytes("agent-1").unwrap();
        assert!(
            delta >= 64 * 1024 && delta <= limit,
            "unexpected delta after WAL reopen: {delta}"
        );

        // Exceeding the remaining headroom must fail immediately on the first oversized write.
        let err = write_keys(&store, "agent-1", "over", 0..160, 500).unwrap_err();
        assert!(matches!(err, StoreError::QuotaExceeded { .. }), "{err:?}");

        // A small write within remaining headroom succeeds.
        store
            .put("agent-1", b"small_ok".to_vec(), b"yes".to_vec())
            .unwrap();
        store.checkpoint().unwrap();
        assert!(store.audit().unwrap().leaked.is_empty());
    }

    // Phase 3: reopen again after checkpoint and verify quota enforcement still holds.
    {
        let store = KvistStore::open(
            dir.path(),
            StoreConfig {
                max_branch_bytes: Some(limit),
                ..StoreConfig::default()
            },
        )
        .unwrap();
        assert_eq!(
            store.get("agent-1", b"small_ok").unwrap(),
            Some(b"yes".to_vec())
        );
        let err = write_keys(&store, "agent-1", "over2", 0..160, 500).unwrap_err();
        assert!(matches!(err, StoreError::QuotaExceeded { .. }), "{err:?}");
        assert!(store.audit().unwrap().leaked.is_empty());
    }
}

#[test]
fn per_branch_override_reset_delete_and_recreate() {
    let default_limit = 64 * 1024;
    let (store, _, _, _) = open_mem(StoreConfig {
        sync_wal_on_commit: false,
        auto_checkpoint_wal_bytes: 0,
        max_branch_bytes: Some(default_limit),
        ..StoreConfig::default()
    });

    // Unknown branch override fails with BranchNotFound.
    assert!(matches!(
        store.set_branch_quota("missing", Some(1024)),
        Err(StoreError::BranchNotFound(_))
    ));

    // Exempt `main` so it can hold > default_limit.
    store.set_branch_quota("main", None).unwrap();
    write_keys(&store, "main", "seed", 0..250, 1_024).unwrap();
    assert!(store.branch_delta_bytes("main").unwrap() > default_limit);

    // Fork `agent-1`: inherits default 64 KiB quota.
    store.create_branch("agent-1", "main").unwrap();
    assert!(matches!(
        write_keys(&store, "agent-1", "big", 0..160, 500),
        Err(StoreError::QuotaExceeded { limit_bytes, .. }) if limit_bytes == default_limit
    ));

    // Dynamically raise `agent-1` quota to 256 KiB: same write now succeeds.
    store.set_branch_quota("agent-1", Some(256 * 1024)).unwrap();
    write_keys(&store, "agent-1", "big", 0..160, 500).unwrap();
    let used = store.branch_delta_bytes("agent-1").unwrap();
    assert!(used > default_limit && used <= 256 * 1024);

    // Dynamically lower `agent-1` quota to 32 KiB: next write fails.
    store.set_branch_quota("agent-1", Some(32 * 1024)).unwrap();
    assert!(matches!(
        store.put("agent-1", b"k_fail".to_vec(), b"v".to_vec()),
        Err(StoreError::QuotaExceeded { limit_bytes, .. }) if limit_bytes == 32 * 1024
    ));

    // Resetting `agent-1` back to `main` clears its CoW delta so writes under 32 KiB succeed.
    store.reset_branch_to_branch("agent-1", "main").unwrap();
    assert_eq!(store.branch_delta_bytes("agent-1").unwrap(), 0);
    store
        .put("agent-1", b"k_after_reset".to_vec(), b"ok".to_vec())
        .unwrap();

    // Deleting and recreating `agent-1` cleans up the 32 KiB override so it uses default 64 KiB.
    store.delete_branch("agent-1").unwrap();
    store.create_branch("agent-1", "main").unwrap();
    write_keys(&store, "agent-1", "medium", 0..48, 500).unwrap();
    let medium_delta = store.branch_delta_bytes("agent-1").unwrap();
    assert!(
        medium_delta > 32 * 1024 && medium_delta <= default_limit,
        "medium_delta={medium_delta}"
    );

    // Changing default quota to unlimited disables enforcement for branches without overrides.
    store.set_default_branch_quota(None);
    write_keys(&store, "agent-1", "unlimited", 0..200, 1_024).unwrap();
    assert!(store.audit().unwrap().leaked.is_empty());
}

#[test]
fn chained_forks_history_pruning_ancestor_delete_and_merge_quota() {
    let (store, _, _, clock) = open_mem(StoreConfig {
        sync_wal_on_commit: false,
        auto_checkpoint_wal_bytes: 0,
        ..StoreConfig::default()
    });

    // main (~512 KiB) -> dev (+~128 KiB) -> feat (+~24 KiB)
    write_keys(&store, "main", "m", 0..400, 1_024).unwrap();
    clock.advance(1_000);
    store.create_branch("dev", "main").unwrap();
    write_keys(&store, "dev", "d", 0..100, 1_024).unwrap();
    clock.advance(1_000);
    store.create_branch("feat", "dev").unwrap();
    write_keys(&store, "feat", "f", 0..20, 1_024).unwrap();

    // Advance main and dev with several commits, then aggressively prune history.
    for i in 0..5u32 {
        clock.advance(10_000);
        store
            .put("main", format!("m_extra:{i}"), vec![1u8; 512])
            .unwrap();
        store
            .put("dev", format!("d_extra:{i}"), vec![2u8; 512])
            .unwrap();
    }
    let feat_delta_before = store.branch_delta_bytes("feat").unwrap();
    let dev_delta_before = store.branch_delta_bytes("dev").unwrap();
    assert!(
        feat_delta_before < dev_delta_before,
        "feat delta ({feat_delta_before}) should be relative to dev ({dev_delta_before})"
    );

    clock.advance(1_000_000);
    store.set_history_policy(HistoryPolicy::Window(Duration::from_secs(1)));
    let _ = store.vacuum().unwrap();

    // Fork-base LCA commits must survive pruning so deltas remain exact.
    assert_eq!(store.branch_delta_bytes("feat").unwrap(), feat_delta_before);

    // Deleting `dev` shifts `feat`'s fork base back to `main`, so `feat` now accounts for `dev + feat`.
    store.set_branch_quota("feat", Some(64 * 1024)).unwrap();
    store.delete_branch("dev").unwrap();
    let feat_delta_after_dev_delete = store.branch_delta_bytes("feat").unwrap();
    assert!(
        feat_delta_after_dev_delete > 64 * 1024,
        "expected feat delta after deleting dev to include dev's pages, got {feat_delta_after_dev_delete}"
    );
    assert!(matches!(
        store.put("feat", b"after_dev_delete".to_vec(), b"x".to_vec()),
        Err(StoreError::QuotaExceeded { .. })
    ));

    // Merging a large source branch into a quota-capped target must also enforce quota cleanly.
    store.create_branch("src", "main").unwrap();
    store.create_branch("tgt", "main").unwrap();
    write_keys(&store, "src", "big_src", 0..120, 1_024).unwrap();
    store.set_branch_quota("tgt", Some(48 * 1024)).unwrap();
    let tgt_head = store.branch_head("tgt").unwrap();
    let merge_err = store
        .merge_branch("src", "tgt", MergeStrategy::AbortOnConflict)
        .unwrap_err();
    assert!(
        matches!(merge_err, StoreError::QuotaExceeded { ref branch, .. } if branch == "tgt"),
        "expected merge QuotaExceeded on tgt, got {merge_err:?}"
    );
    assert_eq!(store.branch_head("tgt").unwrap(), tgt_head);
    assert!(store.audit().unwrap().leaked.is_empty());

    // Exact page granularity sanity: delta is always a multiple of PAGE_SIZE.
    assert_eq!(feat_delta_after_dev_delete % PAGE_SIZE as u64, 0);
}

#[test]
fn merge_cannot_bypass_quota_via_stale_fast_path_estimate() {
    let (store, _, _, _) = open_mem(StoreConfig {
        sync_wal_on_commit: false,
        auto_checkpoint_wal_bytes: 0,
        ..StoreConfig::default()
    });

    // Seed `main` with ~200 KiB of data.
    write_keys(&store, "main", "base", 0..300, 500).unwrap();
    assert!(store.branch_delta_bytes("main").unwrap() >= 150 * 1024);

    // Scenario 1: merging an older branch whose head deleted all keys shifts `feat`'s fork base
    // to an empty tree, so TargetWins merge must not slip past `feat`'s 64 KiB quota on fast path.
    store.create_branch("dev", "main").unwrap();
    {
        let mut wb = WriteBatch::new("dev");
        for i in 0..300u32 {
            wb.delete(format!("base:{i:06}"));
        }
        store.commit(wb).unwrap();
    }
    store.create_branch("feat", "main").unwrap();
    store.set_branch_quota("feat", Some(64 * 1024)).unwrap();
    store
        .put("feat", b"feat_only".to_vec(), b"v".to_vec())
        .unwrap();
    let feat_head = store.branch_head("feat").unwrap();
    let dev_head = store.branch_head("dev").unwrap();

    // A merge commit (`CommitMergeBatch`) that keeps `feat`'s tree (200 KiB) while taking
    // `dev_head` (empty tree) as `second_parent` shifts `feat`'s fork base from `main` to `dev`.
    // It allocates 0 new pages, so the fast path would miss it — slow path must reject it!
    let merge_wb = WriteBatch::new("feat")
        .with_second_parent(dev_head)
        .with_message("merge dev into feat keeping target");
    let err = store.commit(merge_wb).unwrap_err();
    assert!(
        matches!(err, StoreError::QuotaExceeded { ref branch, .. } if branch == "feat"),
        "expected merge commit into feat to fail quota, got {err:?}"
    );
    assert_eq!(store.branch_head("feat").unwrap(), feat_head);
    assert!(store.audit().unwrap().leaked.is_empty());

    // Scenario 2: an older branch (`older`, id < `younger`) merging a third branch (`empty`,
    // id > `younger`) that `younger` already merged shifts `younger`'s fork base to `empty`.
    // Cached `estimated_delta` on `younger` MUST be invalidated so subsequent writes fail quota.
    store.create_branch("older", "main").unwrap();
    store.create_branch("younger", "main").unwrap();
    store.create_branch("empty", "main").unwrap();
    store.set_branch_quota("younger", Some(64 * 1024)).unwrap();
    store
        .put("younger", b"y_only".to_vec(), b"v".to_vec())
        .unwrap();
    {
        let mut wb = WriteBatch::new("empty");
        for i in 0..300u32 {
            wb.delete(format!("base:{i:06}"));
        }
        store.commit(wb).unwrap();
    }
    let empty_head = store.branch_head("empty").unwrap();
    // `younger` records a merge commit with `empty` keeping `younger`'s tree
    // (`id(empty) > id(younger)`, so `younger`'s fork base is still `main` -> delta stays ~4 KiB).
    let younger_merge = WriteBatch::new("younger")
        .with_second_parent(empty_head)
        .with_message("merge empty into younger keeping target");
    store.commit(younger_merge).unwrap();
    // Now `older` (id < younger) merges `empty`, shifting `younger`'s fork base to `empty` (root=0)!
    store
        .merge_branch("empty", "older", MergeStrategy::SourceWins)
        .unwrap();
    // Next tiny write on `younger` must NOT use the stale 4 KiB estimate to bypass the 64 KiB cap!
    let err = store
        .put("younger", b"y_after".to_vec(), b"v2".to_vec())
        .unwrap_err();
    assert!(
        matches!(err, StoreError::QuotaExceeded { ref branch, .. } if branch == "younger"),
        "expected younger write after older merge to hit QuotaExceeded, got {err:?}"
    );
    assert!(store.audit().unwrap().leaked.is_empty());
}
