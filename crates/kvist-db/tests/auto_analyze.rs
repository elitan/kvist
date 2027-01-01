//! Integration tests for background lazy auto-`ANALYZE` (Phase 3 of Lightweight ANALYZE & CBO).

use std::sync::Arc;
use std::time::{Duration, Instant};

use kvist_db::{AutoAnalyzeConfig, AutoAnalyzer, KvistDbManager};
use kvist_sql::Session;
use kvist_sql::catalog::load_table;
use kvist_sql::stats::{TableStats, load_table_stats};
use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

fn mem_store() -> KvistStore {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SystemClock);
    KvistStore::open_with_io(
        data,
        wal,
        clock,
        StoreConfig {
            sync_wal_on_commit: false,
            ..StoreConfig::default()
        },
    )
    .expect("open in-memory store")
}

fn fast_config() -> AutoAnalyzeConfig {
    AutoAnalyzeConfig {
        enabled: true,
        min_rows: 100,
        scale_factor: 0.2,
        threshold: 50,
        check_interval: Duration::from_millis(20),
        table_cooldown: Duration::from_millis(30),
        max_tables_per_pass: 16,
        defer_when_busy: true,
    }
}

fn stats_of(store: &KvistStore, branch: &str, table: &str) -> Option<TableStats> {
    let snap = store.read_branch(branch).ok()?;
    let tbl = load_table(&snap, table).ok()??;
    load_table_stats(&snap, tbl.id).ok()?
}

async fn wait_until(timeout: Duration, mut pred: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    pred()
}

fn q(sess: &mut Session, sql: &str) -> String {
    let res = sess
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed:\n{sql}\nerror: {e}"));
    res.last()
        .unwrap()
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_populates_stats_and_activates_cbo_automatically() {
    let store = mem_store();
    let analyzer = AutoAnalyzer::spawn(store.clone(), fast_config());

    let mut sess = Session::new(store.clone(), "main");
    // Create idx_low_sel BEFORE idx_high_sel so unanalyzed rule-order would pick idx_low_sel.
    sess.execute_sql(
        "CREATE TABLE events (
            id INT PRIMARY KEY,
            status TEXT,
            tenant_id INT
         );
         CREATE INDEX idx_low_sel ON events (status);
         CREATE INDEX idx_high_sel ON events (tenant_id);
         INSERT INTO events
         SELECT
            i,
            CASE WHEN i <= 475 THEN 'common' ELSE 'rare_' || i END,
            i % 100
         FROM generate_series(1, 500) i;",
    )
    .unwrap();

    // Without running manual ANALYZE, AutoAnalyzer populates pg_stats automatically.
    let populated = wait_until(Duration::from_secs(5), || {
        stats_of(&store, "main", "events").is_some_and(|s| s.row_count == 500)
    })
    .await;
    assert!(
        populated,
        "expected AutoAnalyzer to populate stats automatically; stats={:?}",
        analyzer.stats()
    );

    let pg_stats_cnt = q(
        &mut sess,
        "SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 'events'",
    );
    assert_eq!(pg_stats_cnt, "3");

    // CBO now picks the high-selectivity index `idx_high_sel` instead of `idx_low_sel`!
    let plan = q(
        &mut sess,
        "EXPLAIN SELECT id FROM events WHERE status = 'common' AND tenant_id = 7",
    );
    assert!(
        plan.contains("idx_high_sel"),
        "expected CBO to pick idx_high_sel automatically, got:\n{plan}"
    );

    // And for 95% common equality without LIMIT, CBO switches to SeqScan!
    let seq_plan = q(
        &mut sess,
        "EXPLAIN SELECT id FROM events WHERE status = 'common'",
    );
    assert!(
        seq_plan.contains("SeqScan"),
        "expected CBO to pick SeqScan for 95% MCV, got:\n{seq_plan}"
    );

    analyzer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_refreshes_on_drift_after_cooldown() {
    let store = mem_store();
    let cfg = AutoAnalyzeConfig {
        min_rows: 100,
        scale_factor: 0.2,
        threshold: 50,
        check_interval: Duration::from_millis(20),
        table_cooldown: Duration::from_millis(120),
        ..fast_config()
    };
    let analyzer = AutoAnalyzer::spawn(store.clone(), cfg);

    let mut sess = Session::new(store.clone(), "main");
    sess.execute_sql(
        "CREATE TABLE items (id INT PRIMARY KEY, bucket TEXT);
         INSERT INTO items SELECT i, 'a' FROM generate_series(1, 300) i;",
    )
    .unwrap();

    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "main", "items").is_some_and(|s| s.row_count == 300)
        })
        .await,
        "initial auto-analyze did not run"
    );
    let commits_after_initial = analyzer.stats().commits_written;

    // Small write below drift threshold (50 + 0.2 * 300 = 110): must NOT trigger re-analyze!
    sess.execute_sql("INSERT INTO items SELECT i, 'b' FROM generate_series(301, 320) i;")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(
        analyzer.stats().commits_written,
        commits_after_initial,
        "small write below drift threshold should not trigger extra AUTO ANALYZE commit"
    );
    assert_eq!(stats_of(&store, "main", "items").unwrap().row_count, 300);

    // Span several leaf pages so small changes in stored row width cannot hide drift
    // from the sampled size estimate.
    // Large write crossing drift threshold (620 >= 110): triggers automatic refresh once cooldown
    // elapses, even with zero further commits!
    sess.execute_sql("INSERT INTO items SELECT i, 'hot' FROM generate_series(321, 920) i;")
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "main", "items").is_some_and(|s| s.row_count == 920)
        })
        .await,
        "expected drift insert to refresh TableStats to 920; current={:?}",
        stats_of(&store, "main", "items")
    );

    // Large delete crossing drift threshold (50 + 0.2 * 920 = 234; delete 700 rows) during cooldown:
    // AutoAnalyzer remembers pending recheck and refreshes automatically after cooldown!
    sess.execute_sql("DELETE FROM items WHERE id > 220;")
        .unwrap();
    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "main", "items").is_some_and(|s| s.row_count == 220)
        })
        .await,
        "expected drift delete to refresh TableStats to 220; current={:?}",
        stats_of(&store, "main", "items")
    );

    analyzer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_batches_multiple_tables_into_single_commit() {
    let store = mem_store();
    // Pause slightly longer on check_interval so all 3 tables are populated before the first poll.
    let cfg = AutoAnalyzeConfig {
        check_interval: Duration::from_millis(80),
        ..fast_config()
    };
    let analyzer = AutoAnalyzer::spawn(store.clone(), cfg);

    let mut sess = Session::new(store.clone(), "main");
    sess.execute_sql(
        "BEGIN;
         CREATE TABLE t1 (id INT PRIMARY KEY, v INT);
         CREATE TABLE t2 (id INT PRIMARY KEY, v INT);
         CREATE TABLE t3 (id INT PRIMARY KEY, v INT);
         INSERT INTO t1 SELECT i, i % 5 FROM generate_series(1, 150) i;
         INSERT INTO t2 SELECT i, i % 7 FROM generate_series(1, 160) i;
         INSERT INTO t3 SELECT i, i % 9 FROM generate_series(1, 170) i;
         COMMIT;",
    )
    .unwrap();

    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "main", "t1").is_some_and(|s| s.row_count == 150)
                && stats_of(&store, "main", "t2").is_some_and(|s| s.row_count == 160)
                && stats_of(&store, "main", "t3").is_some_and(|s| s.row_count == 170)
        })
        .await,
        "expected all 3 tables to be analyzed; stats={:?}",
        analyzer.stats()
    );

    let st = analyzer.stats();
    assert_eq!(st.tables_analyzed, 3);
    assert_eq!(
        st.commits_written, 1,
        "all 3 stale tables in one pass should batch into a single AUTO ANALYZE commit"
    );

    analyzer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_skips_standby_and_fenced_stores_safely() {
    let store = mem_store();
    let mut sess = Session::new(store.clone(), "main");
    sess.execute_sql(
        "CREATE TABLE logs (id INT PRIMARY KEY, v TEXT);
         INSERT INTO logs SELECT i, 'x' || i FROM generate_series(1, 200) i;",
    )
    .unwrap();

    // Demote to Standby before starting AutoAnalyzer.
    store.demote_to_standby(1).unwrap();
    assert!(store.is_in_recovery());

    let analyzer = AutoAnalyzer::spawn(store.clone(), fast_config());
    assert!(
        wait_until(Duration::from_secs(2), || {
            analyzer.stats().skipped_recovery >= 2
        })
        .await,
        "expected Standby ticks to be skipped safely"
    );
    assert_eq!(analyzer.stats().tables_analyzed, 0);
    assert!(stats_of(&store, "main", "logs").is_none());

    // Fence the store as well: continues skipping with zero errors or panics.
    store.fence(2).unwrap();
    let before = analyzer.stats().skipped_recovery;
    assert!(
        wait_until(Duration::from_secs(2), || {
            analyzer.stats().skipped_recovery > before
        })
        .await
    );
    assert_eq!(analyzer.stats().tables_analyzed, 0);

    analyzer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_disabled_mode_does_zero_work() {
    let store = mem_store();
    let mut cfg = AutoAnalyzeConfig::from_env_lookup(|k| {
        assert_eq!(k, "KVIST_AUTO_ANALYZE");
        Some("0".into())
    });
    cfg.check_interval = Duration::from_millis(15);
    assert!(!cfg.enabled);

    let analyzer = AutoAnalyzer::spawn(store.clone(), cfg);
    assert!(!analyzer.is_enabled());

    let mut sess = Session::new(store.clone(), "main");
    sess.execute_sql(
        "CREATE TABLE disabled_tbl (id INT PRIMARY KEY, v INT);
         INSERT INTO disabled_tbl SELECT i, i FROM generate_series(1, 300) i;",
    )
    .unwrap();

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(stats_of(&store, "main", "disabled_tbl").is_none());
    assert_eq!(analyzer.stats().passes_completed, 0);
    assert_eq!(analyzer.stats().tables_analyzed, 0);

    analyzer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_branch_isolation_and_concurrent_ddl() {
    let store = mem_store();
    {
        let mut s_main = Session::new(store.clone(), "main");
        s_main
            .execute_sql("CREATE TABLE shared (id INT PRIMARY KEY, tag TEXT);")
            .unwrap();
    }
    store.create_branch("dev", "main").unwrap();
    store.create_branch("cold", "main").unwrap();
    let main_head_before = store.branch_head("main").unwrap();
    let cold_head_before = store.branch_head("cold").unwrap();

    let analyzer = AutoAnalyzer::spawn(store.clone(), fast_config());

    // Write 400 rows ONLY on `dev`.
    {
        let mut s_dev = Session::new(store.clone(), "dev");
        s_dev
            .execute_sql(
                "INSERT INTO shared SELECT i, 'tag_' || (i % 5) FROM generate_series(1, 400) i;",
            )
            .unwrap();
    }

    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "dev", "shared").is_some_and(|s| s.row_count == 400)
        })
        .await,
        "expected dev branch to be auto-analyzed"
    );

    // `main` and `cold` remain completely untouched and unanalyzed!
    assert!(stats_of(&store, "main", "shared").is_none());
    assert!(stats_of(&store, "cold", "shared").is_none());
    assert_eq!(store.branch_head("main").unwrap(), main_head_before);
    assert_eq!(store.branch_head("cold").unwrap(), cold_head_before);

    // Concurrent DDL: create/insert/drop tables and create/delete branches while AutoAnalyzer runs.
    for round in 0..5 {
        let br = format!("ephemeral_{round}");
        store.create_branch(&br, "main").unwrap();
        let mut s = Session::new(store.clone(), &br);
        s.execute_sql(
            "CREATE TABLE scratch (id INT PRIMARY KEY, v INT);
             INSERT INTO scratch SELECT i, i FROM generate_series(1, 150) i;",
        )
        .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        s.execute_sql("DROP TABLE scratch;").unwrap();
        store.delete_branch(&br).unwrap();
    }

    // Grow by several leaf pages to check the worker after drops and branch deletions.
    {
        let mut s_dev = Session::new(store.clone(), "dev");
        s_dev
            .execute_sql("INSERT INTO shared SELECT i, 'more' FROM generate_series(401, 1200) i;")
            .unwrap();
    }
    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "dev", "shared").is_some_and(|s| s.row_count == 1200)
        })
        .await,
        "AutoAnalyzer should remain healthy after concurrent DDL and branch deletion"
    );

    analyzer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_manager_wiring_respects_cold_branches_and_shuts_down_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = KvistDbManager::new(dir.path())
        .unwrap()
        .with_auth_enabled(false)
        .with_auto_analyze_config(fast_config());

    mgr.create_root_branch("proj-aa", "br-main").await.unwrap();
    let store = mgr.get_or_open_store("proj-aa").unwrap();
    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql("CREATE TABLE orders (id INT PRIMARY KEY, kind TEXT);")
            .unwrap();
    }

    // Create a cold branch in the store WITHOUT starting a PgWireServer or writing to it.
    store.create_branch("cold-branch", "main").unwrap();
    let cold_head_before = store.branch_head("cold-branch").unwrap();

    // Populate 200 rows on `main`.
    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "INSERT INTO orders SELECT i, 'k' || (i % 4) FROM generate_series(1, 200) i;",
        )
        .unwrap();
    }

    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "main", "orders").is_some_and(|s| s.row_count == 200)
        })
        .await,
        "expected KvistDbManager AutoAnalyzer to analyze main"
    );

    // Cold branch was NOT woken and NOT touched!
    assert_eq!(store.branch_head("cold-branch").unwrap(), cold_head_before);
    assert!(stats_of(&store, "cold-branch", "orders").is_none());
    assert!(mgr.backend("cold-branch").is_none());

    // Delete project and shut down cleanly with zero hangs.
    mgr.delete_project("proj-aa").await;
    mgr.shutdown_all().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_clean_shutdown_exits_promptly() {
    let store = mem_store();
    let cfg = AutoAnalyzeConfig {
        check_interval: Duration::from_secs(60),
        ..fast_config()
    };
    let analyzer = AutoAnalyzer::spawn(store.clone(), cfg);
    let t0 = Instant::now();
    analyzer.stop().await;
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "stop() should wake immediately instead of waiting for check_interval ({:?})",
        t0.elapsed()
    );

    // Dropping directly without `.stop().await` also cleans up without hanging.
    let analyzer2 = AutoAnalyzer::spawn(
        store,
        AutoAnalyzeConfig {
            check_interval: Duration::from_secs(60),
            ..fast_config()
        },
    );
    drop(analyzer2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_does_not_clobber_concurrent_truncate_manual_analyze_or_replaced_branch() {
    let store = mem_store();
    let mut sess = Session::new(store.clone(), "main");
    sess.execute_sql(
        "CREATE TABLE race_tbl (id INT PRIMARY KEY, v INT);
         INSERT INTO race_tbl SELECT i, i % 10 FROM generate_series(1, 50) i;
         ANALYZE race_tbl;
         INSERT INTO race_tbl SELECT i, i % 10 FROM generate_series(51, 200) i;",
    )
    .unwrap();
    let snap = store.read_branch("main").unwrap();
    let tbl = load_table(&snap, "race_tbl").unwrap().unwrap();
    let main_id = store.branch_id("main").unwrap();

    // 1. Sample before TRUNCATE, then TRUNCATE concurrently: committing stale stats is skipped!
    let mut bg = Session::new(store.clone(), "main");
    let (cat_key, raw_cat, expected_stat, _, stale_stats) = bg
        .sample_table_stats_by_id("public", "race_tbl", tbl.id, Some(main_id))
        .unwrap()
        .expect("sampled 200 rows");
    assert_eq!(stale_stats.row_count, 200);

    sess.execute_sql("TRUNCATE race_tbl;").unwrap();
    assert_eq!(stats_of(&store, "main", "race_tbl").unwrap().row_count, 0);

    let committed = bg
        .commit_auto_analyze_stats(
            vec![(tbl.id, cat_key, raw_cat, expected_stat, stale_stats)],
            Some(main_id),
        )
        .unwrap();
    assert!(
        committed.is_none(),
        "stale background sample must not overwrite concurrent TRUNCATE stats"
    );
    assert_eq!(stats_of(&store, "main", "race_tbl").unwrap().row_count, 0);

    // 2. Sample before manual ANALYZE, then insert + manual ANALYZE: stale sample is skipped!
    sess.execute_sql("INSERT INTO race_tbl SELECT i, i FROM generate_series(1, 150) i;")
        .unwrap();
    let (cat_key, raw_cat, expected_stat, _, stale_stats) = bg
        .sample_table_stats_by_id("public", "race_tbl", tbl.id, Some(main_id))
        .unwrap()
        .expect("sampled 150 rows");
    sess.execute_sql(
        "INSERT INTO race_tbl SELECT i, i FROM generate_series(151, 300) i;
         ANALYZE race_tbl;",
    )
    .unwrap();
    assert_eq!(stats_of(&store, "main", "race_tbl").unwrap().row_count, 300);

    let committed = bg
        .commit_auto_analyze_stats(
            vec![(tbl.id, cat_key, raw_cat, expected_stat, stale_stats)],
            Some(main_id),
        )
        .unwrap();
    assert!(
        committed.is_none(),
        "stale background sample must not overwrite concurrent manual ANALYZE stats"
    );
    assert_eq!(stats_of(&store, "main", "race_tbl").unwrap().row_count, 300);

    // 3. Branch deleted and recreated with the same name: pinned expected_branch_id prevents
    //    committing stats from the old branch onto the replacement branch!
    store.create_branch("ephemeral", "main").unwrap();
    let old_eph_id = store.branch_id("ephemeral").unwrap();
    let mut eph_bg = Session::new(store.clone(), "ephemeral");
    let (cat_key, raw_cat, expected_stat, _, eph_stats) = eph_bg
        .sample_table_stats_by_id("public", "race_tbl", tbl.id, Some(old_eph_id))
        .unwrap()
        .expect("sampled ephemeral");

    store.delete_branch("ephemeral").unwrap();
    store.create_branch("ephemeral", "main").unwrap();
    let new_eph_id = store.branch_id("ephemeral").unwrap();
    assert_ne!(old_eph_id, new_eph_id);

    let mut fresh_sess = Session::new(store.clone(), "ephemeral");
    let committed = fresh_sess
        .commit_auto_analyze_stats(
            vec![(tbl.id, cat_key, raw_cat, expected_stat, eph_stats)],
            Some(old_eph_id),
        )
        .unwrap();
    assert!(
        committed.is_none(),
        "mismatched expected_branch_id must not commit onto replacement branch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_analyze_does_not_wake_unmodified_fork_after_parent_write_or_snapshot_branch() {
    let store = mem_store();
    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             INSERT INTO t SELECT i, i FROM generate_series(1, 120) i;",
        )
        .unwrap();
    }
    store.create_snapshot("snap_v1", "main").unwrap();

    // Start AutoAnalyzer with a long-enough first tick so parent write + unmodified fork happen
    // inside the same poll interval.
    let cfg = AutoAnalyzeConfig {
        check_interval: Duration::from_millis(80),
        ..fast_config()
    };
    let analyzer = AutoAnalyzer::spawn(store.clone(), cfg);

    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql("INSERT INTO t SELECT i, i FROM generate_series(121, 300) i;")
            .unwrap();
    }
    // Fork `preview` from `main` right after parent write (zero writes to `preview`), and also
    // create `from_snap` from historical snapshot `snap_v1` (zero writes to `from_snap`).
    store.create_branch("preview", "main").unwrap();
    let preview_head = store.branch_head("preview").unwrap();
    let snap_commit = store
        .list_snapshots()
        .into_iter()
        .find(|s| s.name == "snap_v1")
        .unwrap()
        .commit;
    store
        .create_branch_at_commit("from_snap", snap_commit, 1_700_000_000_000)
        .unwrap();
    let from_snap_head = store.branch_head("from_snap").unwrap();

    // `main` gets auto-analyzed to 300 rows...
    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "main", "t").is_some_and(|s| s.row_count == 300)
        })
        .await,
        "expected main to be auto-analyzed"
    );

    // Wait an extra poll cycle to confirm neither unmodified fork was mutated.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        store.branch_head("preview").unwrap(),
        preview_head,
        "unmodified CoW fork must not be mutated by AutoAnalyzer"
    );
    assert!(stats_of(&store, "preview", "t").is_none());
    assert_eq!(
        store.branch_head("from_snap").unwrap(),
        from_snap_head,
        "unmodified snapshot branch must not be mutated by AutoAnalyzer"
    );
    assert!(stats_of(&store, "from_snap", "t").is_none());

    analyzer.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unmodified_historical_commit_fork_after_restart_is_not_mutated() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let open = || {
        KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig {
                sync_wal_on_commit: false,
                ..StoreConfig::default()
            },
        )
        .expect("open store")
    };

    // 1. Create & populate a table (commit A, unanalyzed, well above `min_rows`), then advance
    //    `main` with commits B and C so commit A is no longer a live branch head or snapshot.
    let commit_a = {
        let store = open();
        let mut sess = Session::new(store.clone(), "main");
        sess.execute_sql(
            "CREATE TABLE ledger (id INT PRIMARY KEY, grp INT, pad TEXT);
             INSERT INTO ledger SELECT i, i % 10, repeat('x', 40) FROM generate_series(1, 500) i;",
        )
        .unwrap();
        let commit_a = store.branch_head("main").unwrap();

        sess.execute_sql(
            "INSERT INTO ledger SELECT i, i % 10, repeat('x', 40) FROM generate_series(501, 550) i;",
        )
        .unwrap();
        sess.execute_sql(
            "INSERT INTO ledger SELECT i, i % 10, repeat('x', 40) FROM generate_series(551, 600) i;",
        )
        .unwrap();
        let commit_c = store.branch_head("main").unwrap();
        assert_ne!(commit_a, commit_c);

        // Checkpoint and drop store to simulate a full server restart.
        store.checkpoint().unwrap();
        drop(sess);
        drop(store);
        commit_a
    };

    // 2. Restart store + AutoAnalyzer: commit A is strictly historical (not a live head, not a
    //    snapshot, and `main` decoded from checkpoint has `created_head == None`).
    let store = open();
    let cfg = AutoAnalyzeConfig {
        check_interval: Duration::from_millis(25),
        table_cooldown: Duration::from_millis(30),
        ..fast_config()
    };
    let analyzer = AutoAnalyzer::spawn(store.clone(), cfg);

    // Fork `pitr_fork` at historical commit A (zero writes) and verify across multiple ticks that
    // AutoAnalyzer NEVER mutates `pitr_fork`.
    store
        .create_branch_at_commit("pitr_fork", commit_a, 1_700_000_000_000)
        .unwrap();
    assert_eq!(
        store.branch_info("pitr_fork").unwrap().created_head,
        Some(commit_a)
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        store.branch_head("pitr_fork").unwrap(),
        commit_a,
        "unmodified PITR fork from historical commit after restart must not be mutated"
    );
    assert!(stats_of(&store, "pitr_fork", "ledger").is_none());

    // 3. Also verify that a brand-new branch created at historical commit A AND written to in the
    //    SAME poll interval IS properly auto-analyzed (because `head != created_head`).
    store
        .create_branch_at_commit("pitr_written", commit_a, 1_700_000_000_001)
        .unwrap();
    {
        let mut s = Session::new(store.clone(), "pitr_written");
        s.execute_sql(
            "INSERT INTO ledger SELECT i, i % 10, repeat('x', 40) FROM generate_series(1001, 1200) i;",
        )
        .unwrap();
    }
    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "pitr_written", "ledger").is_some_and(|s| s.row_count == 700)
        })
        .await,
        "newly forked branch that receives writes before first poll must still be analyzed; current={:?}",
        stats_of(&store, "pitr_written", "ledger")
    );
    // `pitr_fork` is STILL untouched at commit A!
    assert_eq!(store.branch_head("pitr_fork").unwrap(), commit_a);
    assert!(stats_of(&store, "pitr_fork", "ledger").is_none());

    // 4. Now write a large batch to `pitr_fork` and verify AutoAnalyzer DOES analyze it!
    {
        let mut s = Session::new(store.clone(), "pitr_fork");
        s.execute_sql(
            "INSERT INTO ledger SELECT i, i % 10, repeat('x', 40) FROM generate_series(2001, 2300) i;",
        )
        .unwrap();
    }
    assert!(
        wait_until(Duration::from_secs(5), || {
            stats_of(&store, "pitr_fork", "ledger").is_some_and(|s| s.row_count == 800)
        })
        .await,
        "expected pitr_fork to be auto-analyzed once written to; current={:?}",
        stats_of(&store, "pitr_fork", "ledger")
    );

    analyzer.stop().await;
}
