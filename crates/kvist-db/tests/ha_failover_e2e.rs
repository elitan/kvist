//! End-to-end Phase 2a HA Failover Coordinator & `s3-wal-fallback` Integration Tests.
//!
//! Uses in-memory `ConfigStore` (`S3CasConfigStore` over `InMemoryObjectStore`) and in-memory S3
//! `ObjectStore` for fast, deterministic, zero-network verification of:
//! 1. Primary crash -> automatic standby promotion (`RPO = 0`, live `pg_is_in_recovery()` flip).
//! 2. Partitioned zombie primary monotonic self-fencing (`25006`) + clean rejoin as standby.
//! 3. `s3-wal-fallback` degraded zero-RPO during standby outage + crash recovery from S3.
//! 4. Planned graceful switchover (`step_down` + `promote`) with zero lost commits.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use kvist_db::cli::verify_dir;
use kvist_db::{
    CasOutcome, ClusterState, ConfigStore, HaCoordinator, HaCoordinatorConfig, HaInitialRole,
    HaRole, HaStatus, HaSyncMode, InMemoryObjectStore, NodeEndpoint, ObjectStore, S3CasConfigStore,
    Session, StoreRole, Value, VersionedClusterState,
};
use kvist_wire::PgWireServer;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::watch;

fn test_node(id: &str) -> NodeEndpoint {
    NodeEndpoint {
        node_id: id.to_string(),
        pg_addr: format!("127.0.0.1:0#{id}"),
        repl_addr: "127.0.0.1:0".to_string(),
    }
}

fn fast_config(
    cluster_id: &str,
    node_id: &str,
    data_dir: &std::path::Path,
    initial_role: HaInitialRole,
    sync_standbys: Vec<String>,
) -> HaCoordinatorConfig {
    let mut cfg = HaCoordinatorConfig::new(cluster_id, test_node(node_id), data_dir, initial_role);
    cfg.replication_secret = "ha-phase2a-test-secret".to_string();
    cfg.sync_mode = HaSyncMode::S3WalFallback;
    cfg.sync_standbys = sync_standbys;
    cfg.lease_ttl = Duration::from_millis(1500);
    cfg.lease_renew_interval = Duration::from_millis(350);
    cfg.lease_safety_margin = Duration::from_millis(300);
    cfg.poll_interval = Duration::from_millis(40);
    cfg.ack_timeout = Duration::from_millis(1500);
    cfg.wal_fallback_prefix = "ha-test".to_string();
    cfg.auto_failover = true;
    cfg
}

async fn wait_status<F>(coord: &HaCoordinator, timeout: Duration, mut pred: F) -> HaStatus
where
    F: FnMut(&HaStatus) -> bool,
{
    let cur = coord.status();
    if pred(&cur) {
        return cur;
    }
    let mut rx = coord.subscribe_status();
    let deadline = Instant::now() + timeout;
    loop {
        let snap = rx.borrow_and_update().clone();
        if pred(&snap) {
            return snap;
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            let latest = coord.status();
            assert!(
                pred(&latest),
                "timed out waiting for HaStatus predicate; latest={latest:?}"
            );
            return latest;
        }
        let _ = tokio::time::timeout(rem.min(Duration::from_millis(50)), rx.changed()).await;
    }
}

async fn exec_durable(coord: &HaCoordinator, sql: &str) -> u64 {
    let store = coord.store().expect("primary store must be present");
    let mut sess = Session::new(store.clone(), "main");
    sess.execute_sql(sql).expect("SQL execution should succeed");
    let lsn = store.current_lsn();
    coord
        .wait_commit_durable(lsn, Duration::from_secs(5))
        .await
        .expect("commit should become durable")
}

/// Wrapper over any [`ConfigStore`] that can simulate a network partition for a single node.
struct PartitionableConfigStore {
    inner: Arc<dyn ConfigStore>,
    partitioned: Arc<AtomicBool>,
}

impl PartitionableConfigStore {
    fn new(inner: Arc<dyn ConfigStore>) -> (Arc<Self>, Arc<AtomicBool>) {
        let flag = Arc::new(AtomicBool::new(false));
        (
            Arc::new(Self {
                inner,
                partitioned: Arc::clone(&flag),
            }),
            flag,
        )
    }

    fn check_partition(&self) -> io::Result<()> {
        if self.partitioned.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "simulated ConfigStore network partition",
            ));
        }
        Ok(())
    }
}

impl ConfigStore for PartitionableConfigStore {
    fn get_state(&self) -> io::Result<Option<VersionedClusterState>> {
        self.check_partition()?;
        self.inner.get_state()
    }

    fn create_initial_state(&self, state: &ClusterState) -> io::Result<CasOutcome> {
        self.check_partition()?;
        self.inner.create_initial_state(state)
    }

    fn cas_state(&self, expected_version: &str, next: &ClusterState) -> io::Result<CasOutcome> {
        self.check_partition()?;
        self.inner.cas_state(expected_version, next)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_crash_automatic_standby_promotion_zero_rpo() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> = Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "c1"));

    let primary = HaCoordinator::start(
        fast_config(
            "cluster-crash",
            "node-a",
            &dir_a,
            HaInitialRole::Primary,
            vec!["node-b".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();
    assert_eq!(primary.status().role, HaRole::Primary);
    assert_eq!(primary.status().term, 1);

    let standby = HaCoordinator::start(
        fast_config(
            "cluster-crash",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    // Seed schema + 10 committed rows on primary (term 1), confirming sync KACK on every commit.
    exec_durable(
        &primary,
        "CREATE TABLE orders (id INT PRIMARY KEY, amount INT);",
    )
    .await;
    for i in 1..=10 {
        exec_durable(
            &primary,
            &format!("INSERT INTO orders VALUES ({i}, {});", i * 100),
        )
        .await;
    }

    // Attach a live PG-wire server directly to the standby store BEFORE failover.
    let stby_store = standby.store().expect("standby store bootstrapped");
    let pg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_addr = pg_listener.local_addr().unwrap();
    let (pg_stop_tx, mut pg_stop_rx) = watch::channel(false);
    let pg_srv = PgWireServer::new(stby_store);
    let pg_task = tokio::spawn(async move {
        let _ = pg_srv.serve_listener(pg_listener, &mut pg_stop_rx).await;
    });

    let (pg_client, pg_conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=postgres dbname=postgres",
            pg_addr.port()
        ),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = pg_conn.await;
    });

    // Standby reports pg_is_in_recovery() = true and rejects writes with 25006.
    let in_rec: bool = pg_client
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(in_rec);
    let write_err = pg_client
        .simple_query("INSERT INTO orders VALUES (999, 1)")
        .await
        .unwrap_err();
    assert_eq!(write_err.code().map(|c| c.code()), Some("25006"));

    // Crash primary abruptly (no lease surrender) and wait for automatic failover!
    let term_before = primary.status().term;
    primary.crash().await;

    let promoted = wait_status(&standby, Duration::from_secs(8), |s| {
        s.role == HaRole::Primary && s.term > term_before
    })
    .await;
    assert_eq!(promoted.primary_id.as_deref(), Some("node-b"));

    // On the SAME PG-wire connection, pg_is_in_recovery() flipped true -> false!
    let in_rec_after: bool = pg_client
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(!in_rec_after);

    // Verify all 10 committed rows survived (RPO = 0) and new writes succeed on term 2!
    let row = pg_client
        .query_one("SELECT COUNT(*), SUM(amount) FROM orders", &[])
        .await
        .unwrap();
    let cnt: i64 = row.get(0);
    let sum: i64 = row.get(1);
    assert_eq!(cnt, 10);
    assert_eq!(sum, 5500);

    pg_client
        .batch_execute("INSERT INTO orders VALUES (11, 1100);")
        .await
        .unwrap();
    let post_cnt: i64 = pg_client
        .query_one("SELECT COUNT(*) FROM orders", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(post_cnt, 11);

    drop(pg_client);
    let _ = pg_stop_tx.send(true);
    let _ = pg_task.await;
    standby.shutdown().await.unwrap();

    let report = verify_dir(&dir_b).expect("verify_dir should succeed on promoted standby");
    assert!(report.ok, "verify_dir failed: {report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partitioned_zombie_primary_self_fences_and_rejoins_as_standby() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let shared_cfg: Arc<dyn ConfigStore> = Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "c2"));
    let (cfg_a, partition_a) = PartitionableConfigStore::new(Arc::clone(&shared_cfg));

    let primary = HaCoordinator::start(
        fast_config(
            "cluster-partition",
            "node-a",
            &dir_a,
            HaInitialRole::Primary,
            vec!["node-b".into()],
        ),
        cfg_a,
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    let standby = HaCoordinator::start(
        fast_config(
            "cluster-partition",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
        ),
        Arc::clone(&shared_cfg),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    exec_durable(&primary, "CREATE TABLE kv (k INT PRIMARY KEY, v TEXT);").await;
    for i in 1..=5 {
        exec_durable(&primary, &format!("INSERT INTO kv VALUES ({i}, 't1-{i}');")).await;
    }

    // Partition node-a from ConfigStore while node-b keeps talking to ConfigStore!
    partition_a.store(true, Ordering::Release);

    // node-a MUST self-fence via monotonic LocalLeaseGuard before lease expiry.
    let fenced_status = wait_status(&primary, Duration::from_secs(8), |s| {
        s.role == HaRole::Fenced
    })
    .await;
    assert_eq!(fenced_status.lease_remaining_ms, 0);

    // Writes on the partitioned old primary MUST fail closed with SQLSTATE 25006!
    {
        let old_store = primary
            .store()
            .expect("fenced primary retains store until rejoin");
        assert!(matches!(old_store.role(), StoreRole::Fenced { .. }));
        let mut sess = Session::new(old_store, "main");
        let err = sess
            .execute_sql("INSERT INTO kv VALUES (999, 'split-brain');")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "25006");
    }

    // node-b automatically promotes to a higher term and accepts writes!
    let promoted = wait_status(&standby, Duration::from_secs(8), |s| {
        s.role == HaRole::Primary && s.term >= 2
    })
    .await;
    let promoted_term = promoted.term;
    for i in 6..=10 {
        exec_durable(&standby, &format!("INSERT INTO kv VALUES ({i}, 't2-{i}');")).await;
    }

    // Heal partition on node-a -> old primary demotes cleanly to standby at the promoted term and catches up!
    partition_a.store(false, Ordering::Release);
    wait_status(&primary, Duration::from_secs(8), |s| {
        s.role == HaRole::Standby
            && s.term == promoted_term
            && s.primary_id.as_deref() == Some("node-b")
    })
    .await;

    // Wait for node-a's KREP + KWAL catch-up to replicate all term-2 rows!
    let target_lsn = standby.store().unwrap().current_lsn();
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Some(st) = primary.store()
            && st.term() == promoted_term
            && st.current_lsn() >= target_lsn
        {
            let mut sess = Session::new(st, "main");
            let rec = sess.execute_sql("SELECT pg_is_in_recovery();").unwrap();
            assert_eq!(rec[0].rows[0][0], Value::Bool(true));
            let cnt = sess.execute_sql("SELECT COUNT(*) FROM kv;").unwrap();
            assert_eq!(cnt[0].rows[0][0], Value::Int64(10));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for rejoined old primary to catch up to lsn {target_lsn}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    primary.shutdown().await.unwrap();
    standby.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_wal_fallback_degraded_zero_rpo_and_failover_recovery() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> = Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "c3"));

    let primary = HaCoordinator::start(
        fast_config(
            "cluster-s3-fallback",
            "node-a",
            &dir_a,
            HaInitialRole::Primary,
            vec!["node-b".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    let standby = HaCoordinator::start(
        fast_config(
            "cluster-s3-fallback",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    // 1. Write 5 initial commits while standby is live (sync KWAL + KACK, not degraded).
    exec_durable(
        &primary,
        "CREATE TABLE ledger (id INT PRIMARY KEY, note TEXT, amt INT);",
    )
    .await;
    for i in 1..=5 {
        exec_durable(
            &primary,
            &format!("INSERT INTO ledger VALUES ({i}, 'sync-{i}', {});", i * 10),
        )
        .await;
    }
    assert!(!primary.status().degraded_s3_wal);
    assert_eq!(primary.status().term, 1);

    // 2. Kill standby during active writes!
    standby.crash().await;

    // 3. Commit 12 rows while standby is dead:
    //    - First commit triggers `ack_timeout` -> atomic transition to `s3-wal-fallback` (term 2).
    //    - All 12 commits (including the triggering term-1 write and all term-2 writes) become
    //      durably stored in S3 WAL fallback BEFORE returning!
    for i in 6..=17 {
        exec_durable(
            &primary,
            &format!(
                "INSERT INTO ledger VALUES ({i}, 's3-fallback-{i}', {});",
                i * 10
            ),
        )
        .await;
    }
    let st = primary.status();
    assert!(st.degraded_s3_wal);
    assert_eq!(st.term, 2);
    let s3_wm = primary.s3_wal_watermark().expect("s3 watermark present");
    assert!(s3_wm.segments_uploaded() >= 1);
    assert!(s3_wm.frames_uploaded() >= 12);

    // 4. Crash primary!
    primary.crash().await;

    // 5. Restart standby from its local dir (which ONLY had rows 1..=5 at term 1!) and let it
    //    automatically promote to term 3, sealing term 2 and replaying EVERY commit from S3!
    let restarted_standby = HaCoordinator::start(
        fast_config(
            "cluster-s3-fallback",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    wait_status(&restarted_standby, Duration::from_secs(8), |s| {
        s.role == HaRole::Primary && s.term == 3
    })
    .await;

    // 6. Verify ZERO DATA LOSS (all 17 commits recovered!) and post-failover term-3 writes work!
    {
        let store = restarted_standby.store().expect("promoted standby store");
        assert_eq!(store.role(), StoreRole::Primary { term: 3 });
        let mut sess = Session::new(store, "main");
        let rec = sess.execute_sql("SELECT pg_is_in_recovery();").unwrap();
        assert_eq!(rec[0].rows[0][0], Value::Bool(false));

        let res = sess
            .execute_sql("SELECT COUNT(*), SUM(amt) FROM ledger;")
            .unwrap();
        // 1..=17 -> count = 17, sum(i*10) = 10 * (17*18/2) = 1530
        assert_eq!(res[0].rows[0][0], Value::Int64(17));
        assert_eq!(res[0].rows[0][1], Value::Int64(1530));
    }

    for i in 18..=20 {
        exec_durable(
            &restarted_standby,
            &format!("INSERT INTO ledger VALUES ({i}, 'term3-{i}', {});", i * 10),
        )
        .await;
    }
    {
        let mut sess = Session::new(restarted_standby.store().unwrap(), "main");
        let cnt = sess.execute_sql("SELECT COUNT(*) FROM ledger;").unwrap();
        assert_eq!(cnt[0].rows[0][0], Value::Int64(20));
    }

    restarted_standby.shutdown().await.unwrap();
    let report = verify_dir(&dir_b).expect("verify_dir on S3-recovered primary");
    assert!(report.ok, "verify_dir failed: {report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn planned_graceful_switchover_zero_downtime_zero_data_loss() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> = Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "c4"));

    // Use a long lease_ttl (10s) to prove graceful switchover completes immediately via lease
    // surrender rather than waiting for lease expiry!
    let mut cfg_a = fast_config(
        "cluster-switchover",
        "node-a",
        &dir_a,
        HaInitialRole::Primary,
        vec!["node-b".into()],
    );
    cfg_a.lease_ttl = Duration::from_secs(10);
    cfg_a.lease_renew_interval = Duration::from_secs(3);
    cfg_a.lease_safety_margin = Duration::from_secs(2);

    let mut cfg_b = fast_config(
        "cluster-switchover",
        "node-b",
        &dir_b,
        HaInitialRole::Standby,
        vec!["node-a".into()],
    );
    cfg_b.lease_ttl = Duration::from_secs(10);
    cfg_b.lease_renew_interval = Duration::from_secs(3);
    cfg_b.lease_safety_margin = Duration::from_secs(2);
    cfg_b.auto_failover = false; // explicit operator promote()

    let node_a = HaCoordinator::start(cfg_a, Arc::clone(&cfg_store), Some(Arc::clone(&obj)))
        .await
        .unwrap();
    let node_b = HaCoordinator::start(cfg_b, Arc::clone(&cfg_store), Some(Arc::clone(&obj)))
        .await
        .unwrap();

    exec_durable(&node_a, "CREATE TABLE items (id INT PRIMARY KEY, v INT);").await;
    for i in 1..=10 {
        exec_durable(&node_a, &format!("INSERT INTO items VALUES ({i}, {i});")).await;
    }

    let switch_started = Instant::now();
    // 1. Primary gracefully steps down (waits for KACK, demotes, surrenders lease).
    let handed_off_lsn = node_a.step_down(Duration::from_secs(5)).await.unwrap();
    assert!(handed_off_lsn > 0);

    // 2. Standby promotes with force=false (succeeds immediately because lease was surrendered!).
    let new_term = node_b.promote(false).await.unwrap();
    assert_eq!(new_term, 2);
    assert!(
        switch_started.elapsed() < Duration::from_secs(3),
        "planned switchover should not wait for 10s lease_ttl, took {:?}",
        switch_started.elapsed()
    );

    assert_eq!(node_b.status().role, HaRole::Primary);
    assert_eq!(node_b.status().term, 2);

    // 3. New primary has all 10 rows and serves new term-2 writes immediately.
    for i in 11..=15 {
        exec_durable(&node_b, &format!("INSERT INTO items VALUES ({i}, {i});")).await;
    }
    {
        let mut sess = Session::new(node_b.store().unwrap(), "main");
        let cnt = sess.execute_sql("SELECT COUNT(*) FROM items;").unwrap();
        assert_eq!(cnt[0].rows[0][0], Value::Int64(15));
    }

    // 4. Old primary automatically rejoins as standby at term 2 and catches up to all 15 rows!
    wait_status(&node_a, Duration::from_secs(5), |s| {
        s.role == HaRole::Standby && s.term == 2 && s.primary_id.as_deref() == Some("node-b")
    })
    .await;

    let target_lsn = node_b.store().unwrap().current_lsn();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(st) = node_a.store()
            && st.term() == 2
            && st.current_lsn() >= target_lsn
        {
            let mut sess = Session::new(st, "main");
            let cnt = sess.execute_sql("SELECT COUNT(*) FROM items;").unwrap();
            assert_eq!(cnt[0].rows[0][0], Value::Int64(15));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for stepped-down old primary to catch up"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    node_a.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
}

#[test]
fn backward_wall_clock_step_never_extends_local_lease_guard() {
    use kvist_db::LocalLeaseGuard;

    let t0 = Instant::now();
    let mut guard = LocalLeaseGuard::new(t0, Duration::from_secs(10), Duration::from_millis(2_500));
    assert!(guard.is_lease_valid(t0 + Duration::from_secs(7)));
    assert!(!guard.is_lease_valid(t0 + Duration::from_millis(7_500)));

    // Wall clock stepped backward on primary -> `renew_primary_lease` clamped
    // `new_lease_until_ms == prev_lease_until_ms` (0ms extension on S3).
    // `record_bounded_renewal` MUST NOT extend `last_renewed_mono`!
    guard.record_bounded_renewal(t0 + Duration::from_secs(3), 1_010_000, 1_010_000);
    assert_eq!(guard.last_renewed_mono(), t0);
    assert!(!guard.is_lease_valid(t0 + Duration::from_millis(7_500)));

    // Real 3s extension on S3 advances monotonic anchor cleanly by 3s.
    guard.record_bounded_renewal(t0 + Duration::from_secs(3), 1_010_000, 1_013_000);
    assert_eq!(guard.last_renewed_mono(), t0 + Duration::from_secs(3));
    assert!(guard.is_lease_valid(t0 + Duration::from_secs(10)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crashed_primary_with_diverged_local_write_rolls_back_on_auto_restart() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> = Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "c5"));

    let primary = HaCoordinator::start(
        fast_config(
            "cluster-diverge",
            "node-a",
            &dir_a,
            HaInitialRole::Primary,
            vec!["node-b".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    let standby = HaCoordinator::start(
        fast_config(
            "cluster-diverge",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    exec_durable(&primary, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT);").await;
    exec_durable(&primary, "INSERT INTO t VALUES (1, 'synced');").await;

    // Crash primary, then inject an unreplicated local write directly onto node-a's disk
    // (simulating a local commit that never reached node-b before SIGKILL).
    primary.crash().await;
    {
        let crashed_store =
            kvist_store::KvistStore::open(&dir_a, kvist_store::StoreConfig::default()).unwrap();
        let mut sess = Session::new(crashed_store, "main");
        sess.execute_sql("INSERT INTO t VALUES (2, 'diverged-unreplicated');")
            .unwrap();
    }

    // node-b automatically promotes to term 2 and writes authoritative rows at the SAME LSN + next!
    wait_status(&standby, Duration::from_secs(5), |s| {
        s.role == HaRole::Primary && s.term == 2
    })
    .await;
    exec_durable(&standby, "INSERT INTO t VALUES (2, 'authoritative-t2');").await;
    exec_durable(&standby, "INSERT INTO t VALUES (3, 'after-t2');").await;

    // Restart crashed node-a with `HaInitialRole::Auto`: MUST detect non-Standby on-disk role,
    // force `KREP` 4KB page sync (NEVER streaming `KWAL` on top of diverged LSN!), and roll back
    // `'diverged-unreplicated'` to `'authoritative-t2'`!
    let restarted_a = HaCoordinator::start(
        fast_config(
            "cluster-diverge",
            "node-a",
            &dir_a,
            HaInitialRole::Auto,
            vec!["node-b".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    let target_lsn = standby.store().unwrap().current_lsn();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(st) = restarted_a.store()
            && st.term() == 2
            && st.current_lsn() >= target_lsn
        {
            let mut sess = Session::new(st, "main");
            let rows = sess
                .execute_sql("SELECT id, v FROM t ORDER BY id;")
                .unwrap()[0]
                .rows
                .clone();
            assert_eq!(
                rows,
                vec![
                    vec![Value::Int64(1), Value::Text("synced".into())],
                    vec![Value::Int64(2), Value::Text("authoritative-t2".into())],
                    vec![Value::Int64(3), Value::Text("after-t2".into())],
                ]
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for restarted node-a to roll back diverged state via KREP"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    restarted_a.shutdown().await.unwrap();
    standby.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lagging_standby_refuses_promotion_and_promoted_s3_primary_steps_down_promptly() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");
    let dir_c = dir.path().join("node-c");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> = Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "c6"));

    let node_a = HaCoordinator::start(
        fast_config(
            "cluster-lag",
            "node-a",
            &dir_a,
            HaInitialRole::Primary,
            vec!["node-b".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    let node_b = HaCoordinator::start(
        fast_config(
            "cluster-lag",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    // Sync initial schema + row 1 to both node-b and lagging standby node-c.
    exec_durable(&node_a, "CREATE TABLE t (id INT PRIMARY KEY);").await;
    exec_durable(&node_a, "INSERT INTO t VALUES (1);").await;

    let mut cfg_c = fast_config(
        "cluster-lag",
        "node-c",
        &dir_c,
        HaInitialRole::Standby,
        vec![],
    );
    cfg_c.auto_failover = false;
    let node_c = HaCoordinator::start(
        cfg_c.clone(),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();
    let lsn_1 = node_a.store().unwrap().current_lsn();
    let deadline = Instant::now() + Duration::from_secs(5);
    while node_c.store().map_or(0, |s| s.current_lsn()) < lsn_1 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Freeze node-c at lsn_1 while node-a + node-b commit rows 2..=6!
    node_c.crash().await;

    for i in 2..=6 {
        exec_durable(&node_a, &format!("INSERT INTO t VALUES ({i});")).await;
    }

    // Crash node-a -> node-b promotes to epoch 2 (`start_lsn = lsn_6`, `degraded_s3_wal = true`).
    node_a.crash().await;
    wait_status(&node_b, Duration::from_secs(5), |s| {
        s.role == HaRole::Primary && s.term == 2
    })
    .await;

    // Promoted `S3WalFallback` primary calling `step_down()` with ZERO new writes MUST succeed
    // promptly (must NOT time out waiting on unseeded `s3_watermark`!).
    let step_start = Instant::now();
    let handed_lsn = node_b.step_down(Duration::from_secs(2)).await.unwrap();
    assert!(handed_lsn >= lsn_1);
    assert!(
        step_start.elapsed() < Duration::from_secs(1),
        "step_down on promoted S3WalFallback primary should be instant"
    );

    // Restart lagging node-c (still at lsn_1 < epoch 2's start_lsn) with no S3 segments for term 2:
    // `promote(false)` MUST refuse promotion instead of promoting with lost commits 2..=6!
    let lagging_c = HaCoordinator::start(cfg_c, Arc::clone(&cfg_store), Some(Arc::clone(&obj)))
        .await
        .unwrap();
    let err = lagging_c.promote(false).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert_eq!(lagging_c.status().role, HaRole::Standby);

    lagging_c.shutdown().await.unwrap();
    node_b.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_s3_replay_past_lease_expiry_fails_closed_without_promoting() {
    use kvist_db::tiering::TierResult;

    struct SlowGetObjectStore {
        inner: InMemoryObjectStore,
        delay_wal_reads: AtomicBool,
        delay: Duration,
    }

    impl ObjectStore for SlowGetObjectStore {
        fn put_object(&self, key: &str, bytes: &[u8]) -> TierResult<()> {
            self.inner.put_object(key, bytes)
        }
        fn get_object(&self, key: &str) -> TierResult<Vec<u8>> {
            if self.delay_wal_reads.load(Ordering::Acquire) && key.ends_with(".kwal") {
                std::thread::sleep(self.delay);
            }
            self.inner.get_object(key)
        }
        fn exists(&self, key: &str) -> TierResult<bool> {
            self.inner.exists(key)
        }
        fn get_object_with_etag(&self, key: &str) -> TierResult<Option<(Vec<u8>, String)>> {
            if self.delay_wal_reads.load(Ordering::Acquire) && key.ends_with("/index.json") {
                std::thread::sleep(self.delay);
            }
            self.inner.get_object_with_etag(key)
        }
        fn put_object_if_none_match(
            &self,
            key: &str,
            data: &[u8],
        ) -> TierResult<kvist_db::CasPutOutcome> {
            self.inner.put_object_if_none_match(key, data)
        }
        fn put_object_if_match(
            &self,
            key: &str,
            data: &[u8],
            expected_etag: &str,
        ) -> TierResult<kvist_db::CasPutOutcome> {
            self.inner.put_object_if_match(key, data, expected_etag)
        }
    }

    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let slow_obj = Arc::new(SlowGetObjectStore {
        inner: InMemoryObjectStore::new(),
        delay_wal_reads: AtomicBool::new(false),
        delay: Duration::from_millis(350),
    });
    let obj: Arc<dyn ObjectStore> = slow_obj.clone();
    let cfg_store: Arc<dyn ConfigStore> = Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "c7"));

    let mut cfg_a = fast_config(
        "cluster-slow-replay",
        "node-a",
        &dir_a,
        HaInitialRole::Primary,
        vec!["node-b".into()],
    );
    cfg_a.lease_ttl = Duration::from_millis(400);
    cfg_a.lease_renew_interval = Duration::from_millis(110);
    cfg_a.lease_safety_margin = Duration::from_millis(120);
    let primary = HaCoordinator::start(cfg_a, Arc::clone(&cfg_store), Some(Arc::clone(&obj)))
        .await
        .unwrap();
    let mut cfg_b = fast_config(
        "cluster-slow-replay",
        "node-b",
        &dir_b,
        HaInitialRole::Standby,
        vec!["node-a".into()],
    );
    cfg_b.lease_ttl = Duration::from_millis(400);
    cfg_b.lease_renew_interval = Duration::from_millis(110);
    cfg_b.lease_safety_margin = Duration::from_millis(120);
    cfg_b.auto_failover = false;
    let standby = HaCoordinator::start(cfg_b, Arc::clone(&cfg_store), Some(Arc::clone(&obj)))
        .await
        .unwrap();

    exec_durable(&primary, "CREATE TABLE t (id INT PRIMARY KEY);").await;
    exec_durable(&primary, "INSERT INTO t VALUES (1);").await;

    // Crash primary and let lease expire, then enable slow S3 reads (> lease_ttl - safety_margin).
    primary.crash().await;
    tokio::time::sleep(Duration::from_millis(450)).await;
    slow_obj.delay_wal_reads.store(true, Ordering::Release);

    // Promotion MUST detect that the monotonic lease expired during sealed S3 replay, refuse
    // `promote_to_primary`, fence itself, and surrender the epoch-2 lease!
    let err = standby.promote(false).await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(standby.status().role, HaRole::Fenced);
    if let Some(st) = standby.store() {
        assert!(!st.role().is_primary());
    }
    let state = cfg_store.get_state().unwrap().unwrap();
    assert_eq!(state.state.epoch, 2);
    assert_eq!(state.state.lease_until_ms, 0);

    standby.shutdown().await.unwrap();
}
