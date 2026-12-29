//! End-to-End PG-Wire Zero-RPO HA Integration Tests (Phase 2c).
//!
//! Exercises real `tokio-postgres` clients against `kvist-wire::PgWireServer` backed by a 2-node
//! `HaCoordinator` cluster (in-memory `ConfigStore` + `InMemoryObjectStore`), verifying:
//! 1. Sync `KACK` over PG-wire (`execute`, `BEGIN ... COMMIT`, extended prepared, multi-statement,
//!    `COPY ... FROM STDIN`, `ANALYZE`) preserves 100% of committed rows (`RPO = 0`) across an
//!    immediate primary crash + automatic standby promotion.
//! 2. `s3-wal-fallback` over PG-wire: crashing standby mid-stream transitions primary to
//!    `s3-wal-fallback` transparently to `tokio-postgres`; every acknowledged PG-wire `INSERT` is
//!    durably in S3 before `execute()` returns `Ok`; after crashing primary and restarting
//!    standby, every single acknowledged PG-wire row is present (`RPO = 0`).
//! 3. `Strict` sync mode failure over PG-wire: with a dead standby, `tokio-postgres` `INSERT` and
//!    `BEGIN; INSERT; COMMIT;` fail promptly with PG error (`57014`) instead of returning `Ok` or
//!    hanging indefinitely.
//! 4. Read-only queries (`SELECT`, prepared `FastPlan::PkSelect`, `FastPlan::MultiSelect`, inline
//!    execution under `#437`) work normally and NEVER invoke `wait_commit_durable`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures_util::SinkExt;
use kvist_db::cli::verify_dir;
use kvist_db::{
    CommitDurabilityFuture, CommitDurabilityHook, ConfigStore, HaCoordinator, HaCoordinatorConfig,
    HaInitialRole, HaRole, HaStatus, HaSyncMode, InMemoryObjectStore, KvistStore, NodeEndpoint,
    ObjectStore, S3CasConfigStore,
};
use kvist_wire::{PgWireServer, StoreResolver};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::NoTls;

struct HaNodeResolver {
    coord: Arc<HaCoordinator>,
}

impl StoreResolver for HaNodeResolver {
    fn resolve(
        &self,
        _database: &str,
        _user: &str,
        route_token: Option<&str>,
    ) -> Result<(KvistStore, String), String> {
        let store = self
            .coord
            .store()
            .ok_or_else(|| format!("HA node {:?} has no active store", self.coord.status().role))?;
        let branch = route_token
            .filter(|s| !s.is_empty())
            .unwrap_or("main")
            .to_string();
        store
            .branch_head(&branch)
            .map_err(|e| format!("branch \"{branch}\" not found: {e}"))?;
        Ok((store, branch))
    }
}

fn test_node(id: &str) -> NodeEndpoint {
    NodeEndpoint {
        node_id: id.to_string(),
        pg_addr: format!("127.0.0.1:0#{id}"),
        repl_addr: "127.0.0.1:0".to_string(),
    }
}

fn ha_config(
    cluster_id: &str,
    node_id: &str,
    data_dir: &std::path::Path,
    initial_role: HaInitialRole,
    sync_standbys: Vec<String>,
    sync_mode: HaSyncMode,
    ack_timeout: Duration,
) -> HaCoordinatorConfig {
    let mut cfg = HaCoordinatorConfig::new(cluster_id, test_node(node_id), data_dir, initial_role);
    cfg.replication_secret = "ha-pgwire-rpo-secret".to_string();
    cfg.sync_mode = sync_mode;
    cfg.sync_standbys = sync_standbys;
    cfg.lease_ttl = Duration::from_millis(1500);
    cfg.lease_renew_interval = Duration::from_millis(350);
    cfg.lease_safety_margin = Duration::from_millis(300);
    cfg.poll_interval = Duration::from_millis(40);
    cfg.ack_timeout = ack_timeout;
    cfg.wal_fallback_prefix = "ha-pgwire-test".to_string();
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

async fn wait_standby_ready(standby: &HaCoordinator, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        if standby.status().role == HaRole::Standby && standby.store().is_some() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for standby store to come online; status={:?}",
            standby.status()
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

struct RunningPgServer {
    port: u16,
    stop_tx: watch::Sender<bool>,
    drain: kvist_wire::Drain,
    task: tokio::task::JoinHandle<()>,
}

impl RunningPgServer {
    async fn start(coord: Arc<HaCoordinator>, hook: Arc<dyn CommitDurabilityHook>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let srv = PgWireServer::with_resolver(Arc::new(HaNodeResolver { coord }))
            .with_inline_exec(true)
            .with_commit_durability(hook);
        let drain = srv.drain();
        let task = tokio::spawn(async move {
            let _ = srv.serve_listener(listener, &mut stop_rx).await;
        });
        Self {
            port,
            stop_tx,
            drain,
            task,
        }
    }

    async fn stop(self) {
        let _ = self.stop_tx.send(true);
        let _ = self.task.await;
        self.drain.finish(Duration::from_secs(5)).await;
    }
}

async fn pg_connect(port: u16) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
        NoTls,
    )
    .await
    .expect("tokio-postgres connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

/// 1. Sync `KACK` over PG-wire: autocommit `execute`, explicit `BEGIN; ...; COMMIT;`, prepared
///    extended-query `INSERT`/`UPDATE`, multi-statement simple query, `COPY ... FROM STDIN`, and
///    `ANALYZE` all wait for standby `KACK` before returning `Ok`; immediate primary crash +
///    standby promotion preserves 100% of committed rows (`RPO = 0`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_sync_kack_preserves_every_committed_row_across_primary_crash() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> =
        Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "pgwire-kack"));

    let primary = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-pgwire-kack",
                "node-a",
                &dir_a,
                HaInitialRole::Primary,
                vec!["node-b".into()],
                HaSyncMode::S3WalFallback,
                Duration::from_millis(1500),
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );
    let standby = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-pgwire-kack",
                "node-b",
                &dir_b,
                HaInitialRole::Standby,
                vec!["node-a".into()],
                HaSyncMode::S3WalFallback,
                Duration::from_millis(1500),
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );

    let pg_a = RunningPgServer::start(Arc::clone(&primary), primary.clone()).await;
    let client_a = pg_connect(pg_a.port).await;

    // DDL over PG-wire
    client_a
        .batch_execute(
            "CREATE TABLE ledger (id INT PRIMARY KEY, amount INT NOT NULL);
             CREATE TABLE events (seq INT NOT NULL, val INT NOT NULL);",
        )
        .await
        .unwrap();

    // Extended-query autocommit INSERT
    client_a
        .execute("INSERT INTO ledger VALUES ($1, $2)", &[&1i32, &100i32])
        .await
        .unwrap();
    let st = primary.status();
    assert!(
        st.standby_caught_up_lsn >= st.local_lsn && !st.degraded_s3_wal,
        "PG-wire execute() must not return before standby KACK: {st:?}"
    );

    // Prepared extended-query INSERT + FastPlan::PkUpdate + FastPlan::KeylessInsert
    let ins_ledger = client_a
        .prepare("INSERT INTO ledger VALUES ($1, $2)")
        .await
        .unwrap();
    let upd_ledger = client_a
        .prepare("UPDATE ledger SET amount = amount + $1 WHERE id = $2")
        .await
        .unwrap();
    let ins_events = client_a
        .prepare("INSERT INTO events (seq, val) VALUES ($1, $2)")
        .await
        .unwrap();
    client_a
        .execute(&ins_ledger, &[&2i32, &200i32])
        .await
        .unwrap();
    client_a
        .execute(&upd_ledger, &[&50i32, &1i32])
        .await
        .unwrap();
    client_a
        .execute(&ins_events, &[&1i32, &10i32])
        .await
        .unwrap();

    // Explicit BEGIN; INSERT ...; COMMIT;
    client_a.batch_execute("BEGIN;").await.unwrap();
    client_a
        .execute(&ins_ledger, &[&3i32, &300i32])
        .await
        .unwrap();
    client_a
        .execute(&ins_ledger, &[&4i32, &400i32])
        .await
        .unwrap();
    client_a.batch_execute("COMMIT;").await.unwrap();

    // Multi-statement simple query
    client_a
        .batch_execute("INSERT INTO ledger VALUES (5, 500); INSERT INTO ledger VALUES (6, 600);")
        .await
        .unwrap();

    // COPY ... FROM STDIN
    let sink = client_a
        .copy_in("COPY ledger (id, amount) FROM STDIN")
        .await
        .unwrap();
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(b"7\t700\n8\t800\n"))
        .await
        .unwrap();
    assert_eq!(sink.as_mut().finish().await.unwrap(), 2);

    // ANALYZE
    client_a.batch_execute("ANALYZE ledger;").await.unwrap();

    let st_final = primary.status();
    assert!(
        !st_final.degraded_s3_wal && st_final.standby_caught_up_lsn >= st_final.local_lsn,
        "every PG-wire commit must be KACKed by standby before returning: {st_final:?}"
    );
    let term_before = st_final.term;

    // Immediately crash primary WITHOUT waiting or surrendering its lease!
    drop(client_a);
    pg_a.stop().await;
    Arc::try_unwrap(primary)
        .expect("no remaining Arc references to primary before crash")
        .crash()
        .await;

    // Wait for standby to auto-promote and verify 100% of rows over PG-wire (RPO = 0)!
    let promoted = wait_status(&standby, Duration::from_secs(8), |s| {
        s.role == HaRole::Primary && s.term > term_before
    })
    .await;
    assert_eq!(promoted.primary_id.as_deref(), Some("node-b"));

    let pg_b = RunningPgServer::start(Arc::clone(&standby), standby.clone()).await;
    let client_b = pg_connect(pg_b.port).await;

    let row = client_b
        .query_one("SELECT COUNT(*), SUM(amount) FROM ledger", &[])
        .await
        .unwrap();
    let cnt: i64 = row.get(0);
    let sum: i64 = row.get(1);
    assert_eq!(cnt, 8, "all 8 PG-wire committed ledger rows must survive");
    assert_eq!(sum, 3650, "updated + inserted amounts must match exactly");

    let ev_cnt: i64 = client_b
        .query_one("SELECT COUNT(*) FROM events", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(ev_cnt, 1, "keyless fast-path insert row must survive");

    drop(client_b);
    pg_b.stop().await;
    standby.stop().await.unwrap();
    let report = verify_dir(&dir_b).expect("verify_dir should succeed on promoted standby");
    assert!(report.ok, "verify_dir failed: {report:?}");
}

/// 2. `s3-wal-fallback` over PG-wire: crash standby mid-stream while `tokio-postgres` keeps
///    running `INSERT`s; verify primary transitions to `s3-wal-fallback`, every acknowledged
///    PG-wire `INSERT` is durably in S3 before `execute()` returns `Ok`, and after crashing
///    primary + restarting standby, every single acknowledged PG-wire row is present (`RPO = 0`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_s3_wal_fallback_preserves_every_acknowledged_row_after_double_crash() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> =
        Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "pgwire-s3fb"));

    let primary = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-pgwire-s3fb",
                "node-a",
                &dir_a,
                HaInitialRole::Primary,
                vec!["node-b".into()],
                HaSyncMode::S3WalFallback,
                Duration::from_millis(450),
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );
    let standby = HaCoordinator::start(
        ha_config(
            "cluster-pgwire-s3fb",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
            HaSyncMode::S3WalFallback,
            Duration::from_millis(450),
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();
    wait_standby_ready(&standby, Duration::from_secs(5)).await;

    let pg_a = RunningPgServer::start(Arc::clone(&primary), primary.clone()).await;
    let client_a = pg_connect(pg_a.port).await;

    // Seed baseline rows while standby is healthy (replicated via sync KACK).
    client_a
        .batch_execute("CREATE TABLE payments (id INT PRIMARY KEY, cents INT NOT NULL);")
        .await
        .unwrap();
    let ins_stmt = client_a
        .prepare("INSERT INTO payments VALUES ($1, $2)")
        .await
        .unwrap();
    for i in 1..=5 {
        client_a
            .execute(&ins_stmt, &[&i, &(i * 100)])
            .await
            .unwrap();
    }
    assert!(!primary.status().degraded_s3_wal);

    // Crash standby mid-stream!
    standby.crash().await;

    // Keep executing PG-wire INSERTs (both autocommit extended query and explicit tx COMMIT).
    // The first write after standby death must transparently degrade to `s3-wal-fallback` and
    // succeed once durably uploaded to S3.
    for i in 6..=12 {
        client_a
            .execute(&ins_stmt, &[&i, &(i * 100)])
            .await
            .unwrap();
        let st = primary.status();
        assert!(
            st.degraded_s3_wal,
            "primary must have transitioned to s3-wal-fallback: {st:?}"
        );
        assert!(
            st.s3_wal_durable_lsn >= st.local_lsn,
            "every acknowledged PG-wire INSERT must be durable in S3 before execute() returns Ok: {st:?}"
        );
    }
    client_a.batch_execute("BEGIN;").await.unwrap();
    client_a
        .execute(&ins_stmt, &[&13i32, &1300i32])
        .await
        .unwrap();
    client_a
        .execute(&ins_stmt, &[&14i32, &1400i32])
        .await
        .unwrap();
    client_a.batch_execute("COMMIT;").await.unwrap();
    let st_after_tx = primary.status();
    assert!(st_after_tx.s3_wal_durable_lsn >= st_after_tx.local_lsn);
    let term_before_crash = st_after_tx.term;

    // Now crash primary abruptly while standby is still offline!
    drop(client_a);
    pg_a.stop().await;
    Arc::try_unwrap(primary)
        .expect("no remaining Arc references to primary before crash")
        .crash()
        .await;

    // Restart standby from its stale local disk (which only had rows 1..=5): it must replay
    // rows 6..=14 from S3 WAL fallback segments on auto-promotion!
    let restarted_standby = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-pgwire-s3fb",
                "node-b",
                &dir_b,
                HaInitialRole::Standby,
                vec!["node-a".into()],
                HaSyncMode::S3WalFallback,
                Duration::from_millis(450),
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );

    let promoted = wait_status(&restarted_standby, Duration::from_secs(10), |s| {
        s.role == HaRole::Primary && s.term > term_before_crash
    })
    .await;
    assert_eq!(promoted.primary_id.as_deref(), Some("node-b"));

    let pg_b =
        RunningPgServer::start(Arc::clone(&restarted_standby), restarted_standby.clone()).await;
    let client_b = pg_connect(pg_b.port).await;

    let row = client_b
        .query_one("SELECT COUNT(*), SUM(cents) FROM payments", &[])
        .await
        .unwrap();
    let cnt: i64 = row.get(0);
    let sum: i64 = row.get(1);
    assert_eq!(
        cnt, 14,
        "every single acknowledged PG-wire row must be recovered from S3"
    );
    assert_eq!(sum, (1..=14).map(|i| i * 100).sum::<i64>());

    drop(client_b);
    pg_b.stop().await;
    restarted_standby.stop().await.unwrap();
    let report = verify_dir(&dir_b).expect("verify_dir should succeed after S3 WAL recovery");
    assert!(report.ok, "verify_dir failed: {report:?}");
}

/// 3. `Strict` sync mode failure over PG-wire: with dead standby, `tokio-postgres` `INSERT` and
///    `BEGIN; INSERT; COMMIT;` return a PG error (SQLSTATE `57014`, NOT `Ok`) promptly instead of
///    hanging indefinitely.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_strict_sync_mode_fails_promptly_when_standby_is_dead() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> =
        Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "pgwire-strict"));

    let primary = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-pgwire-strict",
                "node-a",
                &dir_a,
                HaInitialRole::Primary,
                vec!["node-b".into()],
                HaSyncMode::Strict,
                Duration::from_millis(350),
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );
    let standby = HaCoordinator::start(
        ha_config(
            "cluster-pgwire-strict",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
            HaSyncMode::Strict,
            Duration::from_millis(350),
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();
    wait_standby_ready(&standby, Duration::from_secs(5)).await;

    let pg_a = RunningPgServer::start(Arc::clone(&primary), primary.clone()).await;
    let client = pg_connect(pg_a.port).await;

    // While standby is live, writes succeed under Strict mode.
    client
        .batch_execute("CREATE TABLE strict_t (id INT PRIMARY KEY, v INT);")
        .await
        .unwrap();
    client
        .execute("INSERT INTO strict_t VALUES ($1, $2)", &[&1i32, &10i32])
        .await
        .unwrap();

    // Crash standby -> Strict mode must fail PG-wire writes promptly with 57014!
    standby.crash().await;

    let started = Instant::now();
    let err = tokio::time::timeout(
        Duration::from_secs(4),
        client.execute("INSERT INTO strict_t VALUES ($1, $2)", &[&2i32, &20i32]),
    )
    .await
    .expect("Strict mode INSERT must not hang indefinitely")
    .expect_err("Strict mode INSERT must return PG error when standby is dead");
    assert_eq!(err.code().map(|c| c.code()), Some("57014"));
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "Strict mode error took too long: {:?}",
        started.elapsed()
    );

    // Explicit transaction COMMIT must also fail promptly with 57014.
    client.batch_execute("BEGIN;").await.unwrap();
    client
        .execute("INSERT INTO strict_t VALUES ($1, $2)", &[&3i32, &30i32])
        .await
        .unwrap();
    let commit_err = tokio::time::timeout(Duration::from_secs(4), client.batch_execute("COMMIT;"))
        .await
        .expect("Strict mode COMMIT must not hang indefinitely")
        .expect_err("Strict mode COMMIT must return PG error when standby is dead");
    assert_eq!(commit_err.code().map(|c| c.code()), Some("57014"));

    // Read-only SELECT still succeeds immediately even while standby is dead!
    let v: i32 = client
        .query_one("SELECT v FROM strict_t WHERE id = $1", &[&1i32])
        .await
        .unwrap()
        .get(0);
    assert_eq!(v, 10);

    drop(client);
    pg_a.stop().await;
    primary.stop().await.unwrap();
}

/// 4. Read-only queries are unaffected: `SELECT` over PG-wire (simple, prepared `FastPlan::PkSelect`,
///    `FastPlan::MultiSelect`, inline execution under `#437`, read-only `BEGIN ... COMMIT`) never
///    triggers `wait_commit_durable`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_read_only_queries_never_trigger_wait_commit_durable() {
    struct CountingHaHook {
        coord: Arc<HaCoordinator>,
        calls: AtomicUsize,
    }

    impl CommitDurabilityHook for CountingHaHook {
        fn wait_commit_durable(&self, lsn: u64) -> CommitDurabilityFuture<'_> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.coord.wait_commit_durable(lsn)
        }
    }

    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> =
        Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "pgwire-ro"));

    let primary = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-pgwire-ro",
                "node-a",
                &dir_a,
                HaInitialRole::Primary,
                vec!["node-b".into()],
                HaSyncMode::S3WalFallback,
                Duration::from_millis(1500),
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );
    let standby = HaCoordinator::start(
        ha_config(
            "cluster-pgwire-ro",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
            HaSyncMode::S3WalFallback,
            Duration::from_millis(1500),
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();

    let counting_hook = Arc::new(CountingHaHook {
        coord: Arc::clone(&primary),
        calls: AtomicUsize::new(0),
    });
    let pg_a = RunningPgServer::start(Arc::clone(&primary), counting_hook.clone()).await;
    let client = pg_connect(pg_a.port).await;

    // Seed data (2 commits: CREATE TABLE + INSERT batch).
    client
        .batch_execute(
            "CREATE TABLE ro_items (id INT PRIMARY KEY, label TEXT NOT NULL);
             INSERT INTO ro_items VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma');",
        )
        .await
        .unwrap();
    let calls_after_seed = counting_hook.calls.load(Ordering::Relaxed);
    assert!(
        calls_after_seed >= 1,
        "seed writes must have invoked wait_commit_durable"
    );

    // Run a variety of read-only queries under inline_exec = true.
    let pk_stmt = client
        .prepare("SELECT label FROM ro_items WHERE id = $1")
        .await
        .unwrap();
    let range_stmt = client
        .prepare("SELECT id, label FROM ro_items WHERE id >= $1 ORDER BY id LIMIT 10")
        .await
        .unwrap();
    for id in 1..=3 {
        let label: String = client.query_one(&pk_stmt, &[&id]).await.unwrap().get(0);
        assert!(!label.is_empty());
    }
    let rows = client.query(&range_stmt, &[&1i32]).await.unwrap();
    assert_eq!(rows.len(), 3);
    let total: i64 = client
        .query_one("SELECT COUNT(*) FROM ro_items", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(total, 3);
    client
        .batch_execute("BEGIN READ ONLY; SELECT id FROM ro_items WHERE id = 2; COMMIT;")
        .await
        .unwrap();
    let in_rec: bool = client
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(!in_rec);

    assert_eq!(
        counting_hook.calls.load(Ordering::Relaxed),
        calls_after_seed,
        "read-only SELECT queries must NEVER invoke wait_commit_durable"
    );

    drop(client);
    pg_a.stop().await;
    standby.shutdown().await.unwrap();
    primary.stop().await.unwrap();
}

/// 5. Cancel-safety regression for `enter_s3_wal_fallback` + concurrent writer pivot:
///    Timing out a PG-wire write via `statement_timeout` right in the middle of a slow
///    `ConfigStore::cas_state` fallback transition MUST NOT abort the transition or self-fence
///    the healthy primary; subsequent and concurrent writes succeed cleanly in `s3-wal-fallback`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_timeout_mid_s3_fallback_transition_never_fences_healthy_primary() {
    use kvist_db::{CasOutcome, ClusterState, VersionedClusterState};
    use std::io;
    use std::sync::atomic::AtomicBool;
    use std::sync::{Condvar, Mutex};

    struct SlowFallbackCasStore {
        inner: Arc<dyn ConfigStore>,
        delay_next_fallback_cas: Arc<AtomicBool>,
        fallback_cas_entered: Arc<tokio::sync::Notify>,
        release_cas: Arc<(Mutex<bool>, Condvar)>,
    }

    impl ConfigStore for SlowFallbackCasStore {
        fn get_state(&self) -> io::Result<Option<VersionedClusterState>> {
            self.inner.get_state()
        }

        fn create_initial_state(&self, state: &ClusterState) -> io::Result<CasOutcome> {
            self.inner.create_initial_state(state)
        }

        fn cas_state(&self, expected_version: &str, next: &ClusterState) -> io::Result<CasOutcome> {
            if next.sync_standbys.is_empty()
                && self.delay_next_fallback_cas.swap(false, Ordering::AcqRel)
            {
                self.fallback_cas_entered.notify_waiters();
                let (lock, cv) = &*self.release_cas;
                let mut released = lock.lock().unwrap_or_else(|e| e.into_inner());
                let deadline = Instant::now() + Duration::from_secs(5);
                while !*released {
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    let (guard, _) = cv
                        .wait_timeout(released, rem)
                        .unwrap_or_else(|e| e.into_inner());
                    released = guard;
                }
            }
            self.inner.cas_state(expected_version, next)
        }
    }

    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let base_cfg: Arc<dyn ConfigStore> = Arc::new(S3CasConfigStore::new(
        Arc::clone(&obj),
        "pgwire-cancel-safe",
    ));
    let delay_flag = Arc::new(AtomicBool::new(false));
    let cas_entered = Arc::new(tokio::sync::Notify::new());
    let release_cas = Arc::new((Mutex::new(false), Condvar::new()));
    let cfg_store: Arc<dyn ConfigStore> = Arc::new(SlowFallbackCasStore {
        inner: base_cfg,
        delay_next_fallback_cas: Arc::clone(&delay_flag),
        fallback_cas_entered: Arc::clone(&cas_entered),
        release_cas: Arc::clone(&release_cas),
    });

    let primary = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-pgwire-cancel-safe",
                "node-a",
                &dir_a,
                HaInitialRole::Primary,
                vec!["node-b".into()],
                HaSyncMode::S3WalFallback,
                Duration::from_millis(500),
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );
    let standby = HaCoordinator::start(
        ha_config(
            "cluster-pgwire-cancel-safe",
            "node-b",
            &dir_b,
            HaInitialRole::Standby,
            vec!["node-a".into()],
            HaSyncMode::S3WalFallback,
            Duration::from_millis(500),
        ),
        Arc::clone(&cfg_store),
        Some(Arc::clone(&obj)),
    )
    .await
    .unwrap();
    wait_standby_ready(&standby, Duration::from_secs(5)).await;

    let pg_a = RunningPgServer::start(Arc::clone(&primary), primary.clone()).await;
    let client_cancel = pg_connect(pg_a.port).await;
    let client_next = pg_connect(pg_a.port).await;

    client_cancel
        .batch_execute("CREATE TABLE cs_t (id INT PRIMARY KEY, v INT);")
        .await
        .unwrap();
    client_cancel
        .execute("INSERT INTO cs_t VALUES ($1, $2)", &[&1i32, &10i32])
        .await
        .unwrap();
    assert!(
        !primary.status().degraded_s3_wal,
        "primary must stay in sync-standby mode during healthy setup"
    );

    // Arm the CAS gate only after healthy setup, then crash standby so the next PG-wire INSERT
    // deterministically blocks inside `transition_to_s3_wal_fallback` until we cancel it.
    delay_flag.store(true, Ordering::Release);
    standby.crash().await;

    let entered_wait = cas_entered.notified();
    tokio::pin!(entered_wait);
    entered_wait.as_mut().enable();

    let cancel_res = {
        let cancel_token = client_cancel.cancel_token();
        let write_fut = client_cancel.execute("INSERT INTO cs_t VALUES ($1, $2)", &[&2i32, &20i32]);
        tokio::pin!(write_fut);
        tokio::select! {
            res = &mut write_fut => panic!("write finished before CAS gate: {res:?}"),
            () = &mut entered_wait => {
                // Cancel right in the middle of the blocked ConfigStore CAS!
                cancel_token.cancel_query(NoTls).await.unwrap();
                let res = tokio::time::timeout(Duration::from_secs(3), &mut write_fut)
                    .await
                    .expect("CancelRequest must unblock PG-wire client immediately");
                // Release the coordinator-owned CAS only after the client cancel has returned.
                let (lock, cv) = &*release_cas;
                *lock.lock().unwrap_or_else(|e| e.into_inner()) = true;
                cv.notify_all();
                res
            }
        }
    };
    let cancel_err = cancel_res.expect_err("cancelled write must return 57014");
    assert_eq!(cancel_err.code().map(|c| c.code()), Some("57014"));

    // The coordinator-owned fallback transition must finish cleanly without self-fencing!
    let degraded = wait_status(&primary, Duration::from_secs(5), |s| {
        s.role == HaRole::Primary && s.degraded_s3_wal && s.term >= 2
    })
    .await;
    assert_eq!(degraded.role, HaRole::Primary);

    // Wait past one lease renewal interval to confirm no stale-ETag CAS conflict self-fences!
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        primary.status().role,
        HaRole::Primary,
        "primary must remain Primary after lease renewal following cancelled fallback waiter"
    );

    // Subsequent PG-wire write succeeds cleanly on the healthy degraded primary.
    client_next
        .execute("INSERT INTO cs_t VALUES ($1, $2)", &[&3i32, &30i32])
        .await
        .unwrap();
    let st = primary.status();
    assert!(st.degraded_s3_wal && st.s3_wal_durable_lsn >= st.local_lsn);

    drop(client_cancel);
    drop(client_next);
    pg_a.stop().await;
    primary.stop().await.unwrap();
}
