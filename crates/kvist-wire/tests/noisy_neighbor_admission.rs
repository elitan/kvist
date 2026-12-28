use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use kvist_store::{KvistStore, SimClock, SimIo, StorageIo, StoreConfig};
use kvist_wire::{
    AdmissionConfig, BranchTier, PgWireServer, PinnedBranchResolver, QueryAdmission, SessionLimits,
};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::NoTls;

fn test_store() -> KvistStore {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap()
}

async fn start_branch_server(
    store: KvistStore,
    branch: &str,
    tier: BranchTier,
    admission: Arc<QueryAdmission>,
) -> (u16, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let branch_id = store.branch_id(branch).expect("branch must exist");
    let resolver = Arc::new(PinnedBranchResolver {
        store,
        branch: branch.to_string(),
        expected_branch_id: branch_id,
    });
    let srv = PgWireServer::with_resolver(resolver)
        .with_session_limits(SessionLimits::for_tier(tier))
        .with_admission(admission)
        .with_admission_branch_id(branch);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut rx).await;
    });
    (port, tx, handle)
}

async fn connect(port: u16, extra: &str) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let conn_str = if extra.is_empty() {
        format!("host=127.0.0.1 port={port} user=postgres dbname=postgres")
    } else {
        format!("host=127.0.0.1 port={port} user=postgres dbname=postgres {extra}")
    };
    let (client, conn) = tokio_postgres::connect(&conn_str, NoTls).await.unwrap();
    let task = tokio::spawn(async move {
        let _ = conn.await;
    });
    (client, task)
}

async fn wait_for(timeout: Duration, mut cond: impl FnMut() -> bool) {
    tokio::time::timeout(timeout, async move {
        while !cond() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for admission condition");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dev_bursts_when_main_idle_and_respects_per_branch_cap() {
    let store = test_store();
    store.create_branch("dev1", "main").unwrap();
    store.create_branch("dev2", "main").unwrap();

    let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
        max_active_queries_per_standard_branch: 3,
        standard_burst_slots: 4,
        standard_contended_slots: 1,
    }));

    let (dev1_port, dev1_stop, dev1_h) = start_branch_server(
        store.clone(),
        "dev1",
        BranchTier::Standard,
        Arc::clone(&admission),
    )
    .await;
    let (dev2_port, dev2_stop, dev2_h) = start_branch_server(
        store.clone(),
        "dev2",
        BranchTier::Standard,
        Arc::clone(&admission),
    )
    .await;

    // 1. With `main` idle, 3 queries on `dev1` + 1 query on `dev2` burst concurrently up to
    // `burst_slots` (4) with zero queuing / zero throttling!
    let mut burst_clients = Vec::new();
    for port in [dev1_port, dev1_port, dev1_port, dev2_port] {
        burst_clients.push(connect(port, "").await);
    }
    let t0 = Instant::now();
    let mut tasks = Vec::new();
    for (client, conn_h) in burst_clients {
        tasks.push(tokio::spawn(async move {
            client.simple_query("SELECT pg_sleep(0.35)").await.unwrap();
            drop(client);
            let _ = conn_h.await;
        }));
    }
    wait_for(Duration::from_secs(2), || {
        admission.stats().standard_active == 4
    })
    .await;
    assert_eq!(admission.stats().standard_queued, 0);
    assert_eq!(admission.stats().standard_throttled_total, 0);

    for t in tasks {
        t.await.unwrap();
    }
    assert!(
        t0.elapsed() < Duration::from_millis(1_100),
        "4 bursted 350ms queries should run concurrently, took {:?}",
        t0.elapsed()
    );
    assert_eq!(admission.stats().standard_active, 0);
    assert_eq!(admission.stats().standard_queued, 0);

    // 2. Single branch (`dev1`) sending 5 concurrent queries is capped at per-branch cap (3),
    // queueing the remaining 2 cleanly without failing them!
    let mut cap_clients = Vec::new();
    for _ in 0..5 {
        cap_clients.push(connect(dev1_port, "").await);
    }
    let mut cap_tasks = Vec::new();
    for (client, conn_h) in cap_clients {
        cap_tasks.push(tokio::spawn(async move {
            client.simple_query("SELECT pg_sleep(0.35)").await.unwrap();
            drop(client);
            let _ = conn_h.await;
        }));
    }
    wait_for(Duration::from_secs(2), || {
        let s = admission.stats();
        s.standard_active == 3 && s.standard_queued == 2
    })
    .await;
    assert!(admission.stats().standard_throttled_total >= 2);
    assert!(admission.stats().standard_active <= 3);

    for t in cap_tasks {
        t.await.unwrap();
    }
    assert_eq!(admission.stats().standard_active, 0);
    assert_eq!(admission.stats().standard_queued, 0);

    let _ = dev1_stop.send(true);
    let _ = dev2_stop.send(true);
    let _ = dev1_h.await;
    let _ = dev2_h.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn main_bypasses_queue_under_dev_flood_and_collapses_dev_to_contended_slots() {
    let store = test_store();
    {
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, v INT NOT NULL);
             INSERT INTO items SELECT g, g * 10 FROM generate_series(1, 500) AS g;",
        )
        .unwrap();
    }
    store.create_branch("dev", "main").unwrap();

    let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
        max_active_queries_per_standard_branch: 4,
        standard_burst_slots: 4,
        standard_contended_slots: 1,
    }));

    let (main_port, main_stop, main_h) = start_branch_server(
        store.clone(),
        "main",
        BranchTier::Protected,
        Arc::clone(&admission),
    )
    .await;
    let (dev_port, dev_stop, dev_h) = start_branch_server(
        store.clone(),
        "dev",
        BranchTier::Standard,
        Arc::clone(&admission),
    )
    .await;

    // Part A: Deterministically verify `contended_slots = 1` while `main` is actively executing!
    let (main_hold, main_hold_conn) = connect(main_port, "").await;
    let mut dev_clients = Vec::new();
    for _ in 0..4 {
        dev_clients.push(connect(dev_port, "").await);
    }
    let main_sleeper = tokio::spawn(async move {
        main_hold
            .simple_query("SELECT pg_sleep(0.60)")
            .await
            .unwrap();
        drop(main_hold);
        let _ = main_hold_conn.await;
    });
    wait_for(Duration::from_secs(2), || {
        admission.stats().protected_active == 1
    })
    .await;

    let mut contended_devs = Vec::new();
    for (c, ch) in dev_clients {
        contended_devs.push(tokio::spawn(async move {
            c.simple_query("SELECT pg_sleep(0.30)").await.unwrap();
            drop(c);
            let _ = ch.await;
        }));
    }
    wait_for(Duration::from_secs(2), || {
        let s = admission.stats();
        s.protected_active == 1 && s.standard_active == 1 && s.standard_queued >= 2
    })
    .await;
    assert_eq!(
        admission.stats().standard_active,
        1,
        "while protected_active > 0, dev must be capped at contended_slots=1"
    );

    main_sleeper.await.unwrap();
    for t in contended_devs {
        t.await.unwrap();
    }

    // Part B: 12 concurrent `dev` clients hammering heavy CPU queries while `main` runs rapid
    // point lookups (both simple & extended prepared FastPlan) — zero timeouts, `dev` queued,
    // `standard_active` never exceeds per-branch cap (4).
    let stop_flood = Arc::new(AtomicBool::new(false));
    let peak_standard_active = Arc::new(AtomicUsize::new(0));
    let observed_queued = Arc::new(AtomicBool::new(false));

    let monitor_stop = Arc::clone(&stop_flood);
    let monitor_adm = Arc::clone(&admission);
    let monitor_peak = Arc::clone(&peak_standard_active);
    let monitor_queued = Arc::clone(&observed_queued);
    let monitor = tokio::spawn(async move {
        while !monitor_stop.load(Ordering::Relaxed) {
            let s = monitor_adm.stats();
            monitor_peak.fetch_max(s.standard_active, Ordering::Relaxed);
            if s.standard_queued > 0 {
                monitor_queued.store(true, Ordering::Relaxed);
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });

    let mut flood_tasks = Vec::new();
    for _ in 0..12 {
        let stop = Arc::clone(&stop_flood);
        let (c, ch) = connect(dev_port, "").await;
        flood_tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let row = c
                    .query_one(
                        "SELECT count(*), sum(v) FROM items WHERE (id * 7 + v) % 3 >= 0",
                        &[],
                    )
                    .await
                    .unwrap();
                let cnt: i64 = row.get(0);
                assert_eq!(cnt, 500);
            }
            drop(c);
            let _ = ch.await;
        }));
    }

    // Wait until the dev flood is actively queueing behind admission.
    wait_for(Duration::from_secs(3), || {
        admission.stats().standard_throttled_total > 0
    })
    .await;

    let (main_client, main_conn) = connect(main_port, "").await;
    let stmt = main_client
        .prepare("SELECT v FROM items WHERE id = $1")
        .await
        .unwrap();
    for i in 1..=30i32 {
        let row = tokio::time::timeout(Duration::from_secs(2), main_client.query_one(&stmt, &[&i]))
            .await
            .expect("main point lookup must never stall under dev flood")
            .unwrap();
        let v: i32 = row.get(0);
        assert_eq!(v, i * 10);
    }

    stop_flood.store(true, Ordering::Relaxed);
    for t in flood_tasks {
        t.await.unwrap();
    }
    monitor.await.unwrap();
    drop(main_client);
    let _ = main_conn.await;

    assert!(
        observed_queued.load(Ordering::Relaxed) || admission.stats().standard_throttled_total > 0,
        "dev flood must exercise admission queueing"
    );
    assert!(
        peak_standard_active.load(Ordering::Relaxed) <= 4,
        "standard_active must never exceed per-branch cap (4), saw {}",
        peak_standard_active.load(Ordering::Relaxed)
    );
    let final_stats = admission.stats();
    assert_eq!(final_stats.protected_active, 0);
    assert_eq!(final_stats.standard_active, 0);
    assert_eq!(final_stats.standard_queued, 0);

    let _ = main_stop.send(true);
    let _ = dev_stop.send(true);
    let _ = main_h.await;
    let _ = dev_h.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lock_holder_bypasses_saturated_dev_queue_without_priority_inversion() {
    let store = test_store();
    {
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT NOT NULL);
             INSERT INTO accounts VALUES (1, 100), (2, 200);",
        )
        .unwrap();
    }
    store.create_branch("dev", "main").unwrap();

    let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
        max_active_queries_per_standard_branch: 2,
        standard_burst_slots: 2,
        standard_contended_slots: 1,
    }));
    let (dev_port, dev_stop, dev_h) = start_branch_server(
        store.clone(),
        "dev",
        BranchTier::Standard,
        Arc::clone(&admission),
    )
    .await;

    // 1. Open write transaction holding row lock on row 1 (via UPDATE) and another holding a
    // SELECT ... FOR UPDATE row lock on row 2.
    let (writer, writer_conn) = connect(dev_port, "").await;
    writer
        .batch_execute("BEGIN; UPDATE accounts SET balance = balance + 50 WHERE id = 1;")
        .await
        .unwrap();

    let (for_upd, for_upd_conn) = connect(dev_port, "").await;
    for_upd
        .batch_execute("BEGIN; SELECT balance FROM accounts WHERE id = 2 FOR UPDATE;")
        .await
        .unwrap();

    // 2. Saturate ALL `dev` slots (2 active + 2 queued) with long 10s queries (cancelled on
    // `dev_stop` at the end so CI jitter never lets blockers finish early).
    let mut blocker_clients = Vec::new();
    for _ in 0..4 {
        blocker_clients.push(connect(dev_port, "").await);
    }
    let mut blockers = Vec::new();
    for (c, ch) in blocker_clients {
        blockers.push(tokio::spawn(async move {
            let _ = c.simple_query("SELECT pg_sleep(10.0)").await;
            drop(c);
            let _ = ch.await;
        }));
    }
    wait_for(Duration::from_secs(2), || {
        let s = admission.stats();
        s.standard_active == 2 && s.standard_queued == 2
    })
    .await;

    // 3. Both lock-holding sessions MUST bypass the saturated queue immediately (zero deadlock,
    // zero waiting for the 2s blockers!).
    let t0 = Instant::now();
    let bal1: i32 = tokio::time::timeout(
        Duration::from_millis(600),
        writer.query_one("SELECT balance FROM accounts WHERE id = 1", &[]),
    )
    .await
    .expect("lock-holding write tx SELECT must bypass saturated queue immediately")
    .unwrap()
    .get(0);
    assert_eq!(bal1, 150);

    tokio::time::timeout(
        Duration::from_millis(600),
        writer.batch_execute("UPDATE accounts SET balance = balance + 25 WHERE id = 1; COMMIT;"),
    )
    .await
    .expect("lock-holding write tx UPDATE + COMMIT must bypass saturated queue immediately")
    .unwrap();

    tokio::time::timeout(
        Duration::from_millis(600),
        for_upd.batch_execute("UPDATE accounts SET balance = 299 WHERE id = 2; COMMIT;"),
    )
    .await
    .expect("FOR UPDATE lock-holder must bypass saturated queue immediately")
    .unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "lock-holder bypass should finish far before 2s blockers, took {:?}",
        t0.elapsed()
    );
    assert!(
        admission.stats().lock_bypass_total >= 3,
        "expected lock_bypass_total >= 3, got {}",
        admission.stats().lock_bypass_total
    );

    // 4. Verify a read-only `BEGIN` (holding NO locks!) does NOT bypass the saturated queue for
    // `SELECT`, while its read-only `COMMIT` still completes immediately so its ReadSnapshot is
    // not pinned behind queued queries.
    let (ro_client, ro_conn) = connect(dev_port, "options='-c statement_timeout=100ms'").await;
    ro_client.batch_execute("BEGIN;").await.unwrap();
    let ro_err = ro_client
        .query_one("SELECT 1", &[])
        .await
        .expect_err("read-only BEGIN without locks must NOT bypass saturated queue");
    assert_eq!(ro_err.code().map(|c| c.code()), Some("57014"));
    tokio::time::timeout(
        Duration::from_millis(600),
        ro_client.batch_execute("ROLLBACK; BEGIN; COMMIT;"),
    )
    .await
    .expect("read-only ROLLBACK / BEGIN / COMMIT must not stall behind saturated slots")
    .unwrap();
    drop(ro_client);
    let _ = ro_conn.await;

    // 5. Stop blockers cleanly and verify committed writes persisted and all slots are released.
    drop(writer);
    let _ = writer_conn.await;
    drop(for_upd);
    let _ = for_upd_conn.await;

    let _ = dev_stop.send(true);
    for b in blockers {
        let _ = b.await;
    }
    let _ = dev_h.await;

    let final_stats = admission.stats();
    assert_eq!(final_stats.standard_active, 0);
    assert_eq!(final_stats.standard_queued, 0);

    let mut check = kvist_sql::Session::new(store, "dev");
    let rows = check
        .execute_sql("SELECT id, balance FROM accounts ORDER BY id")
        .unwrap();
    assert_eq!(
        rows[0].rows,
        vec![
            vec![kvist_sql::Value::Int64(1), kvist_sql::Value::Int64(175)],
            vec![kvist_sql::Value::Int64(2), kvist_sql::Value::Int64(299)],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_dev_queries_respect_statement_timeout_transaction_timeout_cancel_and_shutdown() {
    let store = test_store();
    store.create_branch("dev", "main").unwrap();

    let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
        max_active_queries_per_standard_branch: 1,
        standard_burst_slots: 1,
        standard_contended_slots: 1,
    }));
    let (dev_port, dev_stop, dev_h) = start_branch_server(
        store.clone(),
        "dev",
        BranchTier::Standard,
        Arc::clone(&admission),
    )
    .await;

    // Saturate the single dev slot with a long blocker.
    let (blocker, blocker_conn) = connect(dev_port, "").await;
    let blocker_cancel = blocker.cancel_token();
    let blocker_task = tokio::spawn(async move {
        let _ = blocker.simple_query("SELECT pg_sleep(5.0)").await;
        drop(blocker);
        let _ = blocker_conn.await;
    });
    wait_for(Duration::from_secs(2), || {
        admission.stats().standard_active == 1
    })
    .await;

    // 1. Queued query respects `statement_timeout` (57014) without leaking slots.
    let (stmt_client, stmt_conn) = connect(dev_port, "options='-c statement_timeout=100ms'").await;
    let t0 = Instant::now();
    let err = stmt_client
        .query_one("SELECT 1", &[])
        .await
        .expect_err("expected queued statement_timeout");
    assert_eq!(err.code().map(|c| c.code()), Some("57014"));
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert_eq!(admission.stats().standard_queued, 0);

    // 2. Queued query inside an open read-only transaction respects `transaction_timeout` (25P04).
    let (tx_client, tx_conn) = connect(dev_port, "options='-c transaction_timeout=100ms'").await;
    tx_client.batch_execute("BEGIN;").await.unwrap();
    let t1 = Instant::now();
    let err = tx_client
        .query_one("SELECT 1", &[])
        .await
        .expect_err("expected queued transaction_timeout");
    assert_eq!(err.code().map(|c| c.code()), Some("25P04"));
    assert!(t1.elapsed() < Duration::from_secs(1));
    drop(tx_client);
    let _ = tx_conn.await;
    assert_eq!(admission.stats().standard_queued, 0);

    // 3. Queued query wakes immediately on PostgreSQL CancelRequest (`CancelKey` -> 57014).
    let (cancel_client, cancel_conn) = connect(dev_port, "").await;
    let cancel_token = cancel_client.cancel_token();
    let queued_query = tokio::spawn(async move {
        let res = cancel_client.query_one("SELECT 1", &[]).await;
        (res, cancel_client)
    });
    wait_for(Duration::from_secs(2), || {
        admission.stats().standard_queued == 1
    })
    .await;
    let t2 = Instant::now();
    cancel_token.cancel_query(NoTls).await.unwrap();
    let (cancel_res, cancel_client) = tokio::time::timeout(Duration::from_secs(1), queued_query)
        .await
        .expect("queued query must wake immediately on CancelRequest")
        .unwrap();
    let err = cancel_res.expect_err("expected 57014 cancel error");
    assert_eq!(err.code().map(|c| c.code()), Some("57014"));
    assert!(t2.elapsed() < Duration::from_secs(1));
    assert_eq!(admission.stats().standard_queued, 0);

    // Cancel the blocker and verify the earlier timed-out & cancelled connections still work!
    blocker_cancel.cancel_query(NoTls).await.unwrap();
    blocker_task.await.unwrap();
    wait_for(Duration::from_secs(2), || {
        admission.stats().standard_active == 0
    })
    .await;

    let ok1: i32 = stmt_client
        .query_one("SELECT 42", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(ok1, 42);
    let ok2: i32 = cancel_client
        .query_one("SELECT 99", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(ok2, 99);
    drop(stmt_client);
    let _ = stmt_conn.await;
    drop(cancel_client);
    let _ = cancel_conn.await;

    // 4. Server shutdown wakes queued query cleanly with 57P01 and releases all permits!
    let (blocker2, blocker2_conn) = connect(dev_port, "").await;
    let blocker2_task = tokio::spawn(async move {
        let _ = blocker2.simple_query("SELECT pg_sleep(5.0)").await;
        drop(blocker2);
        let _ = blocker2_conn.await;
    });
    wait_for(Duration::from_secs(2), || {
        admission.stats().standard_active == 1
    })
    .await;

    let (shut_client, shut_conn) = connect(dev_port, "").await;
    let shut_query = tokio::spawn(async move {
        let res = shut_client.query_one("SELECT 1", &[]).await;
        drop(shut_client);
        let _ = shut_conn.await;
        res
    });
    wait_for(Duration::from_secs(2), || {
        admission.stats().standard_queued == 1
    })
    .await;

    let _ = dev_stop.send(true);
    let shut_err = tokio::time::timeout(Duration::from_secs(2), shut_query)
        .await
        .expect("queued query must wake on server shutdown")
        .unwrap()
        .expect_err("expected 57P01 on shutdown");
    assert_eq!(shut_err.code().map(|c| c.code()), Some("57P01"));
    blocker2_task.await.unwrap();
    let _ = dev_h.await;

    let final_stats = admission.stats();
    assert_eq!(final_stats.protected_active, 0);
    assert_eq!(final_stats.standard_active, 0);
    assert_eq!(final_stats.standard_queued, 0);
}

struct SlowSyncIo {
    inner: SimIo,
    sync_delay: Duration,
    enabled: AtomicBool,
    delayed_syncs: AtomicUsize,
}

impl SlowSyncIo {
    fn new(sync_delay: Duration) -> Self {
        Self {
            inner: SimIo::new(),
            sync_delay,
            enabled: AtomicBool::new(false),
            delayed_syncs: AtomicUsize::new(0),
        }
    }
}

impl StorageIo for SlowSyncIo {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
        self.inner.read_at(offset, buf)
    }
    fn write_at(&self, offset: u64, buf: &[u8]) -> kvist_store::Result<()> {
        self.inner.write_at(offset, buf)
    }
    fn sync(&self) -> kvist_store::Result<()> {
        if self.enabled.load(Ordering::Relaxed) {
            self.delayed_syncs.fetch_add(1, Ordering::Relaxed);
            std::thread::sleep(self.sync_delay);
        }
        self.inner.sync()
    }
    fn sync_data(&self) -> kvist_store::Result<()> {
        if self.enabled.load(Ordering::Relaxed) {
            self.delayed_syncs.fetch_add(1, Ordering::Relaxed);
            std::thread::sleep(self.sync_delay);
        }
        self.inner.sync_data()
    }
    fn len(&self) -> kvist_store::Result<u64> {
        self.inner.len()
    }
    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.inner.truncate(len)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autocommit_updates_release_standard_slot_before_wal_fsync() {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SlowSyncIo::new(Duration::from_millis(60)));
    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    let store = KvistStore::open_with_io(
        data,
        Arc::clone(&wal) as Arc<dyn StorageIo>,
        clock,
        StoreConfig::default(),
    )
    .unwrap();

    {
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE plain_t (id INT PRIMARY KEY, v INT NOT NULL);
             INSERT INTO plain_t SELECT g, 0 FROM generate_series(1, 8) AS g;
             CREATE TABLE idx_t (id INT PRIMARY KEY, u TEXT NOT NULL UNIQUE, v INT NOT NULL);
             INSERT INTO idx_t SELECT g, 'k' || g, 0 FROM generate_series(1, 8) AS g;",
        )
        .unwrap();
    }
    store.create_branch("dev", "main").unwrap();

    // Only 1 standard slot: if autocommit updates held the slot across WAL fsync, 6 concurrent
    // updates would serialize into 6 * 60ms = 360ms instead of coalescing into WAL group commit.
    let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
        max_active_queries_per_standard_branch: 1,
        standard_burst_slots: 1,
        standard_contended_slots: 1,
    }));
    let (dev_port, dev_stop, dev_h) = start_branch_server(
        store.clone(),
        "dev",
        BranchTier::Standard,
        Arc::clone(&admission),
    )
    .await;

    let mut clients = Vec::new();
    for _ in 0..6 {
        let (c, h) = connect(dev_port, "").await;
        let plain_stmt = c
            .prepare("UPDATE plain_t SET v = v + 1 WHERE id = $1")
            .await
            .unwrap();
        let idx_stmt = c
            .prepare("UPDATE idx_t SET v = v + 1 WHERE id = $1")
            .await
            .unwrap();
        clients.push((Arc::new(c), h, plain_stmt, idx_stmt));
    }

    wal.enabled.store(true, Ordering::Release);

    // 1. Fast-path autocommit PkUpdate coalesces across a single standard slot.
    let syncs_before = wal.delayed_syncs.load(Ordering::Relaxed);
    let t0 = Instant::now();
    let mut tasks = Vec::new();
    for (idx, (c, _, plain_stmt, _)) in clients.iter().enumerate() {
        let c = Arc::clone(c);
        let stmt = plain_stmt.clone();
        let id = (idx + 1) as i32;
        tasks.push(tokio::spawn(async move {
            let n = c.execute(&stmt, &[&id]).await.unwrap();
            assert_eq!(n, 1);
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let plain_elapsed = t0.elapsed();
    let plain_syncs = wal.delayed_syncs.load(Ordering::Relaxed) - syncs_before;
    assert!(
        plain_syncs <= 3 && plain_elapsed < Duration::from_millis(240),
        "fast-path autocommit updates serialized behind 1 slot: syncs={plain_syncs}, elapsed={plain_elapsed:?}"
    );

    // 2. General-executor autocommit UPDATE (indexed table) also coalesces across 1 slot.
    let syncs_before = wal.delayed_syncs.load(Ordering::Relaxed);
    let t1 = Instant::now();
    let mut tasks = Vec::new();
    for (idx, (c, _, _, idx_stmt)) in clients.iter().enumerate() {
        let c = Arc::clone(c);
        let stmt = idx_stmt.clone();
        let id = (idx + 1) as i32;
        tasks.push(tokio::spawn(async move {
            let n = c.execute(&stmt, &[&id]).await.unwrap();
            assert_eq!(n, 1);
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let idx_elapsed = t1.elapsed();
    let idx_syncs = wal.delayed_syncs.load(Ordering::Relaxed) - syncs_before;
    assert!(
        idx_syncs <= 3 && idx_elapsed < Duration::from_millis(240),
        "general autocommit updates serialized behind 1 slot: syncs={idx_syncs}, elapsed={idx_elapsed:?}"
    );

    wal.enabled.store(false, Ordering::Release);
    for (c, h, _, _) in clients {
        drop(c);
        let _ = h.await;
    }
    let _ = dev_stop.send(true);
    let _ = dev_h.await;

    let final_stats = admission.stats();
    assert_eq!(final_stats.standard_active, 0);
    assert_eq!(final_stats.standard_queued, 0);
}
