use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use kvist_store::{KvistStore, SimClock, SimIo, StorageIo, StoreConfig, StoreError};
use kvist_wire::{
    AdmissionConfig, BranchTier, PgWireServer, PinnedBranchResolver, QueryAdmission, SessionLimits,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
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
        admission.stats().lock_bypass_total >= 2,
        "expected lock_bypass_total >= 2, got {}",
        admission.stats().lock_bypass_total
    );

    // 4. Verify a read-only `BEGIN` (holding NO locks!) completes trivial inline reads without
    // queuing, while offloaded reads do NOT bypass the saturated queue, and its read-only
    // `COMMIT` still completes immediately so its ReadSnapshot is not pinned behind queued queries.
    let (ro_client, ro_conn) = connect(dev_port, "options='-c statement_timeout=100ms'").await;
    ro_client.batch_execute("BEGIN;").await.unwrap();
    let inline_one: i32 = ro_client.query_one("SELECT 1", &[]).await.unwrap().get(0);
    assert_eq!(inline_one, 1);
    let ro_err = ro_client
        .query_one("SELECT count(*) FROM generate_series(1, 5000)", &[])
        .await
        .expect_err("read-only BEGIN without locks must NOT bypass saturated queue on offload");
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

    // 0. Trivial inline query completes immediately without consuming an admission slot.
    let (stmt_client, stmt_conn) = connect(dev_port, "options='-c statement_timeout=100ms'").await;
    let inline_val: i32 = stmt_client.query_one("SELECT 1", &[]).await.unwrap().get(0);
    assert_eq!(inline_val, 1);

    // 1. Queued offloaded query respects `statement_timeout` (57014) without leaking slots.
    let t0 = Instant::now();
    let err = stmt_client
        .query_one("SELECT count(*) FROM generate_series(1, 5000)", &[])
        .await
        .expect_err("expected queued statement_timeout");
    assert_eq!(err.code().map(|c| c.code()), Some("57014"));
    assert!(t0.elapsed() < Duration::from_secs(1));
    assert_eq!(admission.stats().standard_queued, 0);

    // 2. Queued offloaded query inside an open read-only transaction respects `transaction_timeout` (25P04).
    let (tx_client, tx_conn) = connect(dev_port, "options='-c transaction_timeout=100ms'").await;
    tx_client.batch_execute("BEGIN;").await.unwrap();
    let t1 = Instant::now();
    let err = tx_client
        .query_one("SELECT count(*) FROM generate_series(1, 5000)", &[])
        .await
        .expect_err("expected queued transaction_timeout");
    assert_eq!(err.code().map(|c| c.code()), Some("25P04"));
    assert!(t1.elapsed() < Duration::from_secs(1));
    drop(tx_client);
    let _ = tx_conn.await;
    assert_eq!(admission.stats().standard_queued, 0);

    // 3. Queued offloaded query wakes immediately on PostgreSQL CancelRequest (`CancelKey` -> 57014).
    let (cancel_client, cancel_conn) = connect(dev_port, "").await;
    let cancel_token = cancel_client.cancel_token();
    let queued_query = tokio::spawn(async move {
        let res = cancel_client
            .query_one("SELECT count(*) FROM generate_series(1, 5000)", &[])
            .await;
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
        let res = shut_client
            .query_one("SELECT count(*) FROM generate_series(1, 5000)", &[])
            .await;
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

#[derive(Default)]
struct SyncControlState {
    blocked: bool,
    in_sync: usize,
    total_syncs: usize,
    /// Fail every sync while true.
    fail_all: bool,
}

struct ControlledSyncIo {
    inner: SimIo,
    ctrl: Mutex<SyncControlState>,
    cv: Condvar,
}

impl ControlledSyncIo {
    fn new() -> Self {
        Self {
            inner: SimIo::new(),
            ctrl: Mutex::new(SyncControlState::default()),
            cv: Condvar::new(),
        }
    }

    fn set_blocked(&self, blocked: bool) {
        let mut st = self.ctrl.lock().unwrap();
        st.blocked = blocked;
        if !blocked {
            self.cv.notify_all();
        }
    }

    fn set_fail_all(&self, fail: bool) {
        self.ctrl.lock().unwrap().fail_all = fail;
    }

    fn total_syncs(&self) -> usize {
        self.ctrl.lock().unwrap().total_syncs
    }

    fn in_sync(&self) -> usize {
        self.ctrl.lock().unwrap().in_sync
    }

    fn handle_sync(&self, is_data: bool) -> kvist_store::Result<()> {
        let should_fail = {
            let mut st = self.ctrl.lock().unwrap();
            st.total_syncs += 1;
            st.in_sync += 1;
            self.cv.notify_all();
            while st.blocked {
                st = self.cv.wait(st).unwrap();
            }
            st.in_sync -= 1;
            st.fail_all
        };
        if should_fail {
            return Err(StoreError::Io(std::io::Error::other(
                "injected wal fsync failure",
            )));
        }
        if is_data {
            self.inner.sync_data()
        } else {
            self.inner.sync()
        }
    }
}

impl StorageIo for ControlledSyncIo {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
        self.inner.read_at(offset, buf)
    }
    fn write_at(&self, offset: u64, buf: &[u8]) -> kvist_store::Result<()> {
        self.inner.write_at(offset, buf)
    }
    fn sync(&self) -> kvist_store::Result<()> {
        self.handle_sync(false)
    }
    fn sync_data(&self) -> kvist_store::Result<()> {
        self.handle_sync(true)
    }
    fn len(&self) -> kvist_store::Result<u64> {
        self.inner.len()
    }
    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.inner.truncate(len)
    }
}

fn controlled_store() -> (KvistStore, Arc<ControlledSyncIo>) {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(ControlledSyncIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    let store = KvistStore::open_with_io(
        data,
        Arc::clone(&wal) as Arc<dyn StorageIo>,
        clock,
        StoreConfig::default(),
    )
    .unwrap();
    (store, wal)
}

async fn raw_pg_startup(stream: &mut TcpStream) {
    let mut body = Vec::new();
    body.extend_from_slice(&196608u32.to_be_bytes());
    body.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
    let mut msg = Vec::new();
    msg.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    msg.extend_from_slice(&body);
    stream.write_all(&msg).await.unwrap();

    // Drain until ReadyForQuery ('Z').
    loop {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.unwrap();
        let tag = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut payload = vec![0u8; len - 4];
        stream.read_exact(&mut payload).await.unwrap();
        assert_ne!(
            tag,
            b'E',
            "startup error: {:?}",
            String::from_utf8_lossy(&payload)
        );
        if tag == b'Z' {
            return;
        }
    }
}

async fn raw_pg_send_simple(stream: &mut TcpStream, sql: &str) {
    let mut msg = Vec::new();
    msg.push(b'Q');
    msg.extend_from_slice(&((sql.len() + 5) as u32).to_be_bytes());
    msg.extend_from_slice(sql.as_bytes());
    msg.push(0);
    stream.write_all(&msg).await.unwrap();
}

async fn raw_pg_read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.unwrap();
        let tag = hdr[0];
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut payload = vec![0u8; len - 4];
        stream.read_exact(&mut payload).await.unwrap();
        msgs.push((tag, payload));
        if tag == b'Z' {
            return msgs;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_wal_sync_reports_fsync_failure_on_every_write_path() {
    let (store, wal) = controlled_store();
    {
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE plain_t (id INT PRIMARY KEY, v INT NOT NULL);
             INSERT INTO plain_t VALUES (1, 10), (2, 20);
             CREATE TABLE keyless_t (a INT NOT NULL, b INT NOT NULL);
             CREATE TABLE idx_t (id INT PRIMARY KEY, u TEXT NOT NULL UNIQUE, v INT NOT NULL);
             INSERT INTO idx_t VALUES (1, 'a', 10), (2, 'b', 20);
             CREATE SEQUENCE seq_multi;",
        )
        .unwrap();
    }
    store.create_branch("dev", "main").unwrap();

    let admission = Arc::new(QueryAdmission::new(AdmissionConfig::default()));
    let (dev_port, dev_stop, dev_h) = start_branch_server(
        store.clone(),
        "dev",
        BranchTier::Standard,
        Arc::clone(&admission),
    )
    .await;
    let (client, conn_h) = connect(dev_port, "").await;

    let pk_upd = client
        .prepare("UPDATE plain_t SET v = v + 1 WHERE id = $1")
        .await
        .unwrap();
    let keyless_ins = client
        .prepare("INSERT INTO keyless_t VALUES ($1, $2)")
        .await
        .unwrap();
    let idx_upd = client
        .prepare("UPDATE idx_t SET v = v + 1 WHERE id = $1")
        .await
        .unwrap();
    let ins_ret = client
        .prepare("INSERT INTO idx_t VALUES ($1, $2, $3) RETURNING id, v")
        .await
        .unwrap();

    // Verify a multi-commit statement (`UPDATE ... RETURNING nextval(...)` or `nextval` alone):
    // First confirm healthy execution works and observe its WAL sync count.
    let before = wal.total_syncs();
    let r = client
        .query_one(
            "UPDATE plain_t SET v = v + 1 WHERE id = 1 RETURNING nextval('seq_multi')",
            &[],
        )
        .await
        .unwrap();
    let _: i64 = r.get(0);
    let multi_syncs = wal.total_syncs() - before;
    assert!(multi_syncs >= 1, "expected WAL sync for update+sequence");

    // 1. Fast-path PkUpdatePlan: failing fsync must return error, never UPDATE 1.
    wal.set_fail_all(true);
    let err = client
        .execute(&pk_upd, &[&1i32])
        .await
        .expect_err("PkUpdatePlan must fail on fsync error");
    assert!(err.as_db_error().is_some(), "expected PG error: {err}");

    // 2. Fast-path KeylessInsertPlan: failing fsync must return error, never INSERT 0 1.
    let err = client
        .execute(&keyless_ins, &[&1i32, &2i32])
        .await
        .expect_err("KeylessInsertPlan must fail on fsync error");
    assert!(err.as_db_error().is_some(), "expected PG error: {err}");

    // 3. General autocommit write (indexed table): failing fsync must return error.
    let err = client
        .execute(&idx_upd, &[&1i32])
        .await
        .expect_err("general autocommit UPDATE must fail on fsync error");
    assert!(err.as_db_error().is_some(), "expected PG error: {err}");

    // 4. INSERT ... RETURNING (binary extended path -> `run_encodable_write`) & text simple path.
    let err = client
        .query_one(&ins_ret, &[&10i32, &"k10", &100i32])
        .await
        .expect_err("binary INSERT .. RETURNING must fail on fsync error");
    assert!(err.as_db_error().is_some(), "expected PG error: {err}");

    let err = client
        .simple_query("INSERT INTO idx_t VALUES (11, 'k11', 110) RETURNING id")
        .await
        .expect_err("simple INSERT .. RETURNING must fail on fsync error");
    assert!(err.as_db_error().is_some(), "expected PG error: {err}");

    // 5. Sequence commit, CREATE INDEX CONCURRENTLY, and multi-statement simple query.
    let err = client
        .query_one("SELECT nextval('seq_multi')", &[])
        .await
        .expect_err("standalone nextval must fail on fsync error");
    assert!(err.as_db_error().is_some(), "expected PG error: {err}");

    let err = client
        .simple_query("CREATE INDEX CONCURRENTLY idx_plain_v ON plain_t (v)")
        .await
        .expect_err("CREATE INDEX CONCURRENTLY must fail on fsync error");
    assert!(err.as_db_error().is_some(), "expected PG error: {err}");

    let err = client
        .query_one(
            "UPDATE plain_t SET v = v + 1 WHERE id = 2 RETURNING nextval('seq_multi')",
            &[],
        )
        .await
        .expect_err("update + sequence must fail on fsync error");
    assert!(err.as_db_error().is_some(), "expected PG error: {err}");

    // Multi-commit deferred sync: two commits under `defer_wal_sync = true` must propagate
    // failure of BOTH the 1st sync (awaited inside `wait_or_defer_wal_sync` before replacing)
    // AND the 2nd sync (awaited by the caller after taking `take_pending_wal_sync()`).
    wal.set_fail_all(false);
    store.wait_durable().unwrap();
    {
        let mut sess = kvist_sql::Session::new(store.clone(), "dev");
        sess.set_defer_wal_sync(true);

        // 1st case: fail all syncs across both statements so `prev.wait()` inside
        // `wait_or_defer_wal_sync` deterministically surfaces the 1st commit's failure.
        wal.set_fail_all(true);
        let res = sess.execute_sql(
            "UPDATE plain_t SET v = v + 1 WHERE id = 1; UPDATE plain_t SET v = v + 1 WHERE id = 2;",
        );
        assert!(
            res.is_err(),
            "failing 1st sync awaited inside wait_or_defer_wal_sync must error"
        );
        let _ = sess.take_pending_wal_sync();
        wal.set_fail_all(false);
        store.wait_durable().unwrap();

        // 2nd case: make the 1st commit durable, then fail all syncs for the 2nd commit so
        // the 2nd statement succeeds (deferring its future) and `f2.wait()` returns Err.
        sess.execute_sql("UPDATE plain_t SET v = v + 1 WHERE id = 1")
            .unwrap();
        store.wait_durable().unwrap();
        wal.set_fail_all(true);
        sess.execute_sql("UPDATE plain_t SET v = v + 1 WHERE id = 2")
            .unwrap();
        let f2 = sess
            .take_pending_wal_sync()
            .expect("2nd commit must leave deferred WalSyncFuture");
        assert!(
            f2.wait().is_err(),
            "failing 2nd sync awaited via take_pending_wal_sync must error"
        );
        assert!(sess.take_pending_wal_sync().is_none());
        wal.set_fail_all(false);
        store.wait_durable().unwrap();
    }

    // 6. After errors clear, subsequent statements on the same connection succeed cleanly.
    let n = client.execute(&pk_upd, &[&1i32]).await.unwrap();
    assert_eq!(n, 1);

    drop(client);
    let _ = conn_h.await;
    let _ = dev_stop.send(true);
    let _ = dev_h.await;
    assert_eq!(admission.stats().standard_active, 0);
    assert_eq!(admission.stats().standard_queued, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_wal_sync_sends_no_wire_reply_before_fsync_completes() {
    let (store, wal) = controlled_store();
    {
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE plain_t (id INT PRIMARY KEY, v INT NOT NULL);
             INSERT INTO plain_t VALUES (1, 10);",
        )
        .unwrap();
    }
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

    let mut stream = TcpStream::connect(("127.0.0.1", dev_port)).await.unwrap();
    raw_pg_startup(&mut stream).await;

    // Block WAL sync before sending the autocommit UPDATE.
    wal.set_blocked(true);
    raw_pg_send_simple(&mut stream, "UPDATE plain_t SET v = v + 1 WHERE id = 1").await;

    // Wait until the flusher is actively blocked inside `sync`/`sync_data`.
    wait_for(Duration::from_secs(2), || wal.in_sync() >= 1).await;
    // The standard admission slot must ALREADY be released while fsync is blocked!
    wait_for(Duration::from_secs(2), || {
        admission.stats().standard_active == 0
    })
    .await;

    // Give the server task plenty of time to mistakenly flush early, then inspect raw socket.
    tokio::time::sleep(Duration::from_millis(40)).await;
    let mut probe = [0u8; 64];
    match stream.try_read(&mut probe) {
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
        other => panic!("server sent bytes on socket before fsync returned: {other:?}"),
    }

    // Release fsync -> CommandComplete ('C') + ReadyForQuery ('Z') must arrive now.
    wal.set_blocked(false);
    let msgs = tokio::time::timeout(Duration::from_secs(2), raw_pg_read_until_ready(&mut stream))
        .await
        .expect("reply must arrive once fsync completes");
    assert!(
        msgs.iter()
            .any(|(tag, payload)| *tag == b'C' && payload == b"UPDATE 1\0"),
        "expected UPDATE 1 tag, got {msgs:?}"
    );

    drop(stream);
    let _ = dev_stop.send(true);
    let _ = dev_h.await;
    assert_eq!(admission.stats().standard_active, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_wal_sync_error_after_commit_leaves_no_stale_future() {
    let (store, wal) = controlled_store();
    {
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE plain_t (id INT PRIMARY KEY, v INT NOT NULL);
             INSERT INTO plain_t VALUES (1, 10);
             CREATE SEQUENCE seq_err;",
        )
        .unwrap();
    }

    // 1. Direct Session test: defer WAL sync across a multi-commit / failing-second-sync sequence
    //    and verify `take_pending_wal_sync()` drains cleanly and leaves nothing for the next stmt.
    let mut sess = kvist_sql::Session::new(store.clone(), "main");
    sess.set_defer_wal_sync(true);
    sess.execute_sql("UPDATE plain_t SET v = v + 1 WHERE id = 1")
        .unwrap();
    let f1 = sess
        .take_pending_wal_sync()
        .expect("expected deferred WalSyncFuture");
    f1.wait().unwrap();
    assert!(sess.take_pending_wal_sync().is_none());

    // Error statement (`1 / 0`) after setting `defer_wal_sync` leaves no pending future behind.
    let err = sess.execute_sql("SELECT nextval('seq_err'), 1 / 0");
    assert!(err.is_err());
    assert!(
        sess.take_pending_wal_sync().is_none(),
        "failed statement must not leave a pending WalSyncFuture"
    );

    // Next statement stages and awaits its own fresh WAL sync cleanly.
    let syncs_before = wal.total_syncs();
    sess.execute_sql("UPDATE plain_t SET v = v + 1 WHERE id = 1")
        .unwrap();
    let f2 = sess
        .take_pending_wal_sync()
        .expect("next write must produce its own WalSyncFuture");
    f2.wait().unwrap();
    assert!(wal.total_syncs() > syncs_before);

    // 2. Wire test: failing write followed by a healthy read and write on the same connection.
    let admission = Arc::new(QueryAdmission::new(AdmissionConfig::default()));
    let (port, stop, handle) = start_branch_server(
        store.clone(),
        "main",
        BranchTier::Protected,
        Arc::clone(&admission),
    )
    .await;
    let (client, conn_h) = connect(port, "").await;

    wal.set_fail_all(true);
    assert!(
        client
            .execute("UPDATE plain_t SET v = v + 1 WHERE id = 1", &[])
            .await
            .is_err()
    );
    wal.set_fail_all(false);
    store.wait_durable().unwrap();

    // A read after the error must not inherit or fail on any stale sync future.
    let row = client
        .query_one("SELECT v FROM plain_t WHERE id = 1", &[])
        .await
        .unwrap();
    let _: i32 = row.get(0);

    // A subsequent write must wait for its own fresh fsync before replying.
    wal.set_blocked(true);
    let syncs_before = wal.total_syncs();
    let client = Arc::new(client);
    let c2 = Arc::clone(&client);
    let write_task = tokio::spawn(async move {
        c2.execute("UPDATE plain_t SET v = v + 1 WHERE id = 1", &[])
            .await
            .unwrap()
    });
    wait_for(Duration::from_secs(2), || wal.in_sync() >= 1).await;
    assert!(!write_task.is_finished());
    wal.set_blocked(false);
    assert_eq!(write_task.await.unwrap(), 1);
    assert!(wal.total_syncs() > syncs_before);

    drop(client);
    let _ = conn_h.await;
    let _ = stop.send(true);
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_wal_sync_handles_cancel_and_disconnect_during_fsync() {
    let (store, wal) = controlled_store();
    {
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE plain_t (id INT PRIMARY KEY, v INT NOT NULL);
             INSERT INTO plain_t VALUES (1, 10), (2, 20);
             CREATE TABLE idx_t (id INT PRIMARY KEY, u TEXT NOT NULL UNIQUE, v INT NOT NULL);
             INSERT INTO idx_t VALUES (1, 'a', 10), (2, 'b', 20);",
        )
        .unwrap();
    }
    store.create_branch("dev", "main").unwrap();

    // 1 standard slot total: proves read client C proceeds while A & B wait on blocked fsync.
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

    let (client_a, conn_a) = connect(dev_port, "").await;
    let cancel_a = client_a.cancel_token();
    let (client_c, conn_c) = connect(dev_port, "").await;
    let mut raw_b = TcpStream::connect(("127.0.0.1", dev_port)).await.unwrap();
    raw_pg_startup(&mut raw_b).await;

    wal.set_blocked(true);
    let task_a = tokio::spawn(async move {
        let res = client_a
            .execute("UPDATE plain_t SET v = v + 1 WHERE id = 1", &[])
            .await;
        (client_a, res)
    });
    raw_pg_send_simple(&mut raw_b, "UPDATE idx_t SET v = v + 1 WHERE id = 2").await;

    wait_for(Duration::from_secs(2), || wal.in_sync() >= 1).await;
    wait_for(Duration::from_secs(2), || {
        admission.stats().standard_active == 0
    })
    .await;

    // While A and B are waiting on WAL fsync:
    // 1. Send CancelRequest for A.
    let _ = cancel_a.cancel_query(NoTls).await;
    // 2. Abruptly disconnect B's TCP socket.
    drop(raw_b);
    // 3. Client C must still acquire the single standard slot and finish immediately!
    let row = tokio::time::timeout(
        Duration::from_secs(2),
        client_c.query_one("SELECT v FROM plain_t WHERE id = 1", &[]),
    )
    .await
    .expect("read client C must not be blocked by writes waiting on fsync")
    .unwrap();
    let _: i32 = row.get(0);

    // Unblock WAL fsync: A completes cleanly (either committed or cancelled) and connection stays usable.
    wal.set_blocked(false);
    let (client_a, _res_a) = tokio::time::timeout(Duration::from_secs(2), task_a)
        .await
        .expect("client A must finish once fsync completes")
        .unwrap();
    let ok: i32 = client_a.query_one("SELECT 42", &[]).await.unwrap().get(0);
    assert_eq!(ok, 42);

    drop(client_a);
    let _ = conn_a.await;
    drop(client_c);
    let _ = conn_c.await;
    let _ = dev_stop.send(true);
    let _ = dev_h.await;

    let final_stats = admission.stats();
    assert_eq!(final_stats.standard_active, 0);
    assert_eq!(final_stats.standard_queued, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn embedded_session_and_function_forks_still_wait_synchronously_for_wal() {
    let (store, wal) = controlled_store();
    {
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL);
             INSERT INTO t VALUES (1, 0);
             CREATE FUNCTION bump(p_id INT) RETURNS INT LANGUAGE plpgsql AS $$
             BEGIN
                 UPDATE t SET v = v + 1 WHERE id = p_id;
                 RETURN (SELECT v FROM t WHERE id = p_id);
             END;
             $$;",
        )
        .unwrap();
    }

    // 1. Default embedded Session (never enables defer_wal_sync) blocks until WAL sync finishes.
    wal.set_blocked(true);
    let s1_store = store.clone();
    let done = Arc::new(AtomicBool::new(false));
    let done1 = Arc::clone(&done);
    let t1 = std::thread::spawn(move || {
        let mut s = kvist_sql::Session::new(s1_store, "main");
        s.execute_sql("UPDATE t SET v = v + 1 WHERE id = 1")
            .unwrap();
        assert!(s.take_pending_wal_sync().is_none());
        done1.store(true, Ordering::Release);
    });
    wait_for(Duration::from_secs(2), || wal.in_sync() >= 1).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !done.load(Ordering::Acquire),
        "embedded Session::execute_sql returned before WAL fsync completed"
    );
    wal.set_blocked(false);
    t1.join().unwrap();
    assert!(done.load(Ordering::Acquire));

    // 2. Function fork (`SELECT bump(1)`) on default embedded Session also waits synchronously
    //    and propagates fsync failure.
    wal.set_blocked(true);
    done.store(false, Ordering::Release);
    let s2_store = store.clone();
    let done2 = Arc::clone(&done);
    let t2 = std::thread::spawn(move || {
        let mut s = kvist_sql::Session::new(s2_store, "main");
        s.execute_sql("SELECT bump(1)").unwrap();
        assert!(s.take_pending_wal_sync().is_none());
        done2.store(true, Ordering::Release);
    });
    wait_for(Duration::from_secs(2), || wal.in_sync() >= 1).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !done.load(Ordering::Acquire),
        "embedded function call returned before WAL fsync completed"
    );
    wal.set_blocked(false);
    t2.join().unwrap();
    assert!(done.load(Ordering::Acquire));

    // Failing fsync on embedded Session + function fork returns Err.
    wal.set_fail_all(true);
    let mut s = kvist_sql::Session::new(store.clone(), "main");
    assert!(
        s.execute_sql("UPDATE t SET v = v + 1 WHERE id = 1")
            .is_err()
    );
    assert!(s.execute_sql("SELECT bump(1)").is_err());
    wal.set_fail_all(false);
}
