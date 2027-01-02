//! Integration tests for GitHub issue `#534`:
//! - Unique per-session `pg_backend_pid()` matching `BackendKeyData` / `CancelToken` / `BranchTelemetry`
//! - Live branch-scoped `pg_locks` (16 PG 17/18 columns, granted + ungranted waiters, self-join diagnostics)
//! - Accurate `pg_blocking_pids(pid)` (row, table, and advisory locks; empty array for non-waiting/foreign PIDs)
//! - Live multi-session `pg_stat_activity` with `wait_event_type` and `wait_event`
//! - Strict multi-tenant branch isolation across `pg_stat_activity`, `pg_locks`, and `pg_blocking_pids`
//! - Automatic RAII cleanup on disconnect (both PG wire and embedded `Session`).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kvist_sql::Session;
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};
use kvist_wire::{BranchTelemetry, PgWireServer, PinnedBranchResolver};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::{Client, Config, NoTls};

async fn start_standalone_server(store: KvistStore) -> (u16, watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = watch::channel(false);
    let srv = PgWireServer::new(store);
    tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut rx).await;
    });
    (port, tx)
}

async fn connect_pg(port: u16, branch: Option<&str>, app_name: Option<&str>) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(port)
        .user("postgres")
        .dbname("postgres");
    if let Some(app) = app_name {
        cfg.application_name(app);
    }
    if let Some(b) = branch {
        cfg.options(format!("endpoint={b}"));
    }
    let (client, conn) = cfg.connect(NoTls).await.unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

async fn wait_until<F, Fut>(label: &str, timeout: Duration, mut pred: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if pred().await {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for: {label}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn open_mem_store() -> KvistStore {
    KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SimClock::new(1_700_000_000_000)),
        StoreConfig::default(),
    )
    .unwrap()
}

/// Exact 3-connection (`c1`, `c2`, `c3`) reproduction of GitHub issue `#534` over real PG wire.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_534_three_connection_row_lock_visibility_and_diagnostics() {
    let store = open_mem_store();
    let (port, shutdown) = start_standalone_server(store).await;

    let c1 = connect_pg(port, None, Some("conn-1")).await;
    let c2 = connect_pg(port, None, Some("conn-2")).await;
    let c3 = connect_pg(port, None, Some("conn-3")).await;

    c1.batch_execute(
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT);
         INSERT INTO items VALUES (1, 'a');",
    )
    .await
    .unwrap();

    // 1. Each connection gets a distinct positive pg_backend_pid().
    let pid1: i32 = c1
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let pid2: i32 = c2
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let pid3: i32 = c3
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(pid1 > 0 && pid2 > 0 && pid3 > 0);
    assert_eq!(
        HashSet::from([pid1, pid2, pid3]).len(),
        3,
        "all 3 connections must have distinct backend PIDs: {pid1}, {pid2}, {pid3}"
    );

    // 2. c1 locks row id = 1 in an open transaction.
    c1.batch_execute("BEGIN; SELECT * FROM items WHERE id = 1 FOR UPDATE;")
        .await
        .unwrap();

    // 3. c2 begins a transaction and blocks waiting on c1's row lock.
    c2.batch_execute("BEGIN;").await.unwrap();
    let c2_cancel = c2.cancel_token();
    let c2_task = tokio::spawn(async move {
        let rows = c2
            .query("SELECT * FROM items WHERE id = 1 FOR UPDATE", &[])
            .await;
        (c2, rows)
    });

    // Wait until c2's ungranted lock wait is visible in pg_locks.
    wait_until("c2 waiting in pg_locks", Duration::from_secs(5), || async {
        let rows = c3
            .query("SELECT pid FROM pg_locks WHERE NOT granted", &[])
            .await
            .unwrap();
        rows.iter().any(|r| r.get::<_, i32>(0) == pid2)
    })
    .await;

    // 4a. From c1: inspect pg_locks (all 16 PG 17/18 columns) and WHERE NOT granted.
    let all_locks = c1.query("SELECT * FROM pg_locks", &[]).await.unwrap();
    assert!(!all_locks.is_empty());
    let lock_col_names: Vec<&str> = all_locks[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(
        lock_col_names,
        vec![
            "locktype",
            "database",
            "relation",
            "page",
            "tuple",
            "virtualxid",
            "transactionid",
            "classid",
            "objid",
            "objsubid",
            "virtualtransaction",
            "pid",
            "mode",
            "granted",
            "fastpath",
            "waitstart",
        ]
    );

    let ungranted = c1
        .query(
            "SELECT locktype, pid, mode, granted, waitstart IS NOT NULL AS has_waitstart
             FROM pg_locks
             WHERE NOT granted",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(ungranted.len(), 1, "expected exactly 1 ungranted wait row");
    assert_eq!(ungranted[0].get::<_, String>("locktype"), "transactionid");
    assert_eq!(ungranted[0].get::<_, i32>("pid"), pid2);
    assert_eq!(ungranted[0].get::<_, String>("mode"), "ShareLock");
    assert!(!ungranted[0].get::<_, bool>("granted"));
    assert!(ungranted[0].get::<_, bool>("has_waitstart"));

    // Classic PG self-join lock diagnostic on transactionid.
    let diag = c1
        .query(
            "SELECT blocked.pid AS blocked_pid, blocking.pid AS blocking_pid
             FROM pg_locks blocked
             JOIN pg_locks blocking
               ON blocking.transactionid = blocked.transactionid
              AND blocking.granted
              AND NOT blocked.granted",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(diag.len(), 1);
    assert_eq!(diag[0].get::<_, i32>("blocked_pid"), pid2);
    assert_eq!(diag[0].get::<_, i32>("blocking_pid"), pid1);

    // 4b. From c3: exact issue #534 pg_stat_activity queries (with wait_event and pg_blocking_pids).
    let activity = c3
        .query(
            "SELECT pid, state, wait_event_type, wait_event, application_name, query,
                    pg_blocking_pids(pid) AS blockers
             FROM pg_stat_activity
             ORDER BY pid",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(activity.len(), 3, "c3 must see c1, c2, and c3");

    let row_for = |target: i32| {
        activity
            .iter()
            .find(|r| r.get::<_, i32>("pid") == target)
            .unwrap_or_else(|| panic!("missing pid {target} in pg_stat_activity"))
    };

    let r1 = row_for(pid1);
    assert_eq!(r1.get::<_, String>("state"), "idle in transaction");
    assert_eq!(r1.get::<_, Option<String>>("wait_event_type"), None);
    assert_eq!(r1.get::<_, Option<String>>("wait_event"), None);
    assert_eq!(r1.get::<_, String>("application_name"), "conn-1");
    assert_eq!(r1.get::<_, Vec<i32>>("blockers"), Vec::<i32>::new());

    let r2 = row_for(pid2);
    assert_eq!(r2.get::<_, String>("state"), "active");
    assert_eq!(
        r2.get::<_, Option<String>>("wait_event_type").as_deref(),
        Some("Lock")
    );
    assert_eq!(
        r2.get::<_, Option<String>>("wait_event").as_deref(),
        Some("transactionid")
    );
    assert_eq!(r2.get::<_, String>("application_name"), "conn-2");
    assert!(
        r2.get::<_, String>("query").contains("FOR UPDATE"),
        "unexpected c2 query: {}",
        r2.get::<_, String>("query")
    );
    assert_eq!(r2.get::<_, Vec<i32>>("blockers"), vec![pid1]);

    let r3 = row_for(pid3);
    assert_eq!(r3.get::<_, String>("state"), "active");
    assert_eq!(r3.get::<_, Option<String>>("wait_event_type"), None);
    assert_eq!(r3.get::<_, Option<String>>("wait_event"), None);
    assert_eq!(r3.get::<_, String>("application_name"), "conn-3");
    assert_eq!(r3.get::<_, Vec<i32>>("blockers"), Vec::<i32>::new());

    // Edge cases for pg_blocking_pids().
    let null_blockers: Option<Vec<i32>> = c3
        .query_one("SELECT pg_blocking_pids(NULL)", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(null_blockers, None);
    let unknown_blockers: Vec<i32> = c3
        .query_one("SELECT pg_blocking_pids(999999)", &[])
        .await
        .unwrap()
        .get(0);
    assert!(unknown_blockers.is_empty());

    // 5. Verify BackendKeyData matches pg_backend_pid() by cancelling c2 via CancelRequest!
    c2_cancel.cancel_query(NoTls).await.unwrap();
    let (c2, c2_res) = c2_task.await.unwrap();
    let err = c2_res.expect_err("c2 must be cancelled by CancelRequest matching its backend PID");
    assert_eq!(err.code().map(|c| c.code()), Some("57014"));

    // After cancellation, c2's wait disappears and c1 commits cleanly.
    c2.batch_execute("ROLLBACK;").await.unwrap();
    c1.batch_execute("COMMIT;").await.unwrap();

    let remaining_waits = c3
        .query("SELECT * FROM pg_locks WHERE NOT granted", &[])
        .await
        .unwrap();
    assert!(remaining_waits.is_empty());
    let blockers_after: Vec<i32> = c3
        .query_one("SELECT pg_blocking_pids($1)", &[&pid2])
        .await
        .unwrap()
        .get(0);
    assert!(blockers_after.is_empty());

    let _ = shutdown.send(true);
}

/// Multi-tenant security test: branch A can NEVER see branch B's sessions, PIDs, queries, locks, or blockers
/// across both standalone multi-branch `PgWireServer` and pinned-branch `server` (`PinnedBranchResolver` + `BranchTelemetry`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_branch_isolation_for_stat_activity_locks_and_blocking_pids() {
    let store = open_mem_store();
    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, secret TEXT);
             INSERT INTO items VALUES (1, 'shared');",
        )
        .unwrap();
    }
    store.create_branch("dev", "main").unwrap();
    let dev_branch_id = store.branch_id("dev").unwrap();

    // Start standalone multi-branch server (simulating `kvistdb`).
    let (standalone_port, standalone_stop) = start_standalone_server(store.clone()).await;

    // Also start a PinnedBranchResolver server with BranchTelemetry on `dev` (simulating `server`).
    let dev_telemetry = Arc::new(BranchTelemetry::new(None));
    let pinned_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pinned_port = pinned_listener.local_addr().unwrap().port();
    let (pinned_stop, mut pinned_rx) = watch::channel(false);
    let pinned_srv = PgWireServer::with_resolver(Arc::new(PinnedBranchResolver {
        store: store.clone(),
        branch: "dev".into(),
        expected_branch_id: dev_branch_id,
    }))
    .with_telemetry(Arc::clone(&dev_telemetry));
    tokio::spawn(async move {
        let _ = pinned_srv
            .serve_listener(pinned_listener, &mut pinned_rx)
            .await;
    });

    // Connect 3 sessions to `main` via standalone server.
    let m1 = connect_pg(standalone_port, Some("main"), Some("main-1")).await;
    let m2 = connect_pg(standalone_port, Some("main"), Some("main-2")).await;
    let m3 = connect_pg(standalone_port, Some("main"), Some("main-3")).await;

    // Connect 3 sessions to `dev` via the pinned-branch `server` listener.
    let d1 = connect_pg(pinned_port, None, Some("dev-1")).await;
    let d2 = connect_pg(pinned_port, None, Some("dev-2")).await;
    let d3 = connect_pg(pinned_port, None, Some("dev-3")).await;

    let m1_pid: i32 = m1
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let m2_pid: i32 = m2
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let m3_pid: i32 = m3
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let d1_pid: i32 = d1
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let d2_pid: i32 = d2
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let d3_pid: i32 = d3
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);

    // BranchTelemetry PIDs on `dev` must agree identically with pg_backend_pid().
    let telemetry_pids: HashSet<i32> = dev_telemetry.sessions().iter().map(|s| s.pid).collect();
    assert_eq!(telemetry_pids, HashSet::from([d1_pid, d2_pid, d3_pid]));

    // Hold row lock on `main` and block m2; hold row lock on `dev` and block d2 with a secret query.
    m1.batch_execute("BEGIN; SELECT * FROM items WHERE id = 1 FOR UPDATE;")
        .await
        .unwrap();
    d1.batch_execute(
        "BEGIN; SELECT * FROM items WHERE id = 1 AND secret <> 'DEV_SECRET_TOKEN' FOR UPDATE;",
    )
    .await
    .unwrap();

    m2.batch_execute("BEGIN;").await.unwrap();
    d2.batch_execute("BEGIN;").await.unwrap();
    let m2_task = tokio::spawn(async move {
        let _ = m2
            .query("SELECT * FROM items WHERE id = 1 FOR UPDATE", &[])
            .await;
        m2
    });
    let d2_task = tokio::spawn(async move {
        let _ = d2
            .query(
                "SELECT * FROM items WHERE id = 1 AND secret <> 'DEV_WAITER_SECRET' FOR UPDATE",
                &[],
            )
            .await;
        d2
    });

    wait_until("both branches waiting", Duration::from_secs(5), || async {
        let m_waits = m3
            .query("SELECT pid FROM pg_locks WHERE NOT granted", &[])
            .await
            .unwrap();
        let d_waits = d3
            .query("SELECT pid FROM pg_locks WHERE NOT granted", &[])
            .await
            .unwrap();
        m_waits.iter().any(|r| r.get::<_, i32>(0) == m2_pid)
            && d_waits.iter().any(|r| r.get::<_, i32>(0) == d2_pid)
    })
    .await;

    // 1. From `main` (m3): MUST see ONLY main's sessions, locks, and blockers — NEVER dev's!
    let m_act = m3
        .query("SELECT pid, query FROM pg_stat_activity", &[])
        .await
        .unwrap();
    let m_pids: HashSet<i32> = m_act.iter().map(|r| r.get(0)).collect();
    assert_eq!(m_pids, HashSet::from([m1_pid, m2_pid, m3_pid]));
    for row in &m_act {
        let q: String = row.get("query");
        assert!(!q.contains("DEV_SECRET_TOKEN") && !q.contains("DEV_WAITER_SECRET"));
    }

    let m_lock_pids: HashSet<i32> = m3
        .query("SELECT pid FROM pg_locks", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert!(m_lock_pids.is_subset(&HashSet::from([m1_pid, m2_pid, m3_pid])));
    assert!(!m_lock_pids.contains(&d1_pid) && !m_lock_pids.contains(&d2_pid));

    // Cross-branch pg_blocking_pids must return empty array (never leak foreign branch blocker!).
    let m_asks_dev: Vec<i32> = m3
        .query_one("SELECT pg_blocking_pids($1)", &[&d2_pid])
        .await
        .unwrap()
        .get(0);
    assert!(m_asks_dev.is_empty());
    let m_asks_own: Vec<i32> = m3
        .query_one("SELECT pg_blocking_pids($1)", &[&m2_pid])
        .await
        .unwrap()
        .get(0);
    assert_eq!(m_asks_own, vec![m1_pid]);

    // 2. From `dev` (d3): MUST see ONLY dev's sessions, locks, and blockers — NEVER main's!
    let d_act = d3
        .query("SELECT pid, query FROM pg_stat_activity", &[])
        .await
        .unwrap();
    let d_pids: HashSet<i32> = d_act.iter().map(|r| r.get(0)).collect();
    assert_eq!(d_pids, HashSet::from([d1_pid, d2_pid, d3_pid]));

    let d_asks_main: Vec<i32> = d3
        .query_one("SELECT pg_blocking_pids($1)", &[&m2_pid])
        .await
        .unwrap()
        .get(0);
    assert!(d_asks_main.is_empty());
    let d_asks_own: Vec<i32> = d3
        .query_one("SELECT pg_blocking_pids($1)", &[&d2_pid])
        .await
        .unwrap()
        .get(0);
    assert_eq!(d_asks_own, vec![d1_pid]);

    // Release locks cleanly.
    m1.batch_execute("COMMIT;").await.unwrap();
    d1.batch_execute("COMMIT;").await.unwrap();
    let m2 = m2_task.await.unwrap();
    let d2 = d2_task.await.unwrap();
    m2.batch_execute("COMMIT;").await.unwrap();
    d2.batch_execute("COMMIT;").await.unwrap();

    let _ = standalone_stop.send(true);
    let _ = pinned_stop.send(true);
}

/// Advisory lock and table lock waits report accurate `pg_locks`, `pg_blocking_pids`, and `pg_stat_activity`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn advisory_and_table_lock_waits_reported_accurately() {
    let store = open_mem_store();
    let (port, shutdown) = start_standalone_server(store).await;

    let c1 = connect_pg(port, None, Some("adv-1")).await;
    let c2 = connect_pg(port, None, Some("adv-2")).await;
    let c3 = connect_pg(port, None, Some("adv-3")).await;

    c1.batch_execute("CREATE TABLE t (id INT PRIMARY KEY);")
        .await
        .unwrap();

    let pid1: i32 = c1
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let pid2: i32 = c2
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);

    // --- Part A: Advisory locks (64-bit single key + pair key) ---
    c1.batch_execute("SELECT pg_advisory_lock(42), pg_advisory_lock(7, 99);")
        .await
        .unwrap();

    let c2_adv = tokio::spawn(async move {
        c2.batch_execute("SELECT pg_advisory_lock(42);")
            .await
            .unwrap();
        c2
    });

    wait_until(
        "advisory waiter visible",
        Duration::from_secs(5),
        || async {
            let rows = c3
                .query(
                    "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND NOT granted",
                    &[],
                )
                .await
                .unwrap();
            rows.iter().any(|r| r.get::<_, i32>(0) == pid2)
        },
    )
    .await;

    let adv_locks = c3
        .query(
            "SELECT pid, classid, objid, objsubid, mode, granted, waitstart IS NOT NULL AS has_ws
             FROM pg_locks
             WHERE locktype = 'advisory'
             ORDER BY granted DESC, objsubid ASC",
            &[],
        )
        .await
        .unwrap();
    // 2 granted on c1 (key 42 with objsubid=1, pair (7,99) with objsubid=2) + 1 ungranted on c2
    assert_eq!(adv_locks.len(), 3);
    assert!(adv_locks.iter().any(|r| {
        r.get::<_, i32>("pid") == pid1
            && r.get::<_, u32>("objid") == 42
            && r.get::<_, i16>("objsubid") == 1
            && r.get::<_, bool>("granted")
    }));
    assert!(adv_locks.iter().any(|r| {
        r.get::<_, i32>("pid") == pid1
            && r.get::<_, u32>("classid") == 7
            && r.get::<_, u32>("objid") == 99
            && r.get::<_, i16>("objsubid") == 2
            && r.get::<_, bool>("granted")
    }));
    assert!(adv_locks.iter().any(|r| {
        r.get::<_, i32>("pid") == pid2
            && r.get::<_, u32>("objid") == 42
            && r.get::<_, i16>("objsubid") == 1
            && !r.get::<_, bool>("granted")
            && r.get::<_, bool>("has_ws")
    }));

    let c2_act = c3
        .query_one(
            "SELECT wait_event_type, wait_event, pg_blocking_pids(pid) AS blockers
             FROM pg_stat_activity
             WHERE pid = $1",
            &[&pid2],
        )
        .await
        .unwrap();
    assert_eq!(
        c2_act
            .get::<_, Option<String>>("wait_event_type")
            .as_deref(),
        Some("Lock")
    );
    assert_eq!(
        c2_act.get::<_, Option<String>>("wait_event").as_deref(),
        Some("advisory")
    );
    assert_eq!(c2_act.get::<_, Vec<i32>>("blockers"), vec![pid1]);

    c1.batch_execute("SELECT pg_advisory_unlock_all();")
        .await
        .unwrap();
    let c2 = c2_adv.await.unwrap();
    c2.batch_execute("SELECT pg_advisory_unlock_all();")
        .await
        .unwrap();

    // --- Part B: Table lock wait (`LOCK TABLE ... IN ACCESS EXCLUSIVE MODE`) ---
    c1.batch_execute("BEGIN; LOCK TABLE t IN ACCESS EXCLUSIVE MODE;")
        .await
        .unwrap();
    let c2_tbl = tokio::spawn(async move {
        c2.batch_execute("BEGIN; LOCK TABLE t IN ROW EXCLUSIVE MODE;")
            .await
            .unwrap();
        c2
    });

    wait_until(
        "table lock waiter visible",
        Duration::from_secs(5),
        || async {
            let rows = c3
                .query(
                    "SELECT pid FROM pg_locks WHERE locktype = 'relation' AND NOT granted",
                    &[],
                )
                .await
                .unwrap();
            rows.iter().any(|r| r.get::<_, i32>(0) == pid2)
        },
    )
    .await;

    let tbl_wait = c3
        .query_one(
            "SELECT l.pid, l.mode, l.granted, l.waitstart IS NOT NULL AS has_ws, c.relname
             FROM pg_locks l
             JOIN pg_class c ON c.oid = l.relation
             WHERE l.locktype = 'relation' AND NOT l.granted",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(tbl_wait.get::<_, i32>("pid"), pid2);
    assert_eq!(tbl_wait.get::<_, String>("mode"), "RowExclusiveLock");
    assert!(!tbl_wait.get::<_, bool>("granted"));
    assert!(tbl_wait.get::<_, bool>("has_ws"));
    assert_eq!(tbl_wait.get::<_, String>("relname"), "t");

    let c2_tbl_act = c3
        .query_one(
            "SELECT wait_event_type, wait_event, pg_blocking_pids(pid) AS blockers
             FROM pg_stat_activity
             WHERE pid = $1",
            &[&pid2],
        )
        .await
        .unwrap();
    assert_eq!(
        c2_tbl_act
            .get::<_, Option<String>>("wait_event_type")
            .as_deref(),
        Some("Lock")
    );
    assert_eq!(
        c2_tbl_act.get::<_, Option<String>>("wait_event").as_deref(),
        Some("relation")
    );
    assert_eq!(c2_tbl_act.get::<_, Vec<i32>>("blockers"), vec![pid1]);

    c1.batch_execute("COMMIT;").await.unwrap();
    let c2 = c2_tbl.await.unwrap();
    c2.batch_execute("COMMIT;").await.unwrap();

    let _ = shutdown.send(true);
}

/// Disconnected sessions are removed automatically via RAII (no stale rows in `pg_stat_activity`
/// or `pg_locks`), and embedded `Session::new` gets unique per-session PIDs + automatic cleanup.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnect_cleans_up_session_registry_and_embedded_sessions_get_unique_pids() {
    let store = open_mem_store();
    let (port, shutdown) = start_standalone_server(store.clone()).await;

    let c1 = connect_pg(port, None, Some("temp-1")).await;
    let c2 = connect_pg(port, None, Some("temp-2")).await;
    let c3 = connect_pg(port, None, Some("observer")).await;

    c1.batch_execute("SET application_name = 'renamed-1';")
        .await
        .unwrap();
    let pid1: i32 = c1
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let pid3: i32 = c3
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);

    let row1 = c3
        .query_one(
            "SELECT application_name, client_addr IS NOT NULL AS has_addr,
                    client_port IS NOT NULL AS has_port, backend_type
             FROM pg_stat_activity
             WHERE pid = $1",
            &[&pid1],
        )
        .await
        .unwrap();
    assert_eq!(row1.get::<_, String>("application_name"), "renamed-1");
    assert!(row1.get::<_, bool>("has_addr"));
    assert!(row1.get::<_, bool>("has_port"));
    assert_eq!(row1.get::<_, String>("backend_type"), "client backend");

    // Disconnect c1 and c2 -> must vanish cleanly from pg_stat_activity.
    drop(c1);
    drop(c2);

    wait_until(
        "c1 and c2 removed on disconnect",
        Duration::from_secs(5),
        || async {
            let rows = c3
                .query("SELECT pid FROM pg_stat_activity", &[])
                .await
                .unwrap();
            rows.len() == 1 && rows[0].get::<_, i32>(0) == pid3
        },
    )
    .await;

    drop(c3);
    let _ = shutdown.send(true);

    // Embedded Session API: distinct PIDs and automatic RAII cleanup on Drop.
    let mut e1 = Session::new(store.clone(), "main");
    let mut e2 = Session::new(store.clone(), "main");
    let ep1 = e1.execute_sql("SELECT pg_backend_pid()").unwrap()[0].rows[0][0]
        .as_i64()
        .unwrap()
        .unwrap() as i32;
    let ep2 = e2.execute_sql("SELECT pg_backend_pid()").unwrap()[0].rows[0][0]
        .as_i64()
        .unwrap()
        .unwrap() as i32;
    assert_ne!(ep1, ep2);
    assert_eq!(ep1, e1.backend_pid());
    assert_eq!(ep2, e2.backend_pid());

    let seen_before: Vec<i32> = e1
        .execute_sql("SELECT pid FROM pg_stat_activity ORDER BY pid")
        .unwrap()[0]
        .rows
        .iter()
        .map(|r| r[0].as_i64().unwrap().unwrap() as i32)
        .collect();
    assert!(seen_before.contains(&ep1) && seen_before.contains(&ep2));

    drop(e2);
    let seen_after: Vec<i32> = e1
        .execute_sql("SELECT pid FROM pg_stat_activity ORDER BY pid")
        .unwrap()[0]
        .rows
        .iter()
        .map(|r| r[0].as_i64().unwrap().unwrap() as i32)
        .collect();
    assert!(seen_after.contains(&ep1) && !seen_after.contains(&ep2));
}

/// Fast-path `UPDATE ... WHERE id = $1` row-lock waits and multi-waiter FIFO queues report both
/// hard blockers (holder) and soft blockers (earlier queued waiter), with `tuple` wait_event for
/// queued waiters behind another waiter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fast_path_update_and_queued_row_lock_soft_blockers() {
    let store = open_mem_store();
    let (port, shutdown) = start_standalone_server(store).await;

    let c1 = connect_pg(port, None, Some("holder")).await;
    let c2 = connect_pg(port, None, Some("waiter-1")).await;
    let c3 = connect_pg(port, None, Some("waiter-2")).await;
    let obs = connect_pg(port, None, Some("observer")).await;

    c1.batch_execute(
        "CREATE TABLE counters (id INT PRIMARY KEY, n INT);
         INSERT INTO counters VALUES (1, 10);",
    )
    .await
    .unwrap();

    let pid1: i32 = c1
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let pid2: i32 = c2
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let pid3: i32 = c3
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);

    // c1 updates via extended-query fast path inside an open transaction.
    c1.batch_execute("BEGIN;").await.unwrap();
    c1.execute("UPDATE counters SET n = n + 1 WHERE id = $1", &[&1i32])
        .await
        .unwrap();

    // c2 blocks via extended-query fast path (`RowLockFuture`).
    let c2_task = tokio::spawn(async move {
        c2.execute("UPDATE counters SET n = n + 1 WHERE id = $1", &[&1i32])
            .await
            .unwrap();
        c2
    });
    wait_until(
        "c2 waiting on fast-path UPDATE",
        Duration::from_secs(5),
        || async {
            let blockers: Vec<i32> = obs
                .query_one("SELECT pg_blocking_pids($1)", &[&pid2])
                .await
                .unwrap()
                .get(0);
            blockers == vec![pid1]
        },
    )
    .await;

    // c3 queues behind c2 on the same row.
    let c3_task = tokio::spawn(async move {
        c3.execute("UPDATE counters SET n = n + 1 WHERE id = $1", &[&1i32])
            .await
            .unwrap();
        c3
    });
    wait_until("c3 queued behind c2", Duration::from_secs(5), || async {
        let blockers: Vec<i32> = obs
            .query_one("SELECT pg_blocking_pids($1)", &[&pid3])
            .await
            .unwrap()
            .get(0);
        blockers.contains(&pid1) && blockers.contains(&pid2)
    })
    .await;

    // c2 sees transactionid wait_event; c3 queued behind c2 sees tuple wait_event and both blockers.
    let r2 = obs
        .query_one(
            "SELECT wait_event_type, wait_event, pg_blocking_pids(pid) AS blockers
             FROM pg_stat_activity WHERE pid = $1",
            &[&pid2],
        )
        .await
        .unwrap();
    assert_eq!(
        r2.get::<_, Option<String>>("wait_event_type").as_deref(),
        Some("Lock")
    );
    assert_eq!(
        r2.get::<_, Option<String>>("wait_event").as_deref(),
        Some("transactionid")
    );
    assert_eq!(r2.get::<_, Vec<i32>>("blockers"), vec![pid1]);

    let r3 = obs
        .query_one(
            "SELECT wait_event_type, wait_event, pg_blocking_pids(pid) AS blockers
             FROM pg_stat_activity WHERE pid = $1",
            &[&pid3],
        )
        .await
        .unwrap();
    assert_eq!(
        r3.get::<_, Option<String>>("wait_event_type").as_deref(),
        Some("Lock")
    );
    assert_eq!(
        r3.get::<_, Option<String>>("wait_event").as_deref(),
        Some("tuple")
    );
    let mut b3 = r3.get::<_, Vec<i32>>("blockers");
    b3.sort_unstable();
    let mut expected = vec![pid1, pid2];
    expected.sort_unstable();
    assert_eq!(b3, expected);
    assert!(!b3.contains(&pid3));

    // Commit c1 -> both c2 and c3 finish cleanly and final counter is 13.
    c1.batch_execute("COMMIT;").await.unwrap();
    let _c2 = c2_task.await.unwrap();
    let _c3 = c3_task.await.unwrap();

    let final_n: i32 = obs
        .query_one("SELECT n FROM counters WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(final_n, 13);

    let _ = shutdown.send(true);
}

/// An error-aborted write transaction (no savepoint) MUST clear `backend_xid` and emit no phantom
/// granted `transactionid` lock in `pg_locks` while sitting in `'idle in transaction (aborted)'`.
/// Also verifies repeated `LOCK TABLE` coalescing in `pg_locks` and parse-error query recording.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aborted_write_tx_clears_backend_xid_and_coalesces_repeated_table_locks() {
    let store = open_mem_store();
    let (port, shutdown) = start_standalone_server(store).await;

    let c1 = connect_pg(port, None, Some("tx-abort")).await;
    let obs = connect_pg(port, None, Some("observer")).await;

    c1.batch_execute(
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT);
         INSERT INTO items VALUES (1, 'a');",
    )
    .await
    .unwrap();
    let pid1: i32 = c1
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);

    // Acquire a row lock + repeated identical table lock in an open transaction.
    c1.batch_execute(
        "BEGIN;
         SELECT * FROM items WHERE id = 1 FOR UPDATE;
         LOCK TABLE items IN EXCLUSIVE MODE;
         LOCK TABLE items IN EXCLUSIVE MODE;",
    )
    .await
    .unwrap();

    // Before error: c1 has non-null backend_xid, 1 granted transactionid lock, and 1 coalesced ExclusiveLock.
    let before_act = obs
        .query_one(
            "SELECT state, backend_xid IS NOT NULL AS has_xid
             FROM pg_stat_activity WHERE pid = $1",
            &[&pid1],
        )
        .await
        .unwrap();
    assert_eq!(before_act.get::<_, String>("state"), "idle in transaction");
    assert!(before_act.get::<_, bool>("has_xid"));

    let before_xid_locks: i64 = obs
        .query_one(
            "SELECT count(*) FROM pg_locks
             WHERE pid = $1 AND locktype = 'transactionid' AND granted",
            &[&pid1],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(before_xid_locks, 1);

    let before_excl_locks: i64 = obs
        .query_one(
            "SELECT count(*) FROM pg_locks
             WHERE pid = $1 AND locktype = 'relation' AND mode = 'ExclusiveLock' AND granted",
            &[&pid1],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        before_excl_locks, 1,
        "repeated LOCK TABLE in the same mode must coalesce to 1 pg_locks row"
    );

    // Trigger an error that aborts the transaction (no savepoint).
    let err = c1
        .query_one("SELECT 1 / 0", &[])
        .await
        .expect_err("division by zero must abort transaction");
    assert_eq!(err.code().map(|c| c.code()), Some("22012"));

    // While in 'idle in transaction (aborted)': backend_xid MUST be NULL and pg_locks MUST show
    // no phantom granted transactionid lock or released row/table locks.
    let after_act = obs
        .query_one(
            "SELECT state, backend_xid IS NULL AS xid_is_null
             FROM pg_stat_activity WHERE pid = $1",
            &[&pid1],
        )
        .await
        .unwrap();
    assert_eq!(
        after_act.get::<_, String>("state"),
        "idle in transaction (aborted)"
    );
    assert!(
        after_act.get::<_, bool>("xid_is_null"),
        "aborted transaction without savepoints must not retain phantom backend_xid"
    );

    let after_locks: i64 = obs
        .query_one("SELECT count(*) FROM pg_locks WHERE pid = $1", &[&pid1])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        after_locks, 0,
        "aborted transaction without savepoints must not leave phantom pg_locks rows"
    );

    c1.batch_execute("ROLLBACK;").await.unwrap();

    // Parse-error simple query is still reflected in pg_stat_activity.query.
    let parse_err = c1
        .batch_execute("SELEC broken syntax;")
        .await
        .expect_err("invalid SQL must return syntax error");
    assert_eq!(parse_err.code().map(|c| c.code()), Some("42601"));
    let last_query: String = obs
        .query_one(
            "SELECT query FROM pg_stat_activity WHERE pid = $1",
            &[&pid1],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(last_query, "SELEC broken syntax;");

    let _ = shutdown.send(true);
}
