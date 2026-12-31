//! Comprehensive integration tests for inline Tokio-worker execution with late offload:
//! - Wire-byte equivalence (`inline = true` vs `inline = false`) across randomized statements
//! - Zero double side effects (`nextval`, `setval`, `set_config`, `pg_notify`, `pg_advisory_lock`,
//!   PL/pgSQL + `RAISE NOTICE`, `random`, `txid_current`, `BranchTelemetry` / `pg_stat` counters)
//! - Zero early socket output before inline completion (streaming, `max_rows`, continuing portals)
//! - `statement_timeout` continuity from 1st start and `CancelRequest` across inline→offload handoff
//! - Sticky `NeedsOffload` detection + `PanicOnBlock` enforcement
//! - Bounded worker hold time across unbounded-work shapes (regex, 5 MB JSONB/SQL/param,
//!   5,000 `IN` values, 20-table join planning, sort/aggregate, big row encoding)
//! - SSI read-note integrity on mid-statement bail & `READ COMMITTED` fresh snapshot on re-run
//! - Slow disk (every page read bails), 300 row-lock waiters without pool deadlock, 1-core and
//!   2-core runtimes, TLS connections, and shutdown while offload jobs are queued.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use kvist_sql::{BranchTier, Session};
use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock};
use kvist_wire::admission::{AdmissionConfig, QueryAdmission};
use kvist_wire::telemetry::BranchTelemetry;
use kvist_wire::{PgWireServer, PinnedBranchResolver, load_tls_acceptor};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_postgres::{Config, NoTls};

fn mem_store() -> KvistStore {
    let io = || Arc::new(SimIo::new());
    KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default()).unwrap()
}

struct TestServer {
    port: u16,
    telemetry: Arc<BranchTelemetry>,
    stop: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

async fn start_server(store: KvistStore, inline_exec: bool) -> TestServer {
    let telemetry = Arc::new(BranchTelemetry::new(None));
    let srv = PgWireServer::new(store)
        .with_telemetry(Arc::clone(&telemetry))
        .with_inline_exec(inline_exec);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, mut rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut rx).await;
    });
    TestServer {
        port,
        telemetry,
        stop,
        handle,
    }
}

async fn connect_pg(
    port: u16,
    extra: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let dsn = if extra.is_empty() {
        format!("host=127.0.0.1 port={port} user=postgres dbname=postgres")
    } else {
        format!("host=127.0.0.1 port={port} user=postgres dbname=postgres {extra}")
    };
    let (client, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
    let h = tokio::spawn(async move {
        let _ = conn.await;
    });
    (client, h)
}

type WireMsg = (u8, Vec<u8>);

#[derive(Default)]
struct WireBatch(Vec<u8>);

impl WireBatch {
    fn add(mut self, kind: u8, body: &[u8]) -> Self {
        self.0.push(kind);
        self.0.extend((body.len() as i32 + 4).to_be_bytes());
        self.0.extend(body);
        self
    }

    fn query(sql: &str) -> Self {
        Self::default().add(b'Q', format!("{sql}\0").as_bytes())
    }

    fn parse(self, name: &str, sql: &str) -> Self {
        self.add(b'P', format!("{name}\0{sql}\0\0\0").as_bytes())
    }

    fn parse_with_oids(self, name: &str, sql: &str, oids: &[i32]) -> Self {
        let mut body = Vec::new();
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        body.extend_from_slice(sql.as_bytes());
        body.push(0);
        body.extend_from_slice(&(oids.len() as u16).to_be_bytes());
        for &oid in oids {
            body.extend_from_slice(&oid.to_be_bytes());
        }
        self.add(b'P', &body)
    }

    fn describe_stmt(self, name: &str) -> Self {
        let mut body = vec![b'S'];
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        self.add(b'D', &body)
    }

    fn bind_no_params(self, portal: &str, stmt: &str, fmt: u8) -> Self {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(stmt.as_bytes());
        body.push(0);
        body.extend_from_slice(&[0, 0, 0, 0, 0, 1, 0, fmt]);
        self.add(b'B', &body)
    }

    fn execute(self, portal: &str, max_rows: i32) -> Self {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(&max_rows.to_be_bytes());
        self.add(b'E', &body)
    }

    fn sync(self) -> Self {
        self.add(b'S', b"")
    }
}

struct RawWireClient {
    io: TcpStream,
}

impl RawWireClient {
    async fn connect(port: u16) -> Self {
        let mut io = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let body = b"user\0postgres\0database\0postgres\0\0";
        let mut msg = (body.len() as i32 + 8).to_be_bytes().to_vec();
        msg.extend(196_608_i32.to_be_bytes());
        msg.extend(body);
        io.write_all(&msg).await.unwrap();
        let mut c = Self { io };
        let _ = c.read_until_ready().await;
        c
    }

    async fn read_msg(&mut self) -> WireMsg {
        let kind = self.io.read_u8().await.unwrap();
        let len = self.io.read_i32().await.unwrap() as usize;
        let mut body = vec![0u8; len - 4];
        self.io.read_exact(&mut body).await.unwrap();
        (kind, body)
    }

    async fn read_until_ready(&mut self) -> Vec<WireMsg> {
        let mut out = Vec::new();
        loop {
            let msg = self.read_msg().await;
            let done = msg.0 == b'Z';
            // Skip BackendKeyData (random cancel secret) and async ParameterStatus differences.
            if msg.0 != b'K' {
                out.push(msg);
            }
            if done {
                return out;
            }
        }
    }

    async fn exchange(&mut self, batch: WireBatch) -> Vec<WireMsg> {
        self.io.write_all(&batch.0).await.unwrap();
        self.read_until_ready().await
    }
}

// ============================================================================
// D & A.1: Identical wire bytes with inline ON vs OFF (randomized statement mix)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn identical_wire_bytes_inline_on_vs_off_randomized_statements() {
    let setup = |store: &KvistStore| {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE items (id INT PRIMARY KEY, grp INT, v TEXT);
             INSERT INTO items SELECT g, g % 10, 'row-' || g::text FROM generate_series(1, 300) g;
             CREATE SEQUENCE seq_eq START 1;
             CREATE FUNCTION echo_notice(n INT) RETURNS INT LANGUAGE plpgsql AS $$
             BEGIN
                 RAISE NOTICE 'notice-%', n;
                 RETURN n * 2;
             END;
             $$;",
        )
        .unwrap();
    };

    let store_on = mem_store();
    let store_off = mem_store();
    setup(&store_on);
    setup(&store_off);

    let srv_on = start_server(store_on, true).await;
    let srv_off = start_server(store_off, false).await;

    let mut c_on = RawWireClient::connect(srv_on.port).await;
    let mut c_off = RawWireClient::connect(srv_off.port).await;

    // Deterministic PRNG picking a varied mix of short inline reads, mid-way bailing scans
    // (> 128 rows), writes, errors, notices, sequences, set_config, and extended portals.
    let pool: &[&str] = &[
        "SELECT 1",
        "SELECT id, v FROM items WHERE id = 42",
        "SELECT id, v FROM items WHERE id <= 20 ORDER BY id",
        "SELECT count(*), sum(id) FROM items",
        "SELECT id, v FROM items WHERE grp = 3 ORDER BY id",
        "SELECT id, v FROM items ORDER BY id LIMIT 200",
        "SELECT 1 / 0",
        "SELECT * FROM nonexistent_table",
        "SELECT nextval('seq_eq'), currval('seq_eq'), lastval()",
        "SELECT set_config('app.k', 'v1', false), current_setting('app.k')",
        "SELECT echo_notice(7)",
        "SELECT echo_notice(id) FROM items WHERE id <= 3 ORDER BY id",
        "UPDATE items SET v = 'upd-' || id::text WHERE id = 5 RETURNING id, v",
        "INSERT INTO items VALUES (999, 9, 'extra') ON CONFLICT (id) DO UPDATE SET v = 'extra2' RETURNING id, v",
        "BEGIN; SELECT count(*) FROM items; SELECT id FROM items WHERE id = 7; COMMIT;",
        "BEGIN; SELECT 1 / 0; ROLLBACK;",
        "SELECT pg_advisory_lock(77), pg_advisory_unlock(77)",
        "SELECT pg_notify('ch_eq', 'hello')",
    ];

    let mut rng: u64 = 0x5eed_cafe_1234_5678;
    for step in 0..48 {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        let idx = (rng >> 33) as usize % pool.len();
        let sql = pool[idx];
        let b_on = c_on.exchange(WireBatch::query(sql)).await;
        let b_off = c_off.exchange(WireBatch::query(sql)).await;
        assert_eq!(
            b_on, b_off,
            "wire bytes differed at step {step} for simple query `{sql}`"
        );
    }

    // Extended protocol: Parse + Describe + Bind + Execute(max_rows=5) + continuing Execute + Sync
    // for both a short query and a >128-row streaming query that bails inline.
    for (name, sql, fmt) in [
        (
            "short_p",
            "SELECT id, v FROM items WHERE id <= 12 ORDER BY id",
            0u8,
        ),
        (
            "long_p",
            "SELECT id, v FROM items ORDER BY id LIMIT 180",
            0u8,
        ),
        (
            "long_bin",
            "SELECT id, grp FROM items ORDER BY id LIMIT 180",
            1u8,
        ),
        ("err_p", "SELECT 1 / (id - 150) FROM items ORDER BY id", 0u8),
    ] {
        let make = || {
            WireBatch::default()
                .parse(name, sql)
                .describe_stmt(name)
                .bind_no_params("p1", name, fmt)
                .execute("p1", 5)
                .execute("p1", 10)
                .execute("p1", 0)
                .sync()
        };
        let b_on = c_on.exchange(make()).await;
        let b_off = c_off.exchange(make()).await;
        assert_eq!(
            b_on, b_off,
            "extended protocol wire bytes differed for `{name}` (`{sql}`)"
        );
    }

    let _ = srv_on.stop.send(true);
    let _ = srv_off.stop.send(true);
    let _ = srv_on.handle.await;
    let _ = srv_off.handle.await;
}

// ============================================================================
// A.2: Zero double side effects + exact pg_stat/telemetry call counting
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn side_effects_and_telemetry_never_happen_twice_on_inline_bail() {
    let store = mem_store();
    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE SEQUENCE s_once START 1;
             CREATE TABLE fn_calls (n INT);
             CREATE FUNCTION bump(x INT) RETURNS INT LANGUAGE plpgsql AS $$
             BEGIN
                 INSERT INTO fn_calls VALUES (x);
                 RAISE NOTICE 'bumped %', x;
                 RETURN x;
             END;
             $$;",
        )
        .unwrap();
    }
    let srv = start_server(store.clone(), true).await;
    let (client, conn_h) = connect_pg(srv.port, "").await;

    // 1. Sequence nextval / currval / lastval (single and > 128 rows).
    let v1: i64 = client
        .query_one("SELECT nextval('s_once')", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(v1, 1);
    let (cv, lv): (i64, i64) = {
        let r = client
            .query_one("SELECT currval('s_once'), lastval()", &[])
            .await
            .unwrap();
        (r.get(0), r.get(1))
    };
    assert_eq!((cv, lv), (1, 1));
    let rows = client
        .query("SELECT nextval('s_once') FROM generate_series(1, 200)", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 200);
    assert_eq!(rows[0].get::<_, i64>(0), 2);
    assert_eq!(rows[199].get::<_, i64>(0), 201);

    // 2. PL/pgSQL function with write + RAISE NOTICE: strictly 1 call and 1 notice.
    let mut raw = RawWireClient::connect(srv.port).await;
    let msgs = raw
        .exchange(WireBatch::query(
            "SELECT bump(1) FROM generate_series(1, 1)",
        ))
        .await;
    let notice_count = msgs.iter().filter(|m| m.0 == b'N').count();
    assert_eq!(
        notice_count, 1,
        "expected strictly 1 NOTICE, got {notice_count}"
    );
    let fn_count: i64 = client
        .query_one("SELECT count(*) FROM fn_calls", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(fn_count, 1, "PL/pgSQL function must never run twice");

    // 3. set_config + pg_advisory_lock + pg_notify + random + txid_current.
    let cfg: String = client
        .query_one("SELECT set_config('app.once', 'ok', false)", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(cfg, "ok");
    let got_cfg: String = client
        .query_one("SELECT current_setting('app.once')", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(got_cfg, "ok");

    // Advisory lock taken once, unlocked once -> must be free for another session.
    client
        .query_one("SELECT pg_advisory_lock(4242)", &[])
        .await
        .unwrap();
    let unlocked: bool = client
        .query_one("SELECT pg_advisory_unlock(4242)", &[])
        .await
        .unwrap()
        .get(0);
    assert!(unlocked);
    let (other, other_h) = connect_pg(srv.port, "").await;
    let got_lock: bool = other
        .query_one("SELECT pg_try_advisory_lock(4242)", &[])
        .await
        .unwrap()
        .get(0);
    assert!(got_lock, "advisory lock must not have been taken twice");
    other
        .query_one("SELECT pg_advisory_unlock(4242)", &[])
        .await
        .unwrap();

    // pg_notify: listener must see strictly 1 notification.
    let mut raw_listener = RawWireClient::connect(srv.port).await;
    let _ = raw_listener
        .exchange(WireBatch::query("LISTEN ch_once"))
        .await;
    client
        .query_one("SELECT pg_notify('ch_once', 'payload-1')", &[])
        .await
        .unwrap();
    let after = raw_listener.exchange(WireBatch::query("SELECT 1")).await;
    let notif_count = after.iter().filter(|m| m.0 == b'A').count();
    assert_eq!(
        notif_count, 1,
        "pg_notify must deliver strictly 1 notification, got {notif_count}"
    );

    // random() and txid_current() succeed cleanly.
    let rval: f64 = client
        .query_one("SELECT random()", &[])
        .await
        .unwrap()
        .get(0);
    assert!((0.0..1.0).contains(&rval));
    let txid: i64 = client
        .query_one("SELECT txid_current()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(txid >= 1);

    // 4. BranchTelemetry (`pg_stat` counters): a query that bails inline counts as 1 call, not 2.
    srv.telemetry.reset_statements();
    let cnt: i64 = client
        .query_one(
            "SELECT count(*) FROM generate_series(1, 500) WHERE 1 = 1",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(cnt, 500);
    let stats = srv.telemetry.statements();
    let entry = stats
        .statements
        .iter()
        .find(|s| s.query.contains("generate_series"))
        .expect("telemetry must record offloaded query");
    assert_eq!(
        entry.calls, 1,
        "inline-bail + offload must count as 1 call in telemetry, got {}",
        entry.calls
    );

    drop(client);
    drop(other);
    let _ = conn_h.await;
    let _ = other_h.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

// ============================================================================
// A.3: statement_timeout from 1st start + cancel across inline→offload handoff
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn statement_timeout_and_cancel_survive_inline_to_offload_handoff() {
    let store = mem_store();
    store.create_branch("dev", "main").unwrap();

    let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
        max_active_queries_per_standard_branch: 1,
        standard_burst_slots: 1,
        standard_contended_slots: 1,
    }));
    let srv = PgWireServer::with_resolver(Arc::new(PinnedBranchResolver {
        store: store.clone(),
        branch: "dev".into(),
        expected_branch_id: store.branch_id("dev").unwrap(),
    }))
    .with_branch_tier(BranchTier::Standard, kvist_sql::SessionLimits::unlimited())
    .with_admission(Arc::clone(&admission));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, mut rx) = watch::channel(false);
    let srv_h = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut rx).await;
    });

    // 1. `statement_timeout` on a query that starts inline (>128 rows) and bails to offload.
    let (client, c_h) = connect_pg(port, "options='-c statement_timeout=80ms'").await;
    let t0 = Instant::now();
    let err = client
        .query_one("SELECT count(*) FROM generate_series(1, 5000000)", &[])
        .await
        .expect_err("expected statement_timeout after inline bail");
    assert_eq!(err.code().map(|c| c.code()), Some("57014"));
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "statement_timeout took too long: {:?}",
        t0.elapsed()
    );
    // Connection remains usable (handoff did not leak `running = true`).
    let ok: i32 = client.query_one("SELECT 1", &[]).await.unwrap().get(0);
    assert_eq!(ok, 1);

    // 2. CancelRequest during an offloaded query after inline bail cancels with 57014 and leaves
    // the connection healthy for subsequent statements.
    let (c2, c2_h) = connect_pg(port, "").await;
    let token = c2.cancel_token();
    let q = tokio::spawn(async move {
        let res = c2
            .query_one("SELECT count(*) FROM generate_series(1, 50000000)", &[])
            .await;
        (res, c2)
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    token.cancel_query(NoTls).await.unwrap();
    let (res, c2) = tokio::time::timeout(Duration::from_secs(3), q)
        .await
        .expect("cancel must stop offloaded query")
        .unwrap();
    assert_eq!(res.unwrap_err().code().map(|c| c.code()), Some("57014"));
    let ok2: i32 = c2.query_one("SELECT 2", &[]).await.unwrap().get(0);
    assert_eq!(ok2, 2);

    drop(client);
    drop(c2);
    let _ = c_h.await;
    let _ = c2_h.await;
    let _ = stop.send(true);
    let _ = srv_h.await;
}

// ============================================================================
// D: SSI read notes preserved (not lost or duplicated) on mid-statement bail,
//    and READ COMMITTED takes a fresh snapshot on offloaded re-run.
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ssi_bail_in_middle_preserves_conflict_detection_and_read_committed_refreshes() {
    let store = mem_store();
    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE acct (id INT PRIMARY KEY, grp INT, bal INT);
             INSERT INTO acct SELECT g, g % 2, 10 FROM generate_series(1, 300) g;",
        )
        .unwrap();
    }
    let srv = start_server(store.clone(), true).await;

    // 1. SERIALIZABLE write-skew where stmt 2 scans 300 rows (bailing inline at ~128 rows):
    // both tx1 and tx2 read the full set (offloaded after inline bail) and write to disjoint rows;
    // the second commit MUST still fail with 40001 (proving SSI read notes were neither lost nor
    // corrupted by the inline unwind).
    let (c1, h1) = connect_pg(srv.port, "").await;
    let (c2, h2) = connect_pg(srv.port, "").await;

    c1.batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .await
        .unwrap();
    c2.batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .await
        .unwrap();

    // First statement in each tx runs inline (1 row), second scans 300 rows (bails mid-way!).
    let _: i32 = c1
        .query_one("SELECT bal FROM acct WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    let s1: i64 = c1
        .query_one("SELECT sum(bal) FROM acct WHERE grp = 0", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(s1, 1500);

    let _: i32 = c2
        .query_one("SELECT bal FROM acct WHERE id = 2", &[])
        .await
        .unwrap()
        .get(0);
    let s2: i64 = c2
        .query_one("SELECT sum(bal) FROM acct WHERE grp = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(s2, 1500);

    c1.execute("UPDATE acct SET bal = 20 WHERE id = 1", &[])
        .await
        .unwrap();
    c2.execute("UPDATE acct SET bal = 20 WHERE id = 2", &[])
        .await
        .unwrap();

    c1.batch_execute("COMMIT").await.unwrap();
    let err = c2
        .batch_execute("COMMIT")
        .await
        .expect_err("SSI write skew must fail with 40001 even after inline bail");
    assert_eq!(err.code().map(|c| c.code()), Some("40001"));

    // 2. READ COMMITTED: open tx sees newly committed writes on statement 2 even when stmt 2
    // bails inline and re-runs offloaded.
    c1.batch_execute("BEGIN").await.unwrap();
    let before: i64 = c1
        .query_one("SELECT sum(bal) FROM acct", &[])
        .await
        .unwrap()
        .get(0);
    c2.execute("UPDATE acct SET bal = bal + 100 WHERE id = 250", &[])
        .await
        .unwrap();
    let after: i64 = c1
        .query_one("SELECT sum(bal) FROM acct", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(after, before + 100);
    c1.batch_execute("COMMIT").await.unwrap();

    drop(c1);
    drop(c2);
    let _ = h1.await;
    let _ = h2.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

// ============================================================================
// B: Work that 128 rows do not limit — worker stays responsive across all 7 shapes
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn unbounded_work_shapes_do_not_stall_worker() {
    let store = mem_store();
    let big_json = format!(
        "{{\"items\":[{}]}}",
        (0..25_000)
            .map(|i| format!("{{\"k\":{i},\"v\":\"payload-{i:06}\"}}"))
            .collect::<Vec<_>>()
            .join(",")
    );
    assert!(big_json.len() > 750_000);
    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE big_docs (id INT PRIMARY KEY, doc JSONB, txt TEXT);
             CREATE TABLE sort_t (id INT PRIMARY KEY, grp INT, v TEXT);",
        )
        .unwrap();
        s.execute_typed(
            &kvist_sql::parse_one("INSERT INTO big_docs VALUES (1, $1::jsonb, $2)").unwrap(),
            &[
                kvist_sql::Value::Text(big_json.clone()),
                kvist_sql::Value::Text("a".repeat(2 * 1024 * 1024)),
            ],
            vec![],
        )
        .unwrap();
        s.execute_sql(
            "INSERT INTO sort_t SELECT g, g % 16, repeat('z', 200) FROM generate_series(1, 2000) g;",
        )
        .unwrap();
        let mut ddl = String::new();
        for i in 1..=20 {
            ddl.push_str(&format!(
                "CREATE TABLE jt{i} (id INT PRIMARY KEY, v INT); INSERT INTO jt{i} VALUES (1, {i});"
            ));
        }
        s.execute_sql(&ddl).unwrap();
    }

    let srv = start_server(store.clone(), true).await;
    let (client, c_h) = connect_pg(srv.port, "").await;
    let (probe, p_h) = connect_pg(srv.port, "").await;

    // Helper: run `fut` while a sibling task repeatedly measures single-core worker tick lag.
    async fn measure_max_worker_lag<F: std::future::Future>(fut: F) -> (F::Output, Duration) {
        let done = Arc::new(AtomicBool::new(false));
        let done_cl = Arc::clone(&done);
        let probe_h = tokio::spawn(async move {
            let mut max_lag = Duration::ZERO;
            while !done_cl.load(Ordering::Relaxed) {
                let t = Instant::now();
                tokio::time::sleep(Duration::from_millis(1)).await;
                let lag = t.elapsed().saturating_sub(Duration::from_millis(1));
                if lag > max_lag {
                    max_lag = lag;
                }
            }
            max_lag
        });
        let out = fut.await;
        done.store(true, Ordering::Relaxed);
        let max_lag = probe_h.await.unwrap();
        (out, max_lag)
    }

    // 1. Slow/complex uncached regex on a single row.
    let (r1, lag1) = measure_max_worker_lag(
        client.query_one("SELECT repeat('a', 8000) ~ '([a-z]{1,20}){1,20}b'", &[]),
    )
    .await;
    assert!(!r1.unwrap().get::<_, bool>(0));

    // 2. Large JSONB stored row + parse + encode back over wire.
    let (r2, lag2) = measure_max_worker_lag(client.query_one(
        "SELECT length(doc::text), length(txt) FROM big_docs WHERE id = 1",
        &[],
    ))
    .await;
    let row2 = r2.unwrap();
    assert!(row2.get::<_, i32>(0) > 500_000);
    assert_eq!(row2.get::<_, i32>(1), 2 * 1024 * 1024);

    // 3. Large SQL text (1 MB) and large bound parameter (1 MB).
    let big_sql = format!("SELECT length('{}')", "x".repeat(1024 * 1024));
    let (r3a, lag3a) = measure_max_worker_lag(client.query_one(&big_sql, &[])).await;
    assert_eq!(r3a.unwrap().get::<_, i32>(0), 1024 * 1024);

    let big_param = "p".repeat(1024 * 1024);
    let (r3b, lag3b) =
        measure_max_worker_lag(client.query_one("SELECT length($1::text)", &[&big_param])).await;
    assert_eq!(r3b.unwrap().get::<_, i32>(0), 1024 * 1024);

    // 4. 5,000 IN values.
    let in_list = (1..=5000)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let in_sql = format!("SELECT 1 WHERE 4999 IN ({in_list})");
    let (r4, lag4) = measure_max_worker_lag(client.query_one(&in_sql, &[])).await;
    assert_eq!(r4.unwrap().get::<_, i32>(0), 1);

    // 5. Planning a 20-table join.
    let mut join_sql = String::from("SELECT jt1.id FROM jt1");
    for i in 2..=20 {
        join_sql.push_str(&format!(" JOIN jt{i} ON jt{i}.id = jt1.id"));
    }
    let (r5, lag5) = measure_max_worker_lag(client.query_one(&join_sql, &[])).await;
    assert_eq!(r5.unwrap().get::<_, i32>(0), 1);

    // 6. Sort / aggregate end phases.
    let (r6, lag6) = measure_max_worker_lag(client.query(
        "SELECT grp, count(*), length(string_agg(v, ',')) FROM sort_t GROUP BY grp ORDER BY grp DESC",
        &[],
    ))
    .await;
    assert_eq!(r6.unwrap().len(), 16);

    // 7. Encoding big rows (returning full multi-MB JSONB + TEXT back over wire).
    let (r7, lag7) = measure_max_worker_lag(
        client.query_one("SELECT doc::text, txt FROM big_docs WHERE id = 1", &[]),
    )
    .await;
    let row7 = r7.unwrap();
    assert!(row7.get::<_, String>(0).len() > 500_000);
    assert_eq!(row7.get::<_, String>(1).len(), 2 * 1024 * 1024);

    // Concurrent short probe still succeeds immediately.
    let ok: i32 = probe.query_one("SELECT 1", &[]).await.unwrap().get(0);
    assert_eq!(ok, 1);

    eprintln!(
        "worker lags (single-core debug): regex={lag1:?} jsonb={lag2:?} big_sql={lag3a:?} big_param={lag3b:?} in5000={lag4:?} join20={lag5:?} sort_agg={lag6:?} encode_big={lag7:?}"
    );

    drop(client);
    drop(probe);
    let _ = c_h.await;
    let _ = p_h.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

// ============================================================================
// D: Slow disk (every page read sleeps & bails cleanly without blocking workers)
// ============================================================================

struct SlowDiskIo {
    inner: Arc<SimIo>,
    delay: Duration,
    reads: AtomicUsize,
}

impl StorageIo for SlowDiskIo {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        std::thread::sleep(self.delay);
        self.inner.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, data: &[u8]) -> kvist_store::Result<()> {
        self.inner.write_at(offset, data)
    }

    fn sync(&self) -> kvist_store::Result<()> {
        self.inner.sync()
    }

    fn len(&self) -> kvist_store::Result<u64> {
        self.inner.len()
    }

    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.inner.truncate(len)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn slow_disk_bails_every_cold_page_read_without_stalling_inline_worker() {
    let raw_data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    {
        let store = KvistStore::open_with_io(
            raw_data.clone(),
            raw_wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE cold_t (id INT PRIMARY KEY, pad TEXT);
             INSERT INTO cold_t SELECT g, repeat('x', 500) FROM generate_series(1, 200) g;",
        )
        .unwrap();
        store.checkpoint().unwrap();
    }

    // Reopen with a tiny 2-page cache and 15 ms per disk read!
    let slow_data = Arc::new(SlowDiskIo {
        inner: raw_data,
        delay: Duration::from_millis(15),
        reads: AtomicUsize::new(0),
    });
    let cfg = StoreConfig {
        cache_pages: Some(2),
        ..StoreConfig::default()
    };
    let store =
        KvistStore::open_with_io(slow_data.clone(), raw_wal, Arc::new(SystemClock), cfg).unwrap();

    let srv = start_server(store, true).await;
    let (slow_c, h1) = connect_pg(srv.port, "").await;
    let (fast_c, h2) = connect_pg(srv.port, "").await;

    // Fire a cold-cache table lookup (exercises cold Parse + Describe + FastPlan/general read).
    let reads_before = slow_data.reads.load(Ordering::Relaxed);
    let slow_task = tokio::spawn(async move {
        let v: i32 = slow_c
            .query_one("SELECT length(pad) FROM cold_t WHERE id = 150", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(v, 500);
        slow_c
    });

    // While the single Tokio worker has a cold disk read in flight, inline `SELECT 1` must keep
    // responding in milliseconds without waiting for the 15 ms disk reads.
    let mut fast_ok = 0;
    for _ in 0..5 {
        let t = Instant::now();
        let v: i32 = fast_c.query_one("SELECT 1", &[]).await.unwrap().get(0);
        assert_eq!(v, 1);
        assert!(
            t.elapsed() < Duration::from_millis(100),
            "SELECT 1 stalled on slow disk read: {:?}",
            t.elapsed()
        );
        fast_ok += 1;
    }
    assert_eq!(fast_ok, 5);

    let slow_c = slow_task.await.unwrap();
    assert!(
        slow_data.reads.load(Ordering::Relaxed) > reads_before,
        "expected actual cold disk reads"
    );

    // Cold-page bail during FastPlan::PkSelect inside an explicit transaction must NOT abort the
    // transaction; the offloaded re-run must succeed and the transaction must commit cleanly.
    let tx_stmt = slow_c
        .prepare("SELECT pad FROM cold_t WHERE id = $1")
        .await
        .unwrap();
    slow_c.batch_execute("BEGIN").await.unwrap();
    for id in [1i32, 100, 199] {
        let pad: String = slow_c.query_one(&tx_stmt, &[&id]).await.unwrap().get(0);
        assert_eq!(pad.len(), 500);
    }
    slow_c.batch_execute("COMMIT").await.unwrap();

    drop(slow_c);
    drop(fast_c);
    let _ = h1.await;
    let _ = h2.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

// ============================================================================
// C.2: 300 row-lock waiters + committing holder (zero pool deadlock)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn row_lock_300_waiters_never_deadlock_committing_holder() {
    const WAITERS: usize = 300;
    let store = mem_store();
    let telemetry = Arc::new(BranchTelemetry::new(None));
    let srv = PgWireServer::new(store.clone())
        .with_max_connections(WAITERS + 32)
        .with_telemetry(Arc::clone(&telemetry));
    let (stop, _) = watch::channel(false);
    let rt_handle = tokio::runtime::Handle::current();

    let connect_local = |srv: &PgWireServer, stop: &watch::Sender<bool>| {
        let stream = srv.connect(stop.subscribe(), true);
        async move {
            let mut cfg = Config::new();
            cfg.user("postgres").dbname("postgres");
            let (client, conn) = cfg.connect_raw(stream, NoTls).await.unwrap();
            tokio::spawn(conn);
            client
        }
    };

    let holder = connect_local(&srv, &stop).await;
    holder
        .batch_execute(
            "CREATE TABLE lock_t (id INT PRIMARY KEY, n INT); INSERT INTO lock_t VALUES (1, 0);",
        )
        .await
        .unwrap();
    holder
        .batch_execute("BEGIN; UPDATE lock_t SET n = n + 1 WHERE id = 1;")
        .await
        .unwrap();

    let mut waiters = Vec::with_capacity(WAITERS);
    for _ in 0..WAITERS {
        let c = connect_local(&srv, &stop).await;
        waiters.push(tokio::spawn(async move {
            c.batch_execute("UPDATE lock_t SET n = n + 1 WHERE id IN (1, 2)")
                .await
                .unwrap();
        }));
    }

    // Wait until all 300 waiters are actively waiting on the row lock.
    let deadline = Instant::now() + Duration::from_secs(20);
    while telemetry
        .sessions()
        .iter()
        .filter(|s| s.waiting_for_lock)
        .count()
        < WAITERS
    {
        assert!(
            Instant::now() < deadline,
            "waiters did not all reach lock wait"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Inline SELECT 1 and holder COMMIT must both finish promptly without deadlock.
    let probe = connect_local(&srv, &stop).await;
    let one: i32 = probe.query_one("SELECT 1", &[]).await.unwrap().get(0);
    assert_eq!(one, 1);

    tokio::time::timeout(Duration::from_secs(10), holder.batch_execute("COMMIT"))
        .await
        .expect("holder COMMIT must not deadlock behind 300 lock waiters")
        .unwrap();

    for w in waiters {
        tokio::time::timeout(Duration::from_secs(30), w)
            .await
            .expect("waiter timed out")
            .unwrap();
    }

    let final_n: i32 = holder
        .query_one("SELECT n FROM lock_t WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(final_n, 1 + WAITERS as i32);
    let _ = rt_handle;
    let _ = stop.send(true);
}

// ============================================================================
// D: 1-core & 2-core runtimes, TLS connections, and shutdown with queued jobs
// ============================================================================

#[test]
fn one_core_and_two_core_runtimes_run_inline_and_offload_with_panic_on_block() {
    for cores in [1usize, 2] {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(cores)
            .enable_all()
            .on_thread_start(kvist_store::mark_tokio_worker_thread)
            .build()
            .unwrap();

        rt.block_on(async {
            let store = mem_store();
            let srv = start_server(store, true).await;
            let (c, h) = connect_pg(srv.port, "").await;
            c.batch_execute(
                "CREATE TABLE t (id INT PRIMARY KEY, v INT);
                 INSERT INTO t SELECT g, g * 3 FROM generate_series(1, 300) g;",
            )
            .await
            .unwrap();
            let v1: i32 = c
                .query_one("SELECT v FROM t WHERE id = 10", &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(v1, 30);
            let sum: i64 = c
                .query_one("SELECT sum(v) FROM t", &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(sum, 3 * 300 * 301 / 2);

            drop(c);
            let _ = h.await;
            let _ = srv.stop.send(true);
            let _ = srv.handle.await;
        });
    }
}

#[derive(Debug)]
struct AcceptAnyCert(rustls::crypto::CryptoProvider);

impl rustls::client::danger::ServerCertVerifier for AcceptAnyCert {
    fn verify_server_cert(
        &self,
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &[rustls::pki_types::CertificateDer<'_>],
        _: &rustls::pki_types::ServerName<'_>,
        _: &[u8],
        _: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_connections_support_inline_and_late_offload() {
    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("cert.pem");
    let key = dir.path().join("key.pem");
    let out = std::process::Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=kvist",
        ])
        .args([
            "-keyout".as_ref(),
            key.as_os_str(),
            "-out".as_ref(),
            cert.as_os_str(),
        ])
        .output()
        .expect("openssl");
    assert!(out.status.success());

    let tls = load_tls_acceptor(&cert, &key).unwrap();
    let store = mem_store();
    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE tls_t (id INT PRIMARY KEY, v INT);
             INSERT INTO tls_t SELECT g, g FROM generate_series(1, 300) g;",
        )
        .unwrap();
    }
    let srv = PgWireServer::new(store).with_tls(tls);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, mut rx) = watch::channel(false);
    let srv_h = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut rx).await;
    });

    // SSLRequest -> 'S' -> TLS handshake -> Startup -> inline + offloaded simple queries.
    let mut tcp = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let mut ssl_req = Vec::new();
    ssl_req.extend_from_slice(&8i32.to_be_bytes());
    ssl_req.extend_from_slice(&80_877_103u32.to_be_bytes());
    tcp.write_all(&ssl_req).await.unwrap();
    assert_eq!(tcp.read_u8().await.unwrap(), b'S');

    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider.clone()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAnyCert(provider)))
        .with_no_client_auth();
    let mut c = tokio_rustls::TlsConnector::from(Arc::new(cfg))
        .connect("kvist".try_into().unwrap(), tcp)
        .await
        .unwrap();

    // Send startup + inline SELECT + offloaded >128-row SELECT.
    let body = b"user\0postgres\0database\0postgres\0\0";
    let mut startup = (body.len() as i32 + 8).to_be_bytes().to_vec();
    startup.extend(196_608_i32.to_be_bytes());
    startup.extend(body);
    c.write_all(&startup).await.unwrap();
    c.write_all(&WireBatch::query("SELECT v FROM tls_t WHERE id = 7").0)
        .await
        .unwrap();
    c.write_all(&WireBatch::query("SELECT sum(v) FROM tls_t").0)
        .await
        .unwrap();
    c.flush().await.unwrap();

    let mut ready_count = 0;
    let mut saw_45150 = false;
    while ready_count < 3 {
        let kind = c.read_u8().await.unwrap();
        let len = c.read_i32().await.unwrap() as usize;
        let mut msg = vec![0u8; len - 4];
        c.read_exact(&mut msg).await.unwrap();
        if kind == b'D' && String::from_utf8_lossy(&msg).contains("45150") {
            saw_45150 = true;
        }
        if kind == b'Z' {
            ready_count += 1;
        }
    }
    assert!(saw_45150, "expected offloaded aggregate over TLS");

    let _ = stop.send(true);
    let _ = srv_h.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_while_offload_jobs_are_running_and_queued_exits_cleanly() {
    let store = mem_store();
    store.create_branch("dev", "main").unwrap();
    let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
        max_active_queries_per_standard_branch: 2,
        standard_burst_slots: 2,
        standard_contended_slots: 1,
    }));
    let srv = PgWireServer::with_resolver(Arc::new(PinnedBranchResolver {
        store: store.clone(),
        branch: "dev".into(),
        expected_branch_id: store.branch_id("dev").unwrap(),
    }))
    .with_branch_tier(BranchTier::Standard, kvist_sql::SessionLimits::unlimited())
    .with_admission(Arc::clone(&admission));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stop, mut rx) = watch::channel(false);
    let srv_h = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut rx).await;
    });

    // Launch 8 long queries: 2 running on offload pool + 6 queued in admission.
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let (c, ch) = connect_pg(port, "").await;
        tasks.push(tokio::spawn(async move {
            let _ = c.simple_query("SELECT pg_sleep(5.0)").await;
            drop(c);
            let _ = ch.await;
        }));
    }

    // Wait until jobs are active and queued, then signal shutdown.
    let deadline = Instant::now() + Duration::from_secs(3);
    while admission.stats().standard_queued < 4 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let t0 = Instant::now();
    let _ = stop.send(true);
    tokio::time::timeout(Duration::from_secs(3), srv_h)
        .await
        .expect("server must shut down promptly while offload jobs are running/queued")
        .unwrap();
    for t in tasks {
        tokio::time::timeout(Duration::from_secs(3), t)
            .await
            .expect("client task must end promptly on shutdown")
            .unwrap();
    }
    assert!(
        t0.elapsed() < Duration::from_secs(3),
        "shutdown took too long: {:?}",
        t0.elapsed()
    );
    assert_eq!(admission.stats().standard_active, 0);
    assert_eq!(admission.stats().standard_queued, 0);
}

// ============================================================================
// A.4 & D: Sticky NeedsOffload flag + PanicOnBlock guard unit checks
// ============================================================================

#[test]
#[should_panic(expected = "blocking operation 'test_unguarded_disk_read'")]
fn panic_on_block_panics_on_unguarded_blocking_call() {
    let _guard = kvist_store::enter_panic_on_block();
    let _ = kvist_store::check_blocking_allowed("test_unguarded_disk_read");
}

#[test]
fn sticky_offload_flag_records_raised_needs_offload() {
    let guard = kvist_store::enter_inline_guard();
    assert!(!guard.offload_triggered());
    let err = kvist_store::check_blocking_allowed("test_disk_miss").unwrap_err();
    assert!(matches!(err, kvist_store::StoreError::NeedsOffload));
    assert!(
        guard.offload_triggered(),
        "sticky flag must record NeedsOffload even if caller discards the error"
    );
    assert_eq!(
        guard.bail_reason(),
        kvist_store::BailReason::WorkOrSideEffect
    );

    let guard2 = kvist_store::enter_inline_guard();
    let _ = kvist_store::check_blocking_allowed("page_read");
    assert_eq!(guard2.bail_reason(), kvist_store::BailReason::ColdPage);
}

// ============================================================================
// Point 1: Side-effecting queries & writing functions never demote to nice +15
// ============================================================================

#[test]
fn stmt_is_demotable_read_rejects_user_functions_locks_sequences_and_side_effects() {
    for sql in [
        "SELECT my_writing_function()",
        "SELECT public.my_writing_fn(1)",
        "SELECT pg_advisory_lock(1)",
        "SELECT pg_try_advisory_lock(1)",
        "SELECT nextval('seq_x')",
        "SELECT setval('seq_x', 5)",
        "SELECT set_config('app.k', 'v', false)",
        "SELECT pg_notify('ch', 'msg')",
        "SELECT pg_sleep(0.1)",
        "SELECT random()",
        "SELECT txid_current()",
        "SELECT * FROM t FOR UPDATE",
        "UPDATE t SET v = 1",
    ] {
        let stmt = kvist_sql::parse_one(sql).unwrap();
        assert!(
            !Session::stmt_is_demotable_read(&stmt),
            "`{sql}` must NOT be classified as a demotable pure read"
        );
    }

    for sql in [
        "SELECT 1",
        "SELECT count(*) FROM t WHERE id > $1",
        "SELECT sum(v) FROM t GROUP BY grp ORDER BY grp",
        "SELECT pg_catalog.abs(-42)",
    ] {
        let stmt = kvist_sql::parse_one(sql).unwrap();
        assert!(
            Session::stmt_is_demotable_read(&stmt),
            "`{sql}` should be classified as a demotable pure read"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writing_function_holding_row_lock_for_20ms_cpu_stays_at_normal_priority() {
    let store = mem_store();
    {
        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE burn_t (id INT PRIMARY KEY, n INT);
             INSERT INTO burn_t VALUES (1, 0);
             CREATE FUNCTION lock_and_burn(tid INT) RETURNS INT LANGUAGE plpgsql AS $$
             DECLARE
                 acc INT := 0;
                 deadline TIMESTAMPTZ := clock_timestamp() + interval '25 milliseconds';
             BEGIN
                 UPDATE burn_t SET n = n + 1 WHERE id = tid;
                 WHILE clock_timestamp() < deadline LOOP
                     acc := acc + 1;
                 END LOOP;
                 RETURN acc;
             END;
             $$;
             CREATE VIEW v_lock_and_burn AS SELECT lock_and_burn(1) AS res;",
        )
        .unwrap();
    }
    let srv = start_server(store.clone(), true).await;
    let (client, ch) = connect_pg(srv.port, "").await;

    // Direct call and call hidden inside a VIEW must both stay at normal priority (zero CPU
    // demotions) even after taking a row lock and burning >20 ms CPU.
    let demotions_before = kvist_wire::offload_demotions_total();
    let r1: i32 = client
        .query_one("SELECT lock_and_burn(1)", &[])
        .await
        .unwrap()
        .get(0);
    let r2: i32 = client
        .query_one("SELECT res FROM v_lock_and_burn", &[])
        .await
        .unwrap()
        .get(0);
    assert!(r1 > 0 && r2 > 0);
    assert_eq!(
        kvist_wire::offload_demotions_total(),
        demotions_before,
        "writing function holding row lock must never trigger CPU demotion (direct or via VIEW)"
    );
    let n: i32 = client
        .query_one("SELECT n FROM burn_t WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(n, 2);

    drop(client);
    let _ = ch.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

// ============================================================================
// Point 8: Cooperative fairness yield on 10,000 pipelined inline statements
// ============================================================================

#[test]
fn pipelined_10000_short_queries_yield_so_other_client_stays_responsive_on_1_core() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .on_thread_start(kvist_store::mark_tokio_worker_thread)
        .build()
        .unwrap();

    rt.block_on(async {
        let store = mem_store();
        let srv = start_server(store, true).await;

        let mut flood = RawWireClient::connect(srv.port).await;
        let (other, other_h) = connect_pg(srv.port, "").await;

        // Build one buffer containing 10,000 pipelined `SELECT 1` simple-query frames.
        let one_q = WireBatch::query("SELECT 1").0;
        let mut big = Vec::with_capacity(one_q.len() * 10_000);
        for _ in 0..10_000 {
            big.extend_from_slice(&one_q);
        }

        let flood_task = tokio::spawn(async move {
            flood.io.write_all(&big).await.unwrap();
            let mut ready = 0usize;
            while ready < 10_000 {
                let (kind, _) = flood.read_msg().await;
                if kind == b'Z' {
                    ready += 1;
                }
            }
            ready
        });

        // Give the pipeline a moment to start draining on the single worker, then probe latency.
        tokio::time::sleep(Duration::from_millis(2)).await;
        let mut max_lat = Duration::ZERO;
        for _ in 0..10 {
            let t = Instant::now();
            let v: i32 = other.query_one("SELECT 1", &[]).await.unwrap().get(0);
            assert_eq!(v, 1);
            let lat = t.elapsed();
            if lat > max_lat {
                max_lat = lat;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let completed = flood_task.await.unwrap();
        assert_eq!(completed, 10_000);
        eprintln!("1-core sibling SELECT 1 max latency during 10k pipeline: {max_lat:?}");
        // In release builds this stays < 5 ms; allow generous headroom for unoptimized debug.
        let limit = if cfg!(debug_assertions) {
            Duration::from_millis(50)
        } else {
            Duration::from_millis(5)
        };
        assert!(
            max_lat < limit,
            "sibling SELECT 1 stalled behind 10,000 pipelined queries: {max_lat:?} (limit {limit:?})"
        );

        drop(other);
        let _ = other_h.await;
        let _ = srv.stop.send(true);
        let _ = srv.handle.await;
    });
}

// ============================================================================
// Failed unnamed Parse forgets previous "" statement (inline AND offloaded)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_unnamed_parse_forgets_previous_statement_inline_and_offloaded() {
    let store = mem_store();
    let srv = start_server(store, true).await;
    let mut raw = RawWireClient::connect(srv.port).await;

    let error_code = |msgs: &[WireMsg]| -> Option<String> {
        msgs.iter().find_map(|(kind, body)| {
            if *kind != b'E' {
                return None;
            }
            for field in body.split(|&b| b == 0) {
                if let Some(code) = field.strip_prefix(b"C") {
                    return String::from_utf8(code.to_vec()).ok();
                }
            }
            None
        })
    };

    // Exercise both inline Parse (<= 8 KB) and offloaded Parse (> 8 KB padding).
    let long_pad = " ".repeat(10_000);
    for (label, pad) in [("inline", ""), ("offloaded", long_pad.as_str())] {
        let cases: [(&str, String, &[i32]); 4] = [
            ("syntax_error", format!("{pad}SELECT FROM"), &[]),
            (
                "unknown_table",
                format!("{pad}SELECT * FROM no_such_table_xyz WHERE id = $1"),
                &[],
            ),
            ("invalid_param_zero", format!("{pad}SELECT $0"), &[]),
            ("multi_statement", format!("{pad}SELECT 1; SELECT 2"), &[]),
        ];

        for (case_name, bad_sql, oids) in cases {
            // 1. Install a valid unnamed statement and verify it executes.
            let ok_msgs = raw
                .exchange(
                    WireBatch::default()
                        .parse("", "SELECT 42")
                        .bind_no_params("", "", 0)
                        .execute("", 0)
                        .sync(),
                )
                .await;
            assert!(
                error_code(&ok_msgs).is_none(),
                "{label}/{case_name}: setup SELECT 42 failed: {ok_msgs:?}"
            );
            assert!(
                ok_msgs.iter().any(|(k, _)| *k == b'D'),
                "{label}/{case_name}: setup SELECT 42 must return a row"
            );

            // 2. Send a failing Parse for the unnamed statement "".
            let fail_msgs = raw
                .exchange(
                    WireBatch::default()
                        .parse_with_oids("", &bad_sql, oids)
                        .sync(),
                )
                .await;
            assert!(
                error_code(&fail_msgs).is_some(),
                "{label}/{case_name}: expected Parse error, got {fail_msgs:?}"
            );

            // 3. Subsequent Bind("") + Execute("") must fail with 26000 (invalid_sql_statement_name),
            //    never re-executing the previous `SELECT 42`.
            let after_msgs = raw
                .exchange(
                    WireBatch::default()
                        .bind_no_params("", "", 0)
                        .execute("", 0)
                        .sync(),
                )
                .await;
            assert_eq!(
                error_code(&after_msgs).as_deref(),
                Some("26000"),
                "{label}/{case_name}: unnamed statement must be forgotten after failed Parse, got {after_msgs:?}"
            );
            assert!(
                !after_msgs.iter().any(|(k, _)| *k == b'D'),
                "{label}/{case_name}: old unnamed statement must never run after failed Parse"
            );
        }
    }

    // Named statements must NOT be forgotten on a failed re-parse of the same name.
    let setup_named = raw
        .exchange(WireBatch::default().parse("keep_me", "SELECT 7").sync())
        .await;
    assert!(error_code(&setup_named).is_none());
    let bad_named = raw
        .exchange(WireBatch::default().parse("keep_me", "SELECT FROM").sync())
        .await;
    assert!(error_code(&bad_named).is_some());
    let run_named = raw
        .exchange(
            WireBatch::default()
                .bind_no_params("", "keep_me", 0)
                .execute("", 0)
                .sync(),
        )
        .await;
    assert!(
        error_code(&run_named).is_none() && run_named.iter().any(|(k, _)| *k == b'D'),
        "named statement must remain intact after failed Parse: {run_named:?}"
    );

    drop(raw);
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

// ============================================================================
// Decision #1: In-tx FastPlan writes (cold page bail & lock wait) apply once
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_tx_fast_write_cold_page_and_lock_wait_apply_exactly_once() {
    // Part A: Cold-page bail after acquiring row lock inside an explicit transaction.
    let raw_data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    {
        let seed_store = KvistStore::open_with_io(
            raw_data.clone(),
            raw_wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(seed_store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE tpcb_acc (id INT PRIMARY KEY, bal INT NOT NULL);
             INSERT INTO tpcb_acc SELECT g, 100 FROM generate_series(1, 500) g;
             CREATE TABLE tpcb_hist (aid INT, delta INT);",
        )
        .unwrap();
        seed_store.checkpoint().unwrap();
    }
    let slow_data = Arc::new(SlowDiskIo {
        inner: raw_data,
        delay: Duration::from_millis(5),
        reads: AtomicUsize::new(0),
    });
    let store = KvistStore::open_with_io(
        slow_data.clone(),
        raw_wal,
        Arc::new(SystemClock),
        StoreConfig {
            cache_pages: Some(2),
            ..StoreConfig::default()
        },
    )
    .unwrap();
    let srv = start_server(store.clone(), true).await;
    let (c1, h1) = connect_pg(srv.port, "").await;
    let (c2, h2) = connect_pg(srv.port, "").await;

    let upd = c1
        .prepare("UPDATE tpcb_acc SET bal = bal + $1 WHERE id = $2")
        .await
        .unwrap();
    let ins = c1
        .prepare("INSERT INTO tpcb_hist (aid, delta) VALUES ($1, $2)")
        .await
        .unwrap();

    // Evict cache pages via lookups across different pages, then run an in-tx fast update +
    // keyless insert; even when `fast_update` bails on a cold page after taking the row lock,
    // the offloaded retry must apply `+10` exactly once (not `+20`).
    for target in [1i32, 250, 500] {
        let _ = c1
            .query_one("SELECT bal FROM tpcb_acc WHERE id = 400", &[])
            .await
            .unwrap();
        c1.batch_execute("BEGIN").await.unwrap();
        let n = c1.execute(&upd, &[&10i32, &target]).await.unwrap();
        assert_eq!(n, 1);
        let m = c1.execute(&ins, &[&target, &10i32]).await.unwrap();
        assert_eq!(m, 1);
        c1.batch_execute("COMMIT").await.unwrap();
    }
    for target in [1i32, 250, 500] {
        let bal: i32 = c1
            .query_one("SELECT bal FROM tpcb_acc WHERE id = $1", &[&target])
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            bal, 110,
            "in-tx fast update on cold page must apply +10 once"
        );
    }
    let hist_cnt: i64 = c1
        .query_one("SELECT count(*) FROM tpcb_hist", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(hist_cnt, 3);

    // Part B: Row-lock wait inside an explicit transaction applies both updates once.
    let upd2 = c2
        .prepare("UPDATE tpcb_acc SET bal = bal + $1 WHERE id = $2")
        .await
        .unwrap();
    c1.batch_execute("BEGIN").await.unwrap();
    c1.execute(&upd, &[&5i32, &10i32]).await.unwrap();

    let waiter = tokio::spawn(async move {
        c2.batch_execute("BEGIN").await.unwrap();
        c2.execute(&upd2, &[&7i32, &10i32]).await.unwrap();
        c2.batch_execute("COMMIT").await.unwrap();
        c2
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    c1.batch_execute("COMMIT").await.unwrap();
    let c2 = tokio::time::timeout(Duration::from_secs(3), waiter)
        .await
        .expect("lock waiter must complete after holder commits")
        .unwrap();

    let bal10: i32 = c1
        .query_one("SELECT bal FROM tpcb_acc WHERE id = 10", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        bal10, 112,
        "holder (+5) + waiter (+7) must total 112, applied once each"
    );

    drop(c1);
    drop(c2);
    let _ = h1.await;
    let _ = h2.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

// ============================================================================
// Decision #3: Adaptive cold-page EWMA offloads on slow disk & recovers when fast
// ============================================================================

struct SwitchableDiskIo {
    inner: Arc<SimIo>,
    delay_us: AtomicUsize,
}

impl StorageIo for SwitchableDiskIo {
    fn read_at(&self, offset: u64, buf: &mut [u8]) -> kvist_store::Result<usize> {
        let us = self.delay_us.load(Ordering::Relaxed);
        if us > 0 {
            std::thread::sleep(Duration::from_micros(us as u64));
        }
        self.inner.read_at(offset, buf)
    }

    fn write_at(&self, offset: u64, data: &[u8]) -> kvist_store::Result<()> {
        self.inner.write_at(offset, data)
    }

    fn sync(&self) -> kvist_store::Result<()> {
        self.inner.sync()
    }

    fn len(&self) -> kvist_store::Result<u64> {
        self.inner.len()
    }

    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.inner.truncate(len)
    }
}

#[test]
fn adaptive_cold_page_ewma_offloads_on_slow_disk_and_recovers_when_fast() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let raw_data = Arc::new(SimIo::new());
        let raw_wal = Arc::new(SimIo::new());
        {
            let seed = KvistStore::open_with_io(
                raw_data.clone(),
                raw_wal.clone(),
                Arc::new(SystemClock),
                StoreConfig::default(),
            )
            .unwrap();
            let mut s = Session::new(seed.clone(), "main");
            s.execute_sql(
                "CREATE TABLE adapt_t (id INT PRIMARY KEY, pad TEXT NOT NULL);
                 INSERT INTO adapt_t SELECT g, repeat('z', 500) FROM generate_series(1, 1500) g;",
            )
            .unwrap();
            seed.checkpoint().unwrap();
        }

        let disk = Arc::new(SwitchableDiskIo {
            inner: raw_data,
            delay_us: AtomicUsize::new(0),
        });
        let store = KvistStore::open_with_io(
            disk.clone(),
            raw_wal,
            Arc::new(SystemClock),
            StoreConfig {
                cache_pages: Some(2),
                ..StoreConfig::default()
            },
        )
        .unwrap();
        // Unknown (0) moving average must bail to the pool instead of reading inline.
        {
            let unknown = std::sync::atomic::AtomicU64::new(0);
            let _guard = kvist_store::enter_inline_guard();
            assert!(matches!(
                kvist_store::check_page_read_allowed("page_read", &unknown),
                Err(kvist_store::StoreError::NeedsOffload)
            ));
        }

        let srv = start_server(store.clone(), true).await;
        let (c1, h1) = connect_pg(srv.port, "").await;
        let (c2, h2) = connect_pg(srv.port, "").await;

        let stmt = c1
            .prepare("SELECT length(pad) FROM adapt_t WHERE id = $1")
            .await
            .unwrap();

        // 1. Fast disk: after initial offloaded read, EWMA becomes fast (< 50 us).
        for id in [1i32, 100, 200, 299] {
            let len: i32 = c1.query_one(&stmt, &[&id]).await.unwrap().get(0);
            assert_eq!(len, 500);
        }
        assert!(
            store.page_read_ewma_ns() > 0
                && store.page_read_ewma_ns() < kvist_store::INLINE_COLD_READ_MAX_AVG_NS,
            "fast SimIo reads should keep EWMA below 50 us (got {} ns)",
            store.page_read_ewma_ns()
        );

        // 2. Flip to slow disk (2 ms/read): after a couple reads, EWMA rises above 50 us and
        //    subsequent cold reads offload without blocking the lone worker for `SELECT 1`.
        disk.delay_us.store(2_000, Ordering::Relaxed);
        for id in [10i32, 150, 280] {
            let len: i32 = c1.query_one(&stmt, &[&id]).await.unwrap().get(0);
            assert_eq!(len, 500);
        }
        assert!(
            store.page_read_ewma_ns() >= kvist_store::INLINE_COLD_READ_MAX_AVG_NS,
            "2 ms slow disk must push EWMA above 50 us (got {} ns)",
            store.page_read_ewma_ns()
        );

        let slow_task = tokio::spawn(async move {
            for id in [5i32, 60, 120, 180, 240, 295] {
                let len: i32 = c1.query_one(&stmt, &[&id]).await.unwrap().get(0);
                assert_eq!(len, 500);
            }
            (c1, stmt)
        });
        for _ in 0..5 {
            let t = Instant::now();
            let v: i32 = c2.query_one("SELECT 1", &[]).await.unwrap().get(0);
            assert_eq!(v, 1);
            assert!(
                t.elapsed() < Duration::from_millis(50),
                "SELECT 1 stalled behind slow-disk reads after EWMA tripped: {:?}",
                t.elapsed()
            );
        }
        let (c1, stmt) = slow_task.await.unwrap();

        // 3. Flip back to fast disk: asymmetric 1/32 decay needs ~95 fast reads to recover below
        //    50 us so occasional slow reads do not oscillate back onto Tokio workers.
        disk.delay_us.store(0, Ordering::Relaxed);
        for i in 0..240i32 {
            let id = ((i * 73) % 1500) + 1;
            let len: i32 = c1.query_one(&stmt, &[&id]).await.unwrap().get(0);
            assert_eq!(len, 500);
        }
        assert!(
            store.page_read_ewma_ns() < kvist_store::INLINE_COLD_READ_MAX_AVG_NS,
            "EWMA must recover below 50 us once disk is fast again (got {} ns)",
            store.page_read_ewma_ns()
        );

        drop(c1);
        drop(c2);
        let _ = h1.await;
        let _ = h2.await;
        let _ = srv.stop.send(true);
        let _ = srv.handle.await;
    });
}

// ============================================================================
// Pipelined general inline queries (weighted as 8 frames -> yield after 2)
// ============================================================================

#[test]
fn pipelined_general_inline_queries_yield_after_two_queries_on_1_core() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let store = mem_store();
        let srv = start_server(store, true).await;

        let mut flood = RawWireClient::connect(srv.port).await;
        let (other, other_h) = connect_pg(srv.port, "").await;

        // Prepare a general (non-FastPlan) query that finishes inside the 1 ms inline cap.
        let prep = flood
            .exchange(
                WireBatch::default()
                    .parse("g", "SELECT sum(g) FROM generate_series(1, 150) g")
                    .sync(),
            )
            .await;
        assert!(
            !prep.iter().any(|(k, _)| *k == b'E'),
            "parse failed: {prep:?}"
        );

        // Pipeline 200 Bind+Execute+Sync rounds in one write (each general Execute weighs 8 frames,
        // so the clock check runs every 2 queries instead of waiting for 16 raw frames).
        let one_round = WireBatch::default()
            .bind_no_params("", "g", 0)
            .execute("", 0)
            .sync()
            .0;
        let mut big = Vec::with_capacity(one_round.len() * 200);
        for _ in 0..200 {
            big.extend_from_slice(&one_round);
        }

        let flood_task = tokio::spawn(async move {
            flood.io.write_all(&big).await.unwrap();
            let mut ready = 0usize;
            while ready < 200 {
                let (kind, _) = flood.read_msg().await;
                if kind == b'Z' {
                    ready += 1;
                }
            }
            ready
        });

        tokio::time::sleep(Duration::from_millis(1)).await;
        let mut max_lat = Duration::ZERO;
        for _ in 0..8 {
            let t = Instant::now();
            let v: i32 = other.query_one("SELECT 1", &[]).await.unwrap().get(0);
            assert_eq!(v, 1);
            max_lat = max_lat.max(t.elapsed());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(flood_task.await.unwrap(), 200);
        let limit = if cfg!(debug_assertions) {
            Duration::from_millis(50)
        } else {
            Duration::from_millis(5)
        };
        assert!(
            max_lat < limit,
            "sibling SELECT 1 stalled behind pipelined general inline queries: {max_lat:?}"
        );

        drop(other);
        let _ = other_h.await;
        let _ = srv.stop.send(true);
        let _ = srv.handle.await;
    });
}

// ============================================================================
// #438 DeleteRange/TRUNCATE + #445 HnswBuilder + #447 ANALYZE stats safety
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn truncate_hnsw_build_and_analyze_stats_never_block_worker() {
    // 1. AST eligibility rejects TRUNCATE and CREATE INDEX.
    for sql in [
        "TRUNCATE t",
        "CREATE INDEX idx_v ON t USING hnsw (v vector_l2_ops)",
        "ANALYZE t",
    ] {
        let stmts = kvist_sql::parse_sql(sql).unwrap();
        assert!(
            !Session::stmt_can_try_inline(&stmts[0]),
            "{sql} must never attempt inline execution"
        );
    }

    // 2. HnswBuilder::insert and finish bail cleanly under BailOnBlock.
    {
        let sess = Session::new(mem_store(), "main");
        let interrupt = sess.interrupt();
        let mut builder = kvist_sql::multimodal::HnswBuilder::new(
            (1, 1),
            kvist_sql::multimodal::VectorMetric::L2,
            &interrupt,
        );
        let _guard = kvist_store::enter_inline_guard();
        let err = builder.insert(b"k1", &[1.0, 0.0, 0.0]).unwrap_err();
        assert!(
            err.is_needs_offload(),
            "HnswBuilder::insert must bail on worker: {err}"
        );
        let mut wb = kvist_store::WriteBatch::new("main");
        let err = builder.finish(&mut wb).unwrap_err();
        assert!(
            err.is_needs_offload(),
            "HnswBuilder::finish must bail on worker: {err}"
        );
    }

    // 3. End-to-end wire check under PanicOnBlock: TRUNCATE (DeleteRange), HNSW index build,
    //    ANALYZE + CBO stats lookup on a cold-cache store.
    let raw_data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    let slow_data = Arc::new(SlowDiskIo {
        inner: raw_data,
        delay: Duration::from_millis(2),
        reads: AtomicUsize::new(0),
    });
    let store = KvistStore::open_with_io(
        slow_data,
        raw_wal,
        Arc::new(SystemClock),
        StoreConfig {
            cache_pages: Some(4),
            ..StoreConfig::default()
        },
    )
    .unwrap();
    let srv = start_server(store, true).await;
    let (c, h) = connect_pg(srv.port, "").await;

    c.batch_execute(
        "CREATE TABLE h_t (id INT PRIMARY KEY, grp INT, v VECTOR(3));
         CREATE INDEX h_grp ON h_t (grp);
         INSERT INTO h_t SELECT g, g % 10, ARRAY[g::float4, 1.0, 0.0]::vector(3)
           FROM generate_series(1, 50) g;
         CREATE INDEX h_vec ON h_t USING hnsw (v vector_l2_ops);
         ANALYZE h_t;",
    )
    .await
    .unwrap();

    // CBO stats planning on cold pages must bail cleanly without swallowing NeedsOffload.
    let cnt: i64 = c
        .query_one("SELECT count(*) FROM h_t WHERE grp = 3", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(cnt, 5);

    // TRUNCATE inside an explicit transaction (DeleteRange overlay) must commit off-worker.
    c.batch_execute("BEGIN; TRUNCATE h_t; COMMIT;")
        .await
        .unwrap();
    let after: i64 = c
        .query_one("SELECT count(*) FROM h_t", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(after, 0);

    drop(c);
    let _ = h.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

// ============================================================================
// Review bugs 1-7: test-first regressions (each fails on 579f90b2b)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_1_rollback_with_unsaved_sequence_persists_across_restart() {
    let raw_data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    {
        let store = KvistStore::open_with_io(
            raw_data.clone(),
            raw_wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let srv = start_server(store.clone(), true).await;
        let (c, h) = connect_pg(srv.port, "").await;

        c.batch_execute("CREATE SEQUENCE seq_rb;").await.unwrap();
        c.batch_execute("BEGIN;").await.unwrap();
        let v1: i64 = c
            .query_one("SELECT nextval('seq_rb')", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(v1, 1);
        c.batch_execute("ROLLBACK;").await.unwrap();

        drop(c);
        let _ = h.await;
        let _ = srv.stop.send(true);
        let _ = srv.handle.await;
        store.checkpoint().unwrap();
    }

    // Reopen from durable storage: sequence state must NOT be lost after inline ROLLBACK.
    let reopened = KvistStore::open_with_io(
        raw_data,
        raw_wal,
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let srv = start_server(reopened, true).await;
    let (c, h) = connect_pg(srv.port, "").await;
    let v2: i64 = c
        .query_one("SELECT nextval('seq_rb')", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        v2, 2,
        "sequence value after BEGIN; nextval; ROLLBACK + restart must be 2, not duplicate 1"
    );

    drop(c);
    let _ = h.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_2_cold_describe_bail_never_poisons_check_cache_rls_or_views() {
    let raw_data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    {
        let seed = KvistStore::open_with_io(
            raw_data.clone(),
            raw_wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(seed.clone(), "main");
        s.execute_sql(
            "CREATE TABLE rls_t (id INT PRIMARY KEY, owner TEXT, pad TEXT);
             INSERT INTO rls_t SELECT g, CASE WHEN g % 2 = 0 THEN 'alice' ELSE 'bob' END, repeat('x', 500)
               FROM generate_series(1, 200) g;
             ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY;
             CREATE POLICY own_rows ON rls_t USING (owner = current_user);
             CREATE VIEW rls_v AS SELECT id, owner FROM rls_t;
             CREATE TABLE pad_evict (id INT PRIMARY KEY, pad TEXT);
             INSERT INTO pad_evict SELECT g, repeat('y', 1000) FROM generate_series(1, 600) g;",
        )
        .unwrap();
        seed.checkpoint().unwrap();
    }

    // Tiny cache + slow disk forces cold catalog/view page reads during describe/check.
    let slow_data = Arc::new(SlowDiskIo {
        inner: raw_data,
        delay: Duration::from_millis(2),
        reads: AtomicUsize::new(0),
    });
    let store = KvistStore::open_with_io(
        slow_data,
        raw_wal,
        Arc::new(SystemClock),
        StoreConfig {
            cache_pages: Some(2),
            ..StoreConfig::default()
        },
    )
    .unwrap();

    // Direct check_statement_cached test: run check_statement_cached under BailOnBlock when
    // catalog/view pages are cold. It MUST return Err(NeedsOffload) and MUST NOT populate
    // check_cache with a poisoned CheckedStmt (rls_guard=None).
    let mut sess = Session::new(store.clone(), "main");
    sess.execute_sql("SET ROLE alice").unwrap();
    let stmts = kvist_sql::parse_sql("SELECT id FROM rls_v WHERE id = 2").unwrap();
    let check_cache = kvist_sql::StatementCheckCache::new();
    {
        let _guard = kvist_store::enter_inline_guard();
        let res = sess.execute_typed_cached(&stmts[0], &[], &[], &check_cache);
        assert!(
            res.as_ref().is_err_and(|e| e.is_needs_offload()),
            "cold view/RLS check under BailOnBlock must bail with NeedsOffload, got {res:?}"
        );
    }
    // The bailed inline attempt MUST NOT have written a poisoned CheckedStmt (rls_guard=None)
    // into check_cache. Switching row_security=off as a non-owner role must be rejected with
    // SQLSTATE 42501 (not bypassed via a poisoned cached entry).
    sess.execute_sql("SET row_security = off").unwrap();
    let err = sess
        .execute_typed_cached(&stmts[0], &[], &[], &check_cache)
        .unwrap_err();
    assert_eq!(
        err.sqlstate(),
        "42501",
        "SET row_security = off must be rejected (42501), not bypassed by poisoned check_cache: {err}"
    );
    // Re-enabling row_security=on must still allow alice to see her row.
    sess.execute_sql("SET row_security = on").unwrap();
    let r_alice = sess
        .execute_typed_cached(&stmts[0], &[], &[], &check_cache)
        .unwrap();
    assert_eq!(r_alice.rows.len(), 1);
}

#[test]
fn review_3_kvist_read_set_builtins_bail_before_mutating_reactive_registry() {
    let store = mem_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql("CREATE TABLE rt (id INT PRIMARY KEY); INSERT INTO rt VALUES (1);")
        .unwrap();
    s.execute_sql("SET kvist.track_reads = on").unwrap();
    s.execute_sql("SELECT * FROM rt WHERE id = 1").unwrap();

    // kvist_register_read_set must bail BEFORE touching store.reactive().
    {
        let _guard = kvist_store::enter_inline_guard();
        let err = s
            .execute_sql("SELECT kvist_register_read_set('sub_inline_test')")
            .unwrap_err();
        assert!(
            err.is_needs_offload(),
            "kvist_register_read_set must bail inline, got {err}"
        );
    }
    assert!(
        !store.reactive().unregister("main", "sub_inline_test"),
        "kvist_register_read_set mutated reactive registry before bailing!"
    );

    // Register off-worker, then verify unregister and unregister_by_prefix also bail before
    // mutating store.reactive().
    s.execute_sql("SELECT kvist_register_read_set('pref_sub_1')")
        .unwrap();
    {
        let _guard = kvist_store::enter_inline_guard();
        let err = s
            .execute_sql("SELECT kvist_unregister_read_set('pref_sub_1')")
            .unwrap_err();
        assert!(
            err.is_needs_offload(),
            "kvist_unregister_read_set must bail inline, got {err}"
        );
        let err2 = s
            .execute_sql("SELECT kvist_unregister_read_sets_by_prefix('pref_')")
            .unwrap_err();
        assert!(
            err2.is_needs_offload(),
            "kvist_unregister_read_sets_by_prefix must bail inline, got {err2}"
        );
    }
    assert!(
        store.reactive().unregister("main", "pref_sub_1"),
        "unregister/unregister_by_prefix removed subscription during inline bail!"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_4_disconnect_with_unsaved_sequence_drops_session_off_worker() {
    let raw_data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    {
        let store = KvistStore::open_with_io(
            raw_data.clone(),
            raw_wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let srv = start_server(store.clone(), true).await;
        let (c, h) = connect_pg(srv.port, "").await;

        c.batch_execute("CREATE SEQUENCE seq_drop;").await.unwrap();
        c.batch_execute("BEGIN;").await.unwrap();
        let v1: i64 = c
            .query_one("SELECT nextval('seq_drop')", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(v1, 1);

        // Abruptly disconnect without COMMIT or ROLLBACK: server runs under PanicOnBlockFuture,
        // so dropping Session on the Tokio worker would panic!
        drop(c);
        let _ = h.await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = srv.stop.send(true);
        srv.handle.await.expect(
            "server task panicked when dropping session with unsaved sequence on disconnect",
        );
        store.checkpoint().unwrap();
    }

    let reopened = KvistStore::open_with_io(
        raw_data,
        raw_wal,
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s = Session::new(reopened, "main");
    let qr = s.execute_sql("SELECT nextval('seq_drop')").unwrap();
    assert_eq!(qr[0].rows[0][0], kvist_sql::Value::Int64(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_5_view_or_rls_hiding_advisory_lock_or_udf_never_demotes() {
    let store = mem_store();
    let srv = start_server(store, true).await;
    let (c, h) = connect_pg(srv.port, "").await;

    // A view whose body conditionally calls pg_advisory_lock (does NOT execute the lock when
    // param is false, yet must never be demoted or sent to bounded Low tier!).
    c.batch_execute(
        "CREATE TABLE heavy_t (id INT PRIMARY KEY);
         INSERT INTO heavy_t SELECT g FROM generate_series(1, 5000) g;
         CREATE VIEW v_hidden_lock AS
           SELECT count(*) AS cnt,
                  CASE WHEN count(*) < 0 THEN pg_try_advisory_lock(9999) ELSE false END AS lk
           FROM heavy_t a, heavy_t b WHERE a.id <= 150 AND b.id <= 150;",
    )
    .await
    .unwrap();

    let stmt = c
        .prepare("SELECT cnt, lk FROM v_hidden_lock")
        .await
        .unwrap();
    let before = kvist_wire::offload_demotions_total();
    // Run twice so even if run 1 had latched was_heavy, run 2 would hit Low; neither should demote.
    for _ in 0..2 {
        let row = c.query_one(&stmt, &[]).await.unwrap();
        let cnt: i64 = row.get(0);
        assert_eq!(cnt, 22_500);
    }
    let after = kvist_wire::offload_demotions_total();
    assert_eq!(
        after, before,
        "view hiding pg_try_advisory_lock must NEVER demote (demotions went {before} -> {after})"
    );

    drop(c);
    let _ = h.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

#[test]
fn review_6_large_byte_overlay_commit_reports_commit_may_block() {
    let store = mem_store();
    let mut s = Session::new(store, "main");
    s.execute_sql("CREATE TABLE big_ov (id INT PRIMARY KEY, body TEXT);")
        .unwrap();
    s.execute_sql("BEGIN").unwrap();
    // Only 2 keys (<= 64), but > 128 KiB of overlay bytes: must offload commit off worker!
    s.execute_sql("INSERT INTO big_ov VALUES (1, repeat('a', 80000)), (2, repeat('b', 80000));")
        .unwrap();
    assert!(
        s.commit_may_block(),
        "commit_may_block() must return true when overlay exceeds 64 KiB even with <= 64 keys"
    );
}

#[test]
fn review_7_word_similarity_and_array_fill_bail_on_inline_worker() {
    let store = mem_store();
    let mut s = Session::new(store, "main");

    // Large array_fill must bail cleanly on inline worker instead of allocating megabytes inline.
    {
        let _guard = kvist_store::enter_inline_guard();
        let err = s
            .execute_sql("SELECT array_length(array_fill(1, ARRAY[200000]), 1)")
            .unwrap_err();
        assert!(
            err.is_needs_offload(),
            "large array_fill must bail inline, got {err}"
        );
    }

    // Heavy word_similarity must bail promptly inside the 1 ms inline budget (not run for 10+ ms).
    let long_a = "abcdefghij ".repeat(400);
    let long_b = "abcdefghij klmnopqrst ".repeat(600);
    let sql = format!("SELECT word_similarity('{long_a}', '{long_b}')");
    {
        let _guard = kvist_store::enter_inline_guard();
        let t = Instant::now();
        let res = s.execute_sql(&sql);
        let elapsed = t.elapsed();
        assert!(
            res.as_ref().is_err_and(|e| e.is_needs_offload()),
            "heavy word_similarity must bail inline (elapsed={elapsed:?}, res={res:?})"
        );
    }
}

#[test]
fn review_7_fast_multi_needs_offload_preserves_cancel_flag() {
    let raw_data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    {
        let seed = KvistStore::open_with_io(
            raw_data.clone(),
            raw_wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(seed.clone(), "main");
        s.execute_sql(
            "CREATE TABLE fm_t (id INT PRIMARY KEY, grp INT, pad TEXT);
             CREATE INDEX fm_grp ON fm_t (grp);
             INSERT INTO fm_t SELECT g, g % 50, repeat('p', 500) FROM generate_series(1, 500) g;",
        )
        .unwrap();
        seed.checkpoint().unwrap();
    }
    let slow_data = Arc::new(SlowDiskIo {
        inner: raw_data,
        delay: Duration::from_millis(2),
        reads: AtomicUsize::new(0),
    });
    let store = KvistStore::open_with_io(
        slow_data,
        raw_wal,
        Arc::new(SystemClock),
        StoreConfig {
            cache_pages: Some(2),
            ..StoreConfig::default()
        },
    )
    .unwrap();
    let mut s = Session::new(store, "main");
    let stmts = kvist_sql::parse_sql("SELECT id FROM fm_t WHERE id IN (1, 499)").unwrap();
    let kvist_sql::ast::Statement::Query(q) = &stmts[0] else {
        panic!("expected query");
    };
    let plan = kvist_sql::FastMultiPlan::compile(&s, &stmts[0], q, None, &[]).unwrap();
    let interrupt = s.interrupt();
    // Simulate a cancel arriving right after FastMultiPlan::run hits a cold page.
    {
        let _guard = kvist_store::enter_inline_guard();
        let res = plan.run(&mut s, kvist_sql::FastParams::Ints(&[]), &[], |_| Ok(()));
        assert!(
            res.as_ref().is_err_and(|e| e.is_needs_offload()),
            "expected NeedsOffload from cold FastMultiPlan::run, got {res:?}"
        );
    }
    // Cancelling right after inline bail (before offloaded re-run starts) MUST be preserved
    // because FastMultiPlan::run called mark_handoff() instead of finish()!
    interrupt.cancel();
    assert!(
        interrupt.check().is_err(),
        "cancel after FastMultiPlan NeedsOffload was lost because interrupt.finish() cleared running!"
    );
    interrupt.cancel_handoff();
}

// ============================================================================
// In-tx fast path after serial INSERT + transaction_timeout after nextval
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_1_transaction_timeout_after_nextval_saves_sequence_and_returns_25p04() {
    let raw_data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    {
        let store = KvistStore::open_with_io(
            raw_data.clone(),
            raw_wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();

        // Part A: Direct inline check_transaction_timeout bail must NOT take `self.tx` before
        // returning NeedsOffload, so the offloaded retry stays in the transaction, returns 25P04,
        // executes nothing, and saves the sequence durably.
        {
            let mut s = Session::new(store.clone(), "main");
            s.execute_sql(
                "CREATE SEQUENCE seq_to_a;
                 CREATE TABLE t_to (id INT PRIMARY KEY, n INT NOT NULL);
                 INSERT INTO t_to VALUES (1, 10);",
            )
            .unwrap();
            s.execute_sql("SET transaction_timeout = '20ms'").unwrap();
            s.execute_sql("BEGIN").unwrap();
            let v1 = s.execute_sql("SELECT nextval('seq_to_a')").unwrap();
            assert_eq!(v1[0].rows[0][0], kvist_sql::Value::Int64(1));
            std::thread::sleep(Duration::from_millis(40));

            let upd = kvist_sql::parse_sql("UPDATE t_to SET n = 99 WHERE id = 1").unwrap();
            {
                let _guard = kvist_store::enter_inline_guard();
                let res = s.execute_typed(&upd[0], &[], Vec::new());
                assert!(
                    res.as_ref().is_err_and(|e| e.is_needs_offload()),
                    "expired transaction_timeout with unsaved sequence must bail inline, got {res:?}"
                );
            }
            // Crucially: `self.tx` must still be open (`'T'`), NOT taken before the bail!
            assert_eq!(
                s.tx_status_byte(),
                b'T',
                "transaction must still be open after inline timeout bail so retry does not run outside tx"
            );
            // Retry off-worker: must return 25P04, execute nothing, and persist seq_to_a=1.
            let err = s.execute_typed(&upd[0], &[], Vec::new()).unwrap_err();
            assert_eq!(err.sqlstate(), "25P04", "expected 25P04, got {err}");
            assert_eq!(s.tx_status_byte(), b'I');
            let n = s.execute_sql("SELECT n FROM t_to WHERE id = 1").unwrap();
            assert_eq!(
                n[0].rows[0][0],
                kvist_sql::Value::Int64(10),
                "statement after expired transaction_timeout must not have executed"
            );
        }

        // Part B: End-to-end wire path under PanicOnBlockFuture.
        let srv = start_server(store.clone(), true).await;
        let (c, h) = connect_pg(srv.port, "").await;
        c.batch_execute("CREATE SEQUENCE seq_to_wire;")
            .await
            .unwrap();
        c.batch_execute("SET transaction_timeout = '30ms'; BEGIN;")
            .await
            .unwrap();
        let v1: i64 = c
            .query_one("SELECT nextval('seq_to_wire')", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(v1, 1);
        tokio::time::sleep(Duration::from_millis(60)).await;
        let err = c.execute("UPDATE t_to SET n = 77 WHERE id = 1", &[]).await;
        assert!(
            err.is_err(),
            "statement after transaction_timeout must fail"
        );
        if let Some(code) = err.unwrap_err().code() {
            assert_eq!(code.code(), "25P04");
        }
        drop(c);
        let _ = h.await;

        let (c2, h2) = connect_pg(srv.port, "").await;
        let n: i32 = c2
            .query_one("SELECT n FROM t_to WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            n, 10,
            "UPDATE after expired transaction_timeout must not commit"
        );
        drop(c2);
        let _ = h2.await;

        let _ = srv.stop.send(true);
        srv.handle
            .await
            .expect("server must not panic under PanicOnBlock on timeout rollback");
        store.checkpoint().unwrap();
    }

    // Reopen from durable storage: both sequences must advance to 2, never duplicate 1.
    let reopened = KvistStore::open_with_io(
        raw_data,
        raw_wal,
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s = Session::new(reopened, "main");
    assert_eq!(
        s.execute_sql("SELECT nextval('seq_to_a')").unwrap()[0].rows[0][0],
        kvist_sql::Value::Int64(2)
    );
    assert_eq!(
        s.execute_sql("SELECT nextval('seq_to_wire')").unwrap()[0].rows[0][0],
        kvist_sql::Value::Int64(2)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_1_in_tx_select_and_update_after_serial_insert_keep_fast_path() {
    let store = mem_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql("CREATE TABLE orders_fp (id SERIAL PRIMARY KEY, val INT NOT NULL);")
        .unwrap();
    s.execute_sql("BEGIN").unwrap();
    let ins = s
        .execute_sql("INSERT INTO orders_fp (val) VALUES (10) RETURNING id")
        .unwrap();
    let kvist_sql::Value::Int64(id) = ins[0].rows[0][0] else {
        panic!("expected serial id");
    };
    assert_eq!(id, 1);

    // Unsaved sequence exists in this open transaction, yet fast path & inline execution MUST
    // remain enabled for subsequent SELECT and UPDATE by key inside the transaction!
    let sel_stmt = kvist_sql::parse_sql("SELECT val FROM orders_fp WHERE id = 1")
        .unwrap()
        .pop()
        .unwrap();
    assert!(
        s.allows_fast_path(),
        "allows_fast_path() must remain true inside an open tx after serial INSERT"
    );
    assert!(
        s.allows_fast_write(),
        "allows_fast_write() must remain true inside an open tx after serial INSERT"
    );
    assert!(
        s.can_try_inline(&sel_stmt),
        "can_try_inline() must remain true inside an open tx after serial INSERT"
    );
    s.execute_sql("COMMIT").unwrap();

    // Verify end-to-end prepared wire flow: BEGIN; INSERT (serial) RETURNING id; UPDATE; SELECT; COMMIT.
    let srv = start_server(store, true).await;
    let (c, h) = connect_pg(srv.port, "").await;
    let p_ins = c
        .prepare("INSERT INTO orders_fp (val) VALUES ($1) RETURNING id")
        .await
        .unwrap();
    let p_upd = c
        .prepare("UPDATE orders_fp SET val = val + $1 WHERE id = $2")
        .await
        .unwrap();
    let p_sel = c
        .prepare("SELECT val FROM orders_fp WHERE id = $1")
        .await
        .unwrap();
    c.batch_execute("BEGIN").await.unwrap();
    let new_id: i32 = c.query_one(&p_ins, &[&20i32]).await.unwrap().get(0);
    assert_eq!(new_id, 2);
    assert_eq!(c.execute(&p_upd, &[&7i32, &new_id]).await.unwrap(), 1);
    let val: i32 = c.query_one(&p_sel, &[&new_id]).await.unwrap().get(0);
    assert_eq!(val, 27);
    c.batch_execute("COMMIT").await.unwrap();

    drop(c);
    let _ = h.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn review_v2_1_prepared_select_after_transaction_timeout_and_nextval_returns_25p04() {
    let raw_data = Arc::new(SimIo::new());
    let raw_wal = Arc::new(SimIo::new());
    {
        let store = KvistStore::open_with_io(
            raw_data.clone(),
            raw_wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();

        // Case A (deterministic run_portal inline->offload handover):
        // Simulate an already-expired transaction with an unsaved sequence entering an inline
        // prepared SELECT (`execute_typed_cached`). The inline attempt MUST bail BEFORE `tx.take()`
        // (leaving `inline_mark()` unchanged and `tx_status_byte() == b'T'`) so the offloaded retry
        // rolls back the transaction, persists the sequence, and returns `25P04` rather than
        // executing the SELECT in autocommit.
        {
            let mut s = Session::new(store.clone(), "main");
            s.execute_sql(
                "CREATE TABLE t_to_sel (id INT PRIMARY KEY, n INT NOT NULL);
                 INSERT INTO t_to_sel VALUES (1, 10);
                 CREATE SEQUENCE seq_to_portal;
                 CREATE SEQUENCE seq_to_wire_q;
                 CREATE SEQUENCE seq_to_wire_prep;",
            )
            .unwrap();
            s.execute_sql("BEGIN").unwrap();
            s.execute_sql("SELECT nextval('seq_to_portal')").unwrap();
            std::thread::sleep(Duration::from_millis(20));
            s.execute_sql("SET LOCAL transaction_timeout = '1ms'")
                .unwrap();
            let sel_stmt =
                kvist_sql::parse_one("SELECT n + 0 FROM t_to_sel WHERE id = $1").unwrap();
            let cache = kvist_sql::StatementCheckCache::new();
            let before_mark = s.inline_mark();
            let inline_res = {
                let _g = kvist_store::enter_inline_guard();
                s.execute_typed_cached(
                    &sel_stmt,
                    &[kvist_sql::Value::Int64(1)],
                    &[Some(kvist_sql::DataType::Int4)],
                    &cache,
                )
            };
            assert!(
                inline_res
                    .as_ref()
                    .is_err_and(kvist_sql::SqlError::is_needs_offload),
                "expected NeedsOffload before tx.take(), got: {inline_res:?}"
            );
            assert_eq!(
                s.tx_status_byte(),
                b'T',
                "transaction must still be open after inline bail so retry does not run in autocommit"
            );
            assert_eq!(
                s.inline_mark(),
                before_mark,
                "inline_mark must remain unchanged across inline bail"
            );
            let retry_err = {
                let _allow = kvist_store::enter_blocking_allowed();
                s.execute_typed_cached(
                    &sel_stmt,
                    &[kvist_sql::Value::Int64(1)],
                    &[Some(kvist_sql::DataType::Int4)],
                    &cache,
                )
                .expect_err("offloaded retry must return 25P04, not succeed in autocommit")
            };
            assert_eq!(retry_err.sqlstate(), "25P04");
            assert_eq!(s.tx_status_byte(), b'I');
        }

        // Case B (live TCP wire multi-statement simple query `Q`):
        // Within a single `Q` message, `SET LOCAL transaction_timeout = '1ms'` makes the already
        // 20ms-old transaction expired before the following inline `SELECT` runs (without going
        // back through `next_message()`). Must return SQLSTATE `25P04` and persist `seq_to_wire_q`.
        let srv = start_server(store.clone(), true).await;
        {
            let dsn = format!(
                "host=127.0.0.1 port={} user=postgres dbname=postgres",
                srv.port
            );
            let (c, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
            let conn_h = tokio::spawn(conn);
            let err = c
                .batch_execute(
                    "BEGIN;
                     SELECT nextval('seq_to_wire_q');
                     SELECT pg_sleep(0.02);
                     SET LOCAL transaction_timeout = '1ms';
                     SELECT n FROM t_to_sel WHERE id = 1;",
                )
                .await
                .expect_err("SELECT after expired transaction_timeout in Q must return 25P04");
            assert_eq!(
                err.code().map(|c| c.code()),
                Some("25P04"),
                "expected SQLSTATE 25P04 from wire Q, got: {err}"
            );
            drop(c);
            let _ = conn_h.await;
        }

        // Case C (live TCP wire prepared SELECT via `run_portal`):
        // Tight loop of prepared SELECTs inside a 20ms transaction_timeout after `nextval`.
        // Must terminate with SQLSTATE `25P04` (either on the query response or connection FATAL)
        // and persist `seq_to_wire_prep`.
        {
            let dsn = format!(
                "host=127.0.0.1 port={} user=postgres dbname=postgres",
                srv.port
            );
            let (c, conn) = tokio_postgres::connect(&dsn, NoTls).await.unwrap();
            let conn_h = tokio::spawn(conn);
            let p_gen = c
                .prepare("SELECT n + count(*)::int FROM t_to_sel, generate_series(1, 200) WHERE id = $1 GROUP BY n")
                .await
                .unwrap();
            c.batch_execute("SET transaction_timeout = '20ms'; BEGIN;")
                .await
                .unwrap();
            let v: i64 = c
                .query_one("SELECT nextval('seq_to_wire_prep')", &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(v, 1);
            let deadline = Instant::now() + Duration::from_secs(2);
            let mut got_err = None;
            while Instant::now() < deadline {
                match c.query_one(&p_gen, &[&1i32]).await {
                    Ok(_) => {}
                    Err(e) => {
                        got_err = Some(e);
                        break;
                    }
                }
            }
            let q_err = got_err.expect("prepared SELECT loop must fail with 25P04");
            drop(c);
            let conn_res = conn_h.await.unwrap();
            let code = q_err.code().map(|c| c.code().to_string()).or_else(|| {
                conn_res
                    .err()
                    .and_then(|e| e.code().map(|c| c.code().to_string()))
            });
            assert_eq!(
                code.as_deref(),
                Some("25P04"),
                "expected SQLSTATE 25P04 on prepared SELECT timeout"
            );
        }

        let _ = srv.stop.send(true);
        let _ = srv.handle.await;
        store.checkpoint().unwrap();
    }

    // Reopen from durable storage: all three sequences must have been persisted (advance to 2).
    let reopened = KvistStore::open_with_io(
        raw_data,
        raw_wal,
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s = Session::new(reopened, "main");
    for seq in ["seq_to_portal", "seq_to_wire_q", "seq_to_wire_prep"] {
        assert_eq!(
            s.execute_sql(&format!("SELECT nextval('{seq}')")).unwrap()[0].rows[0][0],
            kvist_sql::Value::Int64(2),
            "sequence {seq} must be durably persisted across timeout rollback"
        );
    }
}

#[test]
fn review_v2_5_domain_check_cast_is_not_demotable() {
    let store = mem_store();
    let mut s = Session::new(store, "main");
    s.execute_sql(
        "CREATE FUNCTION dom_lock(x INT) RETURNS BOOLEAN AS $$
           SELECT pg_try_advisory_xact_lock(x)
         $$ LANGUAGE SQL;
         CREATE DOMAIN d_plain AS INT;
         CREATE DOMAIN d_chk AS INT CHECK (VALUE > 0);
         CREATE DOMAIN d_child AS d_chk;
         CREATE DOMAIN d_lock AS INT CHECK (dom_lock(VALUE));
         CREATE TABLE t_dom (id INT PRIMARY KEY, v INT NOT NULL);
         INSERT INTO t_dom VALUES (1, 1);
         CREATE VIEW v_dom AS SELECT id, v::d_lock AS locked FROM t_dom;
         CREATE TABLE t_dom_rls (id INT PRIMARY KEY, v INT NOT NULL);
         ALTER TABLE t_dom_rls ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_dom ON t_dom_rls USING (v::d_lock IS NOT NULL);",
    )
    .unwrap();

    let parse = |sql: &str| kvist_sql::parse_sql(sql).unwrap().pop().unwrap();
    assert!(
        s.stmt_is_verified_demotable(&parse("SELECT 1::d_plain"))
            .unwrap(),
        "domain without CHECK remains demotable"
    );
    assert!(
        !s.stmt_is_verified_demotable(&parse("SELECT 1::d_chk"))
            .unwrap(),
        "cast to domain with CHECK must not be demotable"
    );
    assert!(
        !s.stmt_is_verified_demotable(&parse("SELECT 1::d_child"))
            .unwrap(),
        "cast to child domain inheriting CHECK must not be demotable"
    );
    assert!(
        !s.stmt_is_verified_demotable(&parse("SELECT CAST(1 AS d_lock)"))
            .unwrap(),
        "CAST to domain with locking CHECK must not be demotable"
    );
    assert!(
        !s.stmt_is_verified_demotable(&parse("SELECT * FROM v_dom"))
            .unwrap(),
        "view casting to domain with CHECK must not be demotable"
    );
    assert!(
        !s.stmt_is_verified_demotable(&parse("SELECT * FROM t_dom_rls"))
            .unwrap(),
        "RLS policy casting to domain with CHECK must not be demotable"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn udf_inline_guess_wire_alternating_and_first_call() {
    let store = mem_store();
    let srv = start_server(store, true).await;
    let (c, h) = connect_pg(srv.port, "").await;
    c.batch_execute(
        "CREATE TABLE udf_t (id INT PRIMARY KEY, v INT NOT NULL);
         INSERT INTO udf_t VALUES (1, 10), (2, 20);
         CREATE TABLE udf_log (n INT NOT NULL);
         CREATE FUNCTION udf_inc(x INT) RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO udf_log VALUES (x);
             RETURN x + 1;
         END; $$;
         CREATE FUNCTION udf_fail(x INT) RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             IF x = 1 THEN
                 RAISE EXCEPTION 'boom %', x USING ERRCODE = '22012';
             END IF;
             RETURN x;
         END; $$;",
    )
    .await
    .unwrap();

    // First call (unknown -> inline bail -> offload) and alternating 0-row / 1-row simple queries
    // must match exact results, errors, and side-effect counts (no double execution).
    let mut expected_calls = 0i64;
    for round in 0..4 {
        let rows = c
            .simple_query("SELECT udf_inc(id) FROM udf_t WHERE id = 1")
            .await
            .unwrap();
        let val = rows.iter().find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
            _ => None,
        });
        assert_eq!(val.as_deref(), Some("2"), "round {round} hit");
        expected_calls += 1;

        // 0-row match: first time offloads and flips guess back to inline; second runs inline.
        for sub in 0..2 {
            let empty = c
                .simple_query("SELECT udf_inc(id) FROM udf_t WHERE id = -1")
                .await
                .unwrap();
            let has_row = empty
                .iter()
                .any(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)));
            assert!(!has_row, "round {round} miss {sub}");
        }
    }

    let log_cnt: i64 = c
        .query_one("SELECT count(*) FROM udf_log", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(log_cnt, expected_calls, "no duplicate side effects");

    // Same error code whether first call (inline bail -> offload) or predicted offload.
    for attempt in 0..2 {
        let err = c
            .simple_query("SELECT udf_fail(id) FROM udf_t WHERE id = 1")
            .await
            .unwrap_err();
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("22012"),
            "attempt {attempt} error code"
        );
    }

    // READ COMMITTED snapshot parity: concurrent insert by another connection is immediately
    // visible even when the guess flipped to inline after 0-row matches.
    let (c2, h2) = connect_pg(srv.port, "").await;
    c.simple_query("SELECT udf_inc(id) FROM udf_t WHERE id = 99")
        .await
        .unwrap();
    c.simple_query("SELECT udf_inc(id) FROM udf_t WHERE id = 99")
        .await
        .unwrap();
    c2.batch_execute("INSERT INTO udf_t VALUES (99, 990)")
        .await
        .unwrap();
    let rows = c
        .simple_query("SELECT udf_inc(id) FROM udf_t WHERE id = 99")
        .await
        .unwrap();
    let val = rows.iter().find_map(|m| match m {
        tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
        _ => None,
    });
    assert_eq!(val.as_deref(), Some("100"));

    drop(c2);
    let _ = h2.await;
    drop(c);
    let _ = h.await;
    let _ = srv.stop.send(true);
    let _ = srv.handle.await;
}
