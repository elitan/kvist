//! End-to-End Zero-RPO HA Failover through `kvist-proxy` + `HaCoordinator` + `HaHttpServer`.
//!
//! Spins up a 2-node PacificA HA cluster (node A primary + node B standby backed by shared
//! in-memory `ConfigStore` + S3 `ObjectStore`) behind a single static `kvist-proxy` port:
//! 1. Client connects through `kvist-proxy`, creates a table, inserts durable rows, reads them.
//! 2. Crash failover (node A crashes) AND planned switchover (`POST /ha/step-down` with Bearer
//!    auth) promote node B to `term 2` and dynamically update `kvist-proxy` via `PrimaryResolver`.
//! 3. Client reconnects to the EXACT SAME `kvist-proxy` address, verifies `RPO = 0`,
//!    `pg_is_in_recovery() == false`, and new writes succeed on node B.
//! 4. Verifies `GET /ha/status`, `GET /readyz`, `GET /healthz`, and admin Bearer token auth.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use kvist_core::{BranchLifecycleState, KvistError, Result};
use kvist_db::{
    ConfigStore, HaCoordinator, HaCoordinatorConfig, HaHttpServer, HaInitialRole, HaRole, HaStatus,
    HaSyncMode, InMemoryObjectStore, KvistStore, NodeEndpoint, ObjectStore, S3CasConfigStore,
};
use kvist_proxy::{
    BranchLifecycleController, BranchRoute, BranchRouteTable, PrimaryResolver, ProxyConfig,
    ProxyServer, RemoteForwardConfig, RemotePrimaryTarget, RouteTarget, WakeOutcome,
};
use kvist_wire::{PgWireServer, StoreResolver};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_postgres::NoTls;
use tokio_util::sync::CancellationToken;

struct NoLocalController;

#[async_trait]
impl BranchLifecycleController for NoLocalController {
    fn connect_branch(&self, branch_id: &str) -> Result<DuplexStream> {
        Err(KvistError::NotFound(format!(
            "remote-only proxy has no local branch {branch_id}"
        )))
    }

    async fn wake_branch(&self, branch_id: &str) -> Result<WakeOutcome> {
        Err(KvistError::NotFound(format!(
            "remote-only proxy cannot wake {branch_id}"
        )))
    }

    async fn freeze_branch(&self, _branch_id: &str) -> Result<()> {
        Ok(())
    }

    async fn stop_branch(&self, _branch_id: &str) -> Result<()> {
        Ok(())
    }
}

/// Dynamic [`PrimaryResolver`] backed directly by the PacificA [`ConfigStore`]!
struct ConfigStorePrimaryResolver {
    config_store: Arc<dyn ConfigStore>,
}

impl PrimaryResolver for ConfigStorePrimaryResolver {
    fn resolve_target(&self, _branch_id: &str) -> Option<RouteTarget> {
        let state = self.config_store.get_state().ok()??;
        Some(RouteTarget::RemotePrimary(RemotePrimaryTarget::plain(
            state.state.primary.pg_addr,
        )))
    }
}

struct HaStoreResolver {
    coord: Arc<HaCoordinator>,
}

impl StoreResolver for HaStoreResolver {
    fn resolve(
        &self,
        _database: &str,
        _user: &str,
        route_token: Option<&str>,
    ) -> std::result::Result<(KvistStore, String), String> {
        let store = self
            .coord
            .store()
            .ok_or_else(|| "HA node has no active store".to_string())?;
        let branch = route_token
            .filter(|s| !s.is_empty())
            .unwrap_or("main")
            .to_string();
        store
            .branch_head(&branch)
            .map_err(|e| format!("branch {branch} not found: {e}"))?;
        Ok((store, branch))
    }
}

fn fast_ha_config(
    cluster_id: &str,
    node_id: &str,
    pg_addr: SocketAddr,
    data_dir: &std::path::Path,
    role: HaInitialRole,
    sync_standbys: Vec<String>,
) -> HaCoordinatorConfig {
    let ep = NodeEndpoint {
        node_id: node_id.to_string(),
        pg_addr: pg_addr.to_string(),
        repl_addr: "127.0.0.1:0".to_string(),
    };
    let mut cfg = HaCoordinatorConfig::new(cluster_id, ep, data_dir, role);
    cfg.replication_secret = "ha-proxy-e2e-secret".to_string();
    cfg.sync_mode = HaSyncMode::S3WalFallback;
    cfg.sync_standbys = sync_standbys;
    cfg.lease_ttl = Duration::from_millis(1500);
    cfg.lease_renew_interval = Duration::from_millis(350);
    cfg.lease_safety_margin = Duration::from_millis(300);
    cfg.poll_interval = Duration::from_millis(40);
    cfg.ack_timeout = Duration::from_millis(1500);
    cfg.wal_fallback_prefix = "ha-proxy-e2e".to_string();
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

async fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let body_bytes = body.unwrap_or("").as_bytes();
    let mut req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body_bytes.len()
    );
    if let Some(a) = auth {
        req.push_str(&format!("Authorization: {a}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    if !body_bytes.is_empty() {
        stream.write_all(body_bytes).await.unwrap();
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8(raw).unwrap();
    let (headers, body_str) = text.split_once("\r\n\r\n").unwrap();
    let status: u16 = headers
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, body_str.to_string())
}

async fn connect_via_proxy(proxy_port: u16) -> tokio_postgres::Client {
    let conn_str = format!("host=127.0.0.1 port={proxy_port} user=postgres dbname=postgres");
    let (client, conn) = tokio_postgres::connect(&conn_str, NoTls)
        .await
        .expect("connect via kvist-proxy failed");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

async fn start_proxy(
    config_store: Arc<dyn ConfigStore>,
) -> (u16, CancellationToken, tokio::task::JoinHandle<()>) {
    let routes = Arc::new(BranchRouteTable::new());
    routes.upsert(BranchRoute {
        branch_id: "b-main".into(),
        project_slug: "prod".into(),
        branch_slug: "main".into(),
        route_keys: vec!["main".into(), "prod/main".into()],
        state: BranchLifecycleState::Running,
        is_root: true,
        auto_scale_to_zero: false,
        last_active_at: Utc::now(),
        last_wake_ms: None,
    });
    routes.set_default_branch(Some("b-main".into()));
    routes.set_primary_resolver(Some(Arc::new(ConfigStorePrimaryResolver { config_store })));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let shutdown = CancellationToken::new();
    let proxy = ProxyServer::new(
        ProxyConfig {
            bind_addr: listener.local_addr().unwrap(),
            freeze_after: None,
            stop_after: None,
            require_branch_auth: false,
            ..ProxyConfig::default()
        },
        routes,
        Arc::new(NoLocalController),
    )
    .with_remote_forward(RemoteForwardConfig {
        connect_timeout: Duration::from_secs(1),
        retry_window: Duration::from_secs(2),
        retry_initial_backoff: Duration::from_millis(30),
        ..RemoteForwardConfig::default()
    });
    let stop = shutdown.clone();
    let task = tokio::spawn(async move {
        let _ = proxy.serve_listener(listener, stop).await;
    });
    (port, shutdown, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ha_two_node_crash_failover_through_single_proxy_port_zero_rpo() {
    let tmp = TempDir::new().unwrap();
    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> =
        Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "e2e-crash"));

    let pg_listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_addr_a = pg_listener_a.local_addr().unwrap();
    let pg_listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_addr_b = pg_listener_b.local_addr().unwrap();

    let node_a = Arc::new(
        HaCoordinator::start(
            fast_ha_config(
                "cluster-proxy-crash",
                "node-a",
                pg_addr_a,
                &tmp.path().join("node-a"),
                HaInitialRole::Primary,
                vec!["node-b".into()],
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );
    let node_b = Arc::new(
        HaCoordinator::start(
            fast_ha_config(
                "cluster-proxy-crash",
                "node-b",
                pg_addr_b,
                &tmp.path().join("node-b"),
                HaInitialRole::Standby,
                vec!["node-a".into()],
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );

    let (pg_stop_a, mut pg_rx_a) = watch::channel(false);
    let pg_srv_a = PgWireServer::with_resolver(Arc::new(HaStoreResolver {
        coord: Arc::clone(&node_a),
    }));
    let pg_task_a = tokio::spawn(async move {
        let _ = pg_srv_a.serve_listener(pg_listener_a, &mut pg_rx_a).await;
    });

    let (pg_stop_b, mut pg_rx_b) = watch::channel(false);
    let pg_srv_b = PgWireServer::with_resolver(Arc::new(HaStoreResolver {
        coord: Arc::clone(&node_b),
    }));
    let pg_task_b = tokio::spawn(async move {
        let _ = pg_srv_b.serve_listener(pg_listener_b, &mut pg_rx_b).await;
    });

    // Attach HTTP health/status server to node B.
    let http_b = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::clone(&node_b)),
        Some("super-secret-admin-token".into()),
    )
    .await
    .unwrap();
    let http_addr_b = http_b.local_addr().unwrap();
    let (http_stop_b, http_rx_b) = watch::channel(false);
    let http_task_b = tokio::spawn(http_b.serve(http_rx_b));

    // Before failover: node B reports standby on /ha/status, 503 on /readyz, 200 on /readyz?role=standby.
    let (code, body) = http_request(http_addr_b, "GET", "/ha/status", None, None).await;
    assert_eq!(code, 200);
    assert!(
        body.contains(r#""role":"standby""#),
        "unexpected body: {body}"
    );
    let (code, _) = http_request(http_addr_b, "GET", "/readyz", None, None).await;
    assert_eq!(code, 503);
    let (code, _) = http_request(http_addr_b, "GET", "/readyz?role=standby", None, None).await;
    assert_eq!(code, 200);

    // Start single-port kvist-proxy backed by ConfigStorePrimaryResolver.
    let (proxy_port, proxy_stop, proxy_task) = start_proxy(Arc::clone(&cfg_store)).await;

    // 1. Connect through kvist-proxy -> lands on node A (term 1 primary), write rows, wait durable.
    {
        let client = connect_via_proxy(proxy_port).await;
        let in_rec: bool = client
            .query_one("SELECT pg_is_in_recovery()", &[])
            .await
            .unwrap()
            .get(0);
        assert!(!in_rec);

        client
            .batch_execute(
                "CREATE TABLE ledger (id INT PRIMARY KEY, amount INT);
                 INSERT INTO ledger VALUES (1, 100), (2, 250), (3, 400);",
            )
            .await
            .unwrap();
        let lsn = node_a.store().unwrap().current_lsn();
        node_a
            .wait_commit_durable(lsn, Duration::from_secs(5))
            .await
            .unwrap();

        let sum: i64 = client
            .query_one("SELECT SUM(amount) FROM ledger", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(sum, 750);
    }

    // 2. Crash node A abruptly (stop its PG listener and crash its HaCoordinator).
    let _ = pg_stop_a.send(true);
    let _ = pg_task_a.await;
    Arc::try_unwrap(node_a)
        .expect("node_a should have single owner after PG task ends")
        .crash()
        .await;

    // Wait for node B to automatically promote to primary at term 2.
    let promoted = wait_status(&node_b, Duration::from_secs(8), |s| {
        s.role == HaRole::Primary && s.term == 2
    })
    .await;
    assert_eq!(promoted.primary_id.as_deref(), Some("node-b"));

    // 3. Reconnect to the EXACT SAME kvist-proxy port: RPO = 0, not in recovery, writes succeed!
    {
        let client = connect_via_proxy(proxy_port).await;
        let in_rec: bool = client
            .query_one("SELECT pg_is_in_recovery()", &[])
            .await
            .unwrap()
            .get(0);
        assert!(
            !in_rec,
            "promoted node B must report pg_is_in_recovery() = false"
        );

        let row = client
            .query_one("SELECT COUNT(*), SUM(amount) FROM ledger", &[])
            .await
            .unwrap();
        assert_eq!(row.get::<_, i64>(0), 3);
        assert_eq!(row.get::<_, i64>(1), 750);

        client
            .execute("INSERT INTO ledger VALUES (4, 500)", &[])
            .await
            .unwrap();
        let new_sum: i64 = client
            .query_one("SELECT SUM(amount) FROM ledger", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(new_sum, 1250);
    }

    // 4. Verify GET /ha/status reports role="primary", term=2, and GET /readyz returns 200.
    let (code, status_json) = http_request(http_addr_b, "GET", "/ha/status", None, None).await;
    assert_eq!(code, 200);
    assert!(
        status_json.contains(r#""role":"primary""#)
            && status_json.contains(r#""term":2"#)
            && status_json.contains(r#""node_id":"node-b""#),
        "unexpected /ha/status body: {status_json}"
    );
    let (code, ready_json) = http_request(http_addr_b, "GET", "/readyz", None, None).await;
    assert_eq!(code, 200);
    assert!(
        ready_json.contains(r#""ready":true"#),
        "unexpected /readyz: {ready_json}"
    );
    let (code, health_json) = http_request(http_addr_b, "GET", "/healthz", None, None).await;
    assert_eq!(code, 200);
    assert!(
        health_json.contains(r#""role":"primary""#),
        "unexpected /healthz: {health_json}"
    );

    // Clean shutdown.
    proxy_stop.cancel();
    proxy_task.await.unwrap();
    let _ = pg_stop_b.send(true);
    let _ = pg_task_b.await;
    let _ = http_stop_b.send(true);
    let _ = http_task_b.await;
    Arc::try_unwrap(node_b)
        .expect("node_b should have single owner")
        .shutdown()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ha_planned_step_down_via_authenticated_http_endpoint_and_proxy_reroute() {
    let tmp = TempDir::new().unwrap();
    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> =
        Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "e2e-stepdown"));

    let pg_listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_addr_a = pg_listener_a.local_addr().unwrap();
    let pg_listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pg_addr_b = pg_listener_b.local_addr().unwrap();

    let node_a = Arc::new(
        HaCoordinator::start(
            fast_ha_config(
                "cluster-stepdown",
                "node-a",
                pg_addr_a,
                &tmp.path().join("node-a"),
                HaInitialRole::Primary,
                vec!["node-b".into()],
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );
    let node_b = Arc::new(
        HaCoordinator::start(
            fast_ha_config(
                "cluster-stepdown",
                "node-b",
                pg_addr_b,
                &tmp.path().join("node-b"),
                HaInitialRole::Standby,
                vec!["node-a".into()],
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );

    let (pg_stop_a, mut pg_rx_a) = watch::channel(false);
    let pg_srv_a = PgWireServer::with_resolver(Arc::new(HaStoreResolver {
        coord: Arc::clone(&node_a),
    }));
    let pg_task_a = tokio::spawn(async move {
        let _ = pg_srv_a.serve_listener(pg_listener_a, &mut pg_rx_a).await;
    });
    let (pg_stop_b, mut pg_rx_b) = watch::channel(false);
    let pg_srv_b = PgWireServer::with_resolver(Arc::new(HaStoreResolver {
        coord: Arc::clone(&node_b),
    }));
    let pg_task_b = tokio::spawn(async move {
        let _ = pg_srv_b.serve_listener(pg_listener_b, &mut pg_rx_b).await;
    });

    // HTTP server on node A WITH admin token, and a second one WITHOUT admin token to test fail-closed.
    let http_a = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::clone(&node_a)),
        Some("tok-switchover-99".into()),
    )
    .await
    .unwrap();
    let http_addr_a = http_a.local_addr().unwrap();
    let (http_stop_a, http_rx_a) = watch::channel(false);
    let http_task_a = tokio::spawn(http_a.serve(http_rx_a));

    let http_no_tok = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::clone(&node_a)),
        None,
    )
    .await
    .unwrap();
    let http_addr_no_tok = http_no_tok.local_addr().unwrap();
    let (http_stop_nt, http_rx_nt) = watch::channel(false);
    let http_task_nt = tokio::spawn(http_no_tok.serve(http_rx_nt));

    let (proxy_port, proxy_stop, proxy_task) = start_proxy(Arc::clone(&cfg_store)).await;

    // Seed data via kvist-proxy on node A.
    {
        let client = connect_via_proxy(proxy_port).await;
        client
            .batch_execute(
                "CREATE TABLE items (id INT PRIMARY KEY, name TEXT);
                 INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');",
            )
            .await
            .unwrap();
        let lsn = node_a.store().unwrap().current_lsn();
        node_a
            .wait_commit_durable(lsn, Duration::from_secs(5))
            .await
            .unwrap();
    }

    // Auth enforcement checks on POST /ha/step-down:
    // - No admin token configured -> 403 Forbidden (fail closed!)
    let (code, _) = http_request(
        http_addr_no_tok,
        "POST",
        "/ha/step-down",
        Some("Bearer anything"),
        None,
    )
    .await;
    assert_eq!(code, 403);

    // - Missing Authorization header -> 401 Unauthorized
    let (code, _) = http_request(http_addr_a, "POST", "/ha/step-down", None, None).await;
    assert_eq!(code, 401);

    // - Wrong Bearer token -> 401 Unauthorized
    let (code, _) = http_request(
        http_addr_a,
        "POST",
        "/ha/step-down",
        Some("Bearer wrong-token"),
        None,
    )
    .await;
    assert_eq!(code, 401);

    // - Valid Bearer token -> 200 OK planned step-down!
    let (code, body) = http_request(
        http_addr_a,
        "POST",
        "/ha/step-down",
        Some("Bearer tok-switchover-99"),
        Some(r#"{"timeout_ms":5000}"#),
    )
    .await;
    assert_eq!(code, 200, "step-down failed: {body}");
    assert!(
        body.contains(r#""ok":true"#),
        "unexpected step-down body: {body}"
    );

    // Wait for node B to take over at term 2.
    wait_status(&node_b, Duration::from_secs(5), |s| {
        s.role == HaRole::Primary && s.term == 2
    })
    .await;

    // Reconnect via the exact same kvist-proxy port -> lands on node B with zero lost rows!
    {
        let client = connect_via_proxy(proxy_port).await;
        let in_rec: bool = client
            .query_one("SELECT pg_is_in_recovery()", &[])
            .await
            .unwrap()
            .get(0);
        assert!(!in_rec);

        let count: i64 = client
            .query_one("SELECT COUNT(*) FROM items", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 2);

        client
            .execute("INSERT INTO items VALUES (3, 'gamma')", &[])
            .await
            .unwrap();
        let count_after: i64 = client
            .query_one("SELECT COUNT(*) FROM items", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(count_after, 3);
    }

    // Clean shutdown.
    proxy_stop.cancel();
    proxy_task.await.unwrap();
    let _ = pg_stop_a.send(true);
    let _ = pg_task_a.await;
    let _ = pg_stop_b.send(true);
    let _ = pg_task_b.await;
    let _ = http_stop_a.send(true);
    let _ = http_task_a.await;
    let _ = http_stop_nt.send(true);
    let _ = http_task_nt.await;
    Arc::try_unwrap(node_a).unwrap().shutdown().await.unwrap();
    Arc::try_unwrap(node_b).unwrap().shutdown().await.unwrap();
}
