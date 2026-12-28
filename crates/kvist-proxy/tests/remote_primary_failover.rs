//! Unit & integration tests for `kvist-proxy` remote-primary forwarding, live failover
//! rerouting, upstream TLS, SSRF/allowlist safety, and graceful shutdown drain.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use kvist_core::{BranchLifecycleState, KvistError, Result};
use kvist_db::KvistDb;
use kvist_proxy::{
    BranchLifecycleController, BranchRoute, BranchRouteTable, ProxyConfig, ProxyServer,
    RemoteForwardConfig, RemotePrimaryTarget, WakeOutcome, validate_remote_pg_addr,
};
use kvist_wire::{PgWireServer, load_tls_acceptor};
use tempfile::TempDir;
use tokio::io::DuplexStream;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::NoTls;
use tokio_util::sync::CancellationToken;

struct LocalKvistController {
    local_server: Option<Arc<PgWireServer>>,
    stop_rx: watch::Receiver<bool>,
}

#[async_trait]
impl BranchLifecycleController for LocalKvistController {
    fn connect_branch(&self, branch_id: &str) -> Result<DuplexStream> {
        match &self.local_server {
            Some(srv) => Ok(srv.connect(self.stop_rx.clone(), false)),
            None => Err(KvistError::NotFound(format!(
                "no local backend for {branch_id}"
            ))),
        }
    }

    async fn wake_branch(&self, _branch_id: &str) -> Result<WakeOutcome> {
        Ok(WakeOutcome {
            wake_ms: 0.1,
            was_frozen: false,
        })
    }

    async fn freeze_branch(&self, _branch_id: &str) -> Result<()> {
        Ok(())
    }

    async fn stop_branch(&self, _branch_id: &str) -> Result<()> {
        Ok(())
    }
}

struct RunningPgNode {
    addr: SocketAddr,
    stop_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl RunningPgNode {
    async fn start(
        dir: &std::path::Path,
        label: &str,
        tls: Option<tokio_rustls::TlsAcceptor>,
    ) -> Self {
        let db = KvistDb::open(dir).unwrap();
        db.execute(&format!(
            "CREATE TABLE info (id INT PRIMARY KEY, node TEXT);
             INSERT INTO info VALUES (1, '{label}');"
        ))
        .unwrap();
        let mut srv = PgWireServer::new(db.store().clone());
        if let Some(acceptor) = tls {
            srv = srv.with_tls(acceptor);
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let task = tokio::spawn(async move {
            let _ = srv.serve_listener(listener, &mut stop_rx).await;
        });
        Self {
            addr,
            stop_tx,
            task,
        }
    }

    async fn stop(self) {
        let _ = self.stop_tx.send(true);
        let _ = self.task.await;
    }
}

fn default_route(branch_id: &str) -> BranchRoute {
    BranchRoute {
        branch_id: branch_id.into(),
        project_slug: "acme".into(),
        branch_slug: "main".into(),
        route_keys: vec!["main".into(), "acme/main".into()],
        state: BranchLifecycleState::Running,
        is_root: true,
        auto_scale_to_zero: false,
        last_active_at: Utc::now(),
        last_wake_ms: None,
    }
}

async fn connect_pg(port: u16) -> tokio_postgres::Client {
    let conn_str = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");
    let (client, conn) = tokio_postgres::connect(&conn_str, NoTls)
        .await
        .expect("pg connect through proxy failed");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

fn generate_self_signed_cert(cert_path: &std::path::Path, key_path: &std::path::Path) {
    let status = std::process::Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            key_path.to_str().unwrap(),
            "-out",
            cert_path.to_str().unwrap(),
            "-days",
            "1",
            "-subj",
            "/CN=primary.kvist.local",
            "-addext",
            "basicConstraints=CA:FALSE",
            "-addext",
            "subjectAltName=DNS:primary.kvist.local,IP:127.0.0.1",
        ])
        .status()
        .expect("openssl required for upstream TLS test");
    assert!(status.success(), "openssl cert generation failed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_routing_unchanged_and_remote_forwarding_with_prepared_statements() {
    let tmp = TempDir::new().unwrap();
    let local_db = KvistDb::open(tmp.path().join("local")).unwrap();
    local_db
        .execute("CREATE TABLE info (id INT PRIMARY KEY, node TEXT); INSERT INTO info VALUES (1, 'local-node');")
        .unwrap();
    let local_srv = Arc::new(PgWireServer::new(local_db.store().clone()));
    let (_local_stop_tx, local_stop_rx) = watch::channel(false);

    let remote_a = RunningPgNode::start(&tmp.path().join("node-a"), "node-a", None).await;
    let remote_b = RunningPgNode::start(&tmp.path().join("node-b"), "node-b", None).await;

    let routes = Arc::new(BranchRouteTable::new());
    routes.upsert(default_route("b-main"));
    routes.set_default_branch(Some("b-main".into()));

    let controller = Arc::new(LocalKvistController {
        local_server: Some(local_srv),
        stop_rx: local_stop_rx,
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    let shutdown = CancellationToken::new();
    let proxy = ProxyServer::new(
        ProxyConfig {
            bind_addr: listener.local_addr().unwrap(),
            freeze_after: None,
            stop_after: None,
            require_branch_auth: false,
            ..ProxyConfig::default()
        },
        Arc::clone(&routes),
        controller,
    );
    let proxy_task = {
        let stop = shutdown.clone();
        tokio::spawn(async move {
            let _ = proxy.serve_listener(listener, stop).await;
        })
    };

    // 1. Default local route works identically when no remote primary is configured.
    {
        let client = connect_pg(proxy_port).await;
        let node: String = client
            .query_one("SELECT node FROM info WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(node, "local-node");
    }

    // 2. Point route at remote node A: queries + prepared statements + writes work seamlessly.
    assert!(routes.set_remote_primary(
        "b-main",
        Some(RemotePrimaryTarget::plain(remote_a.addr.to_string())),
    ));
    {
        let client = connect_pg(proxy_port).await;
        let stmt = client
            .prepare("SELECT node FROM info WHERE id = $1")
            .await
            .unwrap();
        let node: String = client.query_one(&stmt, &[&1i32]).await.unwrap().get(0);
        assert_eq!(node, "node-a");

        let ins = client
            .prepare("INSERT INTO info VALUES ($1, $2)")
            .await
            .unwrap();
        client
            .execute(&ins, &[&2i32, &"prepared-ok"])
            .await
            .unwrap();
        let inserted: String = client.query_one(&stmt, &[&2i32]).await.unwrap().get(0);
        assert_eq!(inserted, "prepared-ok");
    }

    // 3. Live failover reroute: switch remote primary from node A -> node B on the same proxy port.
    assert!(routes.set_remote_primary(
        "b-main",
        Some(RemotePrimaryTarget::plain(remote_b.addr.to_string())),
    ));
    {
        let client = connect_pg(proxy_port).await;
        let node: String = client
            .query_one("SELECT node FROM info WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(node, "node-b");
    }

    // 4. Clearing remote primary routes back to local seamlessly (e.g. local node promoted).
    assert!(routes.set_remote_primary("b-main", None));
    {
        let client = connect_pg(proxy_port).await;
        let node: String = client
            .query_one("SELECT node FROM info WHERE id = 1", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(node, "local-node");
    }

    // 5. Opt-in `forward_branch` routes cleanly to a non-default branch on a remote kvistdb.
    {
        let remote_multi_dir = tmp.path().join("multi-branch");
        let multi_db = KvistDb::open(&remote_multi_dir).unwrap();
        multi_db
            .execute("CREATE TABLE tag (v TEXT); INSERT INTO tag VALUES ('main-branch');")
            .unwrap();
        multi_db.create_branch("staging", "main").unwrap();
        multi_db
            .execute_on("staging", "UPDATE tag SET v = 'staging-branch';")
            .unwrap();
        let multi_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let multi_addr = multi_listener.local_addr().unwrap();
        let (m_stop_tx, mut m_stop_rx) = watch::channel(false);
        let m_srv = PgWireServer::new(multi_db.store().clone());
        let m_task = tokio::spawn(async move {
            let _ = m_srv.serve_listener(multi_listener, &mut m_stop_rx).await;
        });

        routes.set_remote_primary(
            "b-main",
            Some(RemotePrimaryTarget::plain(multi_addr.to_string()).with_forward_branch("staging")),
        );
        let client = connect_pg(proxy_port).await;
        let v: String = client
            .query_one("SELECT v FROM tag", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(v, "staging-branch");
        drop(client);
        let _ = m_stop_tx.send(true);
        let _ = m_task.await;
    }

    // Wait briefly for connection drop cleanup and verify zero leaked connection count.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(routes.active_connections("b-main"), 0);

    shutdown.cancel();
    proxy_task.await.unwrap();
    remote_a.stop().await;
    remote_b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_primary_retry_during_failover_and_error_codes_and_ssrf_checks() {
    // Direct validation checks for malformed/SSRF addresses (including link-local IMDS,
    // broadcast, and IPv4-mapped IPv6 bypass attempts).
    for bad in [
        "",
        "0.0.0.0:5432",
        "[::]:5432",
        "[::ffff:0.0.0.0]:5432",
        "[::ffff:224.0.0.1]:5432",
        "[::ffff:169.254.169.254]:5432",
        "169.254.169.254:5432",
        "[fe80::1]:5432",
        "255.255.255.255:5432",
        "127.0.0.1:0",
        "user@127.0.0.1:5432",
        "127.0.0.1/path:5432",
        "127.0.0.1:5432#frag",
        "127.0.0.1:notaport",
        "224.0.0.1:5432",
    ] {
        assert!(
            validate_remote_pg_addr(bad).is_err(),
            "expected '{bad}' to be rejected"
        );
    }
    assert_eq!(
        validate_remote_pg_addr("127.0.0.1:5432").unwrap(),
        ("127.0.0.1".to_string(), 5432)
    );

    let tmp = TempDir::new().unwrap();
    let remote_b = RunningPgNode::start(&tmp.path().join("node-b"), "node-b", None).await;

    // Reserve an unused closed port to simulate a crashed old primary.
    let closed_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = closed_listener.local_addr().unwrap();
    drop(closed_listener);

    let routes = Arc::new(BranchRouteTable::new());
    routes.upsert(default_route("b-main"));
    routes.set_default_branch(Some("b-main".into()));

    let (_stop_tx, stop_rx) = watch::channel(false);
    let controller = Arc::new(LocalKvistController {
        local_server: None,
        stop_rx,
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();
    let proxy = ProxyServer::new(
        ProxyConfig {
            bind_addr: proxy_addr,
            freeze_after: None,
            stop_after: None,
            require_branch_auth: false,
            ..ProxyConfig::default()
        },
        Arc::clone(&routes),
        controller,
    )
    .with_remote_forward(
        RemoteForwardConfig {
            connect_timeout: Duration::from_millis(300),
            retry_window: Duration::from_millis(600),
            retry_initial_backoff: Duration::from_millis(25),
            ..RemoteForwardConfig::default()
        }
        .with_allowed_primaries(vec![dead_addr.to_string(), remote_b.addr.to_string()]),
    );
    let proxy_task = {
        let stop = shutdown.clone();
        tokio::spawn(async move {
            let _ = proxy.serve_listener(listener, stop).await;
        })
    };

    // 1. Unreachable remote primary after retry window returns PostgreSQL 57P03.
    routes.set_remote_primary(
        "b-main",
        Some(RemotePrimaryTarget::plain(dead_addr.to_string())),
    );
    let err = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=postgres dbname=postgres",
            proxy_addr.port()
        ),
        NoTls,
    )
    .await
    .err()
    .expect("expected connection error");
    assert_eq!(err.code().map(|c| c.code()), Some("57P03"));

    // 2. Disallowed remote primary (not in allowed_primaries) is immediately rejected with 08006.
    routes.set_remote_primary(
        "b-main",
        Some(RemotePrimaryTarget::plain("127.0.0.1:1".to_string())),
    );
    let err = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=postgres dbname=postgres",
            proxy_addr.port()
        ),
        NoTls,
    )
    .await
    .err()
    .expect("expected connection error");
    assert_eq!(err.code().map(|c| c.code()), Some("08006"));

    // 3. Self-loop forwarding (including IPv4-mapped IPv6 `[::ffff:127.0.0.1]:port`) is rejected with 08006.
    for loop_addr in [
        proxy_addr.to_string(),
        format!("[::ffff:127.0.0.1]:{}", proxy_addr.port()),
    ] {
        routes.set_remote_primary("b-main", Some(RemotePrimaryTarget::plain(loop_addr)));
        let err = tokio_postgres::connect(
            &format!(
                "host=127.0.0.1 port={} user=postgres dbname=postgres",
                proxy_addr.port()
            ),
            NoTls,
        )
        .await
        .err()
        .expect("expected connection error");
        assert_eq!(err.code().map(|c| c.code()), Some("08006"));
    }

    // 4. Mid-retry failover: start connecting while routed to dead_addr, switch to node_b after 100ms.
    routes.set_remote_primary(
        "b-main",
        Some(RemotePrimaryTarget::plain(dead_addr.to_string())),
    );
    let routes_flip = Arc::clone(&routes);
    let node_b_str = remote_b.addr.to_string();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        routes_flip.set_remote_primary("b-main", Some(RemotePrimaryTarget::plain(node_b_str)));
    });
    let client = connect_pg(proxy_addr.port()).await;
    let node: String = client
        .query_one("SELECT node FROM info WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(node, "node-b");
    drop(client);

    shutdown.cancel();
    proxy_task.await.unwrap();
    remote_b.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_primary_verified_tls_and_graceful_shutdown_closes_forwarded_connections() {
    let tmp = TempDir::new().unwrap();
    let cert_path = tmp.path().join("primary.crt");
    let key_path = tmp.path().join("primary.key");
    generate_self_signed_cert(&cert_path, &key_path);

    let acceptor = load_tls_acceptor(&cert_path, &key_path).unwrap();
    let remote_tls =
        RunningPgNode::start(&tmp.path().join("tls-node"), "tls-primary", Some(acceptor)).await;

    let routes = Arc::new(BranchRouteTable::new());
    routes.upsert(default_route("b-main"));
    routes.set_default_branch(Some("b-main".into()));
    routes.set_remote_primary(
        "b-main",
        Some(RemotePrimaryTarget::tls(
            remote_tls.addr.to_string(),
            Some("primary.kvist.local".into()),
        )),
    );

    let (_stop_tx, stop_rx) = watch::channel(false);
    let controller = Arc::new(LocalKvistController {
        local_server: None,
        stop_rx,
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();
    let forward_cfg = RemoteForwardConfig::default()
        .with_upstream_ca_path(&cert_path)
        .unwrap();
    let proxy = ProxyServer::new(
        ProxyConfig {
            bind_addr: proxy_addr,
            freeze_after: None,
            stop_after: None,
            drain_timeout: Duration::from_millis(150),
            require_branch_auth: false,
            ..ProxyConfig::default()
        },
        Arc::clone(&routes),
        controller,
    )
    .with_remote_forward(forward_cfg);
    let proxy_task = {
        let stop = shutdown.clone();
        tokio::spawn(async move {
            let _ = proxy.serve_listener(listener, stop).await;
        })
    };

    // Query succeeds end-to-end with verified upstream TLS (`SSLRequest` -> `'S'` -> TLS).
    let client = connect_pg(proxy_addr.port()).await;
    let node: String = client
        .query_one("SELECT node FROM info WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(node, "tls-primary");
    assert_eq!(routes.active_connections("b-main"), 1);

    // Keep `client` open (idle) while proxy shuts down: drain_timeout expires -> force_close
    // closes forwarded session cleanly with zero leaked tasks or active connection counts!
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(3), proxy_task)
        .await
        .expect("proxy should shut down promptly even with idle forwarded client")
        .unwrap();
    assert_eq!(routes.active_connections("b-main"), 0);
    drop(client);
    remote_tls.stop().await;
}
