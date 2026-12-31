//! Integration tests for `kvistdb` Prometheus `GET /metrics` endpoint in standalone and HA modes.

mod common;

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::BIN;
use kvist_db::{
    AdmissionConfig, BranchTier, ConfigStore, GlobalMemoryBudget, HaCoordinator,
    HaCoordinatorConfig, HaHttpServer, HaInitialRole, HaRole, HaStatus, HaSyncMode,
    InMemoryObjectStore, KvistDb, NodeEndpoint, ObjectStore, QueryAdmission, QueryMemoryBudget,
    S3CasConfigStore, Session,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;

const ADMIN_TOKEN: &str = "metrics-e2e-admin-secret-token";
const REPL_SECRET: &str = "metrics-e2e-repl-secret-token";

struct ParsedMetrics {
    types: BTreeMap<String, String>,
    samples: BTreeMap<String, f64>,
}

async fn http_request(addr: SocketAddr, method: &str, path: &str) -> (String, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let (headers, body) = raw
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("invalid HTTP response: {raw:?}"));
    (headers.to_string(), body.to_string())
}

/// Strictly validates Prometheus 0.0.4 text exposition format and returns parsed `# TYPE`s and
/// sample values (`metric` or `metric{labels}` -> finite `f64`).
fn parse_and_validate_prometheus(body: &str, forbidden_secrets: &[&str]) -> ParsedMetrics {
    assert!(
        body.ends_with('\n'),
        "Prometheus payload must end with a trailing newline"
    );
    for secret in forbidden_secrets {
        assert!(
            !body.contains(secret),
            "Prometheus payload leaked secret {secret:?}"
        );
    }

    let mut helps = HashSet::new();
    let mut types = BTreeMap::new();
    let mut samples = BTreeMap::new();

    for (idx, line) in body.lines().enumerate() {
        let line_no = idx + 1;
        assert!(
            !line.is_empty(),
            "unexpected blank line at line {line_no} in:\n{body}"
        );
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, desc) = rest
                .split_once(' ')
                .unwrap_or_else(|| panic!("malformed HELP at line {line_no}: {line:?}"));
            assert!(
                is_valid_metric_name(name) && !desc.trim().is_empty(),
                "invalid HELP at line {line_no}: {line:?}"
            );
            assert!(
                helps.insert(name.to_string()),
                "duplicate HELP for {name} at line {line_no}"
            );
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let (name, kind) = rest
                .split_once(' ')
                .unwrap_or_else(|| panic!("malformed TYPE at line {line_no}: {line:?}"));
            assert!(
                is_valid_metric_name(name),
                "invalid metric name in TYPE at line {line_no}: {line:?}"
            );
            assert!(
                matches!(kind, "gauge" | "counter"),
                "unexpected metric type {kind:?} at line {line_no}"
            );
            assert!(
                helps.contains(name),
                "TYPE appeared before HELP for {name} at line {line_no}"
            );
            assert!(
                types.insert(name.to_string(), kind.to_string()).is_none(),
                "duplicate TYPE for {name} at line {line_no}"
            );
        } else {
            assert!(
                !line.starts_with('#'),
                "unexpected comment line {line_no}: {line:?}"
            );
            let (series, val_str) = line
                .split_once(' ')
                .unwrap_or_else(|| panic!("malformed sample at line {line_no}: {line:?}"));
            let name = series.split('{').next().unwrap();
            assert!(
                is_valid_metric_name(name),
                "invalid sample metric name at line {line_no}: {line:?}"
            );
            assert!(
                helps.contains(name) && types.contains_key(name),
                "sample {name} missing HELP/TYPE header at line {line_no}"
            );
            if let Some(after_brace) = series.strip_prefix(&format!("{name}{{")) {
                let labels = after_brace
                    .strip_suffix('}')
                    .unwrap_or_else(|| panic!("unclosed label set at line {line_no}: {line:?}"));
                assert!(
                    !labels.is_empty(),
                    "empty label set at line {line_no}: {line:?}"
                );
                for pair in labels.split(',') {
                    let (k, v) = pair
                        .split_once('=')
                        .unwrap_or_else(|| panic!("bad label pair {pair:?} at line {line_no}"));
                    assert!(
                        is_valid_metric_name(k) && v.starts_with('"') && v.ends_with('"'),
                        "bad label syntax {pair:?} at line {line_no}"
                    );
                }
            }
            let val: f64 = val_str
                .parse()
                .unwrap_or_else(|e| panic!("non-numeric value {val_str:?} at line {line_no}: {e}"));
            assert!(
                val.is_finite(),
                "non-finite value {val_str:?} at line {line_no}"
            );
            assert!(
                samples.insert(series.to_string(), val).is_none(),
                "duplicate series {series:?} at line {line_no}"
            );
        }
    }

    assert_eq!(
        helps.len(),
        types.len(),
        "every HELP must have a matching TYPE"
    );
    ParsedMetrics { types, samples }
}

fn is_valid_metric_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_' || first == ':')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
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
) -> HaCoordinatorConfig {
    let mut cfg = HaCoordinatorConfig::new(cluster_id, test_node(node_id), data_dir, initial_role);
    cfg.replication_secret = REPL_SECRET.to_string();
    cfg.sync_mode = HaSyncMode::S3WalFallback;
    cfg.sync_standbys = sync_standbys;
    cfg.lease_ttl = Duration::from_secs(6);
    cfg.lease_renew_interval = Duration::from_secs(1);
    cfg.lease_safety_margin = Duration::from_millis(1_000);
    cfg.poll_interval = Duration::from_millis(40);
    cfg.ack_timeout = Duration::from_millis(300);
    cfg.wal_fallback_prefix = "metrics-ha-test".to_string();
    cfg.auto_failover = false;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standalone_metrics_exposes_store_admission_and_memory_telemetry() {
    let dir = TempDir::new().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    db.execute(
        "CREATE TABLE items (id INT PRIMARY KEY, v TEXT); INSERT INTO items VALUES (1, 'a');",
    )
    .unwrap();
    db.create_branch("dev-1", "main").unwrap();
    db.create_branch("dev-2", "main").unwrap();
    db.store()
        .create_branch("_restore_stage_1", "main")
        .unwrap();
    db.store().create_branch("__kvist_mask_1", "main").unwrap();
    db.store().create_snapshot("s1", "main").unwrap();

    let admission = Arc::new(QueryAdmission::new(AdmissionConfig {
        max_active_queries_per_standard_branch: 1,
        standard_burst_slots: 1,
        standard_contended_slots: 1,
    }));
    let _prot_permit = admission.acquire_protected();
    let _std_permit = admission.try_acquire_standard("dev-1").unwrap();
    let _bypass_permit = admission.acquire_lock_bypass();

    // Exercise GlobalMemoryBudget with live allocation + OOM rejection + standard shedding.
    let memory_budget = Arc::new(GlobalMemoryBudget::new(1024 * 1024));
    let std_q = QueryMemoryBudget::new(
        BranchTier::Standard,
        1024 * 1024,
        Some(Arc::clone(&memory_budget)),
        None,
    );
    let prot_q = QueryMemoryBudget::new(
        BranchTier::Protected,
        1024 * 1024,
        Some(Arc::clone(&memory_budget)),
        None,
    );
    {
        let _std_guard = kvist_sql::memory::enter_query(Arc::clone(&std_q));
        kvist_sql::memory::track_bytes(512 * 1024).unwrap();
        kvist_sql::memory::flush_current_thread().unwrap();
    }
    {
        let _prot_guard = kvist_sql::memory::enter_query(Arc::clone(&prot_q));
        // Pushing Protected past the 70% watermark proactively sheds the Standard query.
        kvist_sql::memory::track_bytes(400 * 1024).unwrap();
        kvist_sql::memory::flush_current_thread().unwrap();
        // Over-allocating Protected triggers a 53200 OOM rejection.
        assert!(kvist_sql::memory::track_bytes(2 * 1024 * 1024).is_err());
    }

    let http = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        None,
        Some(ADMIN_TOKEN.into()),
    )
    .await
    .unwrap()
    .with_store(db.store().clone())
    .with_admission(Arc::clone(&admission))
    .with_memory_budget(Arc::clone(&memory_budget));
    let addr = http.local_addr().unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let task = tokio::spawn(http.serve(stop_rx));

    let (headers, body) = http_request(addr, "GET", "/metrics").await;
    assert!(headers.starts_with("HTTP/1.1 200 OK\r\n"), "{headers}");
    assert!(
        headers.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"),
        "{headers}"
    );
    let parsed = parse_and_validate_prometheus(&body, &[ADMIN_TOKEN, REPL_SECRET]);

    assert_eq!(parsed.samples["kvistdb_up"], 1.0);
    assert!(parsed.samples["kvistdb_uptime_seconds"] >= 0.0);
    assert_eq!(parsed.samples["kvistdb_ha_enabled"], 0.0);
    assert!(!parsed.types.contains_key("kvistdb_ha_role"));

    // main + dev-1 + dev-2 = 3 (staging prefixes excluded).
    assert_eq!(parsed.samples["kvistdb_branches_total"], 3.0);
    assert_eq!(parsed.samples["kvistdb_snapshots_total"], 1.0);
    assert!(parsed.samples["kvistdb_commits_total"] >= 1.0);
    assert_eq!(
        parsed.samples["kvistdb_writeback_throttled{tier=\"protected\"}"],
        0.0
    );
    assert_eq!(
        parsed.samples["kvistdb_writeback_throttled{tier=\"standard\"}"],
        0.0
    );

    assert_eq!(parsed.samples["kvistdb_admission_protected_active"], 1.0);
    assert_eq!(parsed.samples["kvistdb_admission_standard_active"], 1.0);
    assert_eq!(parsed.samples["kvistdb_admission_standard_queued"], 0.0);
    assert_eq!(parsed.samples["kvistdb_admission_lock_bypass_total"], 1.0);

    assert_eq!(
        parsed.samples["kvistdb_query_memory_limit_bytes"],
        (1024 * 1024) as f64
    );
    assert!(parsed.samples["kvistdb_query_memory_bytes{tier=\"protected\"}"] >= 400.0 * 1024.0);
    assert!(parsed.samples["kvistdb_query_memory_peak_bytes"] >= 900.0 * 1024.0);
    assert!(parsed.samples["kvistdb_query_oom_rejected_total{tier=\"protected\"}"] >= 1.0);
    assert!(parsed.samples["kvistdb_standard_memory_shed_total"] >= 1.0);

    // Non-GET rejected with 405 Method Not Allowed.
    let (post_headers, _) = http_request(addr, "POST", "/metrics").await;
    assert!(
        post_headers.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"),
        "{post_headers}"
    );

    let _ = stop_tx.send(true);
    task.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ha_metrics_covers_primary_standby_degraded_s3_wal_and_stopped() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> =
        Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "metrics-ha"));

    let primary = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-metrics",
                "node-a",
                &dir_a,
                HaInitialRole::Primary,
                vec!["node-b".into()],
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
                "cluster-metrics",
                "node-b",
                &dir_b,
                HaInitialRole::Standby,
                vec!["node-a".into()],
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );

    exec_durable(&primary, "CREATE TABLE t (id INT PRIMARY KEY, v INT);").await;
    let last_lsn = exec_durable(&primary, "INSERT INTO t VALUES (1, 100), (2, 200);").await;
    wait_status(&standby, Duration::from_secs(5), |s| {
        s.role == HaRole::Standby && s.local_lsn >= last_lsn
    })
    .await;
    wait_status(&primary, Duration::from_secs(5), |s| {
        s.standby_caught_up_lsn >= last_lsn
    })
    .await;

    let http_a = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::clone(&primary)),
        Some(ADMIN_TOKEN.into()),
    )
    .await
    .unwrap();
    let addr_a = http_a.local_addr().unwrap();

    let http_b = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::clone(&standby)),
        Some(ADMIN_TOKEN.into()),
    )
    .await
    .unwrap();
    let addr_b = http_b.local_addr().unwrap();

    let (stop_tx, stop_rx) = watch::channel(false);
    let task_a = tokio::spawn(http_a.serve(stop_rx.clone()));
    let task_b = tokio::spawn(http_b.serve(stop_rx));

    // 1. Primary steady-state metrics.
    let (hdr_a, body_a) = http_request(addr_a, "GET", "/metrics").await;
    assert!(hdr_a.starts_with("HTTP/1.1 200 OK\r\n"), "{hdr_a}");
    assert!(
        hdr_a.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"),
        "{hdr_a}"
    );
    let m_a = parse_and_validate_prometheus(&body_a, &[ADMIN_TOKEN, REPL_SECRET]);
    assert_eq!(m_a.samples["kvistdb_up"], 1.0);
    assert_eq!(m_a.samples["kvistdb_ha_enabled"], 1.0);
    assert_eq!(m_a.samples["kvistdb_ha_role{role=\"starting\"}"], 0.0);
    assert_eq!(m_a.samples["kvistdb_ha_role{role=\"primary\"}"], 1.0);
    assert_eq!(m_a.samples["kvistdb_ha_role{role=\"standby\"}"], 0.0);
    assert_eq!(m_a.samples["kvistdb_ha_role{role=\"fenced\"}"], 0.0);
    assert_eq!(m_a.samples["kvistdb_ha_role{role=\"stopped\"}"], 0.0);
    assert_eq!(m_a.samples["kvistdb_ha_term"], 1.0);
    assert_eq!(m_a.samples["kvistdb_ha_in_recovery"], 0.0);
    assert_eq!(m_a.samples["kvistdb_ha_degraded_s3_wal"], 0.0);
    assert!(m_a.samples["kvistdb_ha_lease_remaining_seconds"] > 0.0);
    assert!(m_a.samples["kvistdb_ha_local_lsn"] >= last_lsn as f64);
    assert!(m_a.samples["kvistdb_ha_standby_caught_up_lsn"] >= last_lsn as f64);
    assert_eq!(m_a.samples["kvistdb_ha_standby_lag_lsn"], 0.0);
    assert_eq!(m_a.samples["kvistdb_ha_s3_wal_lag_lsn"], 0.0);
    assert_eq!(m_a.samples["kvistdb_branches_total"], 1.0);

    // 2. Standby steady-state metrics.
    let (hdr_b, body_b) = http_request(addr_b, "GET", "/metrics").await;
    assert!(hdr_b.starts_with("HTTP/1.1 200 OK\r\n"), "{hdr_b}");
    let m_b = parse_and_validate_prometheus(&body_b, &[ADMIN_TOKEN, REPL_SECRET]);
    assert_eq!(m_b.samples["kvistdb_ha_enabled"], 1.0);
    assert_eq!(m_b.samples["kvistdb_ha_role{role=\"starting\"}"], 0.0);
    assert_eq!(m_b.samples["kvistdb_ha_role{role=\"primary\"}"], 0.0);
    assert_eq!(m_b.samples["kvistdb_ha_role{role=\"standby\"}"], 1.0);
    assert_eq!(m_b.samples["kvistdb_ha_role{role=\"fenced\"}"], 0.0);
    assert_eq!(m_b.samples["kvistdb_ha_role{role=\"stopped\"}"], 0.0);
    assert_eq!(m_b.samples["kvistdb_ha_term"], 1.0);
    assert_eq!(m_b.samples["kvistdb_ha_in_recovery"], 1.0);
    assert_eq!(m_b.samples["kvistdb_ha_lease_remaining_seconds"], 0.0);
    assert!(m_b.samples["kvistdb_ha_local_lsn"] >= last_lsn as f64);
    assert_eq!(m_b.samples["kvistdb_ha_standby_lag_lsn"], 0.0);
    assert_eq!(m_b.samples["kvistdb_branches_total"], 1.0);

    // 3. Stop standby and write on primary to enter degraded s3-wal-fallback mode.
    standby.stop().await.unwrap();
    let (_, body_b_stopped) = http_request(addr_b, "GET", "/metrics").await;
    let m_b_stopped = parse_and_validate_prometheus(&body_b_stopped, &[ADMIN_TOKEN, REPL_SECRET]);
    assert_eq!(
        m_b_stopped.samples["kvistdb_ha_role{role=\"stopped\"}"],
        1.0
    );
    assert_eq!(
        m_b_stopped.samples["kvistdb_ha_role{role=\"standby\"}"],
        0.0
    );
    assert_eq!(m_b_stopped.samples["kvistdb_ha_in_recovery"], 1.0);

    let degraded_lsn = exec_durable(&primary, "INSERT INTO t VALUES (3, 300);").await;
    let (_, body_a_deg) = http_request(addr_a, "GET", "/metrics").await;
    let m_a_deg = parse_and_validate_prometheus(&body_a_deg, &[ADMIN_TOKEN, REPL_SECRET]);
    assert_eq!(m_a_deg.samples["kvistdb_ha_role{role=\"primary\"}"], 1.0);
    assert_eq!(m_a_deg.samples["kvistdb_ha_degraded_s3_wal"], 1.0);
    assert!(m_a_deg.samples["kvistdb_ha_term"] >= 2.0);
    assert!(m_a_deg.samples["kvistdb_ha_s3_wal_durable_lsn"] >= degraded_lsn as f64);
    assert_eq!(m_a_deg.samples["kvistdb_ha_s3_wal_lag_lsn"], 0.0);
    assert!(m_a_deg.samples["kvistdb_ha_standby_lag_lsn"] >= 1.0);

    let _ = stop_tx.send(true);
    task_a.await.unwrap();
    task_b.await.unwrap();
    primary.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kvistdb_binary_http_listen_serves_wired_prometheus_metrics() {
    use std::io::{BufRead, BufReader};

    let dir = TempDir::new().unwrap();
    let mut child = Command::new(BIN)
        .args([
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--http-listen",
            "127.0.0.1:0",
            "--no-password",
        ])
        .env("KVIST_ADMIN_TOKEN", ADMIN_TOKEN)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn kvistdb");

    let stdout = child.stdout.take().expect("stdout piped");

    struct KillOnDrop(std::process::Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let _guard = KillOnDrop(child);

    let (addr_tx, addr_rx) = tokio::sync::oneshot::channel::<SocketAddr>();
    // Drain stdout until the child exits so subsequent `println!` calls in `kvistdb` never hit EPIPE.
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        let mut addr_tx = Some(addr_tx);
        for line in reader.lines() {
            let Ok(line) = line else { break };
            if addr_tx.is_some()
                && let Some(rest) = line.split("http://").nth(1)
                && let Some(addr_str) = rest.strip_suffix("/healthz")
                && let Ok(parsed) = addr_str.parse::<SocketAddr>()
                && let Some(tx) = addr_tx.take()
            {
                let _ = tx.send(parsed);
            }
        }
    });

    let http_addr = tokio::time::timeout(Duration::from_secs(10), addr_rx)
        .await
        .expect("timed out waiting for kvistdb --http-listen address")
        .expect("kvistdb exited before printing HTTP health endpoint address");

    let (headers, body) = http_request(http_addr, "GET", "/metrics").await;

    assert!(headers.starts_with("HTTP/1.1 200 OK\r\n"), "{headers}");
    assert!(
        headers.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"),
        "{headers}"
    );
    let parsed = parse_and_validate_prometheus(&body, &[ADMIN_TOKEN]);
    assert_eq!(parsed.samples["kvistdb_up"], 1.0);
    assert_eq!(parsed.samples["kvistdb_ha_enabled"], 0.0);
    assert_eq!(parsed.samples["kvistdb_branches_total"], 1.0);
    assert!(
        parsed
            .samples
            .contains_key("kvistdb_admission_protected_active")
    );
    assert!(
        parsed
            .samples
            .contains_key("kvistdb_query_memory_limit_bytes")
    );
}
