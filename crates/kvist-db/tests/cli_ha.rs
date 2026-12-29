//! End-to-end CLI integration tests for `kvistdb ha status | step-down | promote`.

mod common;

use std::process::{Command, Output};
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::BIN;
use kvist_db::{
    ConfigStore, HaCoordinator, HaCoordinatorConfig, HaHttpServer, HaInitialRole, HaRole, HaStatus,
    HaSyncMode, InMemoryObjectStore, NodeEndpoint, ObjectStore, S3CasConfigStore, Session, Value,
};
use serde_json::Value as JsonValue;
use tempfile::TempDir;
use tokio::sync::watch;

const ADMIN_TOKEN: &str = "cli-ha-e2e-admin-secret-token";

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
    auto_failover: bool,
) -> HaCoordinatorConfig {
    let mut cfg = HaCoordinatorConfig::new(cluster_id, test_node(node_id), data_dir, initial_role);
    cfg.replication_secret = "cli-ha-repl-secret".to_string();
    cfg.sync_mode = HaSyncMode::S3WalFallback;
    cfg.sync_standbys = sync_standbys;
    cfg.lease_ttl = Duration::from_secs(6);
    cfg.lease_renew_interval = Duration::from_secs(1);
    cfg.lease_safety_margin = Duration::from_millis(1_000);
    cfg.poll_interval = Duration::from_millis(40);
    cfg.ack_timeout = Duration::from_secs(2);
    cfg.wal_fallback_prefix = "cli-ha-test".to_string();
    cfg.auto_failover = auto_failover;
    cfg
}

async fn run_cli(args: &[&str], envs: &[(&str, &str)]) -> Output {
    let args: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
    let envs: Vec<(String, String)> = envs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    tokio::task::spawn_blocking(move || {
        let mut cmd = Command::new(BIN);
        cmd.env_remove("KVIST_ADMIN_TOKEN")
            .env_remove("KVIST_HA_URL")
            .env_remove("KVIST_URL");
        for (k, v) in envs {
            cmd.env(k, v);
        }
        cmd.args(args).output().expect("spawn kvistdb binary")
    })
    .await
    .expect("join cli task")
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
async fn ha_cli_status_step_down_and_promote_zero_rpo() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> =
        Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "cli-ha-e2e"));

    let primary = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-cli-e2e",
                "node-a",
                &dir_a,
                HaInitialRole::Primary,
                vec!["node-b".into()],
                false,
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
                "cluster-cli-e2e",
                "node-b",
                &dir_b,
                HaInitialRole::Standby,
                vec!["node-a".into()],
                // Keep manual promotion explicit so `kvistdb ha promote` drives term 2.
                false,
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );

    // Commit real rows on primary and wait for synchronous standby catch-up.
    exec_durable(
        &primary,
        "CREATE TABLE ledger (id INT PRIMARY KEY, amount INT);",
    )
    .await;
    let mut last_lsn = 0;
    for i in 1..=5 {
        last_lsn = exec_durable(
            &primary,
            &format!("INSERT INTO ledger VALUES ({i}, {});", i * 10),
        )
        .await;
    }
    wait_status(&standby, Duration::from_secs(5), |s| {
        s.role == HaRole::Standby && s.local_lsn >= last_lsn
    })
    .await;

    // Bind HaHttpServer on both nodes with KVIST_ADMIN_TOKEN configured.
    let http_a = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::clone(&primary)),
        Some(ADMIN_TOKEN.into()),
    )
    .await
    .unwrap();
    let url_a = format!("http://{}", http_a.local_addr().unwrap());

    let http_b = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::clone(&standby)),
        Some(ADMIN_TOKEN.into()),
    )
    .await
    .unwrap();
    let url_b = format!("http://{}", http_b.local_addr().unwrap());

    let (stop_tx, stop_rx) = watch::channel(false);
    let task_a = tokio::spawn(http_a.serve(stop_rx.clone()));
    let task_b = tokio::spawn(http_b.serve(stop_rx));

    // 1. `kvistdb ha status` human-readable & `--json` on primary and standby.
    let out = run_cli(&["ha", "status", "--url", &url_a], &[]).await;
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        out.status.success(),
        "primary status failed: stdout={stdout:?} stderr={stderr:?}"
    );
    for needle in [
        "role:",
        "primary",
        "term:",
        "primary_id:",
        "node-a",
        "primary_pg_addr:",
        "primary_repl_addr:",
        "local_lsn:",
        "standby_caught_up_lsn:",
        "s3_wal_durable_lsn:",
        "degraded_s3_wal:",
        "lease_remaining_ms:",
        "last_error:",
    ] {
        assert!(stdout.contains(needle), "missing {needle:?} in:\n{stdout}");
    }

    let out = run_cli(&["ha", "status", "--url", &url_a, "--json"], &[]).await;
    assert!(out.status.success());
    let primary_json: JsonValue = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(primary_json["role"], "primary");
    assert_eq!(primary_json["term"], 1);
    assert_eq!(primary_json["primary_id"], "node-a");
    assert!(primary_json["local_lsn"].as_u64().unwrap() >= last_lsn);
    assert!(primary_json["lease_remaining_ms"].as_u64().unwrap() > 0);

    // Standby status via KVIST_HA_URL env fallback.
    let out = run_cli(&["ha", "status", "--json"], &[("KVIST_HA_URL", &url_b)]).await;
    assert!(out.status.success());
    let standby_json: JsonValue = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(standby_json["role"], "standby");
    assert_eq!(standby_json["term"], 1);
    assert_eq!(standby_json["primary_id"], "node-a");

    // 2a. `kvistdb ha promote` before step-down fails cleanly with 409 (active lease).
    let out = run_cli(
        &["ha", "promote", "--url", &url_b],
        &[("KVIST_ADMIN_TOKEN", ADMIN_TOKEN)],
    )
    .await;
    assert!(
        !out.status.success(),
        "promote without --force should fail while primary lease is active"
    );
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("409") && stderr.contains("lease"),
        "expected 409 active-lease diagnostic, got: {stderr:?}"
    );
    assert!(
        !stderr.contains(ADMIN_TOKEN),
        "error output must never leak admin token: {stderr:?}"
    );

    // 2b. `kvistdb ha step-down` without token fails cleanly (non-zero, mentions auth/401).
    let out = run_cli(&["ha", "step-down", "--url", &url_a], &[]).await;
    assert!(
        !out.status.success(),
        "step-down without token must fail cleanly"
    );
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        stderr.contains("401") || stderr.contains("Unauthorized") || stderr.contains("403"),
        "expected auth failure diagnostic, got: {stderr:?}"
    );

    // 2c. `kvistdb ha step-down` with KVIST_ADMIN_TOKEN succeeds and hands off cleanly.
    let out = run_cli(
        &["ha", "step-down", "--url", &url_a, "--timeout", "10"],
        &[("KVIST_ADMIN_TOKEN", ADMIN_TOKEN)],
    )
    .await;
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        out.status.success(),
        "step-down with token failed: stdout={stdout:?} stderr={stderr:?}"
    );
    assert!(
        stdout.contains("Stepped down node-a") && stdout.contains("handed_off_lsn:"),
        "unexpected step-down output:\n{stdout}"
    );
    assert!(!stdout.contains(ADMIN_TOKEN));

    // 3. `kvistdb ha promote` on standby promotes to term 2 (RPO = 0).
    let out = run_cli(
        &["ha", "promote", "--url", &url_b, "--json"],
        &[("KVIST_ADMIN_TOKEN", ADMIN_TOKEN)],
    )
    .await;
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        out.status.success(),
        "promote failed: stdout={stdout:?} stderr={stderr:?}"
    );
    let promo_json: JsonValue = serde_json::from_str(stdout.trim()).unwrap();
    assert_eq!(promo_json["ok"], true);
    assert_eq!(promo_json["term"], 2);
    assert_eq!(promo_json["status"]["role"], "primary");

    // Confirm via `kvistdb ha status --json` on node-b: role == "primary", term == 2.
    let out = run_cli(&["ha", "status", "--url", &url_b, "--json"], &[]).await;
    assert!(out.status.success());
    let after_json: JsonValue = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(after_json["role"], "primary");
    assert_eq!(after_json["term"], 2);
    assert_eq!(after_json["primary_id"], "node-b");

    // Verify RPO = 0: all 5 rows committed on node-a are present on promoted node-b, and writes work.
    let store_b = standby.store().expect("promoted primary store");
    let mut sess_b = Session::new(store_b, "main");
    let res = sess_b
        .execute_sql("SELECT COUNT(*), SUM(amount) FROM ledger;")
        .unwrap();
    assert_eq!(res[0].rows[0], vec![Value::Int64(5), Value::Int64(150)]);
    sess_b
        .execute_sql("INSERT INTO ledger VALUES (6, 60);")
        .unwrap();

    let _ = stop_tx.send(true);
    let _ = task_a.await;
    let _ = task_b.await;
    let _ = primary.stop().await;
    let _ = standby.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ha_cli_reports_403_when_admin_token_disabled_and_supports_force_promote() {
    let dir = TempDir::new().unwrap();
    let dir_a = dir.path().join("node-a");
    let dir_b = dir.path().join("node-b");

    let obj: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new());
    let cfg_store: Arc<dyn ConfigStore> =
        Arc::new(S3CasConfigStore::new(Arc::clone(&obj), "cli-ha-force"));

    let primary = Arc::new(
        HaCoordinator::start(
            ha_config(
                "cluster-cli-force",
                "node-a",
                &dir_a,
                HaInitialRole::Primary,
                vec!["node-b".into()],
                false,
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
                "cluster-cli-force",
                "node-b",
                &dir_b,
                HaInitialRole::Standby,
                vec!["node-a".into()],
                false,
            ),
            Arc::clone(&cfg_store),
            Some(Arc::clone(&obj)),
        )
        .await
        .unwrap(),
    );

    exec_durable(&primary, "CREATE TABLE t (id INT PRIMARY KEY);").await;
    let last_lsn = exec_durable(&primary, "INSERT INTO t VALUES (42);").await;
    wait_status(&standby, Duration::from_secs(5), |s| {
        s.role == HaRole::Standby && s.local_lsn >= last_lsn
    })
    .await;

    // Server A has NO admin token configured -> mutating actions must fail closed with 403.
    let http_a = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::clone(&primary)),
        None,
    )
    .await
    .unwrap();
    let url_a = format!("http://{}", http_a.local_addr().unwrap());

    // Server B has admin token configured -> `--force` promotes even while primary lease is live.
    let http_b = HaHttpServer::bind(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::clone(&standby)),
        Some(ADMIN_TOKEN.into()),
    )
    .await
    .unwrap();
    let url_b = format!("http://{}", http_b.local_addr().unwrap());

    let (stop_tx, stop_rx) = watch::channel(false);
    let task_a = tokio::spawn(http_a.serve(stop_rx.clone()));
    let task_b = tokio::spawn(http_b.serve(stop_rx));

    // `step-down` on server with unset KVIST_ADMIN_TOKEN returns 403 Forbidden (JSON error with --json).
    let out = run_cli(&["ha", "step-down", "--url", &url_a, "--json"], &[]).await;
    assert!(!out.status.success());
    let stderr = String::from_utf8(out.stderr).unwrap();
    let err_json: JsonValue = serde_json::from_str(stderr.trim()).unwrap();
    let msg = err_json["error"].as_str().unwrap();
    assert!(
        msg.contains("403") && msg.contains("KVIST_ADMIN_TOKEN"),
        "expected 403 JSON error, got: {msg:?}"
    );

    // `promote --force --token ...` succeeds immediately on standby, bumping term -> 2.
    let out = run_cli(
        &[
            "ha",
            "promote",
            "--url",
            &url_b,
            "--token",
            ADMIN_TOKEN,
            "--force",
        ],
        &[],
    )
    .await;
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(
        out.status.success(),
        "force promote failed: stdout={stdout:?} stderr={stderr:?}"
    );
    assert!(
        stdout.contains("Promoted node-b to primary (term: 2)"),
        "unexpected promote output:\n{stdout}"
    );

    let _ = stop_tx.send(true);
    let _ = task_a.await;
    let _ = task_b.await;
    let _ = primary.stop().await;
    let _ = standby.stop().await;
}
