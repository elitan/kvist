//! Verifies `-V` / `--version` on the `app` (`kvist`) binary and per-branch CoW delta + quota
//! reporting through `KvistDbManager`, RPC, and REST.

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use kvist_db::KvistDbManager;
use kvist_proxy::BranchRouteTable;
use northstack::Realtime;
use northstack::testing::Client;
use serde_json::{Value, json};
use server::{AppState, KvistRuntimeConfig, MIGRATOR};
use tower::ServiceExt;

#[test]
fn server_binary_version_flags_print_exact_version_and_exit_cleanly() {
    let expected = format!("kvist {}\n", env!("CARGO_PKG_VERSION"));
    for flag in ["-V", "--version"] {
        let out = Command::new(env!("CARGO_BIN_EXE_app"))
            .arg(flag)
            .output()
            .unwrap();
        assert!(out.status.success(), "{flag} failed: {:?}", out.status);
        assert_eq!(String::from_utf8(out.stdout).unwrap(), expected);
        assert!(
            out.stderr.is_empty(),
            "{flag} wrote to stderr: {:?}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[tokio::test]
async fn branch_apis_expose_live_cow_delta_and_active_quota_without_opening_cold_stores() {
    let db = northstack::testing::db(&MIGRATOR).await;
    let tmp = tempfile::tempdir().unwrap();
    let quota = 64 * 1024;
    let kvistdb = Arc::new(
        KvistDbManager::new(tmp.path())
            .unwrap()
            .with_max_branch_bytes(Some(quota)),
    );
    let routes = Arc::new(BranchRouteTable::new());
    let realtime = Realtime::new().allow_anonymous();
    let cfg = KvistRuntimeConfig {
        max_branch_bytes: Some(quota),
        ..KvistRuntimeConfig::default()
    };
    let state = AppState::new(
        db.pool(),
        Arc::clone(&kvistdb),
        Arc::clone(&routes),
        realtime.clone(),
        cfg,
    );
    let router =
        server::build_with_realtime(realtime).router(state, db.pool(), Duration::from_secs(30));
    let rpc = Client::new(router.clone());

    let project: Value = rpc
        .call("projects.create", &json!({ "name": "QuotaApp" }))
        .await
        .unwrap();
    let project_id = project["project"]["id"].as_str().unwrap().to_string();
    let created: Value = rpc
        .call(
            "branches.create",
            &json!({ "projectId": project_id, "name": "dev" }),
        )
        .await
        .unwrap();
    let dev_id = created["branch"]["branch"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // Fresh branch has 0 CoW delta bytes and reports the configured quota.
    assert_eq!(created["branch"]["cowDeltaBytes"], 0);
    assert_eq!(created["branch"]["maxBranchBytes"], quota);

    // Run a SQL write on `dev` so its CoW delta increases.
    let _: Value = rpc
        .call(
            "explorer.runSql",
            &json!({
                "branchId": dev_id,
                "sql": "CREATE TABLE items (id INT PRIMARY KEY, body TEXT); INSERT INTO items VALUES (1, repeat('x', 4096));"
            }),
        )
        .await
        .unwrap();

    let detail: Value = rpc
        .call("branches.get", &json!({ "id": dev_id }))
        .await
        .unwrap();
    let delta = detail["cowDeltaBytes"].as_u64().unwrap();
    assert!(delta > 0, "expected positive cowDeltaBytes after write");
    assert_eq!(detail["maxBranchBytes"], quota);

    // Overview and list agree with detail.
    let overview: Value = rpc.call("branches.overview", &Value::Null).await.unwrap();
    let overview_dev = overview["branches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["branch"]["id"] == dev_id.as_str())
        .unwrap();
    assert_eq!(overview_dev["cowDeltaBytes"], delta);
    assert_eq!(overview_dev["maxBranchBytes"], quota);

    let list: Value = rpc.call("branches.list", &json!({})).await.unwrap();
    let list_dev = list["branches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["branch"]["id"] == dev_id.as_str())
        .unwrap();
    assert_eq!(list_dev["cowDeltaBytes"], delta);
    assert_eq!(list_dev["maxBranchBytes"], quota);

    // REST API exposes the same fields.
    let key: Value = rpc
        .call("apiKeys.create", &json!({ "name": "test" }))
        .await
        .unwrap();
    let token = key["token"].as_str().unwrap();
    let req = Request::get("/api/v1/branches/dev")
        .header("authorization", format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    let resp = router.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["branch"]["cowDeltaBytes"], delta);
    assert_eq!(body["branch"]["maxBranchBytes"], quota);

    // Exceeding the quota over SQL fails cleanly with disk_full (53100).
    let over: Result<Value, _> = rpc
        .call(
            "explorer.runSql",
            &json!({
                "branchId": dev_id,
                "sql": "INSERT INTO items SELECT g, repeat('y', 1024) FROM generate_series(10, 200) AS g;"
            }),
        )
        .await;
    let err = over.unwrap_err().to_string();
    assert!(
        err.contains("exceeded storage quota"),
        "expected quota error, got: {err}"
    );

    // Cold project inserted directly into SQLite is NOT opened by `branches.overview`
    // and gracefully reports `cowDeltaBytes: null`.
    let cold_pid = uuid::Uuid::now_v7();
    let cold_bid = uuid::Uuid::now_v7();
    let now = chrono::Utc::now();
    sqlx::query(
        "INSERT INTO projects (id, slug, name, pg_version, default_database, warm_pool_enabled, auto_scale_to_zero, wal_level, created_at, updated_at)
         VALUES ($1, 'cold-proj', 'Cold', '17', 'postgres', false, false, 'replica', $2, $2)",
    )
    .bind(cold_pid)
    .bind(now)
    .execute(&db.pool())
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO branches (id, project_id, slug, name, is_root, slot_id, status, clone_strategy, logical_bytes, auto_scale_to_zero, last_active_at, created_at, updated_at, protected, durable, password_version)
         VALUES ($1, $2, 'main', 'main', true, 'slot', 'running', 'checkpoint_cow', 0, false, $3, $3, $3, true, true, 1)",
    )
    .bind(cold_bid)
    .bind(cold_pid)
    .bind(now)
    .execute(&db.pool())
    .await
    .unwrap();

    let overview_with_cold: Value = rpc.call("branches.overview", &Value::Null).await.unwrap();
    let cold_entry = overview_with_cold["branches"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["branch"]["id"] == cold_bid.to_string().as_str())
        .unwrap();
    assert_eq!(cold_entry["cowDeltaBytes"], Value::Null);
    assert_eq!(cold_entry["maxBranchBytes"], quota);
    assert!(
        !kvistdb.project_dir(&cold_pid.to_string()).exists(),
        "branches.overview must not open cold stores on disk"
    );

    kvistdb.shutdown_all().await;
}
