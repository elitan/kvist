//! End-to-end integration tests for KvistDB CoW Backups and Zero-Replay Continuous PITR:
//! 1. Deduplicated CoW page vault backups + SHA-256 checksum verification + retention/pinning
//! 2. Zero-replay Commit-DAG Continuous PITR to an exact UTC timestamp (between T1 and T3!)
//! 3. Safe non-destructive recovery ("branch to point in time") AND in-place restore
//!    with automatic `pre_restore` safety snapshot!

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use kvist_db::KvistDbManager;
use kvist_proxy::BranchRouteTable;
use northstack::Realtime;
use northstack::testing::Client;
use serde_json::json;

use server::db::BackupPolicy;
use server::features::backups::RunHistoryMaintenance;
use server::features::backups::types::{
    BackupStatusOutput, CreateBackupOutput, ListBackupsOutput, PitrRetentionTier, RecoveryOutput,
};
use server::features::explorer::types::RunSqlOutput;
use server::features::projects::types::CreateProjectOutput;
use server::features::snapshots::types::ListSnapshotsOutput;
use server::{AppState, KvistRuntimeConfig, MIGRATOR};

#[tokio::test]
async fn continuous_pitr_and_long_term_backup_recovery_e2e() {
    let db = northstack::testing::db(&MIGRATOR).await;
    let tmp = tempfile::tempdir().unwrap();
    let kvistdb = Arc::new(KvistDbManager::new(tmp.path()).unwrap());
    let routes = Arc::new(BranchRouteTable::new());
    let realtime = Realtime::new().allow_anonymous();
    let state = AppState::new(
        db.pool(),
        Arc::clone(&kvistdb),
        routes,
        realtime.clone(),
        KvistRuntimeConfig::default(),
    );
    let router =
        server::build_with_realtime(realtime).router(state, db.pool(), Duration::from_secs(30));
    let client = Client::new(router);

    // 1. Create project
    let proj: CreateProjectOutput = client
        .call("projects.create", &json!({ "name": "Vault DB" }))
        .await
        .unwrap();

    // Verify policy update (168h PITR, 730d retention)
    let policy: BackupPolicy = client
        .call(
            "backups.updatePolicy",
            &json!({
                "projectId": proj.project.id,
                "pitrRetentionHours": 168,
                "backupRetentionDays": 730,
                "scheduleIntervalHours": 24,
                "snapshotIntervalMinutes": 15
            }),
        )
        .await
        .unwrap();
    assert_eq!(policy.pitr_retention_hours, 168);
    assert_eq!(policy.backup_retention_days, 730);

    // 2. Seed T1 data and take a CoW page backup!
    let _: RunSqlOutput = client
        .call(
            "explorer.runSql",
            &json!({
                "branchId": proj.root_branch.id,
                "sql": "CREATE TABLE ledger (id INT PRIMARY KEY, label TEXT); INSERT INTO ledger VALUES (1, 't1-initial');",
                "confirmProtectedWrite": true
            }),
        )
        .await
        .unwrap();

    let backup_t1: CreateBackupOutput = client
        .call(
            "backups.create",
            &json!({
                "projectId": proj.project.id,
                "name": "before-upgrade",
                "pinned": true
            }),
        )
        .await
        .unwrap();
    assert!(backup_t1.backup.compressed_bytes > 0);
    assert!(backup_t1.backup.pinned);

    tokio::time::sleep(Duration::from_millis(50)).await;

    // 3. Write T2 data AFTER the backup
    let _: RunSqlOutput = client
        .call(
            "explorer.runSql",
            &json!({
                "branchId": proj.root_branch.id,
                "sql": "INSERT INTO ledger VALUES (2, 't2-after-backup');",
                "confirmProtectedWrite": true
            }),
        )
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    let t2_target = Utc::now();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 4. Simulate accidental disaster at T3!
    let _: RunSqlOutput = client
        .call(
            "explorer.runSql",
            &json!({
                "branchId": proj.root_branch.id,
                "sql": "DELETE FROM ledger;",
                "confirmProtectedWrite": true
            }),
        )
        .await
        .unwrap();

    let zero: RunSqlOutput = client
        .call(
            "explorer.runSql",
            &json!({
                "branchId": proj.root_branch.id,
                "sql": "SELECT count(*) FROM ledger;"
            }),
        )
        .await
        .unwrap();
    assert_eq!(zero.result.rows[0][0].as_deref(), Some("0"));

    // 5. Zero-replay PITR recovery to `t2_target` as a safe NEW branch!
    let pitr_rec: RecoveryOutput = client
        .call(
            "backups.recoverPitr",
            &json!({
                "projectId": proj.project.id,
                "targetTime": t2_target,
                "mode": "new_branch",
                "newBranchName": "pitr-recovered-t2"
            }),
        )
        .await
        .unwrap();

    // Verify recovered branch has EXACTLY T1 + T2 rows (BEFORE T3 DELETE!)
    let t2_check: RunSqlOutput = client
        .call(
            "explorer.runSql",
            &json!({
                "branchId": pitr_rec.branch.branch.id,
                "sql": "SELECT id, label FROM ledger ORDER BY id;"
            }),
        )
        .await
        .unwrap();
    assert_eq!(t2_check.result.rows.len(), 2);
    assert_eq!(t2_check.result.rows[0][1].as_deref(), Some("t1-initial"));
    assert_eq!(
        t2_check.result.rows[1][1].as_deref(),
        Some("t2-after-backup")
    );

    // 6. Backup recovery from `backup_t1` -> new branch (only T1 row!)
    let archive_rec: RecoveryOutput = client
        .call(
            "backups.recoverFromBackup",
            &json!({
                "backupId": backup_t1.backup.id,
                "mode": "new_branch",
                "newBranchName": "archive-t1"
            }),
        )
        .await
        .unwrap();
    let t1_check: RunSqlOutput = client
        .call(
            "explorer.runSql",
            &json!({
                "branchId": archive_rec.branch.branch.id,
                "sql": "SELECT count(*) FROM ledger;"
            }),
        )
        .await
        .unwrap();
    assert_eq!(t1_check.result.rows[0][0].as_deref(), Some("1"));

    // 7. In-place PITR restore on protected `main` is blocked until explicitly unprotected
    let blocked: Result<RecoveryOutput, _> = client
        .call(
            "backups.recoverPitr",
            &json!({
                "projectId": proj.project.id,
                "targetTime": t2_target,
                "mode": "restore_in_place",
                "targetBranchId": proj.root_branch.id
            }),
        )
        .await;
    assert!(
        blocked.is_err(),
        "protected root branch must block in-place restore"
    );

    let _: serde_json::Value = client
        .call(
            "branches.setProtected",
            &json!({ "id": proj.root_branch.id, "protected": false }),
        )
        .await
        .unwrap();

    // Unprotected `main` restores in-place -> creates automatic `pre-restore-*` safety snapshot + restores 2 rows!
    let in_place: RecoveryOutput = client
        .call(
            "backups.recoverPitr",
            &json!({
                "projectId": proj.project.id,
                "targetTime": t2_target,
                "mode": "restore_in_place",
                "targetBranchId": proj.root_branch.id
            }),
        )
        .await
        .unwrap();
    assert!(in_place.safety_snapshot_name.is_some());

    let main_restored: RunSqlOutput = client
        .call(
            "explorer.runSql",
            &json!({
                "branchId": proj.root_branch.id,
                "sql": "SELECT count(*) FROM ledger;"
            }),
        )
        .await
        .unwrap();
    assert_eq!(main_restored.result.rows[0][0].as_deref(), Some("2"));

    let snaps: ListSnapshotsOutput = client
        .call(
            "snapshots.list",
            &json!({ "branchId": proj.root_branch.id }),
        )
        .await
        .unwrap();
    assert!(
        snaps
            .snapshots
            .iter()
            .any(|s| s.name.starts_with("pre-restore-"))
    );

    let status: BackupStatusOutput = client
        .call("backups.status", &json!({ "projectId": proj.project.id }))
        .await
        .unwrap();
    assert!(status.pitr_enabled);
    assert!(status.pitr_earliest_at.is_some());
    assert_eq!(status.history_retention.history_retention_secs, 168 * 3600);
    assert_eq!(
        status.history_retention.tiers,
        vec![
            PitrRetentionTier {
                max_age_secs: 300,
                interval_secs: 0,
            },
            PitrRetentionTier {
                max_age_secs: 24 * 3600,
                interval_secs: 60,
            },
            PitrRetentionTier {
                max_age_secs: 168 * 3600,
                interval_secs: 3600,
            },
        ]
    );
    assert!(status.history_retention.preserve_ddl);
    assert!(status.history_retention.preserve_snapshots);
    assert!(status.history_retention.retained_commits >= 4);
    assert!(status.history_retention.data_file_bytes > 0);
    assert_eq!(
        status.history_retention.history_floor_ms,
        status.pitr_earliest_at.map(|t| t.timestamp_millis() as u64)
    );

    let list: ListBackupsOutput = client
        .call("backups.list", &json!({ "projectId": proj.project.id }))
        .await
        .unwrap();
    assert_eq!(list.backups.len(), 1);

    kvistdb.shutdown_all().await;
}

#[tokio::test]
async fn pitr_status_reflects_configured_tiers_and_history_maintenance_cron() {
    let db = northstack::testing::db(&MIGRATOR).await;
    let tmp = tempfile::tempdir().unwrap();
    let kvistdb = Arc::new(KvistDbManager::new(tmp.path()).unwrap());
    let routes = Arc::new(BranchRouteTable::new());
    let realtime = Realtime::new().allow_anonymous();
    let state = AppState::new(
        db.pool(),
        Arc::clone(&kvistdb),
        routes,
        realtime.clone(),
        KvistRuntimeConfig::default(),
    );
    let app = server::build_with_realtime(realtime);
    let client = Client::new(app.router(state.clone(), db.pool(), Duration::from_secs(30)));

    let proj: CreateProjectOutput = client
        .call("projects.create", &json!({ "name": "Tiered PITR" }))
        .await
        .unwrap();

    // 1. Fresh project with 24h retention: 2 tiers (no 1h tier), honest earliest floor near now.
    let _: BackupPolicy = client
        .call(
            "backups.updatePolicy",
            &json!({
                "projectId": proj.project.id,
                "pitrRetentionHours": 24,
                "backupRetentionDays": 30,
                "scheduleIntervalHours": 24
            }),
        )
        .await
        .unwrap();

    let status_24h: BackupStatusOutput = client
        .call("backups.status", &json!({ "projectId": proj.project.id }))
        .await
        .unwrap();
    assert_eq!(
        status_24h.history_retention.history_retention_secs,
        24 * 3600
    );
    assert_eq!(
        status_24h.history_retention.tiers,
        vec![
            PitrRetentionTier {
                max_age_secs: 300,
                interval_secs: 0,
            },
            PitrRetentionTier {
                max_age_secs: 24 * 3600,
                interval_secs: 60,
            },
        ]
    );
    let floor_ms = status_24h
        .history_retention
        .history_floor_ms
        .expect("fresh project must expose earliest reachable commit timestamp");
    let now_ms = Utc::now().timestamp_millis() as u64;
    assert!(
        now_ms.saturating_sub(floor_ms) < 60_000,
        "fresh project floor should be near creation time, not 24h ago (delta={}ms)",
        now_ms.saturating_sub(floor_ms)
    );
    let commits_before = status_24h.history_retention.retained_commits;
    assert!(commits_before >= 1);

    // Writing a commit increases retained_commits immediately.
    let _: RunSqlOutput = client
        .call(
            "explorer.runSql",
            &json!({
                "branchId": proj.root_branch.id,
                "sql": "CREATE TABLE items (id INT PRIMARY KEY); INSERT INTO items VALUES (1);",
                "confirmProtectedWrite": true
            }),
        )
        .await
        .unwrap();

    // 2. Switching to 30d updates the tier breakdown to 5m / 24h / 30d.
    let _: BackupPolicy = client
        .call(
            "backups.updatePolicy",
            &json!({
                "projectId": proj.project.id,
                "pitrRetentionHours": 720,
                "backupRetentionDays": 30,
                "scheduleIntervalHours": 24
            }),
        )
        .await
        .unwrap();

    let status_30d: BackupStatusOutput = client
        .call("backups.status", &json!({ "projectId": proj.project.id }))
        .await
        .unwrap();
    assert_eq!(
        status_30d.history_retention.tiers,
        vec![
            PitrRetentionTier {
                max_age_secs: 300,
                interval_secs: 0,
            },
            PitrRetentionTier {
                max_age_secs: 24 * 3600,
                interval_secs: 60,
            },
            PitrRetentionTier {
                max_age_secs: 720 * 3600,
                interval_secs: 3600,
            },
        ]
    );
    assert!(status_30d.history_retention.retained_commits > commits_before);
    assert!(status_30d.history_retention.data_file_bytes > 0);

    // 3. Firing the dedicated `backups.maintain_history` cron applies the tiered policy to the
    //    live store WITHOUT taking a scheduled backup (even though daily backups are due).
    app.cron_ref()
        .fire(&db.pool(), "backups.maintain_history", Utc::now())
        .await
        .unwrap();
    app.jobs_ref()
        .run_pending(&db.pool(), state.clone())
        .await
        .unwrap();

    let store_stats = kvistdb.store_stats(&proj.project.id.to_string()).unwrap();
    assert_eq!(
        store_stats.history_policy,
        kvist_db::HistoryPolicy::Tiered(kvist_db::TieredRetention::for_window(
            Duration::from_secs(720 * 3600)
        ))
    );
    let backups: ListBackupsOutput = client
        .call("backups.list", &json!({ "projectId": proj.project.id }))
        .await
        .unwrap();
    assert!(
        backups.backups.is_empty(),
        "history maintenance cron must not trigger scheduled backups"
    );

    // 4. Disabling PITR (0h) clears tiers and pitr_earliest_at while still reporting live stats.
    let _: BackupPolicy = client
        .call(
            "backups.updatePolicy",
            &json!({
                "projectId": proj.project.id,
                "pitrRetentionHours": 0,
                "backupRetentionDays": 30,
                "scheduleIntervalHours": 0
            }),
        )
        .await
        .unwrap();

    let status_off: BackupStatusOutput = client
        .call("backups.status", &json!({ "projectId": proj.project.id }))
        .await
        .unwrap();
    assert!(!status_off.pitr_enabled);
    assert!(status_off.pitr_earliest_at.is_none());
    assert_eq!(status_off.history_retention.history_retention_secs, 0);
    assert!(status_off.history_retention.tiers.is_empty());
    assert!(status_off.history_retention.retained_commits > commits_before);
    assert!(status_off.history_retention.history_floor_ms.is_some());

    // 5. Graceful shutdown: once `stop_long_work` is set, `RunHistoryMaintenance` exits cleanly
    //    without changing the store's active policy.
    kvistdb.stop_long_work();
    northstack::enqueue(&db.pool(), &RunHistoryMaintenance)
        .await
        .unwrap();
    app.jobs_ref().run_pending(&db.pool(), state).await.unwrap();
    let stats_after_closing = kvistdb.store_stats(&proj.project.id.to_string()).unwrap();
    assert_eq!(
        stats_after_closing.history_policy,
        kvist_db::HistoryPolicy::Tiered(kvist_db::TieredRetention::for_window(
            Duration::from_secs(720 * 3600)
        )),
        "history maintenance must bail out immediately when server is shutting down"
    );

    kvistdb.shutdown_all().await;
}
