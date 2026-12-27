use std::time::Duration;

use chrono::{DateTime, Days, Utc};
use serde::{Deserialize, Serialize};

use crate::AppState;

/// How many rows one statement deletes. SQLite has one writer at a time, and the others wait for it.
const BATCH: i64 = 500;
/// The others get their turn between two batches.
const PAUSE: Duration = Duration::from_millis(20);
/// The rest waits for the next run, so that one never takes too long.
const MAX_BATCHES: usize = 2_000;

/// Deletes old entries of the audit log and old branch events.
#[derive(Debug, Serialize, Deserialize)]
pub struct PruneActivity;

impl northstack::Job for PruneActivity {
    const KIND: &'static str = "system.prune_activity";
}

pub async fn prune_activity(state: AppState, _job: PruneActivity) -> anyhow::Result<()> {
    let days = state.config.activity_retention_days;
    let Some(before) = u64::try_from(days)
        .ok()
        .filter(|days| *days > 0)
        .and_then(|days| Utc::now().checked_sub_days(Days::new(days)))
    else {
        return Ok(());
    };
    let mut pruned = [0; 2];
    for _ in 0..MAX_BATCHES {
        let deleted = [
            delete_audit_logs(&state, before).await?,
            delete_branch_events(&state, before).await?,
        ];
        pruned[0] += deleted[0];
        pruned[1] += deleted[1];
        if deleted.iter().all(|n| *n < BATCH as u64) {
            break;
        }
        tokio::time::sleep(PAUSE).await;
    }
    if pruned != [0; 2] {
        tracing::info!(
            audit_logs = pruned[0],
            branch_events = pruned[1],
            days,
            "deleted old activity"
        );
        state.realtime.invalidate_many([
            "system.auditLogs",
            "system.auditActions",
            "branches.events",
        ]);
    }
    Ok(())
}

async fn delete_audit_logs(state: &AppState, before: DateTime<Utc>) -> sqlx::Result<u64> {
    let done = sqlx::query!(
        r#"DELETE FROM audit_logs WHERE id IN (
             SELECT id FROM audit_logs WHERE created_at < $1 ORDER BY created_at LIMIT $2)"#,
        before,
        BATCH
    )
    .execute(&state.db)
    .await?;
    Ok(done.rows_affected())
}

async fn delete_branch_events(state: &AppState, before: DateTime<Utc>) -> sqlx::Result<u64> {
    let done = sqlx::query!(
        r#"DELETE FROM branch_events WHERE id IN (
             SELECT id FROM branch_events WHERE created_at < $1 ORDER BY created_at LIMIT $2)"#,
        before,
        BATCH
    )
    .execute(&state.db)
    .await?;
    Ok(done.rows_affected())
}
