use chrono::{DateTime, Utc};
use kvist_db::OrphanGcReport;
use northstack::{Ctx, RpcError, RpcResult};
use uuid::Uuid;

use super::types::*;
use crate::AppState;
use crate::db::{Branch, BranchEvent};
use crate::errors::map_kvist_err;
use crate::ops::search_words;
use crate::security::{AuditScope, audit, has_any_users, require_auth, setup_first_admin};

/// Public query so the frontend knows whether to show first-run admin setup, `/login`, or the dashboard.
pub async fn auth_status(ctx: Ctx<AppState>, _input: ()) -> RpcResult<AuthStatusOutput> {
    let has_users = has_any_users(&ctx.state.db).await?;
    let user_email = ctx.user().map(|u| u.email.clone());
    Ok(AuthStatusOutput {
        auth_required: ctx.state.config.auth_required,
        has_users,
        allow_signup: ctx.state.config.allow_signup,
        signed_in: user_email.is_some(),
        user_email,
    })
}

/// Public one-time bootstrap to create the initial administrator account when zero users exist.
pub async fn setup_admin(
    ctx: Ctx<AppState>,
    input: SetupAdminInput,
) -> RpcResult<SetupAdminOutput> {
    let email = setup_first_admin(
        &ctx.state.db,
        &input.email,
        &input.password,
        input.name.as_deref(),
    )
    .await?;
    Ok(SetupAdminOutput { email })
}

pub async fn audit_logs(
    ctx: Ctx<AppState>,
    input: ListAuditLogsInput,
) -> RpcResult<ListAuditLogsOutput> {
    require_auth(&ctx).await?;
    let limit = input.limit.unwrap_or(50).clamp(1, 200);
    let offset = input.offset.unwrap_or(0).max(0);
    let action = input.action.filter(|a| !a.is_empty());
    let words = search_words(input.search.as_deref());
    // `branches.` is every action from there up to `branches/`, as `/` comes right after `.`.
    let group_end = action
        .as_deref()
        .and_then(|a| a.strip_suffix('.'))
        .map(|group| format!("{group}/"));
    // One query per scope, like for `branches.events`: only then does SQLite search an index.
    //
    // The page of a group has a scope of its own. With a `+`, SQLite goes through the entries by
    // time, instead of sorting all entries of the group for the newest few.
    macro_rules! page {
        ($scope:tt) => {
            page!($scope, $scope)
        };
        ($page_scope:tt, $scope:tt) => {{
            let logs = sqlx::query_as!(
                AuditLogView,
                r#"SELECT a.id AS "id!: Uuid", a.actor, a.action, a.target, a.detail,
                  a.project_id AS "project_id: Uuid", p.name AS "project_name?",
                  a.branch_id AS "branch_id: Uuid", b.slug AS "branch_slug?",
                  a.created_at AS "created_at!: DateTime<Utc>"
           FROM audit_logs a
           LEFT JOIN projects p ON p.id = a.project_id
           LEFT JOIN branches b ON b.id = a.branch_id
           WHERE "#
                    + $page_scope
                    + r#"
             AND NOT EXISTS (SELECT 1 FROM json_each($4) AS word
                             WHERE instr(lower(concat_ws(' ', a.actor, a.action, replace(a.action, '_', ' '),
                                                         a.target, a.detail)), word.value) = 0)
           ORDER BY a.created_at DESC, a.id DESC LIMIT $5 OFFSET $6"#,
                input.project_id,
                action,
                group_end,
                words,
                limit,
                offset
            )
            .fetch_all(&ctx.state.db)
            .await?;
            // Without a search, the index alone has the answer.
            let total = if words == "[]" {
                sqlx::query_scalar!(
                    r#"SELECT COUNT(*) AS "n!: i64" FROM audit_logs a WHERE "# + $scope,
                    input.project_id,
                    action,
                    group_end
                )
                .fetch_one(&ctx.state.db)
                .await?
            } else {
                sqlx::query_scalar!(
                    r#"SELECT COUNT(*) AS "n!: i64" FROM audit_logs a WHERE "#
                        + $scope
                        + r#"
             AND NOT EXISTS (SELECT 1 FROM json_each($4) AS word
                             WHERE instr(lower(concat_ws(' ', a.actor, a.action, replace(a.action, '_', ' '),
                                                         a.target, a.detail)), word.value) = 0)"#,
                    input.project_id,
                    action,
                    group_end,
                    words
                )
                .fetch_one(&ctx.state.db)
                .await?
            };
            (logs, total)
        }};
    }
    let (logs, total) = match (input.project_id, &action, &group_end) {
        (None, None, _) => page!("$1 IS NULL AND $2 IS NULL AND $3 IS NULL"),
        (None, Some(_), None) => page!("$1 IS NULL AND a.action = $2 AND $3 IS NULL"),
        (None, Some(_), Some(_)) => page!(
            "$1 IS NULL AND +a.action >= $2 AND +a.action < $3",
            "$1 IS NULL AND a.action >= $2 AND a.action < $3"
        ),
        (Some(_), None, _) => page!("a.project_id = $1 AND $2 IS NULL AND $3 IS NULL"),
        (Some(_), Some(_), None) => page!("a.project_id = $1 AND a.action = $2 AND $3 IS NULL"),
        (Some(_), Some(_), Some(_)) => page!(
            "a.project_id = $1 AND +a.action >= $2 AND +a.action < $3",
            "a.project_id = $1 AND a.action >= $2 AND a.action < $3"
        ),
    };
    Ok(ListAuditLogsOutput { logs, total })
}

/// What the audit log can be filtered by.
pub async fn audit_actions(
    ctx: Ctx<AppState>,
    input: AuditActionsInput,
) -> RpcResult<AuditActionsOutput> {
    require_auth(&ctx).await?;
    let db = &ctx.state.db;
    let actions =
        match input.project_id {
            Some(project_id) => sqlx::query_scalar!(
                r#"SELECT DISTINCT action FROM audit_logs WHERE project_id = $1 ORDER BY action"#,
                project_id
            )
            .fetch_all(db)
            .await?,
            None => {
                sqlx::query_scalar!(r#"SELECT DISTINCT action FROM audit_logs ORDER BY action"#)
                    .fetch_all(db)
                    .await?
            }
        };
    Ok(AuditActionsOutput { actions })
}

pub async fn gc_orphans(ctx: Ctx<AppState>, _input: ()) -> RpcResult<OrphanGcReport> {
    let actor = require_auth(&ctx).await?;
    let report = OrphanGcReport::default();
    audit(
        &ctx.state,
        AuditScope::default(),
        &actor,
        "system.gc_orphans",
        "storage",
        Some("KvistDB reclaims unused CoW pages automatically via epoch GC"),
    )
    .await;
    Ok(report)
}

pub async fn overview(ctx: Ctx<AppState>, _input: ()) -> RpcResult<SystemOverview> {
    require_auth(&ctx).await?;
    let project_count = sqlx::query_scalar!(r#"SELECT COUNT(*) AS "c!: i64" FROM projects"#)
        .fetch_one(&ctx.state.db)
        .await?;

    let branch_counts = sqlx::query!(
        r#"SELECT
             COUNT(*) AS "total!: i64",
             COALESCE(SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END), 0) AS "running!: i64",
             COALESCE(SUM(CASE WHEN status = 'frozen' THEN 1 ELSE 0 END), 0) AS "frozen!: i64",
             COALESCE(SUM(CASE WHEN status = 'stopped' THEN 1 ELSE 0 END), 0) AS "stopped!: i64",
             AVG(last_create_ms) AS "avg_create: f64",
             AVG(last_wake_ms) AS "avg_wake: f64"
           FROM branches"#
    )
    .fetch_one(&ctx.state.db)
    .await?;

    let snapshot_count = sqlx::query_scalar!(r#"SELECT COUNT(*) AS "c!: i64" FROM snapshots"#)
        .fetch_one(&ctx.state.db)
        .await?;

    let recent_events = sqlx::query_as!(
        BranchEvent,
        r#"SELECT * FROM branch_events ORDER BY created_at DESC LIMIT 20"#
    )
    .fetch_all(&ctx.state.db)
    .await?;

    let stats = ctx.state.routes.all_stats();
    let active_proxy_connections: u32 = stats.iter().map(|s| s.active_connections).sum();
    let total_proxy_connections: u64 = stats.iter().map(|s| s.total_connections).sum();

    let disk = ctx.state.kvistdb.host_disk_usage().ok();

    Ok(SystemOverview {
        pg_version: ctx.state.kvistdb.version_string().to_string(),
        storage_driver: ctx.state.kvistdb.driver_name().to_string(),
        is_cow: true,
        proxy_host: ctx.state.config.effective_proxy_public_host().to_string(),
        proxy_port: ctx.state.config.effective_proxy_public_port(),
        proxy_bind_host: ctx.state.config.proxy_host.clone(),
        proxy_bind_port: ctx.state.config.proxy_port,
        freeze_timeout_secs: 0,
        idle_timeout_secs: ctx.state.config.idle_timeout_secs,
        warm_pool_enabled: false,
        warm_standbys_ready: 0,
        project_count,
        branch_count: branch_counts.total,
        running_branches: branch_counts.running,
        frozen_branches: branch_counts.frozen,
        stopped_branches: branch_counts.stopped,
        snapshot_count,
        active_proxy_connections,
        total_proxy_connections,
        avg_branch_create_ms: branch_counts.avg_create,
        avg_wake_ms: branch_counts.avg_wake,
        recent_events,
        auth_required: ctx.state.config.auth_required,
        proxy_tls_enabled: ctx.state.config.proxy_tls_enabled(),
        postgres_password_required: ctx.state.kvistdb.auth_enabled(),
        alert_webhook_configured: ctx.state.config.alert_webhook_url.is_some(),
        s3_credentials_configured: ctx.state.config.s3_credentials_configured(),
        disk_available_bytes: disk.as_ref().map(|d| d.available_bytes),
        disk_total_bytes: disk.as_ref().map(|d| d.total_bytes),
        disk_used_percent: disk.as_ref().map(|d| d.used_percent),
    })
}

/// Run a live, isolated KvistDB CoW branching benchmark and clean up all temporary branches/snapshots.
pub async fn run_benchmark(
    ctx: Ctx<AppState>,
    input: RunBenchmarkInput,
) -> RpcResult<BenchmarkResult> {
    require_auth(&ctx).await?;
    let root = match input.project_id {
        Some(pid) => {
            sqlx::query_as!(
                Branch,
                r#"SELECT * FROM branches WHERE project_id = $1 AND is_root = true LIMIT 1"#,
                pid
            )
            .fetch_optional(&ctx.state.db)
            .await?
        }
        None => {
            sqlx::query_as!(
                Branch,
                r#"SELECT * FROM branches WHERE is_root = true ORDER BY created_at ASC LIMIT 1"#
            )
            .fetch_optional(&ctx.state.db)
            .await?
        }
    }
    .ok_or_else(|| RpcError::not_found("no root branch available to benchmark"))?;

    let vsteps = ctx
        .state
        .kvistdb
        .run_live_benchmark(&root.project_id.to_string())
        .await
        .map_err(map_kvist_err)?;
    let steps = vsteps
        .into_iter()
        .map(|s| BenchmarkStep {
            id: s.id,
            label: s.label,
            strategy: s.strategy,
            duration_ms: s.duration_ms,
            detail: s.detail,
        })
        .collect();
    Ok(BenchmarkResult {
        storage_driver: ctx.state.kvistdb.driver_name().to_string(),
        pg_version: ctx.state.kvistdb.version_string().to_string(),
        steps,
    })
}
