//! Old entries of the audit log and old branch events are deleted, and nothing else.

mod common;

use chrono::{DateTime, Duration, Utc};
use common::Server;
use serde_json::json;
use uuid::Uuid;

/// What the server does every hour.
async fn prune(srv: &Server) {
    let app = server::build();
    let cron = app.cron_ref();
    cron.fire(&srv.db, "system.prune_activity", Utc::now())
        .await
        .unwrap();
    app.jobs_ref()
        .run_pending(&srv.db, srv.state.clone())
        .await
        .unwrap();
    // A slot only fires once.
    sqlx::query("DELETE FROM northstack_jobs")
        .execute(&*srv.db)
        .await
        .unwrap();
}

async fn add(srv: &Server, project: Uuid, name: &str, count: i64, at: DateTime<Utc>) {
    for sql in [
        "INSERT INTO audit_logs (id, actor, action, target, project_id, created_at)
         WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < $1)
         SELECT randomblob(16), 'a', 'test.' || $3, 't', $2, $4 FROM s",
        "INSERT INTO branch_events (id, project_id, branch_slug, event_type, created_at)
         WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < $1)
         SELECT randomblob(16), $2, $3, 'reset', $4 FROM s",
    ] {
        sqlx::query(sql)
            .bind(count)
            .bind(project)
            .bind(name)
            .bind(at)
            .execute(&*srv.db)
            .await
            .unwrap();
    }
}

/// How many audit log entries and events there are with this name.
async fn left(srv: &Server, project: Uuid, name: &str) -> (i64, i64) {
    let input = json!({ "projectId": project, "action": format!("test.{name}") });
    let logs = srv.call("system.auditLogs", input).await;
    let input = json!({ "projectId": project, "types": ["reset"], "search": name });
    let events = srv.call("branches.events", input).await;
    let total = |out: serde_json::Value| out["total"].as_i64().unwrap();
    (total(logs), total(events))
}

#[tokio::test]
async fn only_old_activity_is_deleted() {
    let mut srv = Server::start_with(|c| c.activity_retention_days = 30).await;
    let project = srv.project("Alpha").await.project_id;
    let now = Utc::now();
    // More than one batch.
    add(&srv, project, "ancient", 1_234, now - Duration::days(400)).await;
    let limit = now - Duration::days(30);
    add(&srv, project, "over", 3, limit - Duration::minutes(1)).await;
    add(&srv, project, "under", 3, limit + Duration::minutes(10)).await;

    // Off, and too long for any calendar.
    for days in [0, -1, i64::MAX] {
        srv.state.config.activity_retention_days = days;
        prune(&srv).await;
        let ancient = left(&srv, project, "ancient").await;
        assert_eq!(ancient, (1_234, 1_234), "{days} days");
    }

    srv.state.config.activity_retention_days = 30;
    prune(&srv).await;
    assert_eq!(left(&srv, project, "ancient").await, (0, 0));
    assert_eq!(left(&srv, project, "over").await, (0, 0));
    assert_eq!(left(&srv, project, "under").await, (3, 3));
    // From when the project was created, just now.
    let input = json!({ "action": "projects.create" });
    assert_eq!(srv.call("system.auditLogs", input).await["total"], 1);
}
