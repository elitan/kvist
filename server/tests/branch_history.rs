//! The history of a branch over RPC: pages, groups, saved points and what is new.

mod common;

use chrono::{DateTime, Utc};
use common::{Server, Target};
use serde_json::{Value, json};

async fn sql(srv: &Server, branch: &Target, sql: &str) {
    let input = json!({ "branchId": branch.id, "sql": sql, "confirmProtectedWrite": true });
    srv.call("explorer.runSql", input).await;
}

/// `name` for a branch, with more fields from `input`.
async fn ask(srv: &Server, name: &str, branch: &Target, mut input: Value) -> Value {
    input["branchId"] = json!(branch.id);
    srv.call(name, input).await
}

fn ids(commits: &Value) -> Vec<i64> {
    let commits = commits.as_array().unwrap().iter();
    commits.map(|c| c["id"].as_i64().unwrap()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quiet_branch_keeps_its_own_history() {
    let srv = Server::start().await;
    let main = srv.project("Alpha").await;
    sql(&srv, &main, "CREATE TABLE t (id INT PRIMARY KEY)").await;
    let quiet = srv.branch(&main, "quiet").await;
    let before = ask(&srv, "branches.history", &quiet, json!({})).await;
    for id in 0..120 {
        sql(&srv, &main, &format!("INSERT INTO t VALUES ({id})")).await;
    }

    // What main does is not news for the other branch.
    let after = ask(&srv, "branches.history", &quiet, json!({})).await;
    assert_eq!(after, before);
    assert_eq!(after["commits"][0]["kind"], "schema");
    let top = &after["commits"][0]["id"];
    let head = ask(
        &srv,
        "branches.historyHead",
        &quiet,
        json!({ "sinceCommit": top }),
    )
    .await;
    assert_eq!((&head["commit"], &head["newer"]), (top, &json!(0)));
    let head = ask(
        &srv,
        "branches.historyHead",
        &main,
        json!({ "sinceCommit": top }),
    )
    .await;
    assert_eq!(head["newer"], 120);

    // All of main in pages, and in one.
    let all = ask(&srv, "branches.history", &main, json!({ "limit": 200 })).await;
    assert_eq!(all["next"], Value::Null);
    let mut paged = Vec::new();
    let mut input = json!({ "limit": 50 });
    loop {
        let page = ask(&srv, "branches.history", &main, input.clone()).await;
        paged.extend(ids(&page["commits"]));
        input["beforeCommit"] = page["next"].clone();
        if page["next"].is_null() {
            break;
        }
    }
    assert_eq!(paged, ids(&all["commits"]));
    assert!(paged.len() > 120);

    // A range of time has its start, but not its end.
    let (newer, older) = (&all["commits"][10], &all["commits"][60]);
    let input = json!({ "before": newer["at"], "since": older["at"], "limit": 200 });
    let range = ask(&srv, "branches.history", &main, input).await;
    // Not as text: a whole second has no fraction there, and `05Z` comes after `05.001Z`.
    let time = |c: &Value| -> DateTime<Utc> { c["at"].as_str().unwrap().parse().unwrap() };
    let expected: Vec<_> = (all["commits"].as_array().unwrap().iter())
        .filter(|c| (time(older)..time(newer)).contains(&time(c)))
        .cloned()
        .collect();
    assert_eq!(range["commits"], json!(expected));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn groups_name_snapshots_and_schema_changes() {
    let srv = Server::start().await;
    let main = srv.project("Alpha").await;
    sql(&srv, &main, "CREATE TABLE t (id INT PRIMARY KEY)").await;
    for id in 0..5 {
        sql(&srv, &main, &format!("INSERT INTO t VALUES ({id})")).await;
    }
    let input = json!({ "branchId": main.id, "name": "before cleanup" });
    srv.call("snapshots.create", input).await;
    sql(&srv, &main, "DELETE FROM t").await;

    let all = ask(&srv, "branches.history", &main, json!({ "limit": 200 })).await;
    let named = &all["commits"][1];
    assert_eq!(named["snapshots"], json!(["before cleanup"]));
    let only = ask(
        &srv,
        "branches.history",
        &main,
        json!({ "snapshotsOnly": true }),
    )
    .await;
    assert_eq!(only["commits"], json!([named]));

    for bucket in ["minute", "hour"] {
        let out = ask(
            &srv,
            "branches.historyGroups",
            &main,
            json!({ "bucket": bucket }),
        )
        .await;
        assert_eq!(out["next"], Value::Null);
        // The test can run across the end of a minute.
        let groups = out["groups"].as_array().unwrap();
        let count: i64 = groups.iter().map(|g| g["commits"].as_i64().unwrap()).sum();
        assert_eq!(count as usize, ids(&all["commits"]).len(), "{bucket}");
        assert_eq!(groups[0]["newest"], all["commits"][0]);
        let highlights: Vec<_> = (groups.iter())
            .flat_map(|g| g["highlights"].as_array().unwrap())
            .collect();
        assert_eq!(highlights[0], named, "{bucket}");
        assert_eq!(highlights[1]["kind"], "schema", "{bucket}");
    }

    // A branch shares the snapshots from before it was made. Later ones are not its own.
    let dev = srv.branch(&main, "dev").await;
    sql(&srv, &main, "INSERT INTO t VALUES (9)").await;
    let input = json!({ "branchId": main.id, "name": "later" });
    srv.call("snapshots.create", input).await;
    let only = ask(
        &srv,
        "branches.history",
        &dev,
        json!({ "snapshotsOnly": true }),
    )
    .await;
    assert_eq!(only["commits"], json!([named]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovery_point_is_what_recovery_gives() {
    let srv = Server::start().await;
    let main = srv.project("Alpha").await;
    sql(&srv, &main, "CREATE TABLE t (id INT PRIMARY KEY)").await;
    for id in 0..4 {
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        sql(&srv, &main, &format!("INSERT INTO t VALUES ({id})")).await;
    }
    let all = ask(&srv, "branches.history", &main, json!({})).await;
    let commits = all["commits"].as_array().unwrap();

    // Between two commits, the older one is the nearest.
    let time = |n: usize| -> DateTime<Utc> { commits[n]["at"].as_str().unwrap().parse().unwrap() };
    let at = time(1) - chrono::Duration::milliseconds(1);
    let out = ask(&srv, "branches.recoveryPoint", &main, json!({ "at": at })).await;
    assert_eq!(out["point"], commits[2]);
    assert_eq!(out["latestAt"], commits[0]["at"]);
    let earliest = &out["earliestAt"];
    assert_eq!(earliest, &commits.last().unwrap()["at"]);

    let input = json!({
        "projectId": main.project_id, "targetTime": at,
        "mode": "new_branch", "newBranchName": "past",
    });
    let recovered = srv.call("backups.recoverPitr", input).await;
    let past = &recovered["branch"]["branch"]["id"];
    let head = srv.call("branches.historyHead", json!({ "branchId": past }));
    let rows = json!({ "branchId": past, "sql": "SELECT count(*) FROM t" });
    let rows = srv.call("explorer.runSql", rows).await;
    assert_eq!(rows["result"]["rows"][0][0], "2");
    assert!(head.await["commit"].as_i64() >= commits[2]["id"].as_i64());

    // The page for backups shows the same limit.
    let input = json!({ "projectId": main.project_id });
    let status = srv.call("backups.status", input).await;
    assert_eq!(&status["pitrEarliestAt"], earliest);

    // Nothing is that old, and what is in the future is the latest.
    let old = json!({ "at": "2001-01-01T00:00:00Z" });
    let out = ask(&srv, "branches.recoveryPoint", &main, old).await;
    assert_eq!(
        (&out["point"], &out["earliestAt"]),
        (&Value::Null, earliest)
    );
    let later = json!({ "at": "2101-01-01T00:00:00Z" });
    let out = ask(&srv, "branches.recoveryPoint", &main, later).await;
    assert_eq!(out["point"], commits[0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wrong_questions_get_an_error() {
    let srv = Server::start().await;
    let main = srv.project("Alpha").await;
    let missing = Target {
        id: uuid::Uuid::now_v7(),
        ..main.clone()
    };
    for (name, input) in [
        ("branches.history", json!({})),
        ("branches.historyGroups", json!({ "bucket": "hour" })),
        ("branches.historyHead", json!({})),
        (
            "branches.recoveryPoint",
            json!({ "at": "2026-01-01T00:00:00Z" }),
        ),
    ] {
        let mut input = input;
        input["branchId"] = json!(missing.id);
        let e = srv.error(name, input).await;
        assert!(e.starts_with("NotFound"), "{name}: {e}");
    }
    let input = json!({ "branchId": main.id, "beforeCommit": -1 });
    let e = srv.error("branches.history", input).await;
    assert!(e.starts_with("BadRequest"), "{e}");
}
