//! End-to-end CLI & MCP tests for Day-2 branch workflows:
//! - `kvistdb branch diff <NAME> --sql` (3-way `merge_base` default, `--two-way`, `--json`)
//! - `kvistdb branch reset <NAME> [--from <BRANCH>] -- <COMMAND> [ARGS...]`
//! - `kvistdb mcp` `branch_diff` with `sql: true`

mod common;

use std::io::Write;
use std::path::Path;
use std::process::{Command, Output, Stdio};

use common::{BIN, Server, connect};
use serde_json::{Value, json};

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn cli(dir: &Path, args: &[&str]) -> Output {
    Command::new(BIN)
        .args(["branch", "--data-dir"])
        .arg(dir)
        .args(args)
        .output()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_branch_diff_sql_three_way_and_two_way_and_mcp() {
    let srv = Server::start("day2-diff-sql", &[]);
    let main_url = srv.branch(&["url", "main"]);
    let main = connect(&main_url).await.unwrap();

    // v1 baseline
    main.batch_execute(
        "CREATE TABLE users (id SERIAL PRIMARY KEY, email TEXT NOT NULL UNIQUE);
         INSERT INTO users (email) VALUES ('ada@kvist.dev');",
    )
    .await
    .unwrap();

    // Fork `feature` from v1
    let feat_url = srv.branch(&["create", "feature"]);

    // `main` drifts ahead with new migrations
    main.batch_execute(
        "CREATE TABLE audit_logs (id SERIAL PRIMARY KEY, event TEXT NOT NULL);
         ALTER TABLE users ADD COLUMN phone TEXT;
         CREATE INDEX idx_users_phone ON users (phone);",
    )
    .await
    .unwrap();

    // `feature` adds its own schema objects
    let feat = connect(&feat_url).await.unwrap();
    feat.batch_execute(
        "CREATE TYPE plan AS ENUM ('free', 'pro');
         ALTER TABLE users ADD COLUMN plan plan NOT NULL DEFAULT 'free';
         CREATE TABLE invoices (
             id SERIAL PRIMARY KEY,
             user_id INT NOT NULL REFERENCES users (id),
             amount INT NOT NULL CHECK (amount >= 0)
         );
         CREATE INDEX idx_invoices_user ON invoices (user_id);
         CREATE VIEW user_invoices AS SELECT i.id, u.email, i.amount FROM invoices i JOIN users u ON u.id = i.user_id;",
    )
    .await
    .unwrap();

    // 1. Plain text `--sql`: pure executable DDL on stdout, ZERO drops of main's objects!
    let out = cli(&srv.dir, &["diff", "feature", "--sql"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let sql = String::from_utf8(out.stdout).unwrap();
    assert!(
        sql.contains("CREATE TYPE plan AS ENUM ('free', 'pro');"),
        "{sql}"
    );
    assert!(sql.contains("CREATE TABLE invoices"), "{sql}");
    assert!(
        sql.contains("CREATE OR REPLACE VIEW user_invoices"),
        "{sql}"
    );
    assert!(
        !sql.contains("audit_logs"),
        "must not drop main's table:\n{sql}"
    );
    assert!(
        !sql.contains("phone"),
        "must not drop main's column:\n{sql}"
    );
    assert!(
        !sql.contains("idx_users_phone"),
        "must not drop main's index:\n{sql}"
    );

    // Apply the exact CLI stdout SQL onto a fresh fork of today's drifted `main`!
    let rebased_url = srv.branch(&["create", "rebased"]);
    let rebased = connect(&rebased_url).await.unwrap();
    rebased
        .batch_execute(&sql)
        .await
        .unwrap_or_else(|e| panic!("generated CLI SQL failed on latest main:\n{sql}\nerr: {e}"));
    // Both main's audit_logs/phone and feature's invoices/plan work together!
    rebased
        .batch_execute(
            "INSERT INTO audit_logs (event) VALUES ('migrated');
             UPDATE users SET phone = '555-0199', plan = 'pro' WHERE id = 1;
             INSERT INTO invoices (user_id, amount) VALUES (1, 42);",
        )
        .await
        .unwrap();
    let row = rebased
        .query_one("SELECT email, amount FROM user_invoices", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "ada@kvist.dev");
    assert_eq!(row.get::<_, i32>(1), 42);

    // 2. `--sql --json` returns structured JSON with `threeWay`, `statements`, and `sql`
    let out = cli(&srv.dir, &["diff", "feature", "--sql", "--json"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let payload: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(payload["branch"], "feature");
    assert_eq!(payload["base"], "main");
    assert_eq!(payload["threeWay"], true);
    assert_eq!(payload["identical"], false);
    assert!(payload["statements"].as_array().unwrap().len() >= 5);
    assert_eq!(payload["sql"].as_str().unwrap().trim(), sql.trim());

    // 3. `--sql --two-way --json` compares directly against main head (includes drops)
    let out = cli(
        &srv.dir,
        &["diff", "feature", "--sql", "--two-way", "--json"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let two_way: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(two_way["threeWay"], false);
    assert!(
        two_way["sql"]
            .as_str()
            .unwrap()
            .contains("DROP TABLE audit_logs;")
    );

    // 4. MCP `branch_diff` with `sql: true` returns runnable 3-way SQL within the 32 KB cap!
    let mut mcp = Command::new(BIN)
        .args(["mcp", "--data-dir"])
        .arg(&srv.dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = mcp.stdin.as_mut().unwrap();
        let req1 = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "branch_diff",
                "arguments": { "branch": "feature", "sql": true }
            }
        });
        let req2 = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "branch_diff",
                "arguments": { "branch": "feature", "two_way": true }
            }
        });
        writeln!(stdin, "{req1}").unwrap();
        writeln!(stdin, "{req2}").unwrap();
    }
    let mcp_out = mcp.wait_with_output().unwrap();
    assert!(mcp_out.status.success(), "{}", stderr(&mcp_out));
    let lines: Vec<Value> = String::from_utf8(mcp_out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["result"]["isError"], false);
    let sc = &lines[0]["result"]["structuredContent"];
    assert_eq!(sc["threeWay"], true);
    assert!(
        sc["sql"]
            .as_str()
            .unwrap()
            .contains("CREATE TABLE invoices")
    );
    assert!(!sc["sql"].as_str().unwrap().contains("audit_logs"));
    assert!(lines[0].to_string().len() < 32 * 1024);
    // `two_way: true` without `sql: true` is rejected cleanly.
    assert_eq!(lines[1]["result"]["isError"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_branch_reset_exec_rebases_runs_command_and_refuses_protected() {
    let srv = Server::start("day2-reset-exec", &[]);
    let main_url = srv.branch(&["url", "main"]);
    let main = connect(&main_url).await.unwrap();

    main.batch_execute(
        "CREATE TABLE items (id INT PRIMARY KEY, v TEXT);
         INSERT INTO items VALUES (1, 'v1');",
    )
    .await
    .unwrap();

    // Fork `feature`, diverge both `main` and `feature`
    let feat_url = srv.branch(&["create", "feature"]);
    let feat = connect(&feat_url).await.unwrap();
    feat.batch_execute("INSERT INTO items VALUES (99, 'stale-feature-row');")
        .await
        .unwrap();
    main.batch_execute(
        "CREATE TABLE main_v2 (id INT PRIMARY KEY);
         INSERT INTO items VALUES (2, 'from-main-v2');",
    )
    .await
    .unwrap();

    // 1. `kvistdb branch reset feature -- <cmd>` resets `feature` to `main` in O(1),
    //    passes `DATABASE_URL` + `KVIST_BRANCH` + trailing args, and propagates exit code!
    let out = cli(
        &srv.dir,
        &[
            "reset",
            "feature",
            "--",
            "sh",
            "-c",
            "echo \"$KVIST_BRANCH|$1|$DATABASE_URL\"",
            "sh",
            "--json",
        ],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let printed = String::from_utf8(out.stdout).unwrap();
    let parts: Vec<&str> = printed.trim().split('|').collect();
    assert_eq!(parts[0], "feature");
    assert_eq!(parts[1], "--json");
    assert_eq!(parts[2], feat_url);

    // After reset, `feature` has `main`'s new `main_v2` table and row 2, and NOT stale row 99!
    let feat_after = connect(&feat_url).await.unwrap();
    let ids: Vec<i32> = feat_after
        .query("SELECT id FROM items ORDER BY id", &[])
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(ids, vec![1, 2]);
    feat_after
        .batch_execute("INSERT INTO main_v2 VALUES (1);")
        .await
        .unwrap();

    // 2. Exit code propagation (custom non-zero code + 127 for missing executable)
    let out = cli(&srv.dir, &["reset", "feature", "--", "sh", "-c", "exit 7"]);
    assert_eq!(out.status.code(), Some(7));
    let out = cli(&srv.dir, &["reset", "feature", "--", "/nonexistent/binary"]);
    assert_eq!(out.status.code(), Some(127));

    // 3. `--json` redirects child stdout to stderr, prints JSON report, and omits password URL!
    let out = cli(
        &srv.dir,
        &[
            "reset",
            "feature",
            "--json",
            "--",
            "sh",
            "-c",
            "echo child-output; exit 4",
        ],
    );
    assert_eq!(out.status.code(), Some(4));
    assert!(stderr(&out).contains("child-output"));
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["branch"]["name"], "feature");
    assert_eq!(report["from"], "main");
    assert_eq!(report["reset"], true);
    assert_eq!(report["exitCode"], 4);
    assert!(
        report["branch"].get("url").is_none(),
        "password URL must not appear in JSON report: {report}"
    );

    // 4. Protected branch (`main`) MUST be refused when `-- <cmd>` is supplied!
    let out = cli(
        &srv.dir,
        &[
            "reset", "main", "--from", "feature", "--", "sh", "-c", "echo ran",
        ],
    );
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("protected"),
        "expected protected refusal, got: {}",
        stderr(&out)
    );
    assert!(out.stdout.is_empty(), "child must not have run");

    // 5. One-command rebase with `--from`: reset `feature` from a custom base and replay SQL!
    let dev_url = srv.branch(&["create", "dev"]);
    let dev = connect(&dev_url).await.unwrap();
    dev.batch_execute("INSERT INTO items VALUES (3, 'from-dev');")
        .await
        .unwrap();
    let replay_cmd = format!(
        "'{BIN}' import - --branch feature --data-dir '{}' <<'SQL'\n\
         CREATE TABLE replayed (id INT PRIMARY KEY);\n\
         INSERT INTO replayed VALUES (77);\n\
         SQL",
        srv.dir.display()
    );
    let out = cli(
        &srv.dir,
        &[
            "reset",
            "feature",
            "--from",
            "dev",
            "--",
            "sh",
            "-c",
            &replay_cmd,
        ],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let feat_replayed = connect(&feat_url).await.unwrap();
    let dev_count: i64 = feat_replayed
        .query_one("SELECT COUNT(*) FROM items", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(dev_count, 3);
    let replayed_id: i32 = feat_replayed
        .query_one("SELECT id FROM replayed", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(replayed_id, 77);
}
