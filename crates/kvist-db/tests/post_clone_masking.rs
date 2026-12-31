//! End-to-end integration tests for fail-closed post-clone data masking hooks (Issue #103).

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use kvist_db::KvistDb;
use kvist_db::admin::{
    AdminServer, BranchCommand, BranchEntry, BranchPasswords, MASK_STAGE_BRANCH_PREFIX,
    MAX_CLIENT_MASK_SQL_BYTES, MAX_POST_CLONE_SQL_BYTES, send_command,
};
use kvist_db::cli::{Backend, POST_CLONE_SQL_FILE_VAR, Remote};
use kvist_wire::{AuthMode, PgWireServer};
use tokio::net::TcpListener;
use tokio::sync::watch;

mod common;
use common::{BIN, Server, connect};

fn temp_file(name: &str, contents: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("kv-mask-{name}-{}.sql", std::process::id()));
    std::fs::write(&path, contents).unwrap();
    path
}

async fn seed_pii(client: &tokio_postgres::Client) {
    client
        .batch_execute(
            "CREATE TABLE users (
                id INT PRIMARY KEY,
                name TEXT NOT NULL,
                email TEXT NOT NULL,
                api_token TEXT NOT NULL
            );
            CREATE TABLE sessions (
                id INT PRIMARY KEY,
                user_id INT NOT NULL,
                secret TEXT NOT NULL
            );
            INSERT INTO users VALUES
                (1, 'Alice', 'alice@secret.corp', 'tok_live_alice'),
                (2, 'Bob', 'bob@secret.corp', 'tok_live_bob');
            INSERT INTO sessions VALUES
                (10, 1, 'sess_secret_1'),
                (20, 2, 'sess_secret_2');",
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_wide_post_clone_sql_masks_create_and_reset_and_blocks_as_of_bypass() {
    let mask_file = temp_file(
        "srv-wide",
        "UPDATE users SET email = 'user' || id::text || '@masked.example', api_token = 'redacted';\n\
         DELETE FROM sessions;",
    );
    let mask_arg = mask_file.to_str().unwrap();
    let srv = Server::start("mask-srv", &["--post-clone-sql-file", mask_arg]);

    let main_url = srv.branch(&["url", "main"]);
    let main = connect(&main_url).await.unwrap();
    seed_pii(&main).await;
    let main_commit: i64 = main
        .query_one("SELECT kvist_current_commit()", &[])
        .await
        .unwrap()
        .get(0);

    // 1. `branch create` runs mandatory masking before exposure; `main` is untouched.
    let dev_url = srv.branch(&["create", "dev"]);
    let dev = connect(&dev_url).await.unwrap();
    let emails: Vec<String> = dev
        .query("SELECT email FROM users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(emails, ["user1@masked.example", "user2@masked.example"]);
    let tokens: Vec<String> = dev
        .query("SELECT api_token FROM users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(tokens, ["redacted", "redacted"]);
    let sess_count: i64 = dev
        .query_one("SELECT COUNT(*) FROM sessions", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(sess_count, 0);

    // Source branch `main` is completely untouched.
    let main_emails: Vec<String> = main
        .query("SELECT email FROM users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(main_emails, ["alice@secret.corp", "bob@secret.corp"]);
    let main_sess: i64 = main
        .query_one("SELECT COUNT(*) FROM sessions", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(main_sess, 2);

    // A client on `dev` cannot bypass masking via `SET kvist.as_of_commit = <main_commit>`.
    let pin = format!("SET kvist.as_of_commit = {main_commit}");
    assert!(
        dev.batch_execute(&pin).await.is_err(),
        "masked branch must not allow time-travel back to unmasked main commit"
    );

    // 2. Add new PII on `main`, mutate `dev`, then `branch reset dev` -> must re-mask!
    main.batch_execute(
        "INSERT INTO users VALUES (3, 'Carol', 'carol@secret.corp', 'tok_live_carol');\n\
         INSERT INTO sessions VALUES (30, 3, 'sess_secret_3');",
    )
    .await
    .unwrap();
    dev.batch_execute("DELETE FROM users WHERE id = 1")
        .await
        .unwrap();

    srv.branch(&["reset", "dev"]);
    // Connection string / password stays valid across reset.
    let dev_after_reset = connect(&dev_url).await.unwrap();
    let emails_after: Vec<String> = dev_after_reset
        .query("SELECT email FROM users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        emails_after,
        [
            "user1@masked.example",
            "user2@masked.example",
            "user3@masked.example"
        ]
    );
    let sess_after: i64 = dev_after_reset
        .query_one("SELECT COUNT(*) FROM sessions", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(sess_after, 0);

    // No staging branch leaked.
    assert_eq!(srv.branch(&["list"]), "dev\nmain");

    let _ = std::fs::remove_file(&mask_file);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_wide_env_var_and_startup_validation() {
    let valid_file = temp_file("env-ok", "UPDATE users SET email = 'env@masked.example';");
    let dir = std::env::temp_dir().join(format!("kv-mask-env-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    let mut child = Command::new(BIN)
        .args(["--listen", "127.0.0.1:0", "--data-dir"])
        .arg(&dir)
        .env(POST_CLONE_SQL_FILE_VAR, &valid_file)
        .stdout(Stdio::null())
        .spawn()
        .unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !common::branch(&dir, &["list"]).status.success() {
        assert!(child.try_wait().unwrap().is_none(), "kvistdb exited");
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(20));
    }

    let srv = Server {
        child,
        dir: dir.clone(),
    };
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    seed_pii(&main).await;
    let dev = connect(&srv.branch(&["create", "dev"])).await.unwrap();
    let email: String = dev
        .query_one("SELECT email FROM users WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(email, "env@masked.example");
    drop(srv);
    let _ = std::fs::remove_file(&valid_file);

    // Startup validation failures: missing file, empty file, oversized file (>1 MiB), directory.
    let bad_dir = std::env::temp_dir().join(format!("kv-mask-badstart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&bad_dir);
    let empty_file = temp_file("empty", "   \n\t  ");
    let big_file = temp_file("big", &"a".repeat(MAX_POST_CLONE_SQL_BYTES + 16));
    let missing_file = std::env::temp_dir().join(format!(
        "kv-mask-definitely-missing-{}.sql",
        std::process::id()
    ));
    let _ = std::fs::remove_file(&missing_file);

    for bad_path in [
        missing_file.as_path(),
        empty_file.as_path(),
        big_file.as_path(),
        std::env::temp_dir().as_path(),
    ] {
        let out = Command::new(BIN)
            .args(["--listen", "127.0.0.1:0", "--data-dir"])
            .arg(&bad_dir)
            .arg("--post-clone-sql-file")
            .arg(bad_path)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "startup must fail for invalid --post-clone-sql-file {}",
            bad_path.display()
        );
    }

    let _ = std::fs::remove_file(&empty_file);
    let _ = std::fs::remove_file(&big_file);
    let _ = std::fs::remove_dir_all(&bad_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fail_closed_on_bad_masking_sql_during_create_and_reset() {
    // 1. Server-wide bad masking SQL (runtime error: references nonexistent table `nope`).
    let bad_mask = temp_file(
        "bad-runtime",
        "UPDATE users SET email = 'partial@masked.example';\n\
         UPDATE nonexistent_table SET x = 1;",
    );
    let srv = Server::start(
        "mask-fail",
        &["--post-clone-sql-file", bad_mask.to_str().unwrap()],
    );
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    seed_pii(&main).await;

    // `branch create` must fail closed: target never exists, no staging branch remains.
    let create_out = srv.try_branch(&["create", "dev"]);
    assert!(!create_out.status.success());
    let stderr = String::from_utf8_lossy(&create_out.stderr);
    assert!(
        stderr.contains("post-clone masking SQL"),
        "expected clear masking error, got: {stderr}"
    );
    assert_eq!(srv.branch(&["list"]), "main");
    assert!(!srv.try_branch(&["url", "dev"]).status.success());
    drop(srv);

    // Inspect store on disk directly to guarantee zero `__kvist_mask_*` branches remain.
    // (Re-using a fresh server without server-wide hook to test create + reset fail-closed.)
    let srv2 = Server::start("mask-fail-reset", &[]);
    let main2 = connect(&srv2.branch(&["url", "main"])).await.unwrap();
    seed_pii(&main2).await;

    // Create `dev` cleanly with masked data first.
    let dev_url = srv2.branch(&[
        "create",
        "dev",
        "--mask-sql",
        "UPDATE users SET email = 'safe@masked.example';",
    ]);
    let dev = connect(&dev_url).await.unwrap();
    dev.batch_execute("UPDATE users SET name = 'DevOnly' WHERE id = 1")
        .await
        .unwrap();

    // Update `main` with fresh unmasked data.
    main2
        .batch_execute("INSERT INTO users VALUES (3, 'Secret', 'secret3@corp', 'tok3');")
        .await
        .unwrap();

    // Fail-closed on syntax error during `branch create`.
    let bad_syntax = srv2.try_branch(&["create", "broken_syntax", "--mask-sql", "UPDAT users ???"]);
    assert!(!bad_syntax.status.success());
    assert!(!srv2.try_branch(&["url", "broken_syntax"]).status.success());

    // Fail-closed on unclosed BEGIN transaction during `branch create`.
    let unclosed_tx = srv2.try_branch(&[
        "create",
        "unclosed",
        "--mask-sql",
        "BEGIN; UPDATE users SET email = 'x@y.z';",
    ]);
    assert!(!unclosed_tx.status.success());
    assert!(
        String::from_utf8_lossy(&unclosed_tx.stderr).contains("uncommitted transaction"),
        "expected uncommitted tx error, got: {}",
        String::from_utf8_lossy(&unclosed_tx.stderr)
    );
    assert!(!srv2.try_branch(&["url", "unclosed"]).status.success());

    // Fail-closed on bad SQL during `branch reset`: `dev` retains its prior state completely!
    for bad_sql in [
        "SELECT * FROM definitely_missing_table;",
        "NOT VALID SQL AT ALL",
        "BEGIN; UPDATE users SET email = 'x@y.z';",
    ] {
        let reset_out = srv2.try_branch(&["reset", "dev", "--mask-sql", bad_sql]);
        assert!(
            !reset_out.status.success(),
            "reset should fail for {bad_sql}"
        );

        let dev_check = connect(&dev_url).await.unwrap();
        let rows: Vec<(i32, String, String)> = dev_check
            .query("SELECT id, name, email FROM users ORDER BY id", &[])
            .await
            .unwrap()
            .iter()
            .map(|r| (r.get(0), r.get(1), r.get(2)))
            .collect();
        assert_eq!(
            rows,
            vec![
                (1, "DevOnly".into(), "safe@masked.example".into()),
                (2, "Bob".into(), "safe@masked.example".into()),
            ],
            "dev must retain prior state after failed masked reset"
        );
    }

    // Stop server without deleting dir, then reopen KvistStore directly to guarantee zero
    // `__kvist_mask_*` branches remain on disk after failed creates and resets.
    let dir2 = srv2.dir.clone();
    let mut srv2 = srv2;
    srv2.child.kill().unwrap();
    srv2.child.wait().unwrap();
    // Prevent Server::drop from removing dir2 before we inspect it.
    std::mem::forget(srv2);
    let inspected = KvistDb::open(&dir2).unwrap();
    let names: Vec<String> = inspected
        .list_branches()
        .into_iter()
        .map(|b| b.name)
        .collect();
    assert_eq!(names, vec!["dev".to_string(), "main".to_string()]);
    drop(inspected);
    let _ = std::fs::remove_dir_all(&dir2);
    let _ = std::fs::remove_file(&bad_mask);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn per_command_mask_sql_and_mask_file_and_layering() {
    let srv_mask = temp_file(
        "layer-srv",
        "UPDATE users SET email = 'srv@masked.example', api_token = 'srv_redacted';\n\
         DELETE FROM sessions;",
    );
    let client_mask = temp_file(
        "layer-client",
        "UPDATE users SET name = 'Anon-' || id::text;\n\
         UPDATE users SET email = email || '.extra';",
    );
    let srv = Server::start(
        "mask-layer",
        &["--post-clone-sql-file", srv_mask.to_str().unwrap()],
    );
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    seed_pii(&main).await;
    let main_commit: i64 = main
        .query_one("SELECT kvist_current_commit()", &[])
        .await
        .unwrap()
        .get(0);

    // 1. Both server-wide hook AND per-command `--mask-file` run in order (server first, client second).
    let dev_url = srv.branch(&[
        "create",
        "dev",
        "--mask-file",
        client_mask.to_str().unwrap(),
    ]);
    let dev = connect(&dev_url).await.unwrap();
    let rows: Vec<(i32, String, String, String)> = dev
        .query(
            "SELECT id, name, email, api_token FROM users ORDER BY id",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect();
    assert_eq!(
        rows,
        vec![
            (
                1,
                "Anon-1".into(),
                "srv@masked.example.extra".into(),
                "srv_redacted".into()
            ),
            (
                2,
                "Anon-2".into(),
                "srv@masked.example.extra".into(),
                "srv_redacted".into()
            ),
        ]
    );
    let sess: i64 = dev
        .query_one("SELECT COUNT(*) FROM sessions", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(sess, 0);

    // 2. Per-command `--mask-sql` CANNOT bypass server-wide hook via `AS OF` time travel.
    let bypass_sql = format!("SET kvist.as_of_commit = {main_commit}; SELECT COUNT(*) FROM users;");
    let bypass_out = srv.try_branch(&["create", "bypass_attempt", "--mask-sql", &bypass_sql]);
    assert!(
        !bypass_out.status.success(),
        "client --mask-sql must not be able to time-travel back to unmasked main commit"
    );
    assert!(!srv.try_branch(&["url", "bypass_attempt"]).status.success());

    // 3. Per-command `--mask-sql` on `branch reset` ALSO runs after mandatory server-wide hook.
    srv.branch(&[
        "reset",
        "dev",
        "--mask-sql",
        "UPDATE users SET name = 'Reset-' || id::text;",
    ]);
    let dev_reset = connect(&dev_url).await.unwrap();
    let rows_reset: Vec<(String, String, String)> = dev_reset
        .query("SELECT name, email, api_token FROM users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(
        rows_reset,
        vec![
            (
                "Reset-1".into(),
                "srv@masked.example".into(),
                "srv_redacted".into()
            ),
            (
                "Reset-2".into(),
                "srv@masked.example".into(),
                "srv_redacted".into()
            ),
        ]
    );

    // 4. Passing both `--mask-sql` and `--mask-file` fails with CLI usage error (exit code 2).
    let both_out = srv.try_branch(&[
        "create",
        "both_err",
        "--mask-sql",
        "DELETE FROM sessions;",
        "--mask-file",
        client_mask.to_str().unwrap(),
    ]);
    assert_eq!(both_out.status.code(), Some(2));
    assert!(!srv.try_branch(&["url", "both_err"]).status.success());

    // 5. Oversized per-command mask SQL is rejected cleanly.
    let huge_sql = format!(
        "/* {} */ DELETE FROM sessions;",
        "x".repeat(MAX_CLIENT_MASK_SQL_BYTES)
    );
    let huge_out = srv.try_branch(&["create", "huge_err", "--mask-sql", &huge_sql]);
    assert!(!huge_out.status.success());
    assert!(
        String::from_utf8_lossy(&huge_out.stderr).contains("exceeds maximum size"),
        "expected size cap error, got: {}",
        String::from_utf8_lossy(&huge_out.stderr)
    );

    // 6. Remote backend rejects `--mask-sql` with a clear unsupported error.
    let remote = Remote::new("http://127.0.0.1:9", None, None).unwrap();
    let err = remote
        .create_with_mask("dev", None, None, None, Some("DELETE FROM sessions;"))
        .unwrap_err();
    assert!(err.contains("local kvistdb servers only"), "{err}");
    let err = remote
        .reset_with_mask("dev", None, Some("DELETE FROM sessions;"))
        .unwrap_err();
    assert!(err.contains("local kvistdb servers only"), "{err}");

    let _ = std::fs::remove_file(&srv_mask);
    let _ = std::fs::remove_file(&client_mask);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn branch_create_at_time_and_at_commit_run_masking_hooks() {
    let mask_file = temp_file(
        "at-mask",
        "UPDATE users SET email = 'hist-masked-' || id::text || '@example.com';",
    );
    let srv = Server::start(
        "mask-at",
        &["--post-clone-sql-file", mask_file.to_str().unwrap()],
    );
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    seed_pii(&main).await;

    // Capture commit and timestamp when there are 2 users.
    let two_users_commit: i64 = main
        .query_one("SELECT kvist_current_commit()", &[])
        .await
        .unwrap()
        .get(0);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let two_users_ts = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Add a 3rd user on `main` afterwards.
    main.batch_execute("INSERT INTO users VALUES (3, 'Carol', 'carol@secret.corp', 'tok3');")
        .await
        .unwrap();

    // 1. `branch create --at <ts>` gets 2 users AND runs the server-wide masking hook.
    let at_url = srv.branch(&["create", "from_ts", "--at", &two_users_ts]);
    let at_client = connect(&at_url).await.unwrap();
    let at_emails: Vec<String> = at_client
        .query("SELECT email FROM users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        at_emails,
        ["hist-masked-1@example.com", "hist-masked-2@example.com"]
    );

    // 2. `BranchCommand::Create { at_commit: Some(...), .. }` also runs masking hook (and layers per-command mask).
    let cmd = BranchCommand::Create {
        name: "from_commit".into(),
        from: "main".into(),
        at: None,
        at_commit: Some(two_users_commit as u64),
        ttl_secs: None,
        mask_sql: Some("UPDATE users SET name = 'MaskedHist';".into()),
    };
    let commit_url = send_command(&srv.dir, &cmd).unwrap();
    let commit_client = connect(commit_url.as_str().unwrap()).await.unwrap();
    let rows: Vec<(String, String)> = commit_client
        .query("SELECT name, email FROM users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("MaskedHist".into(), "hist-masked-1@example.com".into()),
            ("MaskedHist".into(), "hist-masked-2@example.com".into()),
        ]
    );

    // Main still has all 3 unmasked users.
    let main_count: i64 = main
        .query_one(
            "SELECT COUNT(*) FROM users WHERE email LIKE '%@secret.corp'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(main_count, 3);

    let _ = std::fs::remove_file(&mask_file);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staging_branches_are_blocked_on_pgwire_hidden_in_admin_and_swept_on_startup() {
    let dir = std::env::temp_dir().join(format!("kv-mask-iso-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let stage_name = format!("{MASK_STAGE_BRANCH_PREFIX}deadbeef00112233");

    // 1. Open store directly and inject an active staging branch as if mid-mask or crashed.
    let db = KvistDb::open(&dir).unwrap();
    db.execute(
        "CREATE TABLE secrets (id INT PRIMARY KEY, val TEXT);
         INSERT INTO secrets VALUES (1, 'top-secret');",
    )
    .unwrap();
    db.create_branch(&stage_name, "main").unwrap();
    assert!(db.store().branch_id(&stage_name).is_some());

    // 2. BranchPasswords refuses to derive a password for `__kvist_mask_*`.
    let passwords = BranchPasswords::load_or_create(&dir, db.store().clone()).unwrap();
    assert!(passwords.password_for("main").is_some());
    assert!(passwords.password_for(&stage_name).is_none());
    let secret = BranchPasswords::load_or_create_secret(&dir).unwrap();
    assert!(BranchPasswords::derive_for_store(&secret, db.store(), &stage_name).is_none());

    // 3. External PG-wire connections (both Trust and PerBranch auth) MUST reject `__kvist_mask_*`.
    for use_per_branch_auth in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = watch::channel(false);
        let mut pg = PgWireServer::new(db.store().clone());
        if use_per_branch_auth {
            let lookup = passwords.clone();
            pg = pg.with_auth(AuthMode::PerBranch(Arc::new(move |b| {
                lookup.password_for(b)
            })));
        }
        let handle = tokio::spawn(async move {
            let _ = pg.serve_listener(listener, &mut rx).await;
        });

        for url in [
            format!("postgresql://postgres%40{stage_name}:any@{addr}/postgres"),
            format!("postgresql://postgres:any@{addr}/postgres?options=endpoint%3D{stage_name}"),
            format!(
                "postgresql://postgres:any@{addr}/postgres?options=kvist.branch%3D{stage_name}"
            ),
            format!(
                "postgresql://postgres%40{}@{addr}/postgres",
                stage_name.to_ascii_uppercase()
            ),
        ] {
            let res = connect(&url).await;
            assert!(
                res.is_err(),
                "PG-wire must reject staging branch (per_branch={use_per_branch_auth}): {url}"
            );
        }

        let _ = tx.send(true);
        let _ = handle.await;
    }

    // 4. Bind AdminServer -> startup immediately sweeps the orphaned `__kvist_mask_*` branch!
    let dummy_pg: SocketAddr = "127.0.0.1:5432".parse().unwrap();
    let admin = AdminServer::bind(&dir, db.store().clone(), Some(passwords), dummy_pg).unwrap();
    assert!(
        db.store().branch_id(&stage_name).is_none(),
        "AdminServer::bind must sweep orphaned __kvist_mask_* branches on startup"
    );

    // 5. Even if a staging branch is created while AdminServer is running (mid-mask),
    // `List` hides it and `Info`/`Url`/`Delete`/`Reset`/`Diff` reject it.
    let live_stage = format!("{MASK_STAGE_BRANCH_PREFIX}cafebabe44556677");
    db.create_branch(&live_stage, "main").unwrap();
    let admin_task = tokio::spawn(admin.serve());

    let listed: Vec<BranchEntry> =
        serde_json::from_value(send_command(&dir, &BranchCommand::List).unwrap()).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, "main");

    for cmd in [
        BranchCommand::Info {
            name: live_stage.clone(),
        },
        BranchCommand::Url {
            name: live_stage.clone(),
        },
        BranchCommand::Delete {
            name: live_stage.clone(),
            id: None,
        },
        BranchCommand::Reset {
            name: live_stage.clone(),
            from: "main".into(),
            mask_sql: None,
        },
        BranchCommand::Create {
            name: "stolen".into(),
            from: live_stage.clone(),
            at: None,
            at_commit: None,
            ttl_secs: None,
            mask_sql: None,
        },
    ] {
        assert!(
            send_command(&dir, &cmd).is_err(),
            "admin command must reject staging branch: {cmd:?}"
        );
    }

    admin_task.abort();
    let _ = admin_task.await;
    drop(db);

    // 6. Full `kvistdb` binary restart sweeps the orphaned `live_stage` branch from storage.
    let mut child = common::spawn(&dir, &[]);
    let out = common::branch(&dir, &["list"]);
    assert!(out.status.success());
    assert_eq!(String::from_utf8(out.stdout).unwrap().trim(), "main");
    let _ = child.kill();
    let _ = child.wait();

    // Reopen store directly to confirm `live_stage` was actually deleted from storage while
    // `main` and its data remain intact.
    let reopened = KvistDb::open(&dir).unwrap();
    let branch_names: Vec<String> = reopened
        .list_branches()
        .into_iter()
        .map(|b| b.name)
        .collect();
    assert_eq!(
        branch_names,
        vec!["main".to_string()],
        "orphaned staging branch must be deleted on kvistdb startup"
    );
    let rows = reopened.execute("SELECT COUNT(*) FROM secrets").unwrap();
    assert_eq!(rows[0].rows[0][0], kvist_db::Value::Int64(1));
    drop(reopened);
    let _ = std::fs::remove_dir_all(&dir);
}
