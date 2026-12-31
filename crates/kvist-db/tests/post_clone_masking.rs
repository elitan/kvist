//! End-to-end integration tests for fail-closed post-clone data masking hooks (Issue #103).

use std::io::Write as _;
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

    // 5. Oversized per-command mask SQL is rejected cleanly (via `--mask-file` to stay under Linux MAX_ARG_STRLEN).
    let huge_sql = format!(
        "/* {} */ DELETE FROM sessions;",
        "x".repeat(MAX_CLIENT_MASK_SQL_BYTES)
    );
    let huge_mask = temp_file("huge-mask", &huge_sql);
    let huge_out = srv.try_branch(&[
        "create",
        "huge_err",
        "--mask-file",
        huge_mask.to_str().unwrap(),
    ]);
    assert!(!huge_out.status.success());
    assert!(
        String::from_utf8_lossy(&huge_out.stderr).contains("exceeds maximum size"),
        "expected size cap error, got: {}",
        String::from_utf8_lossy(&huge_out.stderr)
    );
    let _ = std::fs::remove_file(&huge_mask);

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn force_row_level_security_table_is_masked_completely() {
    let mask_file = temp_file(
        "rls-force",
        "UPDATE rls_deny SET email = 'scrubbed-' || id::text || '@masked.example';\n\
         DELETE FROM rls_restrictive;",
    );
    let srv = Server::start(
        "mask-rls",
        &["--post-clone-sql-file", mask_file.to_str().unwrap()],
    );
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    main.batch_execute(
        "CREATE TABLE rls_deny (id INT PRIMARY KEY, email TEXT NOT NULL);
         INSERT INTO rls_deny VALUES (1, 'alice@secret.corp'), (2, 'bob@secret.corp');
         ALTER TABLE rls_deny ENABLE ROW LEVEL SECURITY;
         ALTER TABLE rls_deny FORCE ROW LEVEL SECURITY;

         CREATE TABLE rls_restrictive (id INT PRIMARY KEY, token TEXT NOT NULL);
         INSERT INTO rls_restrictive VALUES (1, 'tok_a'), (2, 'tok_b');
         ALTER TABLE rls_restrictive ENABLE ROW LEVEL SECURITY;
         ALTER TABLE rls_restrictive FORCE ROW LEVEL SECURITY;
         CREATE POLICY deny_all ON rls_restrictive AS RESTRICTIVE FOR ALL USING (false) WITH CHECK (false);",
    )
    .await
    .unwrap();

    // Sanity check: under default `row_security = on`, FORCE RLS hides rows even for superuser.
    let hidden_count: i64 = main
        .query_one("SELECT COUNT(*) FROM rls_deny", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(hidden_count, 0);

    // Clone with server-wide masking hook: must bypass FORCE RLS and scrub every row.
    let dev = connect(&srv.branch(&["create", "dev"])).await.unwrap();
    dev.batch_execute("SET row_security = off").await.unwrap();
    let emails: Vec<String> = dev
        .query("SELECT email FROM rls_deny ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        emails,
        ["scrubbed-1@masked.example", "scrubbed-2@masked.example"]
    );
    let rem_tokens: i64 = dev
        .query_one("SELECT COUNT(*) FROM rls_restrictive", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(rem_tokens, 0);

    // Main still has unmasked rows when inspecting with `row_security = off`.
    main.batch_execute("SET row_security = off").await.unwrap();
    let main_emails: Vec<String> = main
        .query("SELECT email FROM rls_deny ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(main_emails, ["alice@secret.corp", "bob@secret.corp"]);

    // Per-command `--mask-sql` on reset also bypasses FORCE RLS.
    srv.branch(&[
        "reset",
        "dev",
        "--mask-sql",
        "UPDATE rls_deny SET email = 'reset-' || id::text || '@masked.example';",
    ]);
    let dev2 = connect(&srv.branch(&["url", "dev"])).await.unwrap();
    dev2.batch_execute("SET row_security = off").await.unwrap();
    let reset_emails: Vec<String> = dev2
        .query("SELECT email FROM rls_deny ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(
        reset_emails,
        ["reset-1@masked.example", "reset-2@masked.example"]
    );

    let _ = std::fs::remove_file(&mask_file);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejects_comment_only_syntax_invalid_copy_and_ha_combinations() {
    let comment_file = temp_file("comment-only", "-- nothing executable here\n/* nope */\n");
    let semi_file = temp_file("semi-only", " ; ; ; ");
    let syntax_file = temp_file("bad-syntax", "UPDAT users SET email = 'x';");
    let copy_in_file = temp_file("copy-in", "COPY users FROM STDIN;");
    let copy_out_file = temp_file("copy-out", "COPY users TO STDOUT;");
    let valid_file = temp_file("valid-ha", "DELETE FROM sessions;");

    // 1. Server startup rejects comment-only, semicolon-only, syntax-invalid, and COPY scripts.
    let bad_dir = std::env::temp_dir().join(format!("kv-mask-reject-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&bad_dir);
    for (label, path) in [
        ("comment-only", &comment_file),
        ("semicolon-only", &semi_file),
        ("syntax-invalid", &syntax_file),
        ("copy-in", &copy_in_file),
        ("copy-out", &copy_out_file),
    ] {
        let out = Command::new(BIN)
            .args(["--listen", "127.0.0.1:0", "--data-dir"])
            .arg(&bad_dir)
            .arg("--post-clone-sql-file")
            .arg(path)
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "startup must reject {label} --post-clone-sql-file"
        );
    }

    // 2. HA mode rejects `--post-clone-sql-file` and `KVIST_POST_CLONE_SQL_FILE`.
    let ha_flag_out = Command::new(BIN)
        .args([
            "--listen",
            "127.0.0.1:0",
            "--data-dir",
            bad_dir.to_str().unwrap(),
            "--ha-node-id",
            "node-a",
            "--ha-cluster-id",
            "cluster-1",
            "--ha-config-store",
            "file:///tmp/kvist-ha-unused",
            "--post-clone-sql-file",
            valid_file.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!ha_flag_out.status.success());
    assert!(
        String::from_utf8_lossy(&ha_flag_out.stderr).contains("HA mode"),
        "expected HA rejection, got: {}",
        String::from_utf8_lossy(&ha_flag_out.stderr)
    );

    let ha_env_out = Command::new(BIN)
        .args([
            "--listen",
            "127.0.0.1:0",
            "--data-dir",
            bad_dir.to_str().unwrap(),
            "--ha-node-id",
            "node-a",
            "--ha-cluster-id",
            "cluster-1",
            "--ha-config-store",
            "file:///tmp/kvist-ha-unused",
        ])
        .env(POST_CLONE_SQL_FILE_VAR, &valid_file)
        .output()
        .unwrap();
    assert!(!ha_env_out.status.success());
    assert!(
        String::from_utf8_lossy(&ha_env_out.stderr).contains("HA mode"),
        "expected HA env rejection, got: {}",
        String::from_utf8_lossy(&ha_env_out.stderr)
    );

    // 3. Per-command `--mask-sql` and `--mask-file` also reject comment-only, semicolon-only,
    // syntax-invalid, and COPY scripts without creating any branch.
    let srv = Server::start("mask-val", &[]);
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    seed_pii(&main).await;

    for bad_sql in [
        "-- comment only",
        ";;;",
        "NOT VALID SQL",
        "COPY users FROM STDIN;",
        "COPY users TO STDOUT;",
    ] {
        let out = srv.try_branch(&["create", "should_not_exist", "--mask-sql", bad_sql]);
        assert!(!out.status.success(), "--mask-sql `{bad_sql}` must fail");
    }
    for bad_file in [
        &comment_file,
        &semi_file,
        &syntax_file,
        &copy_in_file,
        &copy_out_file,
    ] {
        let out = srv.try_branch(&[
            "create",
            "should_not_exist",
            "--mask-file",
            bad_file.to_str().unwrap(),
        ]);
        assert!(
            !out.status.success(),
            "--mask-file {} must fail",
            bad_file.display()
        );
    }
    assert_eq!(srv.branch(&["list"]), "main");

    for f in [
        &comment_file,
        &semi_file,
        &syntax_file,
        &copy_in_file,
        &copy_out_file,
        &valid_file,
    ] {
        let _ = std::fs::remove_file(f);
    }
    let _ = std::fs::remove_dir_all(&bad_dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_branch_and_client_mask_cannot_bypass_server_wide_masking() {
    let mask_file = temp_file(
        "bypass-srv",
        "UPDATE users SET email = 'srv@masked.example', api_token = 'srv_redacted';\n\
         DELETE FROM sessions;",
    );
    let srv = Server::start(
        "mask-bypass",
        &["--post-clone-sql-file", mask_file.to_str().unwrap()],
    );
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    seed_pii(&main).await;
    let main_commit: i64 = main
        .query_one("SELECT kvist_current_commit()", &[])
        .await
        .unwrap()
        .get(0);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let unmasked_ts = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    tokio::time::sleep(Duration::from_millis(20)).await;

    // 1. Child branch cloned from a masked branch cannot time-travel back to unmasked `main`.
    srv.branch(&["create", "parent_masked"]);
    let child_url = srv.branch(&["create", "grandchild", "--from", "parent_masked"]);
    let grandchild = connect(&child_url).await.unwrap();
    let pin = format!("SET kvist.as_of_commit = {main_commit}");
    assert!(
        grandchild.batch_execute(&pin).await.is_err(),
        "grandchild branch must not reach unmasked main commit"
    );
    let as_of_query = format!("SELECT email FROM users AS OF '{unmasked_ts}'");
    let as_of_emails: Vec<String> = grandchild
        .query(&as_of_query, &[])
        .await
        .map(|rows| rows.iter().map(|r| r.get(0)).collect())
        .unwrap_or_default();
    assert!(
        !as_of_emails.iter().any(|e| e.contains("secret.corp")),
        "inline AS OF on grandchild must never return unmasked main rows: {as_of_emails:?}"
    );

    // 2. Client `--mask-sql` with `ROLLBACK;` cannot undo mandatory server-wide masking.
    let rb_url = srv.branch(&["create", "after_rollback", "--mask-sql", "ROLLBACK;"]);
    let rb_client = connect(&rb_url).await.unwrap();
    let emails: Vec<String> = rb_client
        .query("SELECT email FROM users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert_eq!(emails, ["srv@masked.example", "srv@masked.example"]);

    // 3. Client `--mask-sql` with `DO $$ ... $$` runs after server-wide masking on masked data.
    let do_url = srv.branch(&[
        "create",
        "after_do",
        "--mask-sql",
        "DO $$ BEGIN UPDATE users SET name = 'FromDo'; END $$;",
    ]);
    let do_client = connect(&do_url).await.unwrap();
    let rows: Vec<(String, String)> = do_client
        .query("SELECT name, email FROM users ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("FromDo".into(), "srv@masked.example".into()),
            ("FromDo".into(), "srv@masked.example".into()),
        ]
    );

    // 4. Client `--mask-sql` attempting inline `AS OF` cannot copy unmasked `main` rows back.
    let inline_as_of_sql = format!(
        "CREATE TABLE leaked (email TEXT); \
         INSERT INTO leaked SELECT email FROM users AS OF '{unmasked_ts}';"
    );
    let leak_out = srv.try_branch(&["create", "inline_as_of", "--mask-sql", &inline_as_of_sql]);
    if leak_out.status.success() {
        let leak_url = String::from_utf8(leak_out.stdout).unwrap();
        let leak_client = connect(leak_url.trim()).await.unwrap();
        let leaked: Vec<String> = leak_client
            .query("SELECT email FROM leaked", &[])
            .await
            .unwrap()
            .iter()
            .map(|r| r.get(0))
            .collect();
        assert!(
            !leaked.iter().any(|e| e.contains("secret.corp")),
            "inline AS OF in --mask-sql must never leak unmasked main rows: {leaked:?}"
        );
    }

    let _ = std::fs::remove_file(&mask_file);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn branch_sync_exec_and_mcp_invoke_server_wide_masking() {
    let mask_file = temp_file(
        "clients-srv",
        "UPDATE users SET email = 'client-masked-' || id::text || '@example.com';\n\
         DELETE FROM sessions;",
    );
    let srv = Server::start(
        "mask-clients",
        &["--post-clone-sql-file", mask_file.to_str().unwrap()],
    );
    let main = connect(&srv.branch(&["url", "main"])).await.unwrap();
    seed_pii(&main).await;

    // 1. `kvistdb branch sync --name synced_branch` creates a masked branch.
    let sync_url = srv.branch(&["sync", "--name", "synced_branch"]);
    let synced = connect(&sync_url).await.unwrap();
    let email: String = synced
        .query_one("SELECT email FROM users WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(email, "client-masked-1@example.com");

    // 2. `kvistdb branch exec exec_branch -- ...` creates a masked branch.
    let exec_out = Command::new(BIN)
        .args([
            "branch",
            "exec",
            "exec_branch",
            "--data-dir",
            srv.dir.to_str().unwrap(),
            "--",
            "sh",
            "-c",
            "test -n \"$DATABASE_URL\" && test \"$KVIST_BRANCH\" = exec_branch",
        ])
        .output()
        .unwrap();
    assert!(
        exec_out.status.success(),
        "{}",
        String::from_utf8_lossy(&exec_out.stderr)
    );
    let exec_client = connect(&srv.branch(&["url", "exec_branch"])).await.unwrap();
    let exec_email: String = exec_client
        .query_one("SELECT email FROM users WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(exec_email, "client-masked-1@example.com");

    // 3. `kvistdb mcp` (`create_branch` and `reset_branch`) invokes server-wide masking.
    let mut mcp = Command::new(BIN)
        .args(["mcp", "--data-dir"])
        .arg(&srv.dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    {
        let stdin = mcp.stdin.as_mut().unwrap();
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"create_branch","arguments":{{"name":"mcp_branch"}}}}}}"#
        )
        .unwrap();
        writeln!(
            stdin,
            r#"{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"reset_branch","arguments":{{"name":"mcp_branch"}}}}}}"#
        )
        .unwrap();
    }
    let mcp_out = mcp.wait_with_output().unwrap();
    assert!(mcp_out.status.success());
    let mcp_stdout = String::from_utf8(mcp_out.stdout).unwrap();
    assert!(
        !mcp_stdout.contains("\"isError\":true"),
        "MCP tool calls failed: {mcp_stdout}"
    );

    let mcp_client = connect(&srv.branch(&["url", "mcp_branch"])).await.unwrap();
    let mcp_email: String = mcp_client
        .query_one("SELECT email FROM users WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(mcp_email, "client-masked-1@example.com");
    let mcp_sess: i64 = mcp_client
        .query_one("SELECT COUNT(*) FROM sessions", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(mcp_sess, 0);

    let _ = std::fs::remove_file(&mask_file);
}
