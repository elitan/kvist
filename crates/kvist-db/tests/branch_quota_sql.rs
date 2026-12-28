mod common;

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::{BIN, Server, branch, connect};
use kvist_db::KvistDb;
use tokio_postgres::error::SqlState;

#[test]
fn sql_quota_exceeded_returns_sqlstate_53100_and_isolates_siblings() {
    let db = KvistDb::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE items (id INT PRIMARY KEY, payload TEXT);
         INSERT INTO items
         SELECT g, repeat('x', 800) FROM generate_series(1, 500) AS g;",
    )
    .unwrap();

    db.create_branch("agent-1", "main").unwrap();
    db.create_branch("agent-2", "main").unwrap();
    assert_eq!(db.branch_delta_bytes("agent-1").unwrap(), 0);

    let limit = 64 * 1024;
    db.set_branch_quota("agent-1", Some(limit)).unwrap();

    // Run inserts on agent-1 until the CoW delta quota triggers SQLSTATE 53100.
    let mut inserted_batches = 0i32;
    let mut saw_53100 = false;
    for batch in 0..40 {
        let base = 10_000 + batch * 10;
        let sql = format!(
            "INSERT INTO items SELECT g, repeat('a', 900) FROM generate_series({}, {}) AS g;",
            base + 1,
            base + 10
        );
        match db.execute_on("agent-1", &sql) {
            Ok(_) => inserted_batches += 1,
            Err(e) => {
                assert_eq!(e.sqlstate(), "53100", "unexpected SQLSTATE: {e}");
                assert!(
                    e.to_string()
                        .contains("branch \"agent-1\" exceeded storage quota"),
                    "unexpected error message: {e}"
                );
                saw_53100 = true;
                break;
            }
        }
    }
    assert!(saw_53100, "expected SQLSTATE 53100 on agent-1");
    assert!(
        inserted_batches > 0,
        "expected some batches to succeed before quota"
    );

    // Failed statement must not have committed partial rows, and audit must have 0 leaked pages.
    let count_res = db
        .execute_on("agent-1", "SELECT count(*) FROM items")
        .unwrap();
    let expected_rows = 500 + i64::from(inserted_batches) * 10;
    assert_eq!(
        count_res[0].rows[0][0].to_string(),
        expected_rows.to_string()
    );
    assert!(db.store().audit().unwrap().leaked.is_empty());

    // Explicit multi-statement transaction hitting quota also reports SQLSTATE 53100 cleanly.
    let tx_err = db
        .execute_on(
            "agent-1",
            "BEGIN;
             INSERT INTO items SELECT g, repeat('z', 2000) FROM generate_series(90001, 90080) AS g;
             COMMIT;",
        )
        .unwrap_err();
    assert_eq!(tx_err.sqlstate(), "53100", "unexpected tx error: {tx_err}");
    assert!(db.store().audit().unwrap().leaked.is_empty());

    // Sibling branch and main remain completely writable.
    db.execute_on(
        "agent-2",
        "INSERT INTO items SELECT g, repeat('b', 1000) FROM generate_series(20001, 20200) AS g;",
    )
    .unwrap();
    db.execute_on(
        "main",
        "INSERT INTO items VALUES (999999, 'main-still-works');",
    )
    .unwrap();

    // Deleting rows on agent-1 frees delta budget so new inserts succeed again.
    db.execute_on("agent-1", "DELETE FROM items WHERE id > 10000;")
        .unwrap();
    db.execute_on(
        "agent-1",
        "INSERT INTO items VALUES (50001, 'reclaimed-and-writable');",
    )
    .unwrap();
    let check = db
        .execute_on("agent-1", "SELECT payload FROM items WHERE id = 50001")
        .unwrap();
    assert_eq!(check[0].rows[0][0].to_string(), "reclaimed-and-writable");
    assert!(db.store().audit().unwrap().leaked.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_cli_max_branch_bytes_returns_disk_full_53100() {
    let srv = Server::start("branch-quota-wire", &["--max-branch-bytes", "65536"]);
    let main_url = srv.branch(&["url", "main"]);
    let main_client = connect(&main_url).await.unwrap();
    main_client
        .batch_execute(
            "CREATE TABLE t (id INT PRIMARY KEY, body TEXT);
             INSERT INTO t VALUES (1, 'ok');",
        )
        .await
        .unwrap();

    let agent_url = srv.branch(&["create", "agent-1", "--from", "main"]);
    let sibling_url = srv.branch(&["create", "agent-2", "--from", "main"]);
    let agent = connect(&agent_url).await.unwrap();
    let sibling = connect(&sibling_url).await.unwrap();

    // Drive agent-1 past the 64 KiB CoW delta cap over real PostgreSQL wire protocol.
    let err = agent
        .batch_execute(
            "INSERT INTO t SELECT g, repeat('q', 1024) FROM generate_series(10, 200) AS g;",
        )
        .await
        .unwrap_err();
    let db_err = err.as_db_error().expect("expected PG ErrorResponse");
    assert_eq!(
        db_err.code(),
        &SqlState::DISK_FULL,
        "expected SQLSTATE 53100 (disk_full), got {:?}",
        db_err
    );
    assert!(
        db_err.message().contains("exceeded storage quota"),
        "unexpected PG error message: {}",
        db_err.message()
    );

    // Sibling branch stays unaffected and writable.
    sibling
        .batch_execute("INSERT INTO t VALUES (2, 'sibling-ok');")
        .await
        .unwrap();
    let row = sibling
        .query_one("SELECT count(*) FROM t", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_env_max_branch_bytes_enforces_quota() {
    let dir = std::env::temp_dir().join(format!("kv-quota-env-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);

    let mut child = Command::new(BIN)
        .args(["--listen", "127.0.0.1:0", "--data-dir"])
        .arg(&dir)
        .env("KVIST_MAX_BRANCH_BYTES", "32768")
        .stdout(Stdio::null())
        .spawn()
        .unwrap();

    struct Cleanup(std::process::Child, std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
            let _ = std::fs::remove_dir_all(&self.1);
        }
    }

    let deadline = Instant::now() + Duration::from_secs(20);
    while !branch(&dir, &["list"]).status.success() {
        assert!(child.try_wait().unwrap().is_none(), "kvistdb exited");
        assert!(Instant::now() < deadline, "kvistdb did not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    let _cleanup = Cleanup(child, dir.clone());

    let url_out = branch(&dir, &["url", "main"]);
    assert!(url_out.status.success());
    let main_url = String::from_utf8(url_out.stdout)
        .unwrap()
        .trim()
        .to_string();
    let client = connect(&main_url).await.unwrap();
    client
        .batch_execute("CREATE TABLE t (id INT PRIMARY KEY, body TEXT);")
        .await
        .unwrap();
    let err = client
        .batch_execute(
            "INSERT INTO t SELECT g, repeat('e', 1024) FROM generate_series(1, 100) AS g;",
        )
        .await
        .unwrap_err();
    let db_err = err.as_db_error().expect("expected PG ErrorResponse");
    assert_eq!(db_err.code(), &SqlState::DISK_FULL);
}

#[tokio::test]
async fn manager_applies_max_branch_bytes_and_reports_delta_without_opening_cold_stores() {
    let dir = std::env::temp_dir().join(format!("kv-mgr-quota-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(dir.clone());

    let limit = 64 * 1024;
    let mgr = kvist_db::KvistDbManager::new(&dir)
        .unwrap()
        .with_max_branch_bytes(Some(limit));
    assert_eq!(mgr.max_branch_bytes(), Some(limit));

    // Zero or None means unlimited.
    let unlimited = kvist_db::KvistDbManager::new(&dir)
        .unwrap()
        .with_max_branch_bytes(Some(0));
    assert_eq!(unlimited.max_branch_bytes(), None);

    // Cold project is not opened by branch_delta_bytes_if_open.
    assert_eq!(mgr.branch_delta_bytes_if_open("proj-cold", "main"), None);
    assert!(!mgr.project_dir("proj-cold").exists());

    mgr.create_root_branch("proj-1", "root-id").await.unwrap();
    let store = mgr.get_or_open_store("proj-1").unwrap();
    {
        let mut sess = kvist_sql::Session::new(store.clone(), "main");
        sess.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, body TEXT);
             INSERT INTO t VALUES (1, 'seed');",
        )
        .unwrap();
    }
    mgr.create_branch("proj-1", "br-1", "dev", "main")
        .await
        .unwrap();
    assert_eq!(mgr.branch_delta_bytes("proj-1", "dev").unwrap(), 0);
    assert_eq!(mgr.branch_delta_bytes_if_open("proj-1", "dev"), Some(0));

    // Writing on dev increases its CoW delta bytes.
    {
        let mut sess = kvist_sql::Session::new(store.clone(), "dev");
        sess.execute_sql("INSERT INTO t VALUES (2, repeat('a', 4096));")
            .unwrap();
    }
    let delta = mgr.branch_delta_bytes("proj-1", "dev").unwrap();
    assert!(delta > 0, "expected positive CoW delta after write");
    assert_eq!(mgr.branch_delta_bytes_if_open("proj-1", "dev"), Some(delta));

    // Exceeding the manager's configured quota returns SQLSTATE 53100.
    {
        let mut sess = kvist_sql::Session::new(store, "dev");
        let err = sess
            .execute_sql(
                "INSERT INTO t SELECT g, repeat('z', 1024) FROM generate_series(10, 200) AS g;",
            )
            .unwrap_err();
        assert_eq!(err.sqlstate(), "53100", "unexpected SQLSTATE: {err}");
    }

    // Archive backup restore staging must remain exempt from the default per-branch quota.
    {
        let store = mgr.get_or_open_store("proj-1").unwrap();
        let mut sess = kvist_sql::Session::new(store, "main");
        sess.execute_sql(
            "INSERT INTO t SELECT g, repeat('m', 1024) FROM generate_series(2, 10) AS g;",
        )
        .unwrap();
    }
    let backup_id = "bk-quota-restore";
    let exported = mgr.export_backup("proj-1", "main", backup_id).unwrap();
    assert!(exported.logical_bytes > 0);
    mgr.publish_backup("proj-1", backup_id).unwrap();
    // Drop the live snapshot so restore goes through the cold archive staging path.
    mgr.delete_snapshot("proj-1", &format!("_bk_{backup_id}"))
        .unwrap();
    mgr.shutdown_all().await;

    let tight_mgr = kvist_db::KvistDbManager::new(&dir)
        .unwrap()
        .with_max_branch_bytes(Some(1024));
    let restored = tight_mgr
        .restore_backup_to_new_branch("proj-1", backup_id, "restored-id", "restored")
        .await
        .unwrap();
    assert_eq!(
        restored.timings.strategy,
        "kvistdb_archive_disaster_recovery"
    );

    tight_mgr.shutdown_all().await;
}
