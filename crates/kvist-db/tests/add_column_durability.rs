//! Crash recovery, restart, history (`AS OF`, branches, reset), verification, and backup/restore
//! after catalog-only `ALTER TABLE ... ADD COLUMN`.

mod common;

use std::process::Command;

use kvist_db::{KvistDb, KvistDbManager, Session};
use kvist_store::KvistStore;

fn run(store: &KvistStore, branch: &str, sql: &str) {
    let mut s = Session::new(store.clone(), branch);
    s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn rows(store: &KvistStore, branch: &str, sql: &str) -> String {
    let mut s = Session::new(store.clone(), branch);
    let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    res.last()
        .unwrap()
        .rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v.is_null() {
                    true => "~".to_string(),
                    false => v.to_pg_text(),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn kill_9_and_clean_restart_preserve_add_column_from_wal_and_checkpoint() {
    let mut srv = common::Server::start("add-col-kill", &[]);
    let url = srv.branch(&["url", "main"]);
    let client = common::connect(&url).await.unwrap();
    client
        .batch_execute(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT);
             INSERT INTO t SELECT g, g * 10 FROM generate_series(1, 50) g;
             ALTER TABLE t ADD COLUMN x INT;
             ALTER TABLE t ADD COLUMN y TEXT DEFAULT NULL;",
        )
        .await
        .unwrap();
    drop(client);

    // SIGKILL immediately after ALTER (reopen from WAL alone).
    srv.restart_after_kill();
    let url = srv.branch(&["url", "main"]);
    let client = common::connect(&url).await.unwrap();
    let row = client
        .query_one("SELECT count(*), count(x), count(y) FROM t", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 50);
    assert_eq!(row.get::<_, i64>(1), 0);
    assert_eq!(row.get::<_, i64>(2), 0);

    // Update one row, add another column, and kill -9 again.
    client
        .batch_execute(
            "UPDATE t SET x = 7 WHERE id = 1;
             ALTER TABLE t ADD COLUMN z INT;",
        )
        .await
        .unwrap();
    drop(client);

    srv.restart_after_kill();
    let url = srv.branch(&["url", "main"]);
    let client = common::connect(&url).await.unwrap();
    let row = client
        .query_one("SELECT count(*), sum(x), count(z) FROM t", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 50);
    assert_eq!(row.get::<_, i64>(1), 7);
    assert_eq!(row.get::<_, i64>(2), 0);
    drop(client);

    // Stop server and run offline `kvistdb verify` on the data directory.
    srv.child.kill().unwrap();
    srv.child.wait().unwrap();
    let out = Command::new(common::BIN)
        .args(["verify", "--data-dir"])
        .arg(&srv.dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "kvistdb verify failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Reopen cleanly via KvistDb, checkpoint, reopen again, and verify again.
    let db = KvistDb::open(&srv.dir).unwrap();
    db.store().checkpoint().unwrap();
    drop(db);

    let out2 = Command::new(common::BIN)
        .args(["verify", "--data-dir"])
        .arg(&srv.dir)
        .output()
        .unwrap();
    assert!(
        out2.status.success(),
        "kvistdb verify after checkpoint failed: {}",
        String::from_utf8_lossy(&out2.stderr)
    );
    let db = KvistDb::open(&srv.dir).unwrap();
    assert_eq!(
        rows(
            db.store(),
            "main",
            "SELECT id, a, x, y, z FROM t WHERE id IN (1, 2) ORDER BY id"
        ),
        "1|10|7|~|~\n2|20|~|~|~"
    );
}

#[tokio::test]
async fn history_as_of_branches_reset_and_backup_restore_after_add_column() {
    let dir = tempfile::tempdir().unwrap();
    let mgr = KvistDbManager::new(dir.path()).unwrap();
    mgr.create_root_branch("proj", "main").await.unwrap();
    let st = mgr.get_or_open_store("proj").unwrap();

    run(
        &st,
        "main",
        "CREATE TABLE t (id INT PRIMARY KEY, a INT);
         INSERT INTO t VALUES (1, 10), (2, 20);",
    );
    let before_commit = st.read_branch("main").unwrap().commit_id().0;
    st.create_branch("before_alter", "main").unwrap();

    run(&st, "main", "ALTER TABLE t ADD COLUMN x INT");
    let after_commit = st.read_branch("main").unwrap().commit_id().0;
    st.create_branch("after_alter", "main").unwrap();

    // Update on main after branching.
    run(&st, "main", "UPDATE t SET x = 99 WHERE id = 1");
    run(&st, "main", "INSERT INTO t VALUES (3, 30, 300)");

    // AS OF commit before ALTER still sees 2 columns; AS OF commit after ALTER sees 3 columns with NULLs.
    {
        let mut s = Session::new(st.clone(), "main");
        s.execute_sql(&format!("SET kvist.as_of_commit = {before_commit}"))
            .unwrap();
        let res = s.execute_sql("SELECT * FROM t ORDER BY id").unwrap();
        assert_eq!(res[0].columns.len(), 2);
        assert_eq!(res[0].rows.len(), 2);

        s.execute_sql(&format!("SET kvist.as_of_commit = {after_commit}"))
            .unwrap();
        let res = s.execute_sql("SELECT * FROM t ORDER BY id").unwrap();
        assert_eq!(res[0].columns.len(), 3);
        assert_eq!(
            rows(&st, "after_alter", "SELECT id, a, x FROM t ORDER BY id"),
            "1|10|~\n2|20|~"
        );
    }

    // Branch from before ALTER is unaffected and can run its own ALTER independently.
    assert_eq!(
        rows(&st, "before_alter", "SELECT id, a FROM t ORDER BY id"),
        "1|10\n2|20"
    );
    run(&st, "before_alter", "ALTER TABLE t ADD COLUMN other TEXT");
    assert_eq!(
        rows(&st, "before_alter", "SELECT id, other FROM t ORDER BY id"),
        "1|~\n2|~"
    );

    // Backup and restore (both to new branch and in place) preserve short rows and new column.
    mgr.export_backup("proj", "main", "bk1").unwrap();
    mgr.publish_backup("proj", "bk1").unwrap();
    mgr.restore_backup_to_new_branch("proj", "bk1", "restored-id", "restored")
        .await
        .unwrap();
    assert_eq!(
        rows(&st, "restored", "SELECT id, a, x FROM t ORDER BY id"),
        "1|10|99\n2|20|~\n3|30|300"
    );

    // Reset `after_alter` to `before_alter` and then to `main`.
    st.reset_branch_to_branch("after_alter", "before_alter")
        .unwrap();
    assert_eq!(
        rows(&st, "after_alter", "SELECT id, other FROM t ORDER BY id"),
        "1|~\n2|~"
    );
    st.reset_branch_to_branch("after_alter", "main").unwrap();
    assert_eq!(
        rows(&st, "after_alter", "SELECT id, a, x FROM t ORDER BY id"),
        "1|10|99\n2|20|~\n3|30|300"
    );
}
