//! Multi-branch PG v3 wire integration tests for `#535` (`pg_partition_root`)
//! and `@supabase/pg-delta` database fingerprinting (`pg_control_system` + `pg_database.oid`).

use std::sync::Arc;

use kvist_db::KvistDb;
use kvist_wire::PgWireServer;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::NoTls;

async fn connect_branch(
    port: u16,
    branch: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    let url = format!(
        "postgresql://postgres@127.0.0.1:{port}/postgres?options=-ckvist.branch%3D{branch}"
    );
    let (client, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    let bg = tokio::spawn(async move {
        let _ = conn.await;
    });
    (client, bg)
}

#[tokio::test]
async fn pg_delta_branch_fingerprints_and_partition_root_over_wire() {
    let db = KvistDb::open_in_memory().unwrap();
    db.session()
        .execute_sql("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.create_branch("desired", "main").unwrap();
    db.session_on("desired")
        .unwrap()
        .execute_sql("ALTER TABLE items ADD COLUMN active BOOLEAN DEFAULT true")
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = Arc::new(PgWireServer::new(db.store().clone()));
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let srv_handle = tokio::spawn({
        let server = Arc::clone(&server);
        async move {
            let _ = server.serve_listener(listener, &mut shutdown_rx).await;
        }
    });

    let (main_client_1, c1) = connect_branch(port, "main").await;
    let (main_client_2, c2) = connect_branch(port, "main").await;
    let (desired_client, c3) = connect_branch(port, "desired").await;

    // 1. pg-delta databaseHash inputs: (system_identifier, pg_database.oid)
    let fp_sql = "SELECT s.system_identifier, d.oid::int8
                  FROM pg_catalog.pg_control_system() s, pg_catalog.pg_database d
                  WHERE d.datname = current_database()";

    let row_m1 = main_client_1.query_one(fp_sql, &[]).await.unwrap();
    let row_m2 = main_client_2.query_one(fp_sql, &[]).await.unwrap();
    let row_d = desired_client.query_one(fp_sql, &[]).await.unwrap();

    let (sys_m1, oid_m1): (i64, i64) = (row_m1.get(0), row_m1.get(1));
    let (sys_m2, oid_m2): (i64, i64) = (row_m2.get(0), row_m2.get(1));
    let (sys_d, oid_d): (i64, i64) = (row_d.get(0), row_d.get(1));

    assert!(sys_m1 > 0);
    assert_eq!(sys_m1, sys_m2);
    assert_eq!(sys_m1, sys_d);
    assert_eq!(
        oid_m1, oid_m2,
        "same branch must yield same pg_database.oid"
    );
    assert_ne!(
        oid_m1, oid_d,
        "distinct branches must yield distinct pg_database.oid for pg-delta databaseHash"
    );

    // 2. Issue #535 repros over PG v3 wire protocol.
    let root: Option<String> = main_client_1
        .query_one("SELECT pg_partition_root('items'::regclass)", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(root.as_deref(), Some("items"));

    let missing_root: Option<String> = main_client_1
        .query_one("SELECT pg_partition_root(12345::oid)", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(missing_root, None);

    let cte_rows = desired_client
        .query(
            "WITH proot AS (
               SELECT c.oid, pg_partition_root(c.oid) AS root
               FROM pg_class c
               WHERE c.relispartition
             )
             SELECT COALESCE(pr.root, i.inhparent)
             FROM pg_class c
             LEFT JOIN proot pr ON pr.oid = c.oid
             LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
             LIMIT 1",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(cte_rows.len(), 1);
    let parent_oid: Option<u32> = cte_rows[0].get(0);
    assert_eq!(parent_oid, None);

    // 3. pg-delta session setup settings over wire.
    let guc_row = desired_client
        .query_one(
            "SELECT current_setting('max_locks_per_transaction'),
                    current_setting('max_connections'),
                    current_setting('max_prepared_transactions'),
                    set_config('jit', 'off', true)",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(guc_row.get::<_, String>(0), "64");
    assert_eq!(guc_row.get::<_, String>(1), "100");
    assert_eq!(guc_row.get::<_, String>(2), "0");
    assert_eq!(guc_row.get::<_, String>(3), "off");

    desired_client
        .batch_execute("BEGIN; SET LOCAL search_path TO 'pg_catalog'; COMMIT;")
        .await
        .unwrap();

    drop(main_client_1);
    drop(main_client_2);
    drop(desired_client);
    let _ = shutdown_tx.send(true);
    srv_handle.abort();
    let _ = c1.await;
    let _ = c2.await;
    let _ = c3.await;
}
