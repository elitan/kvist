//! End-to-end Phase 1b HA tests:
//! 1. PostgreSQL driver failover primitives (`pg_is_in_recovery()`, `SHOW transaction_read_only`,
//!    `SHOW default_transaction_read_only`, `SHOW in_hot_standby`, `ParameterStatus`, SQLSTATE
//!    `25006` fail-closed write rejection including `FastPlan` updates/inserts).
//! 2. Zero-RPO compact WAL-frame streaming (`KWAL`) + term-stamped `KACK` + `StandbyWatermark` +
//!    primary failover + stale primary fencing + `kvistdb verify` on promoted standby.

use std::io::ErrorKind;
use std::time::Duration;

use kvist_db::cli::verify_dir;
use kvist_db::{
    KvistDb, ReplicationPrimary, ReplicationReplica, Session, StoreRole, Value, WalStandbyReplica,
};
use kvist_store::{KvistStore, StoreConfig};
use kvist_wire::PgWireServer;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::watch;

async fn start_pg_wire(
    store: KvistStore,
) -> (
    tokio_postgres::Client,
    watch::Sender<bool>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut rx) = watch::channel(false);
    let srv = PgWireServer::new(store);
    let server_handle = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut rx).await;
    });
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=postgres dbname=postgres",
            addr.port()
        ),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    (client, tx, server_handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_failover_primitives_standby_fenced_promote_and_fastplan_fencing() {
    let dir = TempDir::new().unwrap();
    let store = KvistStore::open(dir.path(), StoreConfig::default()).unwrap();
    store.promote_to_primary(1).unwrap();

    // Seed both a PK table (FastPlan::PkUpdate) and a keyless table (FastPlan::KeylessInsert).
    {
        let mut sess = Session::new(store.clone(), "main");
        sess.execute_sql(
            "CREATE TABLE accounts (id INT PRIMARY KEY, balance INT);
             INSERT INTO accounts VALUES (1, 100);
             CREATE TABLE events (kind INT, val INT);",
        )
        .unwrap();
    }

    // Demote store to Standby (term 1).
    store.demote_to_standby(1).unwrap();
    assert_eq!(store.role(), StoreRole::Standby { term: 1 });

    let (client, stop_tx, server_handle) = start_pg_wire(store.clone()).await;

    // 1. Standby reports pg_is_in_recovery() = true and read-only GUCs = on.
    let in_rec: bool = client
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(in_rec);

    let ro: String = client
        .query_one("SHOW transaction_read_only", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(ro, "on");

    let def_ro: String = client
        .query_one("SHOW default_transaction_read_only", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(def_ro, "on");

    let hot: String = client
        .query_one("SHOW in_hot_standby", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(hot, "on");

    // current_setting(...) must match SHOW on Standby (never stale "off"!).
    for guc in [
        "transaction_read_only",
        "default_transaction_read_only",
        "in_hot_standby",
    ] {
        let cur: String = client
            .query_one("SELECT current_setting($1)", &[&guc])
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            cur, "on",
            "current_setting('{guc}') must be 'on' on standby"
        );
    }

    // Reads succeed on standby.
    let bal: i32 = client
        .query_one("SELECT balance FROM accounts WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(bal, 100);

    // 2. Every write form (including prepared FastPlan::PkUpdate & FastPlan::KeylessInsert,
    //    DDL, and BEGIN READ WRITE) MUST fail closed with SQLSTATE 25006!
    let fast_upd = client
        .prepare("UPDATE accounts SET balance = $1 WHERE id = $2")
        .await
        .unwrap();
    let fast_ins = client
        .prepare("INSERT INTO events (kind, val) VALUES ($1, $2)")
        .await
        .unwrap();

    for err in [
        client
            .execute(&fast_upd, &[&200i32, &1i32])
            .await
            .unwrap_err(),
        client
            .execute(&fast_ins, &[&1i32, &42i32])
            .await
            .unwrap_err(),
        client
            .simple_query("INSERT INTO accounts VALUES (2, 200)")
            .await
            .unwrap_err(),
        client
            .simple_query("CREATE TABLE nope (id INT)")
            .await
            .unwrap_err(),
        client.simple_query("BEGIN READ WRITE").await.unwrap_err(),
        client
            .query_one(
                "SELECT set_config('transaction_read_only', 'off', false)",
                &[],
            )
            .await
            .unwrap_err(),
    ] {
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("25006"),
            "expected SQLSTATE 25006 on standby, got {err:?}"
        );
    }

    // Write-mode LOCK TABLE inside a transaction must also fail closed with SQLSTATE 25006.
    client.batch_execute("BEGIN").await.unwrap();
    let lock_err = client
        .simple_query("LOCK TABLE accounts IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap_err();
    assert_eq!(lock_err.code().map(|c| c.code()), Some("25006"));
    client.batch_execute("ROLLBACK").await.unwrap();

    // 3. Promote to Primary (term 2) -> pg_is_in_recovery() flips to false, SHOW flips to off,
    //    and both FastPlan and general writes succeed cleanly on the SAME connection!
    store.promote_to_primary(2).unwrap();
    let in_rec: bool = client
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(!in_rec);

    let ro: String = client
        .query_one("SHOW transaction_read_only", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(ro, "off");

    let def_ro: String = client
        .query_one("SHOW default_transaction_read_only", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(def_ro, "off");

    let hot: String = client
        .query_one("SHOW in_hot_standby", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(hot, "off");

    assert_eq!(
        client.execute(&fast_upd, &[&555i32, &1i32]).await.unwrap(),
        1
    );
    assert_eq!(
        client.execute(&fast_ins, &[&7i32, &99i32]).await.unwrap(),
        1
    );

    let bal: i32 = client
        .query_one("SELECT balance FROM accounts WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(bal, 555);

    // 4. Fence primary (term 2) while prepared FastPlan statements are already hot on the
    //    connection -> FastPlan writes MUST immediately fail closed with SQLSTATE 25006!
    store.fence(2).unwrap();
    let in_rec: bool = client
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(in_rec);

    let ro: String = client
        .query_one("SHOW transaction_read_only", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(ro, "on");

    for err in [
        client
            .execute(&fast_upd, &[&999i32, &1i32])
            .await
            .unwrap_err(),
        client
            .execute(&fast_ins, &[&8i32, &100i32])
            .await
            .unwrap_err(),
    ] {
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("25006"),
            "cached FastPlan write must fail closed with 25006 when fenced, got {err:?}"
        );
    }

    // Balance was NOT mutated by fenced writes.
    let bal: i32 = client
        .query_one("SELECT balance FROM accounts WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(bal, 555);

    drop(client);
    let _ = stop_tx.send(true);
    let _ = server_handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_rpo_wal_frame_streaming_kack_failover_stale_fencing_and_verify() {
    let dir = TempDir::new().unwrap();
    let prim_dir = dir.path().join("primary");
    let stby_dir = dir.path().join("standby");

    // 1. Initialize Primary at PacificA term 1 with initial schema & seed row.
    let prim_db = KvistDb::open(&prim_dir).unwrap();
    prim_db
        .store()
        .set_cluster_id(0x1122_3344_5566_7788)
        .unwrap();
    prim_db.store().promote_to_primary(1).unwrap();
    prim_db
        .execute(
            "CREATE TABLE ledger (id INT PRIMARY KEY, note TEXT, amt INT);
             INSERT INTO ledger VALUES (0, 'genesis', 0);",
        )
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let prim_addr = listener.local_addr().unwrap();
    let (prim_stop_tx, prim_stop_rx) = watch::channel(false);
    let primary_srv =
        ReplicationPrimary::new(prim_db.store().clone()).with_secret("ha-phase1b-secret");
    let watermark = primary_srv.standby_watermark();
    let prim_task = tokio::spawn(async move {
        let _ = primary_srv.serve(listener, prim_stop_rx).await;
    });

    // 2. Start hot-standby WAL follower: bootstraps via 4KB KREP, then switches to compact KWAL!
    let (stby_stop_tx, stby_stop_rx) = watch::channel(false);
    let follower = WalStandbyReplica::new(prim_addr, &stby_dir)
        .with_secret("ha-phase1b-secret")
        .spawn_follower(Duration::from_millis(25), stby_stop_rx);

    let init_lsn = prim_db.store().current_lsn();
    watermark
        .wait_for_lsn(1, init_lsn, Duration::from_secs(5))
        .await
        .unwrap();

    // 3. Stream 25 small single-row commits over compact WAL frames and wait on StandbyWatermark
    //    after each commit (Zero-RPO synchronous commit!).
    for i in 1..=25i64 {
        prim_db
            .execute(&format!(
                "INSERT INTO ledger VALUES ({i}, 'tx-{i}', {});",
                i * 10
            ))
            .unwrap();
        let target_lsn = prim_db.store().current_lsn();
        let confirmed_lsn = watermark
            .wait_for_lsn(1, target_lsn, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(confirmed_lsn >= target_lsn);
        assert_eq!(watermark.durable_term(), 1);
    }

    // Verify compact WAL-frame shipping transferred far less than 4KB per small commit!
    let status = follower.status();
    assert!(
        status.wal_frames_received >= 25,
        "expected >= 25 streamed WAL frames, got {status:?}"
    );
    assert!(
        status.wal_bytes_received < 25 * 4096,
        "compact WAL frames must be much smaller than 4KB pages per commit: {} bytes",
        status.wal_bytes_received
    );

    // Standby serves live read-only SQL with all 26 rows while rejecting writes with 25006.
    {
        let stby_store = follower.store().expect("standby store installed");
        assert_eq!(stby_store.role(), StoreRole::Standby { term: 1 });
        let mut sess = Session::new((*stby_store).clone(), "main");
        let rec = sess.execute_sql("SELECT pg_is_in_recovery();").unwrap();
        assert_eq!(rec[0].rows[0][0], Value::Bool(true));

        let cnt = sess
            .execute_sql("SELECT COUNT(*), SUM(amt) FROM ledger;")
            .unwrap();
        assert_eq!(cnt[0].rows[0][0], Value::Int64(26));
        assert_eq!(cnt[0].rows[0][1], Value::Int64(3250));

        let write_err = sess
            .execute_sql("INSERT INTO ledger VALUES (999, 'nope', 1);")
            .unwrap_err();
        assert_eq!(write_err.sqlstate(), "25006");
    }

    // 4. Simulate primary crash/failover: stop primary server & standby follower, promote standby
    //    in-place to term 2!
    let _ = prim_stop_tx.send(true);
    let _ = prim_task.await;
    let _ = stby_stop_tx.send(true);
    let stby_store = follower.store().expect("standby store installed");
    follower.join().await.unwrap();

    stby_store.promote_to_primary(2).unwrap();
    assert_eq!(stby_store.role(), StoreRole::Primary { term: 2 });

    // 0 committed rows lost + new term-2 writes succeed cleanly!
    {
        let mut sess = Session::new((*stby_store).clone(), "main");
        let rec = sess.execute_sql("SELECT pg_is_in_recovery();").unwrap();
        assert_eq!(rec[0].rows[0][0], Value::Bool(false));
        let ro = sess.execute_sql("SHOW transaction_read_only;").unwrap();
        assert_eq!(ro[0].rows[0][0], Value::Text("off".into()));

        sess.execute_sql("INSERT INTO ledger VALUES (26, 'post-failover', 260);")
            .unwrap();
        let cnt = sess
            .execute_sql("SELECT COUNT(*), SUM(amt) FROM ledger;")
            .unwrap();
        assert_eq!(cnt[0].rows[0][0], Value::Int64(27));
        assert_eq!(cnt[0].rows[0][1], Value::Int64(3510));
    }

    // 5. Stale primary (still at term 1) MUST be rejected by any standby at term 2 (both KWAL and
    //    KREP page sync)!
    let stale_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stale_addr = stale_listener.local_addr().unwrap();
    let (stale_stop_tx, stale_stop_rx) = watch::channel(false);
    let stale_srv =
        ReplicationPrimary::new(prim_db.store().clone()).with_secret("ha-phase1b-secret");
    let stale_task = tokio::spawn(async move {
        let _ = stale_srv.serve(stale_listener, stale_stop_rx).await;
    });

    // (a) KREP page sync with min_term=2 rejects stale term-1 primary.
    let term2_page_dir = dir.path().join("term2-page-replica");
    let mut page_replica = ReplicationReplica::new(stale_addr, &term2_page_dir)
        .with_secret("ha-phase1b-secret")
        .with_min_term(2);
    let err = page_replica.sync_once().await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::PermissionDenied);

    // (b) KWAL WAL streaming from stale term-1 primary to a term-2 standby is rejected!
    let term2_wal_dir = dir.path().join("term2-wal-standby");
    {
        let s = KvistStore::open(&term2_wal_dir, StoreConfig::default()).unwrap();
        s.demote_to_standby(2).unwrap();
    }
    let (rej_stop_tx, rej_stop_rx) = watch::channel(false);
    let rej_follower = WalStandbyReplica::new(stale_addr, &term2_wal_dir)
        .with_secret("ha-phase1b-secret")
        .with_min_term(2)
        .spawn_follower(Duration::from_millis(25), rej_stop_rx);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let rej_status = rej_follower.status();
    assert!(
        rej_status.consecutive_errors >= 1,
        "stale primary must be rejected by term-2 WAL standby: {rej_status:?}"
    );
    assert_eq!(rej_status.wal_frames_received, 0);
    let _ = rej_stop_tx.send(true);
    rej_follower.join().await.unwrap();

    let _ = stale_stop_tx.send(true);
    let _ = stale_task.await;

    // 6. Fencing a primary immediately aborts blocked `StandbyWatermark::wait_for_lsn` waiters,
    //    and a fenced node refuses KREP page sync connections!
    let fence_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fence_addr = fence_listener.local_addr().unwrap();
    let (fence_stop_tx, fence_stop_rx) = watch::channel(false);
    let fence_prim_srv =
        ReplicationPrimary::new(prim_db.store().clone()).with_secret("ha-phase1b-secret");
    let fence_wm = fence_prim_srv.standby_watermark();
    let fence_task = tokio::spawn(async move {
        let _ = fence_prim_srv.serve(fence_listener, fence_stop_rx).await;
    });
    let store_for_fence = prim_db.store().clone();
    let fencer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        store_for_fence.fence(2).unwrap();
    });
    let started = std::time::Instant::now();
    let wait_err = fence_wm
        .wait_for_lsn(1, u64::MAX, Duration::from_secs(10))
        .await
        .unwrap_err();
    assert_eq!(wait_err.kind(), ErrorKind::PermissionDenied);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "fencing must wake StandbyWatermark waiter immediately, not wait for timeout"
    );
    fencer.await.unwrap();

    // KREP page sync against the now-fenced node must be rejected (cannot serve pages or advance
    // StandbyWatermark while fenced!).
    let fenced_sync_dir = dir.path().join("from-fenced");
    let mut from_fenced =
        ReplicationReplica::new(fence_addr, &fenced_sync_dir).with_secret("ha-phase1b-secret");
    assert!(from_fenced.sync_once().await.is_err());
    assert_eq!(fence_wm.confirmed_syncs(), 0);
    let _ = fence_stop_tx.send(true);
    let _ = fence_task.await;

    // 7. Close promoted standby store and verify on-disk integrity with `kvistdb verify`!
    drop(stby_store);
    let report = verify_dir(&stby_dir).expect("verify_dir should succeed on promoted standby");
    assert!(
        report.ok,
        "kvistdb verify must pass on promoted standby: {report:?}"
    );
    assert!(report.errors.is_empty());
    assert!(report.commits > 0);
}
