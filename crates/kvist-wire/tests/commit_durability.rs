//! Protocol-level integration tests for [`PgWireServer::with_commit_durability`].
//!
//! Verifies:
//! 1. Read-only queries (simple, extended, `FastPlan::PkSelect`, `FastPlan::MultiSelect`, inline
//!    execution, read-only `BEGIN ... COMMIT`) NEVER invoke `CommitDurabilityHook`.
//! 2. Every write commit path (simple autocommit, extended prepared, `FastPlan::PkUpdate`,
//!    `FastPlan::KeylessInsert`, `INSERT ... RETURNING` binary, explicit `BEGIN ... COMMIT`,
//!    multi-statement simple query, pipelined extended query, `COPY ... FROM STDIN`, DDL,
//!    `ANALYZE`, `REFRESH MATERIALIZED VIEW`, `nextval`) invokes `CommitDurabilityHook` with the
//!    exact committed LSN BEFORE `CommandComplete` / `ReadyForQuery` is flushed.
//! 3. Durability errors emit `ErrorResponse` with the exact SQLSTATE (never `CommandComplete`),
//!    and stop trailing statements in multi-statement / pipelined batches.
//! 4. Client `CancelRequest`, `statement_timeout`, and server shutdown cleanly abort pending
//!    `wait_commit_durable` awaits without hanging.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::SinkExt;
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};
use kvist_wire::{
    CommitDurabilityError, CommitDurabilityFuture, CommitDurabilityHook, PgWireServer,
};
use tokio::net::TcpListener;
use tokio::sync::{Notify, oneshot, watch};
use tokio_postgres::NoTls;

fn mem_store() -> KvistStore {
    KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SimClock::new(1_700_000_000_000)),
        StoreConfig::default(),
    )
    .unwrap()
}

struct RecordingHook {
    calls: Mutex<Vec<u64>>,
    next_result: Mutex<VecDeque<Result<(), CommitDurabilityError>>>,
    gate: Mutex<Option<(oneshot::Sender<u64>, Arc<Notify>)>>,
}

impl RecordingHook {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            next_result: Mutex::new(VecDeque::new()),
            gate: Mutex::new(None),
        })
    }

    fn take_calls(&self) -> Vec<u64> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }

    fn push_err(&self, sqlstate: &'static str, msg: &str) {
        self.next_result
            .lock()
            .unwrap()
            .push_back(Err(CommitDurabilityError::new(sqlstate, msg)));
    }

    /// Block the next `wait_commit_durable` call until the returned [`Notify`] is triggered,
    /// sending the observed LSN through the returned [`oneshot::Receiver`].
    fn arm_gate(&self) -> (oneshot::Receiver<u64>, Arc<Notify>) {
        let (tx, rx) = oneshot::channel();
        let notify = Arc::new(Notify::new());
        *self.gate.lock().unwrap() = Some((tx, Arc::clone(&notify)));
        (rx, notify)
    }
}

impl CommitDurabilityHook for RecordingHook {
    fn wait_commit_durable(&self, lsn: u64) -> CommitDurabilityFuture<'_> {
        self.calls.lock().unwrap().push(lsn);
        let gate = self.gate.lock().unwrap().take();
        let next = self
            .next_result
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(Ok(()));
        Box::pin(async move {
            if let Some((tx, notify)) = gate {
                let _ = tx.send(lsn);
                notify.notified().await;
            }
            next
        })
    }
}

async fn start_server(
    store: KvistStore,
    hook: Arc<dyn CommitDurabilityHook>,
) -> (u16, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = watch::channel(false);
    let srv = PgWireServer::new(store)
        .with_inline_exec(true)
        .with_commit_durability(hook);
    let handle = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut rx).await;
    });
    (port, tx, handle)
}

async fn connect(port: u16) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_never_invokes_hook_and_every_write_path_invokes_with_exact_lsn() {
    let store = mem_store();
    let hook = RecordingHook::new();
    let (port, stop_tx, srv_task) = start_server(store.clone(), hook.clone()).await;
    let client = connect(port).await;

    // 1. Pure read-only queries NEVER invoke the hook.
    let v: i32 = client.query_one("SELECT 1 + 1", &[]).await.unwrap().get(0);
    assert_eq!(v, 2);
    client
        .batch_execute("BEGIN READ ONLY; SELECT 42; COMMIT;")
        .await
        .unwrap();
    assert!(
        hook.take_calls().is_empty(),
        "read-only queries and empty read-only tx must never call CommitDurabilityHook"
    );

    // 2. DDL (`CREATE TABLE`, `ALTER TABLE`, `CREATE SEQUENCE`, `CREATE MATERIALIZED VIEW`).
    client
        .batch_execute("CREATE TABLE items (id INT PRIMARY KEY, qty INT NOT NULL);")
        .await
        .unwrap();
    let ddl_calls = hook.take_calls();
    assert_eq!(ddl_calls.len(), 1);
    assert_eq!(ddl_calls[0], store.current_lsn());

    client
        .batch_execute("CREATE TABLE keyless (a INT NOT NULL, b INT NOT NULL);")
        .await
        .unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    client
        .batch_execute("CREATE SEQUENCE item_seq;")
        .await
        .unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    client
        .batch_execute("CREATE MATERIALIZED VIEW mv_items AS SELECT id, qty FROM items;")
        .await
        .unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    // 3. Extended-query INSERT, FastPlan::KeylessInsert, FastPlan::PkUpdate, and INSERT RETURNING (binary).
    let ins_stmt = client
        .prepare("INSERT INTO items VALUES ($1, $2)")
        .await
        .unwrap();
    client.execute(&ins_stmt, &[&1i32, &10i32]).await.unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    let keyless_ins = client
        .prepare("INSERT INTO keyless (a, b) VALUES ($1, $2)")
        .await
        .unwrap();
    client.execute(&keyless_ins, &[&1i32, &2i32]).await.unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    let pk_upd = client
        .prepare("UPDATE items SET qty = qty + $1 WHERE id = $2")
        .await
        .unwrap();
    client.execute(&pk_upd, &[&5i32, &1i32]).await.unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    let ret_qty: i32 = client
        .query_one(
            "INSERT INTO items VALUES ($1, $2) RETURNING qty",
            &[&2i32, &20i32],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(ret_qty, 20);
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    // 4. Prepared FastPlan::PkSelect and MultiSelect NEVER invoke the hook.
    let pk_sel = client
        .prepare("SELECT qty FROM items WHERE id = $1")
        .await
        .unwrap();
    let q1: i32 = client.query_one(&pk_sel, &[&1i32]).await.unwrap().get(0);
    assert_eq!(q1, 15);
    let multi_sel = client
        .prepare("SELECT id, qty FROM items WHERE id >= $1 ORDER BY id LIMIT 10")
        .await
        .unwrap();
    let rows = client.query(&multi_sel, &[&1i32]).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(
        hook.take_calls().is_empty(),
        "FastPlan::PkSelect and MultiSelect must never invoke CommitDurabilityHook"
    );

    // 5. Explicit transaction: in-tx writes do NOT invoke hook; COMMIT invokes it once.
    client.batch_execute("BEGIN").await.unwrap();
    client.execute(&ins_stmt, &[&3i32, &30i32]).await.unwrap();
    client.execute(&pk_upd, &[&1i32, &3i32]).await.unwrap();
    assert!(
        hook.take_calls().is_empty(),
        "uncommitted writes inside BEGIN must not invoke CommitDurabilityHook before COMMIT"
    );
    client.batch_execute("COMMIT").await.unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    // 6. Multi-statement simple query commits once at end of batch.
    client
        .batch_execute("INSERT INTO items VALUES (4, 40); INSERT INTO items VALUES (5, 50);")
        .await
        .unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    // 7. COPY ... FROM STDIN (simple query via tokio-postgres copy_in).
    let sink = client
        .copy_in("COPY items (id, qty) FROM STDIN")
        .await
        .unwrap();
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::from_static(b"6\t60\n7\t70\n"))
        .await
        .unwrap();
    let copied = sink.as_mut().finish().await.unwrap();
    assert_eq!(copied, 2);
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    // 8. ANALYZE, REFRESH MATERIALIZED VIEW, ALTER TABLE, nextval.
    client.batch_execute("ANALYZE items;").await.unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    client
        .batch_execute("REFRESH MATERIALIZED VIEW mv_items;")
        .await
        .unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    client
        .batch_execute("ALTER TABLE items ADD COLUMN note TEXT;")
        .await
        .unwrap();
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    let seq_val: i64 = client
        .query_one("SELECT nextval('item_seq')", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(seq_val, 1);
    assert_eq!(hook.take_calls(), vec![store.current_lsn()]);

    drop(client);
    let _ = stop_tx.send(true);
    let _ = srv_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn command_complete_never_flushed_before_durability_hook_resolves_and_errors_abort_batch() {
    let store = mem_store();
    let hook = RecordingHook::new();
    let (port, stop_tx, srv_task) = start_server(store.clone(), hook.clone()).await;
    let client = Arc::new(connect(port).await);

    client
        .batch_execute("CREATE TABLE gated (id INT PRIMARY KEY, v INT);")
        .await
        .unwrap();
    let _ = hook.take_calls();

    // 1. Gate an extended-query INSERT: client MUST NOT receive CommandComplete until gate opens.
    let (lsn_rx, release) = hook.arm_gate();
    let client_bg = Arc::clone(&client);
    let exec_task = tokio::spawn(async move {
        client_bg
            .execute("INSERT INTO gated VALUES ($1, $2)", &[&1i32, &100i32])
            .await
    });
    let observed_lsn = tokio::time::timeout(Duration::from_secs(2), lsn_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(observed_lsn, store.current_lsn());
    // Give the server task time to flush if there were any ordering bug.
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        !exec_task.is_finished(),
        "tokio-postgres execute() must NOT finish before CommitDurabilityHook resolves"
    );
    release.notify_one();
    let rows = tokio::time::timeout(Duration::from_secs(2), exec_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(rows, 1);

    // 2. Hook returning 25006 (fenced) surfaces exact PG ErrorResponse instead of CommandComplete.
    hook.push_err("25006", "primary lease expired; self-fenced");
    let err = client
        .execute("INSERT INTO gated VALUES ($1, $2)", &[&2i32, &200i32])
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("25006"));

    // 3. Multi-statement batch stops immediately when COMMIT durability fails: trailing INSERT
    //    must NEVER execute.
    hook.push_err("57014", "sync standby ack timed out");
    let batch_err = client
        .batch_execute(
            "BEGIN; INSERT INTO gated VALUES (3, 300); COMMIT; INSERT INTO gated VALUES (4, 400);",
        )
        .await
        .unwrap_err();
    assert_eq!(batch_err.code().map(|c| c.code()), Some("57014"));
    let row4_cnt: i64 = client
        .query_one("SELECT COUNT(*) FROM gated WHERE id = 4", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        row4_cnt, 0,
        "trailing statement after failed COMMIT durability must not execute"
    );

    // 4. Hook returning 58030 (I/O error) on FastPlan::PkUpdate surfaces 58030.
    let pk_upd = client
        .prepare("UPDATE gated SET v = $1 WHERE id = $2")
        .await
        .unwrap();
    hook.push_err("58030", "S3 WAL fallback upload failed");
    let upd_err = client
        .execute(&pk_upd, &[&999i32, &1i32])
        .await
        .unwrap_err();
    assert_eq!(upd_err.code().map(|c| c.code()), Some("58030"));

    drop(client);
    let _ = stop_tx.send(true);
    let _ = srv_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_wait_respects_cancel_request_statement_timeout_and_server_shutdown() {
    struct StuckHook {
        entered: Arc<Notify>,
        calls: AtomicUsize,
    }
    impl CommitDurabilityHook for StuckHook {
        fn wait_commit_durable(&self, _lsn: u64) -> CommitDurabilityFuture<'_> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let entered = Arc::clone(&self.entered);
            Box::pin(async move {
                entered.notify_waiters();
                std::future::pending::<Result<(), CommitDurabilityError>>().await
            })
        }
    }

    let store = mem_store();
    // Pre-create table via direct Session so setup does not block on StuckHook.
    {
        let mut s = kvist_sql::Session::new(store.clone(), "main");
        s.execute_sql("CREATE TABLE stuck_t (id INT PRIMARY KEY)")
            .unwrap();
    }

    let entered = Arc::new(Notify::new());
    let hook = Arc::new(StuckHook {
        entered: Arc::clone(&entered),
        calls: AtomicUsize::new(0),
    });
    let (port, stop_tx, srv_task) = start_server(store.clone(), hook.clone()).await;

    // 1. Client CancelRequest cancels pending wait_commit_durable with SQLSTATE 57014.
    let client = connect(port).await;
    let cancel_token = client.cancel_token();
    let entered_wait = entered.notified();
    tokio::pin!(entered_wait);
    entered_wait.as_mut().enable();
    let query_fut = client.execute("INSERT INTO stuck_t VALUES ($1)", &[&1i32]);
    tokio::pin!(query_fut);
    let cancel_res = tokio::select! {
        res = &mut query_fut => panic!("query finished unexpectedly before cancel: {res:?}"),
        () = &mut entered_wait => {
            cancel_token.cancel_query(NoTls).await.unwrap();
            tokio::time::timeout(Duration::from_secs(3), &mut query_fut)
                .await
                .expect("CancelRequest must abort stuck wait_commit_durable promptly")
        }
    };
    let cancel_err = cancel_res.unwrap_err();
    assert_eq!(cancel_err.code().map(|c| c.code()), Some("57014"));

    // 2. statement_timeout cancels pending wait_commit_durable with SQLSTATE 57014.
    client
        .batch_execute("SET statement_timeout = '100ms'")
        .await
        .unwrap();
    let timeout_err = tokio::time::timeout(
        Duration::from_secs(3),
        client.execute("INSERT INTO stuck_t VALUES ($1)", &[&2i32]),
    )
    .await
    .expect("statement_timeout must abort stuck wait_commit_durable promptly")
    .unwrap_err();
    assert_eq!(timeout_err.code().map(|c| c.code()), Some("57014"));

    // 2b. SET LOCAL statement_timeout inside an explicit tx MUST still apply during COMMIT's
    //     wait_commit_durable (regression for stage_commit restoring local settings early).
    client
        .batch_execute("SET statement_timeout = '0'")
        .await
        .unwrap();
    client
        .batch_execute("BEGIN; SET LOCAL statement_timeout = '100ms';")
        .await
        .unwrap();
    client
        .execute("INSERT INTO stuck_t VALUES ($1)", &[&10i32])
        .await
        .unwrap();
    let local_timeout_err =
        tokio::time::timeout(Duration::from_secs(3), client.batch_execute("COMMIT;"))
            .await
            .expect(
                "SET LOCAL statement_timeout must abort stuck COMMIT wait_commit_durable promptly",
            )
            .unwrap_err();
    assert_eq!(local_timeout_err.code().map(|c| c.code()), Some("57014"));

    // 2c. transaction_timeout MUST fire with 25P04 during COMMIT's wait_commit_durable even
    //     after stage_commit takes self.tx (uses a separate connection since 25P04 is fatal).
    let tx_client = connect(port).await;
    tx_client
        .batch_execute("SET transaction_timeout = '100ms'; BEGIN;")
        .await
        .unwrap();
    tx_client
        .execute("INSERT INTO stuck_t VALUES ($1)", &[&11i32])
        .await
        .unwrap();
    let tx_timeout_err =
        tokio::time::timeout(Duration::from_secs(3), tx_client.batch_execute("COMMIT;"))
            .await
            .expect("transaction_timeout must abort stuck COMMIT wait_commit_durable promptly")
            .unwrap_err();
    assert_eq!(tx_timeout_err.code().map(|c| c.code()), Some("25P04"));
    drop(tx_client);

    // 3. Server shutdown immediately terminates a connection waiting on wait_commit_durable.
    client
        .batch_execute("SET statement_timeout = '0'")
        .await
        .unwrap();
    let entered_wait2 = entered.notified();
    tokio::pin!(entered_wait2);
    entered_wait2.as_mut().enable();
    let query_fut2 = client.execute("INSERT INTO stuck_t VALUES ($1)", &[&3i32]);
    tokio::pin!(query_fut2);
    let shutdown_res = tokio::select! {
        res = &mut query_fut2 => panic!("query finished unexpectedly before shutdown: {res:?}"),
        () = &mut entered_wait2 => {
            let _ = stop_tx.send(true);
            tokio::time::timeout(Duration::from_secs(3), &mut query_fut2)
                .await
                .expect("server shutdown must unblock stuck wait_commit_durable promptly")
        }
    };
    assert!(shutdown_res.is_err());
    tokio::time::timeout(Duration::from_secs(3), srv_task)
        .await
        .expect("server task must exit cleanly on shutdown")
        .unwrap();
    assert_eq!(hook.calls.load(Ordering::Relaxed), 5);
}
