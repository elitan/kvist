use std::sync::Arc;
use std::time::{Duration, Instant};

use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};
use kvist_wire::{
    BranchTier, MAX_PORTALS_PER_CONN, MAX_PREPARED_STATEMENTS_PER_CONN, PgWireServer, SessionLimits,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_postgres::NoTls;

fn test_store() -> KvistStore {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap()
}

async fn start_server(
    server: PgWireServer,
) -> (u16, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let _ = server.serve_listener(listener, &mut rx).await;
    });
    (port, tx, handle)
}

async fn raw_connect(port: u16) -> TcpStream {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let body = b"user\0postgres\0database\0postgres\0\0";
    let mut startup = (body.len() as i32 + 8).to_be_bytes().to_vec();
    startup.extend(196_608i32.to_be_bytes());
    startup.extend(body);
    stream.write_all(&startup).await.unwrap();
    read_until(&mut stream, b'Z').await;
    stream
}

async fn send_frame(stream: &mut TcpStream, kind: u8, payload: &[u8]) {
    let mut msg = vec![kind];
    msg.extend((payload.len() as i32 + 4).to_be_bytes());
    msg.extend(payload);
    stream.write_all(&msg).await.unwrap();
}

async fn read_until(stream: &mut TcpStream, stop: u8) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    loop {
        let kind = stream.read_u8().await.unwrap();
        let len = stream.read_i32().await.unwrap() as usize;
        let mut payload = vec![0u8; len - 4];
        stream.read_exact(&mut payload).await.unwrap();
        out.push((kind, payload));
        if kind == stop {
            return out;
        }
    }
}

fn error_code(frames: &[(u8, Vec<u8>)]) -> Option<String> {
    let (_, body) = frames.iter().find(|(k, _)| *k == b'E')?;
    let mut rest = body.as_slice();
    while let Some((&tag, tail)) = rest.split_first() {
        if tag == 0 {
            break;
        }
        let end = tail.iter().position(|&b| b == 0).unwrap_or(tail.len());
        if tag == b'C' {
            return Some(String::from_utf8_lossy(&tail[..end]).into_owned());
        }
        rest = &tail[(end + 1).min(tail.len())..];
    }
    None
}

fn parse_payload(name: &str, sql: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(name.as_bytes());
    buf.push(0);
    buf.extend_from_slice(sql.as_bytes());
    buf.push(0);
    buf.extend_from_slice(&0u16.to_be_bytes());
    buf
}

fn bind_payload(portal: &str, stmt: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(portal.as_bytes());
    buf.push(0);
    buf.extend_from_slice(stmt.as_bytes());
    buf.push(0);
    buf.extend_from_slice(&0u16.to_be_bytes()); // param format codes
    buf.extend_from_slice(&0u16.to_be_bytes()); // param values
    buf.extend_from_slice(&0u16.to_be_bytes()); // result format codes
    buf
}

fn close_payload(kind: u8, name: &str) -> Vec<u8> {
    let mut buf = vec![kind];
    buf.extend_from_slice(name.as_bytes());
    buf.push(0);
    buf
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg17_transaction_timeout_fires_active_and_idle_over_wire_and_rolls_back() {
    let store = test_store();
    let (port, shutdown_tx, handle) = start_server(PgWireServer::new(store)).await;

    let (check, check_conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = check_conn.await;
    });
    check
        .batch_execute(
            "CREATE TABLE tx_test (id INT PRIMARY KEY, v INT); INSERT INTO tx_test VALUES (1, 10);",
        )
        .await
        .unwrap();

    // 1. Startup parameter `options='-c transaction_timeout=120ms'` accepted and fires during active statement!
    let (active_client, active_conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={port} user=postgres dbname=postgres options='-c transaction_timeout=120ms'"
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = active_conn.await;
    });
    let shown: String = active_client
        .query_one("SHOW transaction_timeout", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(shown, "120ms");

    // Idle outside a transaction is NOT killed by transaction_timeout.
    tokio::time::sleep(Duration::from_millis(180)).await;
    let one: i32 = active_client
        .query_one("SELECT 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(one, 1);

    // Active statement inside BEGIN exceeds transaction_timeout -> 25P04 & uncommitted INSERT rolled back.
    active_client
        .batch_execute("BEGIN; INSERT INTO tx_test VALUES (2, 200);")
        .await
        .unwrap();
    let err = active_client
        .simple_query("SELECT pg_sleep(2)")
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("25P04"));

    let count: i64 = check
        .query_one("SELECT count(*) FROM tx_test", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(count, 1, "active transaction_timeout must roll back row 2");

    // 2. Idle in transaction wakes on transaction_timeout (25P04) and releases row locks!
    let (idle_client, idle_conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={port} user=postgres dbname=postgres options='-c transaction_timeout=120ms'"
        ),
        NoTls,
    )
    .await
    .unwrap();
    let idle_task = tokio::spawn(idle_conn);
    idle_client
        .batch_execute("BEGIN; UPDATE tx_test SET v = 999 WHERE id = 1;")
        .await
        .unwrap();

    let ended = tokio::time::timeout(Duration::from_secs(3), idle_task)
        .await
        .expect("idle transaction must terminate on transaction_timeout")
        .unwrap();
    let err = ended.unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("25P04"));

    // Lock is released and uncommitted update was rolled back cleanly.
    let v: i32 = check
        .query_one("SELECT v FROM tx_test WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(v, 10);
    let updated = check
        .execute("UPDATE tx_test SET v = 11 WHERE id = 1", &[])
        .await
        .unwrap();
    assert_eq!(updated, 1);

    // 3. Unsynced extended-query Parse + Bind + Execute (implicit tx without Sync) must ALSO
    // wake on transaction_timeout (25P04) and release its row lock!
    let mut unsynced = raw_connect(port).await;
    send_frame(&mut unsynced, b'Q', b"SET transaction_timeout = '120ms'\0").await;
    read_until(&mut unsynced, b'Z').await;
    send_frame(
        &mut unsynced,
        b'P',
        &parse_payload("u1", "UPDATE tx_test SET v = 777 WHERE id = 1"),
    )
    .await;
    send_frame(&mut unsynced, b'B', &bind_payload("", "u1")).await;
    // Execute ("", max_rows=0) followed by Flush ('H'), deliberately omitting Sync ('S').
    send_frame(&mut unsynced, b'E', &[0, 0, 0, 0, 0]).await;
    send_frame(&mut unsynced, b'H', &[]).await;
    let exec_frames = read_until(&mut unsynced, b'C').await;
    assert_eq!(error_code(&exec_frames), None);

    let fatal_frames =
        tokio::time::timeout(Duration::from_secs(3), read_until(&mut unsynced, b'E'))
            .await
            .expect("unsynced implicit tx must terminate on transaction_timeout");
    assert_eq!(error_code(&fatal_frames).as_deref(), Some("25P04"));
    // Uncommitted update was rolled back and lock is free.
    let v_after: i32 = check
        .query_one("SELECT v FROM tx_test WHERE id = 1", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(v_after, 11);

    // 4. Stricter deadline wins while idle: idle_in_transaction (80ms) < transaction_timeout (2s) -> 25P03.
    let (idle_win, idle_win_conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={port} user=postgres dbname=postgres options='-c idle_in_transaction_session_timeout=80ms -c transaction_timeout=2s'"
        ),
        NoTls,
    )
    .await
    .unwrap();
    let idle_win_task = tokio::spawn(idle_win_conn);
    idle_win.batch_execute("BEGIN;").await.unwrap();
    let err = tokio::time::timeout(Duration::from_secs(3), idle_win_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("25P03"));

    let _ = shutdown_tx.send(true);
    let _ = handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standard_branch_tier_enforces_non_overridable_ceilings_over_wire() {
    let store = test_store();
    let standard_limits = SessionLimits {
        tier: BranchTier::Standard,
        default_statement_timeout: None,
        max_statement_timeout: Some(Duration::from_millis(120)),
        default_idle_in_transaction_timeout: None,
        max_idle_in_transaction_timeout: Some(Duration::from_millis(150)),
        default_transaction_timeout: None,
        max_transaction_timeout: Some(Duration::from_secs(5)),
        default_lock_timeout: None,
        max_lock_timeout: None,
        ..SessionLimits::for_tier(BranchTier::Standard)
    };

    let (std_port, std_stop, std_handle) = start_server(
        PgWireServer::new(store.clone()).with_branch_tier(BranchTier::Standard, standard_limits),
    )
    .await;
    let (prot_port, prot_stop, prot_handle) = start_server(
        PgWireServer::new(store).with_branch_tier(BranchTier::Protected, standard_limits),
    )
    .await;

    // Standard branch: even startup `statement_timeout=0` and `SET statement_timeout = '1h'` clamp to 120ms!
    let (std_client, std_conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={std_port} user=postgres dbname=postgres options='-c statement_timeout=0'"
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = std_conn.await;
    });

    async fn show_stmt(c: &tokio_postgres::Client, name: &str) -> String {
        c.query_one(&format!("SHOW {name}"), &[])
            .await
            .unwrap()
            .get(0)
    }
    assert_eq!(show_stmt(&std_client, "statement_timeout").await, "120ms");
    std_client
        .batch_execute("SET statement_timeout = '1h'; SET idle_in_transaction_session_timeout = 0;")
        .await
        .unwrap();
    assert_eq!(show_stmt(&std_client, "statement_timeout").await, "120ms");
    assert_eq!(
        show_stmt(&std_client, "idle_in_transaction_session_timeout").await,
        "150ms"
    );

    // Runtime enforcement honors ceiling.
    let t0 = Instant::now();
    let err = std_client
        .simple_query("SELECT pg_sleep(2)")
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("57014"));
    assert!(t0.elapsed() < Duration::from_secs(1));

    // Tightening below ceiling is allowed.
    std_client
        .batch_execute("SET statement_timeout = '40ms'")
        .await
        .unwrap();
    assert_eq!(show_stmt(&std_client, "statement_timeout").await, "40ms");

    // Protected branch (`main`) ignores standard-branch ceilings.
    let (prot_client, prot_conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={prot_port} user=postgres dbname=postgres"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = prot_conn.await;
    });
    assert_eq!(show_stmt(&prot_client, "statement_timeout").await, "0");
    prot_client
        .batch_execute("SET statement_timeout = '1h'")
        .await
        .unwrap();
    assert_eq!(show_stmt(&prot_client, "statement_timeout").await, "1h");

    let _ = std_stop.send(true);
    let _ = prot_stop.send(true);
    let _ = std_handle.await;
    let _ = prot_handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_caps_prepared_statements_and_portals_and_keeps_protocol_in_sync() {
    let store = test_store();
    let (port, shutdown_tx, handle) = start_server(PgWireServer::new(store)).await;

    let mut raw = raw_connect(port).await;

    // 1. Prepare exactly MAX_PREPARED_STATEMENTS_PER_CONN named statements in pipelined batches.
    for chunk_start in (0..MAX_PREPARED_STATEMENTS_PER_CONN).step_by(64) {
        let chunk_end = (chunk_start + 64).min(MAX_PREPARED_STATEMENTS_PER_CONN);
        for i in chunk_start..chunk_end {
            send_frame(&mut raw, b'P', &parse_payload(&format!("s{i}"), "SELECT 1")).await;
        }
        send_frame(&mut raw, b'S', &[]).await;
        let frames = read_until(&mut raw, b'Z').await;
        assert_eq!(
            error_code(&frames),
            None,
            "preparing statements {chunk_start}..{chunk_end} must succeed"
        );
    }

    // Unnamed statement "" replacement must STILL succeed when named statements are at the cap!
    send_frame(&mut raw, b'P', &parse_payload("", "SELECT 42")).await;
    send_frame(&mut raw, b'S', &[]).await;
    let unnamed_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&unnamed_frames), None);
    assert!(unnamed_frames.iter().any(|(k, _)| *k == b'1'));

    // Re-preparing an existing named statement still reports 42P05 (not 53200).
    send_frame(&mut raw, b'P', &parse_payload("s0", "SELECT 1")).await;
    send_frame(&mut raw, b'S', &[]).await;
    let dup_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&dup_frames).as_deref(), Some("42P05"));

    // Preparing a 1,025th distinct named statement is rejected with SQLSTATE 53200,
    // and pipelined Bind/Execute before Sync are skipped cleanly!
    send_frame(&mut raw, b'P', &parse_payload("s_over", "SELECT 1")).await;
    send_frame(&mut raw, b'B', &bind_payload("", "s_over")).await;
    send_frame(&mut raw, b'S', &[]).await;
    let over_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&over_frames).as_deref(), Some("53200"));
    assert_eq!(
        over_frames.last().unwrap().1,
        vec![b'I'],
        "connection must return ReadyForQuery('I') cleanly in sync"
    );

    // Closing one statement frees a slot so preparing `s_over` now succeeds!
    send_frame(&mut raw, b'C', &close_payload(b'S', "s0")).await;
    send_frame(&mut raw, b'P', &parse_payload("s_over", "SELECT 1")).await;
    send_frame(&mut raw, b'S', &[]).await;
    let freed_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&freed_frames), None);
    assert!(freed_frames.iter().any(|(k, _)| *k == b'3')); // CloseComplete
    assert!(freed_frames.iter().any(|(k, _)| *k == b'1')); // ParseComplete

    // 2. Bind MAX_PORTALS_PER_CONN named portals inside a transaction block.
    send_frame(&mut raw, b'Q', b"BEGIN\0").await;
    let begin_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&begin_frames), None);

    for chunk_start in (0..MAX_PORTALS_PER_CONN).step_by(64) {
        let chunk_end = (chunk_start + 64).min(MAX_PORTALS_PER_CONN);
        for i in chunk_start..chunk_end {
            send_frame(&mut raw, b'B', &bind_payload(&format!("p{i}"), "s1")).await;
        }
        send_frame(&mut raw, b'S', &[]).await;
        let frames = read_until(&mut raw, b'Z').await;
        assert_eq!(
            error_code(&frames),
            None,
            "binding portals {chunk_start}..{chunk_end} must succeed"
        );
    }

    // Unnamed portal "" replacement must STILL succeed at the named portal cap!
    send_frame(&mut raw, b'B', &bind_payload("", "s1")).await;
    send_frame(&mut raw, b'S', &[]).await;
    let unnamed_portal_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&unnamed_portal_frames), None);
    assert!(unnamed_portal_frames.iter().any(|(k, _)| *k == b'2')); // BindComplete

    // Closing one named portal frees a slot before we hit the cap error.
    send_frame(&mut raw, b'C', &close_payload(b'P', "p0")).await;
    send_frame(&mut raw, b'B', &bind_payload("p_reused", "s1")).await;
    send_frame(&mut raw, b'S', &[]).await;
    let reused_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&reused_frames), None);

    // Binding a 257th named portal fails with SQLSTATE 53200!
    send_frame(&mut raw, b'B', &bind_payload("p_over", "s1")).await;
    send_frame(&mut raw, b'S', &[]).await;
    let over_portal_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&over_portal_frames).as_deref(), Some("53200"));
    assert_eq!(
        over_portal_frames.last().unwrap().1,
        vec![b'E'],
        "aborted tx returns ReadyForQuery('E') cleanly in sync"
    );

    // ROLLBACK drops portals and recovers the connection cleanly.
    send_frame(&mut raw, b'Q', b"ROLLBACK\0").await;
    let rb_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&rb_frames), None);
    assert_eq!(rb_frames.last().unwrap().1, vec![b'I']);

    send_frame(&mut raw, b'B', &bind_payload("p_after_rb", "s1")).await;
    send_frame(&mut raw, b'S', &[]).await;
    let after_rb_frames = read_until(&mut raw, b'Z').await;
    assert_eq!(error_code(&after_rb_frames), None);

    let _ = shutdown_tx.send(true);
    let _ = handle.await;
}
