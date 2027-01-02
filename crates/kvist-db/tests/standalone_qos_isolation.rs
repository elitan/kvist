//! Integration tests proving multi-tenant noisy-neighbor isolation is wired end-to-end in
//! standalone `kvistdb` (per-branch `Protected` vs `Standard` tiers, `WriteTier::Standard`,
//! `work_mem` OOM `53200` + global memory shedding, non-overridable timeout ceilings `57014` /
//! `25P04`, async admission queuing, and live Prometheus `/metrics`).

mod common;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use common::{BIN, branch, connect};
use kvist_db::admin::{AdminServer, BranchCommand, send_command};
use kvist_db::cli::default_max_query_memory_mb;
use kvist_db::{KvistDb, WriteTier};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct LiveKvistDb {
    child: Child,
    dir: TempDir,
    http_addr: SocketAddr,
}

impl LiveKvistDb {
    fn start(extra_args: &[&str], envs: &[(&str, &str)]) -> Self {
        let dir = TempDir::new().unwrap();
        let mut cmd = Command::new(BIN);
        cmd.args([
            "--data-dir",
            dir.path().to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--http-listen",
            "127.0.0.1:0",
        ])
        .args(extra_args)
        .env_remove("KVIST_MAX_QUERY_MEMORY_MB")
        .env_remove("KVIST_STANDARD_BRANCH_WORK_MEM_MB")
        .env_remove("KVIST_STANDARD_BRANCH_STATEMENT_TIMEOUT_MS")
        .env_remove("KVIST_STANDARD_BRANCH_IDLE_IN_TX_TIMEOUT_MS")
        .env_remove("KVIST_STANDARD_BRANCH_TRANSACTION_TIMEOUT_MS")
        .env_remove("KVIST_STANDARD_BRANCH_MAX_CONCURRENT_QUERIES")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
        for (k, v) in envs {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn kvistdb");
        let stdout = child.stdout.take().expect("stdout piped");
        let stderr = child.stderr.take().expect("stderr piped");
        let stderr_buf = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let stderr_capture = std::sync::Arc::clone(&stderr_buf);
        std::thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines() {
                let Ok(line) = line else { break };
                let mut buf = stderr_capture.lock().unwrap();
                buf.push_str(&line);
                buf.push('\n');
            }
        });

        let (addr_tx, addr_rx) = std::sync::mpsc::channel::<SocketAddr>();
        std::thread::spawn(move || {
            let reader = BufReader::new(stdout);
            let mut tx = Some(addr_tx);
            for line in reader.lines() {
                let Ok(line) = line else { break };
                if tx.is_some()
                    && let Some(rest) = line.split("http://").nth(1)
                    && let Some(addr_str) = rest.strip_suffix("/healthz")
                    && let Ok(parsed) = addr_str.parse::<SocketAddr>()
                    && let Some(sender) = tx.take()
                {
                    let _ = sender.send(parsed);
                }
            }
        });

        let http_addr = addr_rx
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|e| {
                let err_out = stderr_buf.lock().unwrap().clone();
                panic!(
                    "timed out waiting for kvistdb --http-listen address: {e}; stderr:\n{err_out}"
                );
            });

        let deadline = Instant::now() + Duration::from_secs(30);
        while !branch(dir.path(), &["list"]).status.success() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "kvistdb exited unexpectedly"
            );
            assert!(Instant::now() < deadline, "kvistdb admin socket not ready");
            std::thread::sleep(Duration::from_millis(20));
        }

        Self {
            child,
            dir,
            http_addr,
        }
    }

    fn branch(&self, args: &[&str]) -> String {
        let out = branch(self.dir.path(), args);
        assert!(
            out.status.success(),
            "branch {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    }
}

impl Drop for LiveKvistDb {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn scrape_metrics(addr: SocketAddr) -> BTreeMap<String, f64> {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let (headers, body) = raw
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("invalid HTTP response: {raw:?}"));
    assert!(headers.starts_with("HTTP/1.1 200 OK\r\n"), "{headers}");

    let mut samples = BTreeMap::new();
    for line in body.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (series, val_str) = line
            .split_once(' ')
            .unwrap_or_else(|| panic!("malformed metric line: {line:?}"));
        let val: f64 = val_str.parse().unwrap();
        samples.insert(series.to_string(), val);
    }
    samples
}

fn send_admin_blocking(data_dir: &Path, cmd: BranchCommand) -> Result<serde_json::Value, String> {
    send_command(data_dir, &cmd)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_and_admin_created_branches_get_expected_write_tiers() {
    let dir = TempDir::new().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    db.execute(
        "CREATE TABLE secrets (id INT PRIMARY KEY, email TEXT);
         INSERT INTO secrets VALUES (1, 'alice@prod.example');",
    )
    .unwrap();
    // Simulate a pre-existing non-`main` branch persisted on disk before `kvistdb` starts up.
    db.create_branch("preexisting-agent", "main").unwrap();
    assert_eq!(
        db.store().branch_write_tier("preexisting-agent").unwrap(),
        WriteTier::Protected,
        "raw KvistStore defaults to Protected before AdminServer/kvistdb classification"
    );

    let admin = AdminServer::bind(
        dir.path(),
        db.store().clone(),
        None,
        "127.0.0.1:5432".parse().unwrap(),
    )
    .unwrap();

    // Startup classification marks `main` Protected and pre-existing non-`main` branches Standard.
    assert_eq!(
        db.store().branch_write_tier("main").unwrap(),
        WriteTier::Protected
    );
    assert_eq!(
        db.store().branch_write_tier("preexisting-agent").unwrap(),
        WriteTier::Standard
    );

    let admin_task = tokio::spawn(admin.serve());
    let data_dir = dir.path().to_path_buf();

    // 1. Newly created plain branch gets `WriteTier::Standard`.
    let d1 = data_dir.clone();
    tokio::task::spawn_blocking(move || {
        send_admin_blocking(
            &d1,
            BranchCommand::Create {
                name: "agent-plain".into(),
                from: "main".into(),
                at: None,
                at_commit: None,
                ttl_secs: None,
                mask_sql: None,
            },
        )
        .unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        db.store().branch_write_tier("agent-plain").unwrap(),
        WriteTier::Standard
    );
    assert_eq!(
        db.store().branch_write_tier("main").unwrap(),
        WriteTier::Protected
    );

    // 2. Newly created masked branch also gets `WriteTier::Standard`.
    let d2 = data_dir.clone();
    tokio::task::spawn_blocking(move || {
        send_admin_blocking(
            &d2,
            BranchCommand::Create {
                name: "agent-masked".into(),
                from: "main".into(),
                at: None,
                at_commit: None,
                ttl_secs: None,
                mask_sql: Some("UPDATE secrets SET email = 'masked@example.com';".into()),
            },
        )
        .unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        db.store().branch_write_tier("agent-masked").unwrap(),
        WriteTier::Standard
    );

    // 3. Resetting a non-`main` branch preserves `WriteTier::Standard`.
    let d3 = data_dir.clone();
    tokio::task::spawn_blocking(move || {
        send_admin_blocking(
            &d3,
            BranchCommand::Reset {
                name: "agent-plain".into(),
                from: "main".into(),
                mask_sql: None,
            },
        )
        .unwrap();
    })
    .await
    .unwrap();
    assert_eq!(
        db.store().branch_write_tier("agent-plain").unwrap(),
        WriteTier::Standard
    );
    assert_eq!(
        db.store().branch_write_tier("main").unwrap(),
        WriteTier::Protected
    );

    admin_task.abort();
    let _ = admin_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standalone_enforces_timeouts_and_work_mem_oom_on_agent_branch_only() {
    let srv = LiveKvistDb::start(
        &[
            "--max-query-memory-mb",
            "16",
            "--standard-branch-work-mem-mb",
            "1",
            "--standard-branch-statement-timeout-ms",
            "200",
            "--standard-branch-idle-in-tx-timeout-ms",
            "300",
            "--standard-branch-transaction-timeout-ms",
            "350",
        ],
        &[],
    );

    let main_url = srv.branch(&["url", "main"]);
    let agent_url = srv.branch(&["create", "agent-1"]);

    let main_client = connect(&main_url).await.unwrap();
    let agent_client = connect(&agent_url).await.unwrap();

    // 1. Verify `main` is Protected (unrestricted) while `agent-1` is Standard (clamped).
    async fn show(client: &tokio_postgres::Client, guc: &str) -> String {
        let sql = format!("SHOW {guc}");
        client.query_one(&sql, &[]).await.unwrap().get(0)
    }
    assert_eq!(show(&main_client, "statement_timeout").await, "0");
    assert_eq!(show(&main_client, "transaction_timeout").await, "0");
    assert_eq!(
        show(&main_client, "idle_in_transaction_session_timeout").await,
        "0"
    );

    assert_eq!(show(&agent_client, "statement_timeout").await, "200ms");
    assert_eq!(show(&agent_client, "transaction_timeout").await, "350ms");
    assert_eq!(
        show(&agent_client, "idle_in_transaction_session_timeout").await,
        "300ms"
    );
    assert_eq!(show(&agent_client, "work_mem").await, "1MB");

    // Non-overridable: agent cannot disable or raise ceilings via SET.
    agent_client
        .batch_execute(
            "SET statement_timeout = 0; \
             SET transaction_timeout = '30s'; \
             SET idle_in_transaction_session_timeout = 0; \
             SET work_mem = '128MB';",
        )
        .await
        .unwrap();
    assert_eq!(show(&agent_client, "statement_timeout").await, "200ms");
    assert_eq!(show(&agent_client, "transaction_timeout").await, "350ms");
    assert_eq!(
        show(&agent_client, "idle_in_transaction_session_timeout").await,
        "300ms"
    );
    assert_eq!(show(&agent_client, "work_mem").await, "1MB");

    // 2. Enforce `work_mem` OOM (SQLSTATE 53200) on `agent-1`, while the same query succeeds on `main`.
    let oom_sql = "SELECT COUNT(*) FROM (\
        SELECT g, repeat('x', 4096) AS pad \
        FROM generate_series(1, 1000) AS g \
        ORDER BY pad, g DESC\
    ) sub";
    let agent_oom = agent_client.query_one(oom_sql, &[]).await.unwrap_err();
    assert_eq!(
        agent_oom.code().map(|c| c.code()),
        Some("53200"),
        "expected SQLSTATE 53200 on agent-1, got: {agent_oom:?}"
    );
    let main_count: i64 = main_client.query_one(oom_sql, &[]).await.unwrap().get(0);
    assert_eq!(main_count, 1000);

    // 3. Enforce `statement_timeout` (SQLSTATE 57014) on `agent-1`, while `main` is unaffected.
    let stmt_err = agent_client
        .query_one("SELECT pg_sleep(5)", &[])
        .await
        .unwrap_err();
    assert_eq!(
        stmt_err.code().map(|c| c.code()),
        Some("57014"),
        "expected SQLSTATE 57014 statement_timeout on agent-1, got: {stmt_err:?}"
    );
    main_client
        .query_one("SELECT pg_sleep(0.3)", &[])
        .await
        .unwrap();

    // 4. Enforce `transaction_timeout` (SQLSTATE 25P04) on `agent-1` while `main` is unaffected.
    //    PostgreSQL 17 `transaction_timeout` terminates the session with FATAL `25P04`.
    let (agent_tx_client, agent_tx_conn) =
        tokio_postgres::connect(&agent_url, tokio_postgres::NoTls)
            .await
            .unwrap();
    let conn_task = tokio::spawn(agent_tx_conn);
    agent_tx_client.batch_execute("BEGIN;").await.unwrap();
    // Touch the transaction before `idle_in_transaction_session_timeout` (300ms) so the
    // `transaction_timeout` (350ms) fires first rather than `25P03`.
    tokio::time::sleep(Duration::from_millis(180)).await;
    let _: i32 = agent_tx_client
        .query_one("SELECT 1", &[])
        .await
        .unwrap()
        .get(0);
    let tx_conn_err = tokio::time::timeout(Duration::from_secs(3), conn_task)
        .await
        .expect("timed out waiting for transaction_timeout")
        .unwrap()
        .expect_err("expected FATAL 25P04 on agent-1 connection");
    assert_eq!(
        tx_conn_err.code().map(|c| c.code()),
        Some("25P04"),
        "expected SQLSTATE 25P04 transaction_timeout on agent-1, got: {tx_conn_err:?}"
    );
    drop(agent_tx_client);

    // `main` keeps an open transaction well past 350ms with zero timeout error.
    main_client.batch_execute("BEGIN;").await.unwrap();
    tokio::time::sleep(Duration::from_millis(450)).await;
    let main_ok: i32 = main_client.query_one("SELECT 2", &[]).await.unwrap().get(0);
    main_client.batch_execute("COMMIT;").await.unwrap();
    assert_eq!(main_ok, 2);

    // 5. Prometheus `/metrics` reflects the live memory cap and Standard OOM rejection.
    let metrics = scrape_metrics(srv.http_addr).await;
    assert_eq!(
        metrics["kvistdb_query_memory_limit_bytes"],
        (16 * 1024 * 1024) as f64
    );
    assert!(
        metrics["kvistdb_query_memory_peak_bytes"] > 0.0,
        "expected non-zero query memory peak: {metrics:?}"
    );
    assert!(
        metrics["kvistdb_query_oom_rejected_total{tier=\"standard\"}"] >= 1.0,
        "expected standard OOM rejection counter >= 1: {metrics:?}"
    );
    assert_eq!(
        metrics["kvistdb_query_oom_rejected_total{tier=\"protected\"}"],
        0.0
    );
    assert!(metrics.contains_key("kvistdb_writeback_throttled{tier=\"protected\"}"));
    assert!(metrics.contains_key("kvistdb_writeback_throttled{tier=\"standard\"}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_env_vars_wire_global_memory_shedding_and_admission_telemetry() {
    let srv = LiveKvistDb::start(
        &[],
        &[
            ("KVIST_MAX_QUERY_MEMORY_MB", "4"),
            ("KVIST_STANDARD_BRANCH_MAX_CONCURRENT_QUERIES", "1"),
            ("KVIST_STANDARD_BRANCH_STATEMENT_TIMEOUT_MS", "5000"),
        ],
    );

    let main_url = srv.branch(&["url", "main"]);
    let agent_url = srv.branch(&["create", "agent-shed"]);

    let main_client = connect(&main_url).await.unwrap();
    let agent_client = connect(&agent_url).await.unwrap();

    // 1a. Standard branch alone crossing its 70% tier cap (~2.8 MiB of 4 MiB) is rejected with
    //     SQLSTATE 53200 (`kvistdb_query_oom_rejected_total{tier="standard"}`).
    let tier_cap_sql = "SELECT COUNT(*) FROM (\
        SELECT g, repeat('z', 4096) AS pad \
        FROM generate_series(1, 900) AS g \
        ORDER BY pad, g DESC\
    ) sub";
    let err = agent_client.query_one(tier_cap_sql, &[]).await.unwrap_err();
    assert_eq!(
        err.code().map(|c| c.code()),
        Some("53200"),
        "expected 53200 when standard branch crosses 70% global tier cap, got: {err:?}"
    );

    // 1b. Proactive global-watermark shedding: while `main` (Protected) holds ~2 MiB in a slow
    //     sort (well below the 4 MiB global cap), `agent-shed` requests ~2 MiB (below its 2.8 MiB
    //     standalone tier cap, but above the combined 70% global watermark) -> shed with 53200 +
    //     `kvistdb_standard_memory_shed_total`, while `main` completes cleanly with zero error!
    let main_hold = tokio::spawn(async move {
        let count: i64 = main_client
            .query_one(
                "SELECT COUNT(*) FROM (\
                    SELECT g, repeat('m', 4096) AS pad, pg_sleep(0.002) \
                    FROM generate_series(1, 300) AS g \
                    ORDER BY pad, g DESC\
                ) sub",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(count, 300);
    });
    // Wait until Prometheus `/metrics` observes live Protected query memory >= 1 MiB.
    let wait_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let live = scrape_metrics(srv.http_addr).await;
        if live["kvistdb_query_memory_bytes{tier=\"protected\"}"] >= 1_000_000.0 {
            break;
        }
        assert!(
            Instant::now() < wait_deadline,
            "timed out waiting for live protected query memory on /metrics: {live:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let shed_attempt = agent_client
        .query_one(
            "SELECT COUNT(*) FROM (\
                SELECT g, repeat('s', 4096) AS pad \
                FROM generate_series(1, 300) AS g \
                ORDER BY pad, g DESC\
            ) sub",
            &[],
        )
        .await;
    main_hold.await.unwrap();
    let shed_err =
        shed_attempt.expect_err("expected standard query to be shed under main memory pressure");
    assert_eq!(
        shed_err.code().map(|c| c.code()),
        Some("53200"),
        "expected SQLSTATE 53200 on shed standard query, got: {shed_err:?}"
    );

    // 2. Concurrent offloaded queries on `agent-shed` with max concurrency 1 queue through
    //    `QueryAdmission` and increment `kvistdb_admission_standard_throttled_total`.
    let mut clients = Vec::new();
    for _ in 0..3 {
        clients.push(connect(&agent_url).await.unwrap());
    }
    let mut handles = Vec::new();
    for c in clients {
        handles.push(tokio::spawn(async move {
            c.query_one("SELECT pg_sleep(0.15)", &[]).await.unwrap();
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // 3. Scrape live `/metrics` and verify admission + memory + shedding counters!
    let metrics = scrape_metrics(srv.http_addr).await;
    assert_eq!(
        metrics["kvistdb_query_memory_limit_bytes"],
        (4 * 1024 * 1024) as f64
    );
    assert!(
        metrics["kvistdb_standard_memory_shed_total"] >= 1.0,
        "expected kvistdb_standard_memory_shed_total >= 1: {metrics:?}"
    );
    assert!(
        metrics["kvistdb_query_oom_rejected_total{tier=\"standard\"}"] >= 1.0,
        "expected standard OOM counter >= 1: {metrics:?}"
    );
    assert_eq!(
        metrics["kvistdb_query_oom_rejected_total{tier=\"protected\"}"],
        0.0
    );
    assert!(
        metrics["kvistdb_admission_standard_throttled_total"] >= 1.0,
        "expected kvistdb_admission_standard_throttled_total >= 1: {metrics:?}"
    );
    assert_eq!(metrics["kvistdb_admission_standard_active"], 0.0);
    assert_eq!(metrics["kvistdb_admission_standard_queued"], 0.0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn standalone_uses_automatic_memory_default_and_allows_zero_unlimited() {
    // Default (unset): automatic non-unlimited container-aware cap (256..=1024 MiB).
    let srv_default = LiveKvistDb::start(&[], &[]);
    let metrics_default = scrape_metrics(srv_default.http_addr).await;
    let expected_bytes = (default_max_query_memory_mb() * 1024 * 1024) as f64;
    assert_eq!(
        metrics_default["kvistdb_query_memory_limit_bytes"], expected_bytes,
        "expected automatic default query memory cap: {metrics_default:?}"
    );
    assert!(expected_bytes >= (256 * 1024 * 1024) as f64);
    assert!(expected_bytes <= (1024 * 1024 * 1024) as f64);

    // Explicit `0`: unlimited (`0` bytes).
    let srv_unlimited = LiveKvistDb::start(&["--max-query-memory-mb", "0"], &[]);
    let metrics_unlimited = scrape_metrics(srv_unlimited.http_addr).await;
    assert_eq!(
        metrics_unlimited["kvistdb_query_memory_limit_bytes"], 0.0,
        "expected --max-query-memory-mb 0 to disable global query memory cap: {metrics_unlimited:?}"
    );
}
