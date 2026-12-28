//! Wire-level integration tests for `MemoryTracker`, `work_mem` branch-tier ceilings,
//! SQLSTATE `53200` reporting, and non-primary OOM shedding over PostgreSQL wire protocol.

use std::sync::Arc;

use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};
use kvist_wire::{BranchTier, GlobalMemoryBudget, PgWireServer, SessionLimits};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_postgres::NoTls;

fn test_store() -> KvistStore {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap()
}

async fn start_server(
    srv: PgWireServer,
) -> (u16, watch::Sender<bool>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut rx).await;
    });
    (port, tx, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_work_mem_ceiling_and_noisy_neighbor_oom_shedding() {
    let store = test_store();
    store.create_branch("dev", "main").unwrap();
    let global = Arc::new(GlobalMemoryBudget::new(4 * 1024 * 1024));

    let standard_limits = SessionLimits {
        tier: BranchTier::Standard,
        max_work_mem_bytes: Some(2 * 1024 * 1024), // 2 MiB ceiling on Standard
        ..SessionLimits::for_tier(BranchTier::Standard)
    };

    let (std_port, std_stop, std_handle) = start_server(
        PgWireServer::new(store.clone())
            .with_branch_tier(BranchTier::Standard, standard_limits)
            .with_memory_budget(Arc::clone(&global)),
    )
    .await;
    let (prot_port, prot_stop, prot_handle) = start_server(
        PgWireServer::new(store)
            .with_branch_tier(BranchTier::Protected, standard_limits)
            .with_memory_budget(Arc::clone(&global)),
    )
    .await;

    // 1. Standard branch cannot bypass work_mem ceiling via startup options or SET.
    let (std_client, std_conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={std_port} user=postgres@dev dbname=postgres options='-c work_mem=64MB'"
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = std_conn.await;
    });

    let shown: String = std_client
        .query_one("SHOW work_mem", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(shown, "2MB");

    std_client
        .batch_execute("SET work_mem = '512MB'")
        .await
        .unwrap();
    let shown2: String = std_client
        .query_one("SHOW work_mem", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(shown2, "2MB");

    // 2. Protected (`main`) branch can raise work_mem above Standard ceiling.
    let (prot_client, prot_conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={prot_port} user=postgres dbname=postgres"),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = prot_conn.await;
    });
    prot_client
        .batch_execute("SET work_mem = '16MB'")
        .await
        .unwrap();
    let prot_shown: String = prot_client
        .query_one("SHOW work_mem", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(prot_shown, "16MB");

    // 3. Runaway Standard query fails cleanly over PG wire with SQLSTATE 53200 while Protected succeeds.
    let std_task = tokio::spawn(async move {
        let err = std_client
            .query(
                "SELECT i, repeat('x', 1024) FROM generate_series(1, 4000) i ORDER BY i DESC",
                &[],
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.code().map(|c| c.code()),
            Some("53200"),
            "expected SQLSTATE 53200, got: {err}"
        );
        // Connection stays usable after 53200!
        let one: i32 = std_client.query_one("SELECT 1", &[]).await.unwrap().get(0);
        assert_eq!(one, 1);
    });

    let prot_task = tokio::spawn(async move {
        for _ in 0..3 {
            let cnt: i64 = prot_client
                .query_one(
                    "SELECT count(*) FROM (SELECT i, repeat('p', 256) FROM generate_series(1, 2000) i ORDER BY i DESC) t",
                    &[],
                )
                .await
                .expect("protected query must succeed while standard hits OOM")
                .get(0);
            assert_eq!(cnt, 2000);
        }
    });

    std_task.await.unwrap();
    prot_task.await.unwrap();

    // 4. Zero byte leak after all wire queries finish!
    let stats = global.stats();
    assert_eq!(stats.used_bytes, 0, "global bytes leaked: {stats:?}");
    assert_eq!(stats.protected_used_bytes, 0);
    assert_eq!(stats.standard_used_bytes, 0);
    assert_eq!(global.standard_tier().used_bytes(), 0);
    assert!(stats.oom_rejected_standard_total >= 1);
    assert_eq!(stats.oom_rejected_protected_total, 0);

    let _ = std_stop.send(true);
    let _ = prot_stop.send(true);
    let _ = std_handle.await;
    let _ = prot_handle.await;
}
