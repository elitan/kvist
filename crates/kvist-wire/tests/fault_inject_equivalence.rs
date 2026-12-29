//! Fault-injection equivalence test in its own integration test binary so the process-wide
//! `set_inline_fault_inject_every` hook never runs in parallel with unrelated tests.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};
use kvist_wire::PgWireServer;
use tokio::sync::watch;
use tokio_postgres::{Client, NoTls};

fn mem_store() -> KvistStore {
    KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap()
}

struct RunningServer {
    port: u16,
    stop: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

async fn start_server(store: KvistStore, inline_exec: bool) -> RunningServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = PgWireServer::new(store).with_inline_exec(inline_exec);
    let (stop, mut stop_rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        let _ = srv.serve_listener(listener, &mut stop_rx).await;
    });
    RunningServer { port, stop, handle }
}

async fn connect_pg(port: u16) -> (Client, tokio::task::JoinHandle<()>) {
    let conn_str = format!("host=127.0.0.1 port={port} user=postgres dbname=postgres");
    let (client, conn) = tokio_postgres::connect(&conn_str, NoTls).await.unwrap();
    let handle = tokio::spawn(async move {
        let _ = conn.await;
    });
    (client, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fault_injected_inline_matches_offload_only_across_fixed_seeds() {
    struct ResetFault;
    impl Drop for ResetFault {
        fn drop(&mut self) {
            kvist_store::set_inline_fault_inject_every(0);
        }
    }

    async fn run_workload(inline_exec: bool, fault_every: u64) -> Vec<String> {
        let _reset = ResetFault;
        kvist_store::set_inline_fault_inject_every(0);
        let store = mem_store();
        let srv = start_server(store, inline_exec).await;
        let (c, h) = connect_pg(srv.port).await;

        c.batch_execute(
            "CREATE TABLE fi_a (id INT PRIMARY KEY, grp INT NOT NULL, owner TEXT NOT NULL, val INT NOT NULL);
             CREATE INDEX fi_a_grp ON fi_a (grp);
             INSERT INTO fi_a
               SELECT g, (g % 5) + 1, CASE WHEN g % 2 = 0 THEN 'alice' ELSE 'bob' END, g * 10
               FROM generate_series(1, 40) g;
             CREATE TABLE fi_b (id INT PRIMARY KEY, a_id INT NOT NULL, label TEXT NOT NULL);
             INSERT INTO fi_b
               SELECT g, ((g - 1) % 40) + 1, 'lbl_' || g::text
               FROM generate_series(1, 40) g;
             CREATE TABLE fi_feed (id INT PRIMARY KEY, grp INT NOT NULL, ts INT, label TEXT NOT NULL);
             CREATE INDEX fi_feed_grp_ts ON fi_feed (grp, ts);
             INSERT INTO fi_feed
               SELECT g, (g % 3) + 1, CASE WHEN g % 7 = 0 THEN NULL ELSE (g % 5) * 10 END, 'f_' || g::text
               FROM generate_series(1, 40) g;
             INSERT INTO fi_feed
               SELECT 1000 + g, 9, 50, 'tie_' || g::text
               FROM generate_series(1, 60) g;
             CREATE VIEW fi_v AS SELECT id, grp, owner, val FROM fi_a WHERE val >= 100;
             ALTER TABLE fi_a ENABLE ROW LEVEL SECURITY;
             CREATE POLICY fi_own ON fi_a USING (owner = current_user);
             CREATE SEQUENCE fi_seq;
             ANALYZE fi_a;
             ANALYZE fi_b;",
        )
        .await
        .unwrap();

        if inline_exec {
            kvist_store::set_inline_fault_inject_every(fault_every);
        }

        let mut out = Vec::new();
        let p_pk = c
            .prepare("SELECT val FROM fi_a WHERE id = $1")
            .await
            .unwrap();
        let p_multi = c
            .prepare("SELECT id, val FROM fi_a WHERE grp = $1 ORDER BY id")
            .await
            .unwrap();
        let p_order = c
            .prepare("SELECT id, ts, label FROM fi_feed WHERE grp = $1 ORDER BY ts DESC LIMIT 5")
            .await
            .unwrap();
        let p_order_big_tie = c
            .prepare(
                "SELECT id, ts, label FROM fi_feed WHERE grp = $1 ORDER BY ts DESC LIMIT 10 OFFSET 5",
            )
            .await
            .unwrap();
        let p_view = c
            .prepare(
                "SELECT count(*)::bigint, coalesce(sum(val), 0)::bigint FROM fi_v WHERE grp = $1",
            )
            .await
            .unwrap();
        let p_join = c
            .prepare(
                "SELECT a.id, b.label FROM fi_a a JOIN fi_b b ON b.a_id = a.id \
                 WHERE a.grp = $1 AND a.id IN ($2, $3) ORDER BY a.id, b.id",
            )
            .await
            .unwrap();

        for role in ["alice", "bob"] {
            c.batch_execute(&format!("SET ROLE {role}")).await.unwrap();
            for id in [2i32, 3, 10, 15, 38] {
                let rows = c.query(&p_pk, &[&id]).await.unwrap();
                let vals: Vec<i32> = rows.iter().map(|r| r.get(0)).collect();
                out.push(format!("{role}:pk({id})={vals:?}"));
            }
            for grp in [1i32, 2, 4] {
                let rows = c.query(&p_multi, &[&grp]).await.unwrap();
                let vals: Vec<(i32, i32)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
                out.push(format!("{role}:multi({grp})={vals:?}"));

                let orows = c.query(&p_order, &[&grp]).await.unwrap();
                let ovals: Vec<(i32, Option<i32>, String)> = orows
                    .iter()
                    .map(|r| (r.get(0), r.get(1), r.get(2)))
                    .collect();
                out.push(format!("{role}:order({grp})={ovals:?}"));

                let vr = c.query_one(&p_view, &[&grp]).await.unwrap();
                out.push(format!(
                    "{role}:view({grp})=({},{})",
                    vr.get::<_, i64>(0),
                    vr.get::<_, i64>(1)
                ));

                let jr = c.query(&p_join, &[&grp, &6i32, &11i32]).await.unwrap();
                let jvals: Vec<(i32, String)> = jr.iter().map(|r| (r.get(0), r.get(1))).collect();
                out.push(format!("{role}:join({grp})={jvals:?}"));
            }
            let trows = c.query(&p_order_big_tie, &[&9i32]).await.unwrap();
            let tvals: Vec<(i32, Option<i32>, String)> = trows
                .iter()
                .map(|r| (r.get(0), r.get(1), r.get(2)))
                .collect();
            out.push(format!("{role}:order_big_tie={tvals:?}"));

            let cat: i64 = c
                .query_one(
                    "SELECT count(*)::bigint FROM pg_class WHERE relname IN ('fi_a', 'fi_b', 'fi_v')",
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            out.push(format!("{role}:cat={cat}"));

            let cte: i64 = c
                .query_one(
                    "WITH t AS (SELECT id, val FROM fi_a WHERE val > 200) \
                     SELECT count(*)::bigint FROM t WHERE id IN (SELECT a_id FROM fi_b WHERE id <= 30)",
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            out.push(format!("{role}:cte={cte}"));

            let err_code = c
                .query("SELECT * FROM nonexistent_fi_table", &[])
                .await
                .unwrap_err()
                .code()
                .map(|c| c.code().to_string());
            out.push(format!("{role}:err={err_code:?}"));
        }

        c.batch_execute("RESET ROLE").await.unwrap();
        c.batch_execute("BEGIN").await.unwrap();
        let s1: i64 = c
            .query_one("SELECT nextval('fi_seq')", &[])
            .await
            .unwrap()
            .get(0);
        c.batch_execute("SAVEPOINT sp1").await.unwrap();
        let cnt_tx: i64 = c
            .query_one("SELECT count(*)::bigint FROM fi_a", &[])
            .await
            .unwrap()
            .get(0);
        c.batch_execute("ROLLBACK TO SAVEPOINT sp1").await.unwrap();
        c.batch_execute("ROLLBACK").await.unwrap();
        let s2: i64 = c
            .query_one("SELECT nextval('fi_seq')", &[])
            .await
            .unwrap()
            .get(0);
        out.push(format!("tx:s1={s1},s2={s2},cnt={cnt_tx}"));

        kvist_store::set_inline_fault_inject_every(0);
        drop(c);
        let _ = h.await;
        let _ = srv.stop.send(true);
        let _ = srv.handle.await;
        out
    }

    let expected = run_workload(false, 0).await;
    for k in [1u64, 2, 3, 5, 7] {
        let actual = run_workload(true, k).await;
        assert_eq!(
            actual, expected,
            "inline+fault_inject(k={k}) diverged from offload-only pool path"
        );
    }
}
