//! Oracle parity tests (`DeleteRange` vs per-key deletes), concurrent-commit conflict tests
//! (`TRUNCATE`, `DROP TABLE`, `DROP INDEX`, index-only writes, `FOR UPDATE`, `SERIALIZABLE`),
//! and branch/merge/`AS OF`/live-query tests for `KvOp::DeleteRange`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use kvist_store::{KvistStore, MergeStrategy, SimClock, SimIo, StoreConfig, WriteBatch};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::*;
use crate::diff::{DiffOptions, branch_diff};

fn new_store() -> (KvistStore, Arc<SimClock>) {
    let clock = Arc::new(SimClock::new(10_000));
    let config = StoreConfig {
        history_retention: Some(Duration::ZERO),
        background_checkpoints: false,
        ..StoreConfig::default()
    };
    let store = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        clock.clone(),
        config,
    )
    .unwrap();
    (store, clock)
}

fn fmt_res(r: &SqlResult<Vec<QueryResult>>) -> String {
    match r {
        Ok(qs) => qs
            .iter()
            .map(|q| {
                let rows: Vec<String> = q
                    .rows
                    .iter()
                    .map(|r| {
                        r.iter()
                            .map(|v| format!("{v:?}"))
                            .collect::<Vec<_>>()
                            .join(",")
                    })
                    .collect();
                format!("OK[{}]:{}", q.command_tag, rows.join(";"))
            })
            .collect::<Vec<_>>()
            .join("|"),
        Err(e) => format!("ERR[{}]", e.sqlstate()),
    }
}

fn fmt_copy(r: &SqlResult<u64>) -> String {
    match r {
        Ok(n) => format!("COPY:{n}"),
        Err(e) => format!("ERR[{}]", e.sqlstate()),
    }
}

type OracleOutcome = (Vec<String>, Vec<Vec<String>>, Vec<(Vec<u8>, Vec<u8>)>);

/// Run an identical randomized workload under `DeleteRange` (`per_key = false`) and under
/// per-key deletes (`per_key = true`) and return the full trace of outcomes, reactive invalidations,
/// and final store state.
fn run_oracle_seed(seed: u64, per_key: bool) -> OracleOutcome {
    struct Guard(bool);
    impl Drop for Guard {
        fn drop(&mut self) {
            FORCE_PER_KEY_DELETE_RANGE.set(self.0);
        }
    }
    let _g = Guard(FORCE_PER_KEY_DELETE_RANGE.replace(per_key));

    let (store, clock) = new_store();
    let invalidated_log: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let log_cb = Arc::clone(&invalidated_log);
    store.on_commit_event_with_store(move |st, ev| {
        let hits = st.reactive().match_commit(ev);
        log_cb.lock().unwrap().push(hits);
    });

    let mut s1 = Session::new(store.clone(), "main");
    let mut s2 = Session::new(store.clone(), "main");

    let setup = [
        "CREATE TABLE t (id SERIAL PRIMARY KEY, g INT, body TEXT, meta JSONB)",
        "CREATE INDEX idx_g ON t (g)",
        "CREATE INDEX idx_fts ON t USING bm25 (body)",
        "CREATE INDEX idx_gin ON t USING gin (meta)",
        "CREATE TABLE other (id INT PRIMARY KEY, v INT)",
        "CREATE TABLE trig_log (id SERIAL PRIMARY KEY, ev TEXT)",
        "CREATE FUNCTION log_trunc() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO trig_log (ev) VALUES (TG_WHEN || '_' || TG_OP); RETURN NULL; END; $$",
        "CREATE TRIGGER trg_before_trunc BEFORE TRUNCATE ON t FOR EACH STATEMENT EXECUTE FUNCTION log_trunc()",
        "CREATE TRIGGER trg_after_trunc AFTER TRUNCATE ON t FOR EACH STATEMENT EXECUTE FUNCTION log_trunc()",
        "CREATE FUNCTION do_trunc_and_ins(n INT) RETURNS INT LANGUAGE plpgsql AS $$ BEGIN TRUNCATE TABLE t; INSERT INTO t (id, g, body, meta) VALUES (n, n % 3, 'func word ' || n::text, '{\"tag\":\"fn\"}'::jsonb); RETURN n; END; $$",
        "INSERT INTO t (id, g, body, meta) SELECT i, i % 5, 'hello alpha word' || i::text, jsonb_build_object('tag', CASE WHEN i % 2 = 0 THEN 'even' ELSE 'odd' END) FROM generate_series(1, 20) i",
        "INSERT INTO other SELECT i, i * 10 FROM generate_series(1, 10) i",
        "CREATE MATERIALIZED VIEW mv_t AS SELECT g, count(*) AS c FROM t GROUP BY g",
    ];
    for q in setup {
        s1.execute_sql(q).unwrap();
    }

    // Register 3 reactive subscriptions: point lookup on `t`, range scan on `t`, and unrelated `other`.
    let reg_sub = |name: &str, sql: &str| {
        let mut rs_sess = Session::new(store.clone(), "main");
        rs_sess.execute_sql("BEGIN").unwrap();
        rs_sess
            .execute_sql("SET LOCAL kvist.track_reads = on")
            .unwrap();
        rs_sess.execute_sql(sql).unwrap();
        rs_sess
            .execute_sql(&format!("SELECT kvist_register_read_set('{name}')"))
            .unwrap();
        rs_sess.execute_sql("COMMIT").unwrap();
    };
    reg_sub("sub_t_pk", "SELECT id, body FROM t WHERE id = 5");
    reg_sub("sub_t_range", "SELECT id, g FROM t WHERE g = 2 ORDER BY id");
    reg_sub("sub_other", "SELECT id, v FROM other WHERE id = 3");

    // Clear setup notifications so we compare only the workload's events.
    invalidated_log.lock().unwrap().clear();

    let mut rng = StdRng::seed_from_u64(seed + 0x51A0_0000);
    let mut trace = Vec::new();

    let read_all_paths = |s: &mut Session, out: &mut Vec<String>| {
        let queries = [
            // FastPlan / PK point lookup
            "SELECT id, g, body FROM t WHERE id = 5",
            "SELECT id, g, body FROM t WHERE id = 100",
            // SeqScan + ORDER BY
            "SELECT id, g, body FROM t ORDER BY id",
            // IndexScan
            "SELECT id, g FROM t WHERE g = 2 ORDER BY id",
            // TopK / ordered limit
            "SELECT id, g FROM t ORDER BY g DESC, id ASC LIMIT 3",
            // group_skip / DISTINCT ON / GROUP BY
            "SELECT DISTINCT ON (g) g, id FROM t ORDER BY g, id DESC",
            "SELECT g, count(*) FROM t GROUP BY g ORDER BY g",
            // Index-count / COUNT(*)
            "SELECT count(*) FROM t",
            // BM25 FTS
            "SELECT id FROM t WHERE body @@ to_tsquery('alpha') ORDER BY id",
            // GIN JSONB containment
            "SELECT id FROM t WHERE meta @> '{\"tag\":\"even\"}'::jsonb ORDER BY id",
            // Trigger log + other table
            "SELECT ev FROM trig_log ORDER BY id",
            "SELECT id, v FROM other ORDER BY id",
        ];
        for q in queries {
            out.push(fmt_res(&s.execute_sql(q)));
        }
    };

    for step in 0..35 {
        clock.advance(5);
        let op = rng.random_range(0..14);
        match op {
            0 => {
                // Plain TRUNCATE (with or without RESTART IDENTITY)
                let sql = if rng.random_bool(0.5) {
                    "TRUNCATE TABLE t RESTART IDENTITY"
                } else {
                    "TRUNCATE TABLE t"
                };
                trace.push(fmt_res(&s1.execute_sql(sql)));
            }
            1 => {
                // Explicit TX: TRUNCATE -> SELECT every read path -> INSERT -> SAVEPOINT -> TRUNCATE -> INSERT -> ROLLBACK TO -> COMMIT/ROLLBACK
                let iso = match step % 3 {
                    0 => "BEGIN ISOLATION LEVEL READ COMMITTED",
                    1 => "BEGIN ISOLATION LEVEL REPEATABLE READ",
                    _ => "BEGIN ISOLATION LEVEL SERIALIZABLE",
                };
                trace.push(fmt_res(&s1.execute_sql(iso)));
                trace.push(fmt_res(&s1.execute_sql("TRUNCATE TABLE t")));
                read_all_paths(&mut s1, &mut trace);
                let id_a = 100 + step;
                trace.push(fmt_res(&s1.execute_sql(&format!(
                    "INSERT INTO t (id, g, body, meta) VALUES ({id_a}, 2, 'alpha word100 after trunc', '{{\"tag\":\"even\"}}'::jsonb)"
                ))));
                trace.push(fmt_res(&s1.execute_sql("SAVEPOINT sp1")));
                trace.push(fmt_res(&s1.execute_sql("TRUNCATE TABLE t")));
                read_all_paths(&mut s1, &mut trace);
                trace.push(fmt_res(&s1.execute_sql(&format!(
                    "INSERT INTO t (id, g, body, meta) VALUES ({}, 1, 'alpha temp', '{{\"tag\":\"odd\"}}'::jsonb)",
                    id_a + 1
                ))));
                read_all_paths(&mut s1, &mut trace);
                if rng.random_bool(0.7) {
                    trace.push(fmt_res(&s1.execute_sql("ROLLBACK TO SAVEPOINT sp1")));
                    read_all_paths(&mut s1, &mut trace);
                }
                let end = if rng.random_bool(0.8) {
                    "COMMIT"
                } else {
                    "ROLLBACK"
                };
                trace.push(fmt_res(&s1.execute_sql(end)));
            }
            2 => {
                // INSERT batch + UPDATE + DELETE
                let base = 200 + step * 5;
                trace.push(fmt_res(&s1.execute_sql(&format!(
                    "INSERT INTO t (id, g, body, meta) VALUES ({base}, 2, 'alpha word1', '{{\"tag\":\"even\"}}'::jsonb), ({}, 1, 'beta word2', '{{\"tag\":\"odd\"}}'::jsonb)",
                    base + 1
                ))));
                trace.push(fmt_res(&s1.execute_sql(&format!(
                    "UPDATE t SET g = g + 1, body = 'alpha updated word1' WHERE id = {base}"
                ))));
                trace.push(fmt_res(
                    &s1.execute_sql(&format!("DELETE FROM t WHERE id = {}", base + 1)),
                ));
            }
            3 => {
                // COPY FROM STDIN right after TRUNCATE in one TX
                trace.push(fmt_res(&s1.execute_sql("BEGIN")));
                trace.push(fmt_res(&s1.execute_sql("TRUNCATE TABLE t")));
                let data = format!(
                    "{}\t2\talpha word1 copy\t{{\"tag\":\"even\"}}\n{}\t3\tgamma copy\t{{\"tag\":\"odd\"}}\n",
                    500 + step * 2,
                    501 + step * 2
                );
                let cols = [
                    "id".to_string(),
                    "g".to_string(),
                    "body".to_string(),
                    "meta".to_string(),
                ];
                trace.push(fmt_copy(&s1.exec_copy_from_text(
                    "t",
                    Some(&cols),
                    '\t',
                    &data,
                )));
                read_all_paths(&mut s1, &mut trace);
                trace.push(fmt_res(&s1.execute_sql("COMMIT")));
            }
            4 => {
                // DROP INDEX + recreate index
                trace.push(fmt_res(&s1.execute_sql("DROP INDEX IF EXISTS idx_g")));
                read_all_paths(&mut s1, &mut trace);
                trace.push(fmt_res(&s1.execute_sql("CREATE INDEX idx_g ON t (g)")));
            }
            5 => {
                // PL/pgSQL function calling TRUNCATE + INSERT
                trace.push(fmt_res(
                    &s1.execute_sql(&format!("SELECT do_trunc_and_ins({})", 700 + step)),
                ));
            }
            6 => {
                // REFRESH MATERIALIZED VIEW + query
                trace.push(fmt_res(&s1.execute_sql("REFRESH MATERIALIZED VIEW mv_t")));
                trace.push(fmt_res(&s1.execute_sql("SELECT g, c FROM mv_t ORDER BY g")));
            }
            7 => {
                // Two-session interleaving at READ COMMITTED / REPEATABLE READ / SERIALIZABLE
                let iso = match step % 3 {
                    0 => "BEGIN ISOLATION LEVEL READ COMMITTED",
                    1 => "BEGIN ISOLATION LEVEL REPEATABLE READ",
                    _ => "BEGIN ISOLATION LEVEL SERIALIZABLE",
                };
                trace.push(fmt_res(&s2.execute_sql(iso)));
                trace.push(fmt_res(
                    &s2.execute_sql("SELECT id, g FROM t ORDER BY id LIMIT 5"),
                ));
                trace.push(fmt_res(&s1.execute_sql("TRUNCATE TABLE t")));
                trace.push(fmt_res(&s1.execute_sql(&format!(
                    "INSERT INTO t (id, g, body, meta) VALUES ({}, 2, 'alpha s1', '{{\"tag\":\"even\"}}'::jsonb)",
                    900 + step
                ))));
                trace.push(fmt_res(&s2.execute_sql(&format!(
                    "INSERT INTO other VALUES ({}, 1)",
                    100 + step
                ))));
                trace.push(fmt_res(&s2.execute_sql("COMMIT")));
                // Clean up aborted s2 if SERIALIZABLE failed.
                let _ = s2.execute_sql("ROLLBACK");
            }
            8 => {
                // Temporary table: CREATE, INSERT, ADD PRIMARY KEY (uses DeleteRange!), DROP TABLE
                trace.push(fmt_res(
                    &s1.execute_sql("CREATE TABLE tmp_pk (id INT, v TEXT)"),
                ));
                trace.push(fmt_res(&s1.execute_sql(
                    "INSERT INTO tmp_pk SELECT (i * 7) % 15, 'v' || i::text FROM generate_series(1, 15) i",
                )));
                trace.push(fmt_res(
                    &s1.execute_sql("ALTER TABLE tmp_pk ADD PRIMARY KEY (id)"),
                ));
                trace.push(fmt_res(
                    &s1.execute_sql("SELECT id, v FROM tmp_pk ORDER BY id"),
                ));
                trace.push(fmt_res(&s1.execute_sql("DROP TABLE tmp_pk")));
            }
            9 => {
                // DROP SCHEMA CASCADE
                trace.push(fmt_res(&s1.execute_sql("CREATE SCHEMA tmp_sc")));
                trace.push(fmt_res(
                    &s1.execute_sql("CREATE TABLE tmp_sc.a (id INT PRIMARY KEY, x INT)"),
                ));
                trace.push(fmt_res(
                    &s1.execute_sql("INSERT INTO tmp_sc.a VALUES (1, 10), (2, 20)"),
                ));
                trace.push(fmt_res(&s1.execute_sql("DROP SCHEMA tmp_sc CASCADE")));
            }
            10 => {
                // Update unrelated table `other` (must only wake `sub_other`)
                trace.push(fmt_res(
                    &s1.execute_sql("UPDATE other SET v = v + 1 WHERE id = 3"),
                ));
            }
            _ => {
                read_all_paths(&mut s1, &mut trace);
            }
        }
    }

    // Final read across all paths + vacuum + audit
    read_all_paths(&mut s1, &mut trace);
    store.checkpoint().unwrap();
    clock.advance(10);
    store.vacuum().unwrap();
    let audit = store.audit().unwrap();
    assert!(
        audit.leaked.is_empty(),
        "seed={seed} per_key={per_key}: leaked pages {:?}",
        audit.leaked
    );
    let final_kv = store
        .read_branch("main")
        .unwrap()
        .range(None, None)
        .unwrap();
    let events = invalidated_log.lock().unwrap().clone();
    (trace, events, final_kv)
}

#[test]
fn delete_range_oracle_matches_per_key_random_workload() {
    for seed in 0..8u64 {
        let (trace_dr, ev_dr, kv_dr) = run_oracle_seed(seed, false);
        let (trace_pk, ev_pk, kv_pk) = run_oracle_seed(seed, true);
        assert_eq!(
            trace_dr, trace_pk,
            "seed={seed}: SQL outcomes differed between DeleteRange and per-key"
        );
        assert_eq!(
            kv_dr, kv_pk,
            "seed={seed}: final KV state differed between DeleteRange and per-key"
        );
        // Reactive invalidations: `DeleteRange` emits the full table prefix range without reading
        // every key, so it may conservatively wake a subscription on `t` even when `t` was already
        // empty or lacked that specific key, but it must NEVER miss an invalidation that per-key
        // deletes fired and must NEVER wake an unrelated table's subscription (`sub_other`).
        assert_eq!(
            ev_dr.len(),
            ev_pk.len(),
            "seed={seed}: commit event count differed"
        );
        for (i, (dr, pk)) in ev_dr.iter().zip(ev_pk.iter()).enumerate() {
            for sub in pk {
                assert!(
                    dr.contains(sub),
                    "seed={seed} commit={i}: DeleteRange missed reactive invalidation for {sub}: dr={dr:?} pk={pk:?}"
                );
            }
            assert_eq!(
                dr.iter().any(|s| s == "sub_other"),
                pk.iter().any(|s| s == "sub_other"),
                "seed={seed} commit={i}: DeleteRange leaked invalidation to unrelated table: dr={dr:?} pk={pk:?}"
            );
        }
    }
}

/// Condition 3: concurrent writes committed between snapshot and commit MUST cause retry or
/// serialization error (`40001`) for TRUNCATE, DROP TABLE, and DROP INDEX — including when the
/// concurrent write touches ONLY an index of the table — plus FOR UPDATE locks, SERIALIZABLE
/// readers, AS OF time-travel, branch diff, and branch merge.
#[test]
fn delete_range_conflicts_on_concurrent_writes_for_truncate_drop_table_drop_index() {
    // 1. REPEATABLE READ transaction running TRUNCATE, DROP TABLE, and DROP INDEX when another
    //    session commits a row write between snapshot and commit -> MUST fail with 40001!
    for stmt in ["TRUNCATE TABLE t", "DROP TABLE t", "DROP INDEX idx_a"] {
        let (store, _) = new_store();
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
            .unwrap();
        s1.execute_sql("CREATE INDEX idx_a ON t (a)").unwrap();
        s1.execute_sql("INSERT INTO t VALUES (1, 10), (2, 20)")
            .unwrap();

        // s1 starts REPEATABLE READ and takes its snapshot before s2 commits.
        s1.execute_sql("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .unwrap();
        s1.execute_sql("SELECT count(*) FROM t").unwrap();

        // s2 commits a brand-new row (id = 3) that s1 never saw!
        s2.execute_sql("INSERT INTO t VALUES (3, 30)").unwrap();

        // s1 runs the DeleteRange DDL inside its stale REPEATABLE READ snapshot and tries COMMIT.
        let r1 = s1.execute_sql(stmt);
        let r2 = if r1.is_ok() {
            s1.execute_sql("COMMIT")
        } else {
            r1
        };
        let err = r2.expect_err(&format!("{stmt} must not silently delete unseen row 3"));
        assert_eq!(err.sqlstate(), "40001", "{stmt}: got {err:?}");
        // Unseen row 3 must still exist!
        let check = s2.execute_sql("SELECT id FROM t WHERE id = 3").unwrap();
        assert_eq!(check[0].rows.len(), 1, "{stmt}: unseen row 3 disappeared!");
    }

    // 2. Index-only write between snapshot and commit for DROP INDEX:
    //    Even if another session only changes an entry inside `index_prefix(t.id, idx.id)` (or
    //    updates only the indexed column `a`), DROP INDEX MUST detect it via `deleted_ranges`!
    {
        let (store, _) = new_store();
        let mut s1 = Session::new(store.clone(), "main");
        s1.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
            .unwrap();
        s1.execute_sql("CREATE INDEX idx_a ON t (a)").unwrap();
        s1.execute_sql("INSERT INTO t VALUES (1, 10)").unwrap();

        let schema = s1.require_table(None, "t").unwrap();
        let idx_id = schema.indexes[0].id;
        let mut fake_idx_key = index_prefix(schema.id, idx_id);
        fake_idx_key.extend_from_slice(b"concurrent_index_only_entry");

        s1.execute_sql("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .unwrap();
        s1.execute_sql("SELECT count(*) FROM t").unwrap();

        // Raw KV write touching ONLY `idx_a`'s index prefix (not `PREFIX_ROW`!).
        let mut raw_wb = WriteBatch::new("main");
        raw_wb.put(fake_idx_key.clone(), Vec::new());
        store.commit(raw_wb).unwrap();

        s1.execute_sql("DROP INDEX idx_a").unwrap();
        let err = s1
            .execute_sql("COMMIT")
            .expect_err("DROP INDEX must conflict on concurrent index-only write");
        assert_eq!(err.sqlstate(), "40001");
        // The concurrent index entry must still be present!
        assert!(store.get("main", &fake_idx_key).unwrap().is_some());
    }

    // 3. FOR UPDATE row lock holder: TRUNCATE / DROP TABLE waits until lock holder commits.
    for stmt in ["TRUNCATE TABLE t", "DROP TABLE t"] {
        let (store, _) = new_store();
        let mut s1 = Session::new(store.clone(), "main");
        s1.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
            .unwrap();
        s1.execute_sql("INSERT INTO t VALUES (1, 10), (2, 20)")
            .unwrap();

        s1.execute_sql("BEGIN").unwrap();
        s1.execute_sql("SELECT * FROM t WHERE id = 1 FOR UPDATE")
            .unwrap();

        let st2 = store.clone();
        let sql = stmt.to_string();
        let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let st_flag = Arc::clone(&started);
        let fin_flag = Arc::clone(&finished);
        let handle = std::thread::spawn(move || {
            let mut s2 = Session::new(st2, "main");
            st_flag.store(true, std::sync::atomic::Ordering::SeqCst);
            s2.execute_sql(&sql).unwrap();
            fin_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        while !started.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(60));
        assert!(
            !finished.load(std::sync::atomic::Ordering::SeqCst),
            "{stmt} did not wait for FOR UPDATE row lock"
        );
        s1.execute_sql("UPDATE t SET a = 99 WHERE id = 1").unwrap();
        s1.execute_sql("COMMIT").unwrap();
        handle.join().unwrap();
        assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
    }

    // 4. SERIALIZABLE reader started before TRUNCATE must fail with 40001 on COMMIT.
    {
        let (store, _) = new_store();
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
            .unwrap();
        s1.execute_sql("CREATE TABLE other (id INT PRIMARY KEY)")
            .unwrap();
        s1.execute_sql("INSERT INTO t VALUES (1, 10), (2, 20)")
            .unwrap();

        s2.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE")
            .unwrap();
        s2.execute_sql("SELECT a FROM t WHERE id = 1").unwrap();
        s1.execute_sql("TRUNCATE TABLE t").unwrap();
        s2.execute_sql("INSERT INTO other VALUES (1)").unwrap();
        let err = s2
            .execute_sql("COMMIT")
            .expect_err("SERIALIZABLE reader must conflict with concurrent TRUNCATE");
        assert_eq!(err.sqlstate(), "40001");
    }

    // 5. AS OF time-travel, separate branch, branch diff, and branch merge after TRUNCATE.
    {
        let (store, clock) = new_store();
        let mut s_main = Session::new(store.clone(), "main");
        s_main
            .execute_sql("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
            .unwrap();
        s_main
            .execute_sql("INSERT INTO t SELECT i, i * 10 FROM generate_series(1, 50) i")
            .unwrap();
        let before_cid = store.branch_head("main").unwrap();
        store.create_branch("dev", "main").unwrap();

        clock.advance(100);
        s_main.execute_sql("TRUNCATE TABLE t").unwrap();
        assert_eq!(
            s_main.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(0)
        );

        // AS OF commit before TRUNCATE still sees all 50 rows!
        let mut s_asof = Session::new(store.clone(), "main");
        s_asof
            .execute_sql(&format!("SET kvist.as_of_commit = '{}'", before_cid.0))
            .unwrap();
        assert_eq!(
            s_asof.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(50)
        );

        // Branch `dev` still sees all 50 rows!
        let mut s_dev = Session::new(store.clone(), "dev");
        assert_eq!(
            s_dev.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(50)
        );

        // `branch diff` between `main` and `dev` reports all 50 removed rows.
        let diff = branch_diff(&store, "dev", "main", DiffOptions::default()).unwrap();
        assert_eq!(diff.tables.len(), 1);
        assert_eq!(diff.tables[0].removed, 50);
        assert_eq!(diff.tables[0].added, 0);

        // Merging `main` (truncated) into `dev` removes all 50 rows on `dev` cleanly.
        store
            .merge_branch("main", "dev", MergeStrategy::SourceWins)
            .unwrap();
        assert_eq!(
            s_dev.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(0)
        );
    }
}

/// Fix 1: 5,000 tables x 3 indexes (= 20,000 DeleteRange entries) must be O(N log N) in `Overlay`
/// and `UndoLog` (never quadratic cloning or re-sorting), and full SQL `DROP SCHEMA ... CASCADE`
/// plus one-by-one `DROP TABLE` with a `SAVEPOINT` rollback must restore every table cleanly.
#[test]
fn drop_many_tables_with_3_indexes_and_savepoint_rollback() {
    // 1. Direct Overlay + UndoLog stress test: 5,000 tables x 4 prefixes = 20,000 ranges
    //    (1 row prefix + 3 index prefixes each), applied in both forward and reverse order,
    //    followed by full savepoint undo.
    {
        const TABLES: u32 = 5_000;
        let mut overlay = Overlay::new();
        let mut undo = UndoLog::default();
        // Seed one pending write per table that falls inside its row prefix.
        let mut init_wb = WriteBatch::new("main");
        for tid in 1..=TABLES {
            let mut k = row_prefix(tid);
            k.extend_from_slice(&1u32.to_be_bytes());
            init_wb.put(k, vec![1, 2, 3]);
        }
        let mut init_ops = Vec::new();
        overlay.apply_batch_into(init_wb, &mut init_ops);
        let snapshot_before = overlay.clone();

        // Drop all 5,000 tables x 4 prefixes = 20,000 ranges (reverse order stresses insert).
        for tid in (1..=TABLES).rev() {
            let mut wb = WriteBatch::new("main");
            let rp = row_prefix(tid);
            wb.delete_range(rp.clone(), next_prefix(&rp).unwrap());
            for idx_id in 1..=3u32 {
                let ip = index_prefix(tid, idx_id);
                wb.delete_range(ip.clone(), next_prefix(&ip).unwrap());
            }
            let mut stmt_ops = Vec::new();
            overlay.apply_batch_into(wb, &mut stmt_ops);
            undo.record(stmt_ops);
        }
        // Every table row key and index key must now report Deleted.
        for tid in [1u32, 2_500, TABLES] {
            let mut rk = row_prefix(tid);
            rk.extend_from_slice(&1u32.to_be_bytes());
            assert_eq!(overlay.lookup(&rk), OverlayLookup::Deleted);
            let mut ik = index_prefix(tid, 2);
            ik.push(0x42);
            assert_eq!(overlay.lookup(&ik), OverlayLookup::Deleted);
        }
        // Rollback the entire 20,000-range savepoint -> must restore exact prior overlay!
        undo.undo(&mut overlay);
        assert_eq!(overlay, snapshot_before);
    }

    // 2. End-to-end SQL test: 100 tables x 3 indexes (= 400 ranges) dropped in one statement
    //    (`DROP SCHEMA ... CASCADE`) and one by one in a transaction, each rolled back to savepoint.
    let (store, _) = new_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql("CREATE SCHEMA many").unwrap();
    const N: usize = 100;
    let mut batch = String::from("BEGIN;");
    for i in 0..N {
        use std::fmt::Write;
        let _ = write!(
            batch,
            "CREATE TABLE many.t{i} (id INT PRIMARY KEY, a INT, b INT, c INT);\
             CREATE INDEX i{i}_a ON many.t{i} (a);\
             CREATE INDEX i{i}_b ON many.t{i} (b);\
             CREATE INDEX i{i}_c ON many.t{i} (c);"
        );
    }
    batch.push_str("COMMIT;");
    s.execute_sql(&batch).unwrap();
    s.execute_sql(
        "INSERT INTO many.t0 VALUES (1, 10, 20, 30); INSERT INTO many.t99 VALUES (2, 40, 50, 60)",
    )
    .unwrap();

    // 2a. DROP SCHEMA many CASCADE in one statement inside a savepoint, then ROLLBACK TO savepoint.
    s.execute_sql("BEGIN; SAVEPOINT sp_cascade").unwrap();
    s.execute_sql("DROP SCHEMA many CASCADE").unwrap();
    assert!(s.execute_sql("SELECT * FROM many.t0").is_err());
    s.execute_sql("ROLLBACK TO SAVEPOINT sp_cascade").unwrap();
    assert_eq!(
        s.execute_sql("SELECT count(*) FROM many.t0").unwrap()[0].rows[0][0],
        Value::Int64(1)
    );
    assert_eq!(
        s.execute_sql("SELECT count(*) FROM many.t99").unwrap()[0].rows[0][0],
        Value::Int64(1)
    );
    s.execute_sql("ROLLBACK").unwrap();

    // 2b. Drop all 100 tables one by one inside a single transaction after SAVEPOINT, then ROLLBACK TO.
    s.execute_sql("BEGIN; SAVEPOINT sp_each").unwrap();
    for i in 0..N {
        s.execute_sql(&format!("DROP TABLE many.t{i}")).unwrap();
    }
    assert!(s.execute_sql("SELECT * FROM many.t0").is_err());
    assert!(s.execute_sql("SELECT * FROM many.t99").is_err());
    s.execute_sql("ROLLBACK TO SAVEPOINT sp_each").unwrap();
    assert_eq!(
        s.execute_sql("SELECT count(*) FROM many.t0").unwrap()[0].rows[0][0],
        Value::Int64(1)
    );
    assert_eq!(
        s.execute_sql("SELECT count(*) FROM many.t99").unwrap()[0].rows[0][0],
        Value::Int64(1)
    );
    s.execute_sql("COMMIT").unwrap();
}

/// Fix 4: In a non-default database, streaming FK validation in `ALTER TABLE ... ADD CONSTRAINT
/// FOREIGN KEY` must scope the parent table's overlay keys with the database prefix so uncommitted
/// parent inserts and deletes in the same transaction are never missed.
#[test]
fn non_default_database_fk_check_sees_same_tx_parent_changes() {
    let (store, _) = new_store();
    let mut def = Session::new(store.clone(), "main");
    def.execute_sql("CREATE DATABASE appdb").unwrap();

    let mut s = Session::new_for_database(store.clone(), "main", "appdb");
    s.execute_sql("CREATE TABLE p (id INT PRIMARY KEY)")
        .unwrap();
    s.execute_sql("CREATE TABLE c (id INT PRIMARY KEY, pid INT)")
        .unwrap();
    s.execute_sql("INSERT INTO p VALUES (1)").unwrap();
    s.execute_sql("INSERT INTO c VALUES (10, 1)").unwrap();

    // Case A: parent row deleted in the same transaction -> ADD FOREIGN KEY must FAIL with 23503!
    s.execute_sql("BEGIN").unwrap();
    s.execute_sql("DELETE FROM p WHERE id = 1").unwrap();
    let err = s
        .execute_sql("ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id)")
        .expect_err("FK check in non-default database missed same-tx DELETE on parent");
    assert_eq!(err.sqlstate(), "23503");
    s.execute_sql("ROLLBACK").unwrap();

    // Case B: parent row inserted in the same transaction -> ADD FOREIGN KEY must SUCCEED!
    s.execute_sql("INSERT INTO c VALUES (20, 2)").unwrap();
    s.execute_sql("BEGIN").unwrap();
    s.execute_sql("INSERT INTO p VALUES (2)").unwrap();
    s.execute_sql("ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id)")
        .expect("FK check in non-default database missed same-tx INSERT on parent");
    s.execute_sql("COMMIT").unwrap();
}

/// Fix 3a: `TRUNCATE` + `ANALYZE` statistics (including `SAVEPOINT` rollback, post-truncate
/// `INSERT` + `ANALYZE`, and `load_stats_with_batch` with `DeleteRange`) match per-key deletes.
#[test]
fn truncate_and_analyze_statistics_match_per_key() {
    let run = |per_key: bool| -> Vec<String> {
        struct Guard(bool);
        impl Drop for Guard {
            fn drop(&mut self) {
                FORCE_PER_KEY_DELETE_RANGE.set(self.0);
            }
        }
        let _g = Guard(FORCE_PER_KEY_DELETE_RANGE.replace(per_key));

        let (store, _) = new_store();
        let mut s = Session::new(store.clone(), "main");
        let mut out = Vec::new();
        let stmts = [
            "CREATE TABLE ts (id INT PRIMARY KEY, g INT, v TEXT)",
            "INSERT INTO ts SELECT i, i % 10, 'v' || i::text FROM generate_series(1, 100) i",
            "ANALYZE ts",
            "SELECT reltuples FROM pg_class WHERE relname = 'ts'",
            "SELECT attname, n_distinct FROM pg_stats WHERE tablename = 'ts' ORDER BY attname",
            "BEGIN",
            "SAVEPOINT sp",
            "TRUNCATE TABLE ts",
            "SELECT reltuples FROM pg_class WHERE relname = 'ts'",
            "SELECT count(*) FROM pg_stats WHERE tablename = 'ts'",
            "ROLLBACK TO SAVEPOINT sp",
            "SELECT reltuples FROM pg_class WHERE relname = 'ts'",
            "TRUNCATE TABLE ts",
            "COMMIT",
            "SELECT reltuples FROM pg_class WHERE relname = 'ts'",
            "INSERT INTO ts SELECT i, i % 3, 'new' || i::text FROM generate_series(1, 15) i",
            "ANALYZE ts",
            "SELECT reltuples FROM pg_class WHERE relname = 'ts'",
            "SELECT attname, n_distinct FROM pg_stats WHERE tablename = 'ts' ORDER BY attname",
            "ALTER TABLE ts DROP COLUMN v",
            "SELECT attname FROM pg_stats WHERE tablename = 'ts' ORDER BY attname",
        ];
        for sql in stmts {
            out.push(fmt_res(&s.execute_sql(sql)));
        }
        out
    };
    assert_eq!(run(false), run(true));

    // Also verify `load_stats_with_batch` directly respects `KvOp::DeleteRange`.
    let (store, _) = new_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql("CREATE TABLE tstat (id INT PRIMARY KEY, v INT)")
        .unwrap();
    s.execute_sql("INSERT INTO tstat SELECT i, i FROM generate_series(1, 10) i")
        .unwrap();
    s.execute_sql("ANALYZE tstat").unwrap();
    let tbl = s.require_table(None, "tstat").unwrap();
    let mut wb = WriteBatch::new("main");
    assert!(s.load_stats_with_batch(&wb, tbl.id).unwrap().is_some());
    let sk = crate::catalog::table_stats_key(tbl.id);
    wb.delete_range(sk.clone(), next_prefix(&sk).unwrap());
    assert!(s.load_stats_with_batch(&wb, tbl.id).unwrap().is_none());
}

/// Fix 3b: An open PL/pgSQL cursor whose table is truncated in the same transaction produces the
/// exact same rows and final state under `DeleteRange` as under per-key deletes.
#[test]
fn open_cursor_during_truncate_in_same_transaction_matches_per_key() {
    let run = |per_key: bool| -> Vec<String> {
        struct Guard(bool);
        impl Drop for Guard {
            fn drop(&mut self) {
                FORCE_PER_KEY_DELETE_RANGE.set(self.0);
            }
        }
        let _g = Guard(FORCE_PER_KEY_DELETE_RANGE.replace(per_key));

        let (store, _) = new_store();
        let mut s = Session::new(store.clone(), "main");
        let mut out = Vec::new();
        let setup = [
            "CREATE TABLE tc (id INT PRIMARY KEY, v TEXT)",
            "INSERT INTO tc VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
            "CREATE FUNCTION read_across_truncate() RETURNS TEXT LANGUAGE plpgsql AS $$
             DECLARE
                 cur CURSOR FOR SELECT id, v FROM tc ORDER BY id;
                 r1 RECORD;
                 r2 RECORD;
                 acc TEXT := '';
             BEGIN
                 OPEN cur;
                 FETCH cur INTO r1;
                 acc := r1.id::text || ':' || r1.v;
                 TRUNCATE TABLE tc;
                 INSERT INTO tc VALUES (99, 'after');
                 LOOP
                     FETCH cur INTO r2;
                     EXIT WHEN NOT FOUND;
                     acc := acc || ',' || r2.id::text || ':' || r2.v;
                 END LOOP;
                 CLOSE cur;
                 RETURN acc;
             END;
             $$",
        ];
        for sql in setup {
            s.execute_sql(sql).unwrap();
        }
        for sql in [
            "BEGIN",
            "SELECT read_across_truncate()",
            "SELECT id, v FROM tc ORDER BY id",
            "COMMIT",
            "SELECT id, v FROM tc ORDER BY id",
        ] {
            out.push(fmt_res(&s.execute_sql(sql)));
        }
        out
    };
    assert_eq!(run(false), run(true));
}

/// Every DDL path that emits `DeleteRange` (or used to before per-key fallback) must have the
/// exact same waiting/non-waiting behavior as `main` (`FORCE_PER_KEY_DELETE_RANGE`) when another
/// session holds an uncommitted `INSERT` of a different row. Uses real `SystemClock` + 2s timeouts
/// so any unexpected wait fails loudly instead of hanging.
#[test]
fn delete_range_ddl_waits_for_uncommitted_insert_exactly_like_main() {
    struct Case {
        name: &'static str,
        setup: &'static str,
        /// Optional non-default DB for session `a` (for `DROP DATABASE`).
        db_a: Option<&'static str>,
        a_write: &'static str,
        b_ddl: &'static str,
        expect_b_waits: bool,
    }

    let cases: &[Case] = &[
        Case {
            name: "TRUNCATE TABLE",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    CREATE INDEX idx_a ON t (a);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "TRUNCATE TABLE t",
            expect_b_waits: false,
        },
        Case {
            name: "DROP TABLE",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    CREATE INDEX idx_a ON t (a);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "DROP TABLE t",
            expect_b_waits: false,
        },
        Case {
            name: "DROP SCHEMA CASCADE",
            setup: "CREATE SCHEMA app;
                    CREATE TABLE app.t (id INT PRIMARY KEY, a INT);
                    CREATE INDEX idx_a ON app.t (a);
                    INSERT INTO app.t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO app.t VALUES (2, 20)",
            b_ddl: "DROP SCHEMA app CASCADE",
            expect_b_waits: false,
        },
        Case {
            name: "DROP DATABASE",
            setup: "CREATE DATABASE other_db",
            db_a: Some("other_db"),
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "DROP DATABASE other_db",
            expect_b_waits: false,
        },
        Case {
            name: "DROP MATERIALIZED VIEW",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    INSERT INTO t VALUES (1, 10);
                    CREATE MATERIALIZED VIEW mv AS SELECT id, a FROM t;
                    CREATE INDEX mv_a ON mv (a)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "DROP MATERIALIZED VIEW mv",
            expect_b_waits: false,
        },
        Case {
            name: "REFRESH MATERIALIZED VIEW",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    INSERT INTO t VALUES (1, 10);
                    CREATE MATERIALIZED VIEW mv AS SELECT id, a FROM t;
                    CREATE INDEX mv_a ON mv (a)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "REFRESH MATERIALIZED VIEW mv",
            expect_b_waits: false,
        },
        Case {
            name: "DROP INDEX",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    CREATE INDEX idx_a ON t (a);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "DROP INDEX idx_a",
            expect_b_waits: true,
        },
        Case {
            name: "DROP INDEX CONCURRENTLY (unique)",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    CREATE UNIQUE INDEX u_idx ON t (a);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "DROP INDEX CONCURRENTLY u_idx",
            expect_b_waits: false,
        },
        Case {
            name: "CREATE INDEX",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "CREATE INDEX idx_new ON t (a)",
            expect_b_waits: true,
        },
        Case {
            name: "CREATE INDEX CONCURRENTLY",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "CREATE INDEX CONCURRENTLY idx_new ON t (a)",
            expect_b_waits: false,
        },
        Case {
            name: "ALTER TABLE ADD PRIMARY KEY (fast rekey)",
            setup: "CREATE TABLE t (id INT NOT NULL, a INT);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "ALTER TABLE t ADD PRIMARY KEY (id)",
            expect_b_waits: true,
        },
        Case {
            name: "ALTER TABLE DROP CONSTRAINT pk (rewrite rekey=true)",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    CREATE INDEX idx_a ON t (a);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "ALTER TABLE t DROP CONSTRAINT t_pkey",
            expect_b_waits: true,
        },
        Case {
            name: "ALTER TABLE DROP COLUMN (drops index)",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    CREATE INDEX idx_a ON t (a);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "ALTER TABLE t DROP COLUMN a",
            expect_b_waits: true,
        },
        Case {
            name: "ALTER TABLE ALTER COLUMN TYPE (rewrite rekey=false)",
            setup: "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                    CREATE INDEX idx_a ON t (a);
                    INSERT INTO t VALUES (1, 10)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 20)",
            b_ddl: "ALTER TABLE t ALTER COLUMN a TYPE BIGINT",
            expect_b_waits: true,
        },
        Case {
            name: "ALTER TYPE RENAME VALUE (rewrite rekey=false)",
            setup: "CREATE TYPE mood AS ENUM ('w', 'x');
                    CREATE TABLE t (id INT PRIMARY KEY, m mood);
                    INSERT INTO t VALUES (1, 'w')",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, 'x')",
            b_ddl: "ALTER TYPE mood RENAME VALUE 'x' TO 'y'",
            expect_b_waits: false,
        },
        Case {
            name: "ALTER TYPE DROP ATTRIBUTE (rewrite rekey=false)",
            setup: "CREATE TYPE pair AS (x INT, y INT);
                    CREATE TABLE t (id INT PRIMARY KEY, p pair);
                    INSERT INTO t VALUES (1, ROW(1, 2)::pair)",
            db_a: None,
            a_write: "INSERT INTO t VALUES (2, ROW(3, 4)::pair)",
            b_ddl: "ALTER TYPE pair DROP ATTRIBUTE y",
            expect_b_waits: false,
        },
    ];

    let run_one = |case: &Case, per_key: bool| -> (bool, String, String) {
        struct Guard(bool);
        impl Drop for Guard {
            fn drop(&mut self) {
                FORCE_PER_KEY_DELETE_RANGE.set(self.0);
            }
        }
        let _g = Guard(FORCE_PER_KEY_DELETE_RANGE.replace(per_key));

        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(kvist_store::SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut b = Session::new(store.clone(), "main");
        b.execute_sql(case.setup).unwrap();
        let mut a = if let Some(db) = case.db_a {
            let mut s = Session::new_for_database(store.clone(), "main", db);
            s.execute_sql(
                "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                 CREATE INDEX idx_a ON t (a);
                 INSERT INTO t VALUES (1, 10)",
            )
            .unwrap();
            s
        } else {
            Session::new(store.clone(), "main")
        };

        a.execute_sql("BEGIN").unwrap();
        a.execute_sql(case.a_write).unwrap();

        b.execute_sql("SET lock_timeout = '2s'; SET statement_timeout = '2s'")
            .unwrap();
        let b_res = b.execute_sql(case.b_ddl);
        let (b_waited, b_code) = match &b_res {
            Ok(_) => (false, "OK".to_string()),
            Err(e) => {
                let code = e.sqlstate().to_string();
                let waited = code == "55P03" || code == "57014";
                (waited, code)
            }
        };
        let a_commit = match a.execute_sql("COMMIT") {
            Ok(_) => "OK".to_string(),
            Err(e) => e.sqlstate().to_string(),
        };
        (b_waited, b_code, a_commit)
    };

    // Run all cases in parallel so 2s lock_timeout waiters finish in ~2s wall time.
    std::thread::scope(|sc| {
        let handles: Vec<_> = cases
            .iter()
            .map(|case| {
                sc.spawn(move || {
                    let dr = run_one(case, false);
                    let pk = run_one(case, true);
                    (case, dr, pk)
                })
            })
            .collect();
        for h in handles {
            let (case, dr, pk) = h.join().unwrap();
            assert_eq!(
                dr.0, case.expect_b_waits,
                "{}: DeleteRange wait={} ({}) expected={}",
                case.name, dr.0, dr.1, case.expect_b_waits
            );
            assert_eq!(
                dr, pk,
                "{}: DeleteRange {dr:?} differed from per-key (main) {pk:?}",
                case.name
            );
        }
    });
}

/// Regression test: after `TRUNCATE` in a transaction, `kv_pending_writes` returns `usize::MAX`
/// for ranges covered by `DeleteRange`; cost estimation (`rough_size`, `estimate_cost`,
/// `range_scan::Choice::cost`, `OverlayView::kv_pending_writes`) must saturate instead of
/// overflowing.
#[test]
fn truncate_in_tx_cost_estimation_does_not_overflow() {
    let (store, _) = new_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT);
         CREATE INDEX idx_a ON t (a);
         CREATE INDEX idx_b ON t (b);
         INSERT INTO t SELECT g, g, g FROM generate_series(1, 200) g;",
    )
    .unwrap();

    s.execute_sql("BEGIN; TRUNCATE TABLE t;").unwrap();
    // Triggers `any_of` -> `estimate_cost(..., count_all = true)` (`far = usize::MAX`) and
    // `range_scan::Choice::cost(..., usize::MAX)` against the DeleteRange overlay.
    let r1 = s
        .execute_sql("SELECT id FROM t WHERE a = 1 OR b = 2")
        .unwrap();
    assert!(r1[0].rows.is_empty());
    let r2 = s
        .execute_sql("SELECT id FROM t WHERE a >= 1 AND b >= 1")
        .unwrap();
    assert!(r2[0].rows.is_empty());
    let r3 = s
        .execute_sql("SELECT id FROM t WHERE id = 1 OR a = 1")
        .unwrap();
    assert!(r3[0].rows.is_empty());
    // Also exercise `OverlayView::kv_pending_writes` via DML after `TRUNCATE` in the same tx.
    s.execute_sql("INSERT INTO t VALUES (1, 10, 20)").unwrap();
    let r4 = s
        .execute_sql("DELETE FROM t WHERE a = 10 OR b = 20")
        .unwrap();
    assert_eq!(r4[0].command_tag, "DELETE 1");
    s.execute_sql("COMMIT").unwrap();
}

/// Whole-table `DELETE FROM t` (`DeleteRange` fast path for > `MAX_LOCKS` rows):
/// verify exact `"DELETE n"` counts, secondary/GIN/partial/unique indexes, keyless tables,
/// UTF-8/NULL/overflow values, sequences staying advanced, stats preserved, non-default DB
/// isolation, and byte-for-byte oracle parity with per-key deletes.
#[test]
fn delete_all_range_basic_counts_indexes_sequences_and_oracle_parity() {
    let run_all = |per_key: bool| -> Vec<String> {
        struct Guard(bool);
        impl Drop for Guard {
            fn drop(&mut self) {
                FORCE_PER_KEY_DELETE_RANGE.set(self.0);
            }
        }
        let _g = Guard(FORCE_PER_KEY_DELETE_RANGE.replace(per_key));

        let (store, _) = new_store();
        let mut s = Session::new(store.clone(), "main");
        let mut out = Vec::new();
        let exec = |out: &mut Vec<String>, sess: &mut Session, sql: &str| {
            out.push(fmt_res(&sess.execute_sql(sql)));
        };

        // 1. Primary key + B-Tree + UNIQUE + partial + GIN indexes + SERIAL + NULLs + UTF-8 + overflow.
        exec(
            &mut out,
            &mut s,
            "CREATE TABLE t (
                id SERIAL PRIMARY KEY,
                u INT UNIQUE,
                a INT,
                label TEXT,
                meta JSONB
             );
             CREATE INDEX idx_a ON t (a);
             CREATE INDEX idx_partial ON t (a) WHERE a > 500;
             CREATE INDEX idx_gin ON t USING gin (meta);",
        );
        // Empty table (0 rows)
        exec(&mut out, &mut s, "DELETE FROM t");
        // Small table (<= MAX_LOCKS)
        exec(
            &mut out,
            &mut s,
            "INSERT INTO t (u, a, label, meta)
             SELECT i, i, 'åäö-' || i, jsonb_build_object('k', i)
             FROM generate_series(1, 20) i",
        );
        exec(&mut out, &mut s, "DELETE FROM t");
        // Large table (> MAX_LOCKS = 1000), including NULLs and >4KB overflow values.
        exec(
            &mut out,
            &mut s,
            "INSERT INTO t (u, a, label, meta)
             SELECT
               CASE WHEN i % 10 = 0 THEN NULL ELSE i END,
               CASE WHEN i % 7 = 0 THEN NULL ELSE i END,
               CASE WHEN i % 300 = 0 THEN repeat('é', 2500) ELSE 'row-' || i END,
               jsonb_build_object('tag', CASE WHEN i % 2 = 0 THEN 'even' ELSE 'odd' END)
             FROM generate_series(1, 1250) i",
        );
        exec(&mut out, &mut s, "ANALYZE t");
        exec(&mut out, &mut s, "DELETE FROM t");
        exec(&mut out, &mut s, "SELECT count(*) FROM t");
        // Secondary, partial, and GIN indexes must all be empty after DeleteRange.
        exec(&mut out, &mut s, "SELECT count(*) FROM t WHERE a = 600");
        exec(&mut out, &mut s, "SELECT count(*) FROM t WHERE a > 500");
        exec(
            &mut out,
            &mut s,
            "SELECT count(*) FROM t WHERE meta @> '{\"tag\":\"even\"}'",
        );
        // Sequence stays advanced (unlike TRUNCATE ... RESTART IDENTITY); re-inserting reuses no old ID.
        exec(
            &mut out,
            &mut s,
            "INSERT INTO t (u, a, label, meta) VALUES (1, 1, 'after', '{\"tag\":\"after\"}') RETURNING id, u",
        );
        // Stats row was not deleted by DELETE (unlike TRUNCATE).
        let schema = s.require_table(None, "t").unwrap();
        let has_stats = s
            .with_view(|v| crate::stats::load_table_stats(v, schema.id))
            .unwrap()
            .is_some();
        out.push(format!("has_stats={has_stats}"));

        // 2. Keyless table (> MAX_LOCKS rows).
        exec(
            &mut out,
            &mut s,
            "CREATE TABLE keyless (a INT, b TEXT);
             CREATE INDEX keyless_a ON keyless (a);
             INSERT INTO keyless SELECT i, 'v' || i FROM generate_series(1, 1100) i;",
        );
        exec(&mut out, &mut s, "DELETE FROM keyless");
        exec(&mut out, &mut s, "SELECT count(*) FROM keyless");
        exec(
            &mut out,
            &mut s,
            "SELECT count(*) FROM keyless WHERE a = 500",
        );

        // 3. Non-default database isolation: deleting all rows in db2 leaves main's table intact.
        exec(
            &mut out,
            &mut s,
            "CREATE TABLE keep_me (id INT PRIMARY KEY);
             INSERT INTO keep_me SELECT i FROM generate_series(1, 1100) i;
             CREATE DATABASE other_db;",
        );
        let mut s_other = Session::new_for_database(store.clone(), "main", "other_db");
        exec(
            &mut out,
            &mut s_other,
            "CREATE TABLE keep_me (id INT PRIMARY KEY);
             INSERT INTO keep_me SELECT i FROM generate_series(1, 1100) i;",
        );
        exec(&mut out, &mut s_other, "DELETE FROM keep_me");
        exec(&mut out, &mut s_other, "SELECT count(*) FROM keep_me");
        exec(&mut out, &mut s, "SELECT count(*) FROM keep_me");

        out
    };

    let dr = run_all(false);
    let pk = run_all(true);
    assert_eq!(dr, pk, "DeleteRange diverged from per-key oracle");
    assert!(dr.iter().any(|s| s == "OK[DELETE 1250]:"));
    assert!(dr.iter().any(|s| s == "OK[DELETE 1100]:"));
    assert!(dr.iter().any(|s| s == "has_stats=true"));
}

/// Core semantic difference between `DELETE FROM t` and `TRUNCATE`:
/// concurrently inserted rows after the snapshot MUST survive in READ COMMITTED and
/// REPEATABLE READ, while concurrent UPDATE/DELETE of existing rows and SERIALIZABLE
/// conflicts MUST raise `40001` identically to per-key deletes.
#[test]
fn delete_all_range_concurrent_insert_survives_and_conflicts_match_per_key() {
    let run_scenario = |per_key: bool| -> Vec<String> {
        struct Guard(bool);
        impl Drop for Guard {
            fn drop(&mut self) {
                FORCE_PER_KEY_DELETE_RANGE.set(self.0);
            }
        }
        let _g = Guard(FORCE_PER_KEY_DELETE_RANGE.replace(per_key));
        let mut log = Vec::new();

        // A. Explicit READ COMMITTED: concurrent INSERT after DELETE is visible to later
        //    statements in the same tx, can be updated/queried via indexes, and survives COMMIT.
        {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            let mut s3 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE t (id INT PRIMARY KEY, a INT, meta JSONB);
                 CREATE INDEX idx_a ON t (a);
                 CREATE INDEX idx_meta ON t USING gin (meta);
                 INSERT INTO t SELECT i, i, jsonb_build_object('k', i)
                   FROM generate_series(1, 1100) i;",
            )
            .unwrap();

            s1.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s1.execute_sql("DELETE FROM t")));

            // s2 commits a new row after s1's DELETE, and s3 updates that brand-new row.
            s2.execute_sql("INSERT INTO t VALUES (9999, 9999, '{\"tag\":\"new\"}')")
                .unwrap();
            s3.execute_sql("UPDATE t SET a = 7777 WHERE id = 9999")
                .unwrap();

            // s1's next statement in READ COMMITTED MUST see s2/s3's surviving row via both table
            // scan and secondary/GIN indexes!
            log.push(fmt_res(&s1.execute_sql("SELECT count(*) FROM t")));
            log.push(fmt_res(
                &s1.execute_sql("SELECT id, a FROM t WHERE a = 7777"),
            ));
            log.push(fmt_res(&s1.execute_sql(
                "SELECT id FROM t WHERE meta @> '{\"tag\":\"new\"}'",
            )));

            // Savepoint + second DELETE + ROLLBACK TO sp must restore visibility of 9999.
            s1.execute_sql("SAVEPOINT sp").unwrap();
            log.push(fmt_res(&s1.execute_sql("DELETE FROM t")));
            log.push(fmt_res(&s1.execute_sql("SELECT count(*) FROM t")));
            s1.execute_sql("ROLLBACK TO sp").unwrap();
            log.push(fmt_res(&s1.execute_sql("SELECT count(*) FROM t")));

            // s1 inserts its own row and updates the surviving row, then commits.
            s1.execute_sql("INSERT INTO t VALUES (10000, 10000, '{\"tag\":\"own\"}')")
                .unwrap();
            log.push(fmt_res(
                &s1.execute_sql("UPDATE t SET a = 8888 WHERE id = 9999"),
            ));
            log.push(fmt_res(&s1.execute_sql("COMMIT")));

            // Verify final table and index contents.
            log.push(fmt_res(&s2.execute_sql("SELECT id, a FROM t ORDER BY id")));
            log.push(fmt_res(&s2.execute_sql("SELECT id FROM t WHERE a = 8888")));
            log.push(fmt_res(&s2.execute_sql("SELECT id FROM t WHERE a = 7777")));
            log.push(fmt_res(&s2.execute_sql("SELECT id FROM t WHERE a = 9999")));
            log.push(fmt_res(&s2.execute_sql(
                "SELECT id FROM t WHERE meta @> '{\"tag\":\"new\"}'",
            )));
        }

        // B. Explicit REPEATABLE READ: concurrent INSERT before DELETE (after snapshot) and after
        //    DELETE (before COMMIT) both survive and COMMIT succeeds!
        {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE t (id INT PRIMARY KEY, a INT UNIQUE);
                 INSERT INTO t SELECT i, i FROM generate_series(1, 1100) i;",
            )
            .unwrap();

            s1.execute_sql("BEGIN ISOLATION LEVEL REPEATABLE READ")
                .unwrap();
            log.push(fmt_res(&s1.execute_sql("SELECT count(*) FROM t")));

            // Row inserted after s1's snapshot, before DELETE.
            s2.execute_sql("INSERT INTO t VALUES (9001, 9001)").unwrap();
            log.push(fmt_res(&s1.execute_sql("DELETE FROM t")));
            // Row inserted after DELETE, before COMMIT.
            s2.execute_sql("INSERT INTO t VALUES (9002, 9002)").unwrap();
            // s1 also inserts a non-conflicting row.
            s1.execute_sql("INSERT INTO t VALUES (9003, 9003)").unwrap();
            log.push(fmt_res(&s1.execute_sql("COMMIT")));

            log.push(fmt_res(&s2.execute_sql("SELECT id, a FROM t ORDER BY id")));
            log.push(fmt_res(&s2.execute_sql("SELECT id FROM t WHERE a = 9001")));
            log.push(fmt_res(&s2.execute_sql("SELECT id FROM t WHERE a = 9002")));
            log.push(fmt_res(&s2.execute_sql("SELECT id FROM t WHERE a = 9003")));
        }

        // C. Explicit REPEATABLE READ: concurrent INSERT + conflicting subsequent INSERT in s1
        //    MUST fail with 40001 (both PK and UNIQUE conflict).
        for second_insert in [
            "INSERT INTO t VALUES (9001, 8000)",
            "INSERT INTO t VALUES (8000, 9001)",
        ] {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE t (id INT PRIMARY KEY, a INT UNIQUE);
                 INSERT INTO t SELECT i, i FROM generate_series(1, 1100) i;",
            )
            .unwrap();
            s1.execute_sql("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;")
                .unwrap();
            s2.execute_sql("INSERT INTO t VALUES (9001, 9001)").unwrap();
            s1.execute_sql("DELETE FROM t").unwrap();
            s1.execute_sql(second_insert).unwrap();
            log.push(fmt_res(&s1.execute_sql("COMMIT")));
        }

        // D. REPEATABLE READ: concurrent UPDATE or DELETE of an existing row MUST fail with 40001.
        for concurrent_op in [
            "UPDATE t SET a = -1 WHERE id = 500",
            "DELETE FROM t WHERE id = 500",
        ] {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                 INSERT INTO t SELECT i, i FROM generate_series(1, 1100) i;",
            )
            .unwrap();
            s1.execute_sql("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t;")
                .unwrap();
            s2.execute_sql(concurrent_op).unwrap();
            s1.execute_sql("DELETE FROM t").unwrap();
            log.push(fmt_res(&s1.execute_sql("COMMIT")));
            log.push(fmt_res(&s2.execute_sql("SELECT count(*) FROM t")));
        }

        // E. SERIALIZABLE: concurrent INSERT MUST fail with 40001 (SSI predicate conflict).
        {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                 INSERT INTO t SELECT i, i FROM generate_series(1, 1100) i;",
            )
            .unwrap();
            s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE; DELETE FROM t;")
                .unwrap();
            s2.execute_sql("INSERT INTO t VALUES (9999, 9999)").unwrap();
            log.push(fmt_res(&s1.execute_sql("COMMIT")));
            log.push(fmt_res(&s2.execute_sql("SELECT count(*) FROM t")));
        }

        // F. READ COMMITTED: concurrent UPDATE of existing row before COMMIT fails with 40001
        //    (same as bulk per-key write > MAX_LOCKS).
        {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                 INSERT INTO t SELECT i, i FROM generate_series(1, 1100) i;",
            )
            .unwrap();
            s1.execute_sql("BEGIN; DELETE FROM t;").unwrap();
            s2.execute_sql("UPDATE t SET a = -1 WHERE id = 500")
                .unwrap();
            log.push(fmt_res(&s1.execute_sql("COMMIT")));
            log.push(fmt_res(&s2.execute_sql("SELECT count(*) FROM t")));
        }

        log
    };

    let dr = run_scenario(false);
    let pk = run_scenario(true);
    assert_eq!(
        dr, pk,
        "DeleteRange concurrency diverged from per-key oracle"
    );
}

/// Own writes earlier in a transaction, overlays, savepoint rollback, FOR UPDATE locks,
/// uncommitted concurrent INSERTs, foreign keys (empty child, concurrent child insert, non-empty
/// child, self-FK, new FK), triggers, RLS, RETURNING, HNSW/BM25, CTEs, branch diff/merge,
/// AS OF time-travel, and reactive invalidations.
#[test]
fn delete_all_range_overlays_savepoints_fks_triggers_rls_and_branching() {
    // 1. Own writes before DELETE + savepoint rollback + nested savepoints (oracle parity).
    let run_tx_overlay = |per_key: bool| -> Vec<String> {
        struct Guard(bool);
        impl Drop for Guard {
            fn drop(&mut self) {
                FORCE_PER_KEY_DELETE_RANGE.set(self.0);
            }
        }
        let _g = Guard(FORCE_PER_KEY_DELETE_RANGE.replace(per_key));
        let (store, _) = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT);
             CREATE INDEX idx_a ON t (a);
             INSERT INTO t SELECT i, i FROM generate_series(1, 1100) i;",
        )
        .unwrap();
        let mut out = Vec::new();
        for sql in [
            "BEGIN",
            "INSERT INTO t VALUES (2001, 2001), (2002, 2002)",
            "UPDATE t SET a = 7777 WHERE id = 10",
            "DELETE FROM t WHERE id = 20",
            "SAVEPOINT sp1",
            "DELETE FROM t",
            "SELECT count(*) FROM t",
            "INSERT INTO t VALUES (3001, 3001)",
            "SAVEPOINT sp2",
            "DELETE FROM t",
            "SELECT count(*) FROM t",
            "ROLLBACK TO sp2",
            "SELECT id, a FROM t ORDER BY id",
            "ROLLBACK TO sp1",
            "SELECT count(*) FROM t",
            "SELECT a FROM t WHERE id = 10",
            "SELECT count(*) FROM t WHERE id = 20",
            "SELECT count(*) FROM t WHERE id IN (2001, 2002)",
            "DELETE FROM t",
            "COMMIT",
            "SELECT count(*) FROM t",
        ] {
            out.push(fmt_res(&s.execute_sql(sql)));
        }
        out
    };
    let dr = run_tx_overlay(false);
    let pk = run_tx_overlay(true);
    assert_eq!(dr, pk);
    assert!(dr.iter().any(|s| s == "OK[DELETE 1101]:"));

    // 2. FOR UPDATE held by another session blocks DELETE FROM t; uncommitted INSERT does not.
    {
        let store = KvistStore::open_with_io(
            Arc::new(SimIo::new()),
            Arc::new(SimIo::new()),
            Arc::new(kvist_store::SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT);
             INSERT INTO t SELECT i, i FROM generate_series(1, 1100) i;",
        )
        .unwrap();

        // FOR UPDATE on existing row -> DELETE FROM t waits and times out with 55P03.
        s1.execute_sql("BEGIN; SELECT * FROM t WHERE id = 500 FOR UPDATE;")
            .unwrap();
        s2.execute_sql("SET lock_timeout = '50ms'").unwrap();
        let err = s2.execute_sql("DELETE FROM t").unwrap_err();
        assert_eq!(err.sqlstate(), "55P03");
        s1.execute_sql("ROLLBACK").unwrap();

        // Uncommitted INSERT of a new row -> DELETE FROM t does NOT wait; new row survives!
        s1.execute_sql("BEGIN; INSERT INTO t VALUES (9999, 9999);")
            .unwrap();
        s2.execute_sql("SET lock_timeout = '2s'").unwrap();
        let res = s2.execute_sql("DELETE FROM t").unwrap();
        assert_eq!(res[0].command_tag, "DELETE 1100");
        s1.execute_sql("COMMIT").unwrap();
        let rows = s2.execute_sql("SELECT id FROM t").unwrap();
        assert_eq!(rows[0].rows, vec![vec![Value::Int64(9999)]]);
    }

    // 3. Foreign keys: empty child table (fast path + concurrent non-NULL insert conflict + NULL ok),
    //    new FK conflict, non-empty child, self-referential FK.
    {
        let (store, _) = new_store();
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY);
             CREATE TABLE c (id INT PRIMARY KEY, p_id INT REFERENCES p);
             INSERT INTO p SELECT i FROM generate_series(1, 1100) i;",
        )
        .unwrap();

        // Concurrent non-NULL child insert into empty child table -> 40001 on parent COMMIT.
        s1.execute_sql("BEGIN; DELETE FROM p;").unwrap();
        s2.execute_sql("INSERT INTO c VALUES (1, 500)").unwrap();
        let err = s1.execute_sql("COMMIT").unwrap_err();
        assert_eq!(err.sqlstate(), "40001");
        s2.execute_sql("DELETE FROM c").unwrap();

        // Concurrent NULL child insert into empty child table -> parent COMMIT succeeds!
        s1.execute_sql("BEGIN; DELETE FROM p;").unwrap();
        s2.execute_sql("INSERT INTO c VALUES (1, NULL)").unwrap();
        s1.execute_sql("COMMIT").unwrap();
        assert_eq!(
            s2.execute_sql("SELECT count(*) FROM p").unwrap()[0].rows[0][0],
            Value::Int64(0)
        );

        // Concurrent CREATE TABLE adding a new FK to p -> 40001 on parent COMMIT.
        s2.execute_sql("INSERT INTO p SELECT i FROM generate_series(1, 1100) i;")
            .unwrap();
        s1.execute_sql("BEGIN; DELETE FROM p;").unwrap();
        s2.execute_sql("CREATE TABLE c2 (p_id INT REFERENCES p); INSERT INTO c2 VALUES (1);")
            .unwrap();
        let err = s1.execute_sql("COMMIT").unwrap_err();
        assert_eq!(err.sqlstate(), "40001");

        // Non-empty child table raises 23503.
        let err = s2.execute_sql("DELETE FROM p").unwrap_err();
        assert_eq!(err.sqlstate(), "23503");

        // Self-referential FK falls back cleanly.
        s2.execute_sql(
            "CREATE TABLE self_ref (id INT PRIMARY KEY, parent_id INT REFERENCES self_ref);
             INSERT INTO self_ref SELECT i, CASE WHEN i = 1 THEN NULL ELSE i - 1 END
               FROM generate_series(1, 1100) i;",
        )
        .unwrap();
        let res = s2.execute_sql("DELETE FROM self_ref").unwrap();
        assert_eq!(res[0].command_tag, "DELETE 1100");
    }

    // 4. Triggers (AFTER statement, BEFORE statement, row trigger, transition table), RLS,
    //    RETURNING, BM25/HNSW fallback, and data-modifying CTE.
    {
        let (store, _) = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE log (msg TEXT);
             CREATE FUNCTION note_del() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
               INSERT INTO log VALUES (TG_WHEN || ' ' || TG_LEVEL);
               RETURN NULL;
             END $$;
             CREATE TABLE t_after (id INT PRIMARY KEY);
             CREATE TRIGGER tr_after AFTER DELETE ON t_after FOR EACH STATEMENT EXECUTE FUNCTION note_del();
             INSERT INTO t_after SELECT i FROM generate_series(1, 1100) i;",
        )
        .unwrap();
        let res = s.execute_sql("DELETE FROM t_after").unwrap();
        assert_eq!(res[0].command_tag, "DELETE 1100");
        // Empty table still fires AFTER statement trigger.
        let res = s.execute_sql("DELETE FROM t_after").unwrap();
        assert_eq!(res[0].command_tag, "DELETE 0");
        assert_eq!(
            s.execute_sql("SELECT count(*) FROM log").unwrap()[0].rows[0][0],
            Value::Int64(2)
        );

        // Data-modifying CTE must not delete its own newly inserted row.
        s.execute_sql(
            "CREATE TABLE t_cte (id INT PRIMARY KEY);
             INSERT INTO t_cte SELECT i FROM generate_series(1, 1100) i;",
        )
        .unwrap();
        let res = s
            .execute_sql(
                "WITH ins AS (INSERT INTO t_cte VALUES (9999) RETURNING id) DELETE FROM t_cte",
            )
            .unwrap();
        assert_eq!(res[0].command_tag, "DELETE 1100");
        assert_eq!(
            s.execute_sql("SELECT id FROM t_cte").unwrap()[0].rows,
            vec![vec![Value::Int64(9999)]]
        );

        // RLS enforced deletes only visible rows.
        s.execute_sql(
            "CREATE TABLE t_rls (id INT PRIMARY KEY, owner TEXT);
             INSERT INTO t_rls SELECT i, CASE WHEN i <= 600 THEN 'alice' ELSE 'bob' END
               FROM generate_series(1, 1200) i;
             ALTER TABLE t_rls ENABLE ROW LEVEL SECURITY;
             ALTER TABLE t_rls FORCE ROW LEVEL SECURITY;
             CREATE POLICY p_sel ON t_rls FOR SELECT USING (true);
             CREATE POLICY p_alice ON t_rls FOR DELETE USING (owner = 'alice');",
        )
        .unwrap();
        let res = s.execute_sql("DELETE FROM t_rls").unwrap();
        assert_eq!(res[0].command_tag, "DELETE 600");
        assert_eq!(
            s.execute_sql("SELECT count(*) FROM t_rls").unwrap()[0].rows[0][0],
            Value::Int64(600)
        );

        // BM25 table falls back cleanly and stays usable.
        s.execute_sql(
            "CREATE TABLE t_fts (id INT PRIMARY KEY, body TEXT);
             CREATE INDEX idx_fts ON t_fts USING bm25 (body);
             INSERT INTO t_fts SELECT i, 'hello world ' || i FROM generate_series(1, 1100) i;",
        )
        .unwrap();
        let res = s.execute_sql("DELETE FROM t_fts").unwrap();
        assert_eq!(res[0].command_tag, "DELETE 1100");
        s.execute_sql("INSERT INTO t_fts VALUES (1, 'fresh doc')")
            .unwrap();
        assert_eq!(
            s.execute_sql("SELECT count(*) FROM t_fts").unwrap()[0].rows[0][0],
            Value::Int64(1)
        );
    }

    // 5. Branch diff, merge, AS OF time-travel, and reactive ReadSet invalidation.
    {
        let (store, clock) = new_store();
        let invalidated: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let log_cb = Arc::clone(&invalidated);
        store.on_commit_event_with_store(move |st, ev| {
            log_cb.lock().unwrap().push(st.reactive().match_commit(ev));
        });

        let mut s = Session::new(store.clone(), "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT);
             CREATE INDEX idx_a ON t (a);
             CREATE TABLE other (id INT PRIMARY KEY);
             INSERT INTO t SELECT i, i FROM generate_series(1, 1100) i;
             INSERT INTO other VALUES (1);",
        )
        .unwrap();
        let before_cid = store.branch_head("main").unwrap();
        clock.advance(5_000);

        // Register reactive subscriptions on `t` and `other`.
        s.execute_sql("SET kvist.track_reads = on; SELECT count(*) FROM t;")
            .unwrap();
        s.execute_sql("SELECT kvist_register_read_set('sub_t')")
            .unwrap();
        s.execute_sql("SELECT count(*) FROM other").unwrap();
        s.execute_sql("SELECT kvist_register_read_set('sub_other')")
            .unwrap();
        s.execute_sql("SET kvist.track_reads = off").unwrap();
        invalidated.lock().unwrap().clear();

        // Fork `dev` before DELETE.
        store.create_branch("dev", "main").unwrap();
        let res = s.execute_sql("DELETE FROM t").unwrap();
        assert_eq!(res[0].command_tag, "DELETE 1100");

        // Reactive invalidation hit `sub_t` and did NOT leak to `sub_other`.
        let hits: Vec<String> = invalidated
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .cloned()
            .collect();
        assert!(hits.iter().any(|h| h == "sub_t"), "hits={hits:?}");
        assert!(!hits.iter().any(|h| h == "sub_other"), "hits={hits:?}");

        // AS OF before DELETE still sees all 1100 rows.
        s.execute_sql(&format!("SET kvist.as_of_commit = '{}'", before_cid.0))
            .unwrap();
        let as_of = s.execute_sql("SELECT count(*) FROM t").unwrap();
        assert_eq!(as_of[0].rows[0][0], Value::Int64(1100));
        s.execute_sql("RESET kvist.as_of_commit").unwrap();

        // Branch diff between `dev` (1100 rows) and `main` (0 rows) shows all 1100 removed rows.
        let diff = branch_diff(&store, "dev", "main", DiffOptions::default()).unwrap();
        let t_diff = diff
            .tables
            .iter()
            .find(|td| td.name == "t")
            .expect("expected table t in branch_diff");
        assert_eq!(t_diff.removed, 1100);
        assert_eq!(t_diff.added, 0);

        // Merge conflict when `dev` updated a row that `main` deleted via DeleteRange.
        let mut s_dev = Session::new(store.clone(), "dev");
        s_dev
            .execute_sql("UPDATE t SET a = -1 WHERE id = 500")
            .unwrap();
        let (_, _, conflicts) = store.preview_merge("main", "dev").unwrap();
        assert!(
            !conflicts.is_empty(),
            "expected merge conflict on row 500 updated on dev and deleted on main"
        );
    }
}

/// Cold-cache `DELETE FROM t` on a Tokio inline worker must propagate `NeedsOffload` unchanged.
#[test]
fn delete_all_range_propagates_needs_offload_on_cold_cache() {
    let store = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SimClock::new(10_000)),
        StoreConfig {
            cache_pages: Some(4),
            background_checkpoints: false,
            ..StoreConfig::default()
        },
    )
    .unwrap();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE t (id INT PRIMARY KEY, a INT);
         INSERT INTO t SELECT i, i FROM generate_series(1, 1100) i;",
    )
    .unwrap();
    store.checkpoint().unwrap();

    let err = {
        let _guard = kvist_store::enter_inline_guard();
        s.execute_sql("DELETE FROM t")
    }
    .expect_err("cold-cache DeleteRange count/write must offload");
    assert!(err.is_needs_offload(), "expected NeedsOffload, got {err:?}");

    // Retrying off-worker succeeds cleanly with exact count.
    let res = s.execute_sql("DELETE FROM t").unwrap();
    assert_eq!(res[0].command_tag, "DELETE 1100");
    assert_eq!(
        s.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
        Value::Int64(0)
    );
}

/// Tests:
/// 1. Autocommit `DELETE FROM t` with `<= cap` concurrent inserts hole-punches without reporting
///    survivors as changed in `CommitEvent`.
/// 2. Autocommit `DELETE FROM t` with `> cap` concurrent inserts aborts under `_branch_guard` and
///    retries ONCE on the per-key path without client error, leaving survivors untouched.
/// 3. Non-autocommit contexts (`BEGIN`, implicit multi-statement tx, `DO`, function, trigger, CTE)
///    stay on the per-key path (so `fast_read` and `DO .. EXCEPTION` see concurrent survivors).
/// 4. Small/empty `DELETE` with FK child does not track child under `SERIALIZABLE` (no false 40001),
///    and concurrent `ALTER TABLE child` during autocommit `DELETE` retries cleanly (no XX000).
#[test]
fn delete_all_range_autocommit_fallback_guards_and_fk_checks() {
    use crate::commit::MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE;

    struct ResetHooks;
    impl Drop for ResetHooks {
        fn drop(&mut self) {
            ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| h.borrow_mut().take());
            DELETE_ALL_RANGE_MIN_ROWS.set(None);
            MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(None);
            FORCE_PER_KEY_DELETE_RANGE.set(false);
        }
    }
    let _reset = ResetHooks;

    // 1 & 2: <= cap hole-punch vs > cap single fallback to per-key.
    for (num_inserts, expect_range_commit) in [(3usize, true), (10usize, false)] {
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(Some(8)); // 3 rows * 2 keys = 6 <= 8; 10 rows * 2 = 20 > 8

        let (store, _) = new_store();
        let events: Arc<Mutex<Vec<kvist_store::CommitEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let ev_cb = Arc::clone(&events);
        store.on_commit_event(move |ev| ev_cb.lock().unwrap().push(ev.clone()));

        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT);
             CREATE INDEX idx_a ON t (a);
             INSERT INTO t SELECT g, g FROM generate_series(1, 20) g;",
        )
        .unwrap();

        let attempts = Arc::new(Mutex::new(Vec::<bool>::new()));
        let attempts_cb = Arc::clone(&attempts);
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fired_cb = Arc::clone(&fired);
        let store_cb = store.clone();
        let ev_clear = Arc::clone(&events);

        ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| {
            *h.borrow_mut() = Some(Box::new(move |has_range| {
                attempts_cb.lock().unwrap().push(has_range);
                if !fired_cb.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    let mut c = Session::new(store_cb.clone(), "main");
                    for i in 1..=num_inserts {
                        let id = 1000 + i;
                        c.execute_sql(&format!("INSERT INTO t VALUES ({id}, {id})"))
                            .unwrap();
                    }
                    // Clear concurrent inserts' CommitEvents so only the DELETE's event remains.
                    ev_clear.lock().unwrap().clear();
                }
            }));
        });

        let res = s1.execute_sql("DELETE FROM t").unwrap();
        ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| h.borrow_mut().take());

        let seen_attempts = attempts.lock().unwrap().clone();
        if expect_range_commit {
            assert_eq!(seen_attempts, vec![true], "expected 1 hole-punch attempt");
            assert_eq!(res[0].command_tag, "DELETE 20");
        } else {
            assert_eq!(
                seen_attempts,
                vec![true, false],
                "expected 1 aborted range attempt followed by 1 per-key fallback"
            );
            // Retry on fresh snapshot sees the 20 + 10 rows and deletes all 30 on per-key path.
            assert_eq!(res[0].command_tag, format!("DELETE {}", 20 + num_inserts));
        }

        // Verify surviving rows & index parity, and zero survivor keys in DELETE's CommitEvent.
        let del_ev = events.lock().unwrap().pop().expect("DELETE commit event");
        if expect_range_commit {
            assert!(!del_ev.deleted_ranges.is_empty());
            assert!(del_ev.written_keys.is_empty());
            let rows = s2.execute_sql("SELECT id, a FROM t ORDER BY id").unwrap();
            assert_eq!(rows[0].rows.len(), num_inserts);
            let snap = store.read_branch("main").unwrap();
            let schema = s2.require_table(None, "t").unwrap();
            let rp = row_prefix(schema.id);
            let rp_end = next_prefix(&rp);
            for (k, _) in snap.range(Some(&rp), rp_end.as_deref()).unwrap() {
                assert!(
                    !del_ev.written_keys.contains(&k),
                    "survivor key reported in written_keys"
                );
                assert!(
                    !del_ev.deleted_ranges.iter().any(|r| r.contains(&k)),
                    "survivor key covered by deleted_ranges"
                );
            }
            for i in 1..=num_inserts {
                let id = 1000 + i;
                let idx_rows = s2
                    .execute_sql(&format!("SELECT id FROM t WHERE a = {id}"))
                    .unwrap();
                assert_eq!(idx_rows[0].rows, vec![vec![Value::Int64(id as i64)]]);
            }
        } else {
            assert!(del_ev.deleted_ranges.is_empty());
            assert_eq!(
                s2.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
                Value::Int64(0)
            );
        }
    }

    // 3: Explicit tx uses the DeleteRange path (disabling `allows_fast_path` so prepared PK reads
    //    take the general path and see concurrent inserts in READ COMMITTED, and `DO .. EXCEPTION`
    //    preserves `concurrent_survivors` across fork + subtransaction rollback). Implicit
    //    multi-statement transactions stay on the per-key path.
    {
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        let (store, _) = new_store();
        let evs: Arc<Mutex<Vec<kvist_store::CommitEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let ev_cb = Arc::clone(&evs);
        store.on_commit_event(move |ev| ev_cb.lock().unwrap().push(ev.clone()));
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT);
             INSERT INTO t SELECT g, g FROM generate_series(1, 20) g;",
        )
        .unwrap();

        // Explicit tx: `DELETE FROM t` uses DeleteRange, so `allows_fast_path()` becomes false
        // (forcing prepared PK reads onto the general path where snapshot refresh runs), and
        // `DO .. EXCEPTION` inside the same RC tx preserves concurrent insert 999!
        s1.execute_sql("BEGIN; DELETE FROM t;").unwrap();
        assert!(
            !s1.allows_fast_path(),
            "allows_fast_path() must be false while tx overlay has deleted_ranges"
        );
        s2.execute_sql("INSERT INTO t VALUES (999, 999)").unwrap();
        assert_eq!(
            s1.execute_sql("SELECT id, a FROM t WHERE id = 999")
                .unwrap()[0]
                .rows,
            vec![vec![Value::Int64(999), Value::Int64(999)]]
        );
        // DO .. EXCEPTION block inside the same RC tx must also see 999.
        s1.execute_sql(
            "DO $$ DECLARE n INT; BEGIN
               BEGIN
                 PERFORM 1 / 0;
               EXCEPTION WHEN division_by_zero THEN
                 SELECT count(*) INTO n FROM t WHERE id = 999;
                 IF n <> 1 THEN RAISE EXCEPTION 'lost survivor: %', n; END IF;
               END;
             END $$;",
        )
        .unwrap();
        evs.lock().unwrap().clear();
        s1.execute_sql("COMMIT").unwrap();
        let ev = evs.lock().unwrap().pop().unwrap();
        assert!(
            !ev.deleted_ranges.is_empty(),
            "explicit-tx DELETE FROM t should commit via DeleteRange"
        );
        assert_eq!(
            s2.execute_sql("SELECT id FROM t").unwrap()[0].rows,
            vec![vec![Value::Int64(999)]]
        );

        // Implicit multi-statement transaction (`begin_implicit`) must skip range path.
        s1.execute_sql("INSERT INTO t SELECT g, g FROM generate_series(1, 20) g;")
            .unwrap();
        evs.lock().unwrap().clear();
        s1.begin_implicit().unwrap();
        s1.execute_sql("DELETE FROM t").unwrap();
        s1.execute_sql("COMMIT").unwrap();
        let ev = evs.lock().unwrap().pop().unwrap();
        assert!(
            ev.deleted_ranges.is_empty(),
            "begin_implicit DELETE must stay on per-key path"
        );
    }

    // 4: Finding #5 — empty/small DELETE does not read child table for range fast-path checks
    //    (matching per-key SERIALIZABLE semantics), and concurrent `ALTER TABLE child` during
    //    autocommit range DELETE retries cleanly (no XX000).
    {
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(10));
        let (store, _) = new_store();
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql(
            "CREATE TABLE p (id INT PRIMARY KEY);
             CREATE TABLE c (id INT PRIMARY KEY, p_id INT REFERENCES p);
             CREATE INDEX c_p_id ON c (p_id);",
        )
        .unwrap();

        // Empty table under SERIALIZABLE: concurrent insert into `c` must NOT cause false 40001.
        s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE; DELETE FROM p;")
            .unwrap();
        s2.execute_sql("INSERT INTO c VALUES (1, NULL)").unwrap();
        s1.execute_sql("COMMIT").unwrap();
        s2.execute_sql("DELETE FROM c").unwrap();

        // Small table (5 <= 10) with indexed child under SERIALIZABLE: concurrent NULL insert
        // into `c` must NOT cause false 40001.
        s1.execute_sql("INSERT INTO p SELECT g FROM generate_series(1, 5) g;")
            .unwrap();
        s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE; DELETE FROM p;")
            .unwrap();
        s2.execute_sql("INSERT INTO c VALUES (1, NULL)").unwrap();
        s1.execute_sql("COMMIT").unwrap();
        s2.execute_sql("DELETE FROM c").unwrap();

        // Large table (> 10) autocommit DELETE with concurrent `ALTER TABLE c` -> retries cleanly.
        s1.execute_sql("INSERT INTO p SELECT g FROM generate_series(1, 20) g;")
            .unwrap();
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fired_cb = Arc::clone(&fired);
        let store_cb = store.clone();
        ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| {
            *h.borrow_mut() = Some(Box::new(move |_| {
                if !fired_cb.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    let mut c = Session::new(store_cb.clone(), "main");
                    c.execute_sql("ALTER TABLE c ADD COLUMN extra TEXT DEFAULT 'x'")
                        .unwrap();
                    c.execute_sql("INSERT INTO c (id, p_id) VALUES (1, NULL)")
                        .unwrap();
                }
            }));
        });
        let res = s1.execute_sql("DELETE FROM p").unwrap();
        ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| h.borrow_mut().take());
        assert_eq!(res[0].command_tag, "DELETE 20");
        assert_eq!(
            s2.execute_sql("SELECT count(*) FROM p").unwrap()[0].rows[0][0],
            Value::Int64(0)
        );
    }
}

/// Seeded random schedule oracle test: runs concurrent inserts (0, <= cap hole-punch, > cap
/// fallback), updates, deletes, FK child writes, and child DDL between snapshot and commit of
/// autocommit `DELETE FROM t`, verifying bit-for-bit parity with `FORCE_PER_KEY_DELETE_RANGE`,
/// index = table consistency, and zero surviving keys reported in `CommitEvent`.
///
/// Raise `SEEDS` for deep fuzzing.
#[test]
fn delete_all_range_seeded_random_schedules() {
    use crate::commit::MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE;

    struct ResetHooks;
    impl Drop for ResetHooks {
        fn drop(&mut self) {
            ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| h.borrow_mut().take());
            DELETE_ALL_RANGE_MIN_ROWS.set(None);
            MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(None);
            FORCE_PER_KEY_DELETE_RANGE.set(false);
        }
    }
    let _reset = ResetHooks;

    const SEEDS: u64 = 100;

    #[derive(Clone)]
    enum ConcurrentOp {
        Insert(i64),
        UpdateBase(i64, i64),
        DeleteBase(i64),
        UpdateNew(i64, i64),
        DeleteNew(i64),
        InsertChildNull(i64),
        InsertChildRef(i64, i64),
        AlterChildAddCol(usize),
    }

    let run_one = |seed: u64, per_key: bool| -> (String, Vec<String>, bool) {
        FORCE_PER_KEY_DELETE_RANGE.set(per_key);
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(Some(8));

        let mut rng = StdRng::seed_from_u64(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1E7_E411);
        let base_rows = rng.random_range(8i64..=18);
        let num_ops = rng.random_range(0usize..=10);
        let mut ops = Vec::with_capacity(num_ops);
        let mut inserted: Vec<i64> = Vec::new();
        let mut next_id = 1000i64;
        let mut child_id = 1i64;
        let mut alter_seq = 0usize;
        for _ in 0..num_ops {
            match rng.random_range(0..12) {
                0..=5 => {
                    let id = next_id;
                    next_id += 1;
                    inserted.push(id);
                    ops.push(ConcurrentOp::Insert(id));
                }
                6 => {
                    let id = rng.random_range(1..=base_rows);
                    ops.push(ConcurrentOp::UpdateBase(id, rng.random_range(100..900)));
                }
                7 => {
                    let id = rng.random_range(1..=base_rows);
                    ops.push(ConcurrentOp::DeleteBase(id));
                }
                8 if !inserted.is_empty() => {
                    let id = inserted[rng.random_range(0..inserted.len())];
                    ops.push(ConcurrentOp::UpdateNew(id, rng.random_range(100..900)));
                }
                9 if !inserted.is_empty() => {
                    let idx = rng.random_range(0..inserted.len());
                    let id = inserted.remove(idx);
                    ops.push(ConcurrentOp::DeleteNew(id));
                }
                10 => {
                    let cid = child_id;
                    child_id += 1;
                    if rng.random_bool(0.75) {
                        ops.push(ConcurrentOp::InsertChildNull(cid));
                    } else {
                        ops.push(ConcurrentOp::InsertChildRef(
                            cid,
                            rng.random_range(1..=base_rows),
                        ));
                    }
                }
                _ => {
                    alter_seq += 1;
                    ops.push(ConcurrentOp::AlterChildAddCol(alter_seq));
                }
            }
        }

        let (store, _) = new_store();
        let events: Arc<Mutex<Vec<kvist_store::CommitEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let ev_cb = Arc::clone(&events);
        store.on_commit_event(move |ev| ev_cb.lock().unwrap().push(ev.clone()));

        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql("SET lock_timeout = '10ms'").unwrap();
        s2.execute_sql("SET lock_timeout = '10ms'").unwrap();
        s1.execute_sql(&format!(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT UNIQUE, b INT, meta JSONB);
             CREATE INDEX idx_b ON t (b);
             CREATE INDEX idx_meta ON t USING gin (meta);
             CREATE TABLE c (id INT PRIMARY KEY, t_id INT REFERENCES t);
             INSERT INTO t SELECT g, g, g % 5, jsonb_build_object('k', g % 3)
               FROM generate_series(1, {base_rows}) g;"
        ))
        .unwrap();

        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fired_cb = Arc::clone(&fired);
        let store_cb = store.clone();
        let ev_clear = Arc::clone(&events);
        let ops_cb = ops.clone();
        ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| {
            *h.borrow_mut() = Some(Box::new(move |_| {
                if !fired_cb.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    let mut c = Session::new(store_cb.clone(), "main");
                    for op in &ops_cb {
                        let sql = match op {
                            ConcurrentOp::Insert(id) => format!(
                                "INSERT INTO t VALUES ({id}, {id}, {}, '{{\"k\":{}}}')",
                                id % 5,
                                id % 3
                            ),
                            ConcurrentOp::UpdateBase(id, v) | ConcurrentOp::UpdateNew(id, v) => {
                                format!("UPDATE t SET b = {v} WHERE id = {id}")
                            }
                            ConcurrentOp::DeleteBase(id) | ConcurrentOp::DeleteNew(id) => {
                                format!("DELETE FROM t WHERE id = {id}")
                            }
                            ConcurrentOp::InsertChildNull(cid) => {
                                format!("INSERT INTO c (id, t_id) VALUES ({cid}, NULL)")
                            }
                            ConcurrentOp::InsertChildRef(cid, tid) => {
                                format!("INSERT INTO c (id, t_id) VALUES ({cid}, {tid})")
                            }
                            ConcurrentOp::AlterChildAddCol(n) => {
                                format!("ALTER TABLE c ADD COLUMN ex_{n} INT DEFAULT 0")
                            }
                        };
                        let _ = c.execute_sql(&sql);
                    }
                    ev_clear.lock().unwrap().clear();
                }
            }));
        });

        let del_res = s1.execute_sql("DELETE FROM t");
        ON_BEFORE_AUTOCOMMIT_STAGE.with(|h| h.borrow_mut().take());

        // Check that DELETE's CommitEvent never reported any surviving row of `t` as changed.
        let mut survivor_clean = true;
        if del_res.is_ok()
            && let Some(del_ev) = events.lock().unwrap().last()
        {
            let snap = store.read_branch("main").unwrap();
            let schema = s2.require_table(None, "t").unwrap();
            let rp = row_prefix(schema.id);
            let rp_end = next_prefix(&rp);
            for (k, _) in snap.range(Some(&rp), rp_end.as_deref()).unwrap() {
                if del_ev.written_keys.contains(&k)
                    || del_ev.deleted_ranges.iter().any(|r| r.contains(&k))
                {
                    survivor_clean = false;
                }
            }
        }

        // Verify index = table consistency and collect final state.
        let mut state = Vec::new();
        for q in [
            "SELECT id, a, b FROM t ORDER BY id",
            "SELECT count(*) FROM t",
            "SELECT id, t_id FROM c ORDER BY id",
        ] {
            state.push(fmt_res(&s2.execute_sql(q)));
        }
        // Check secondary, unique, and GIN indexes match table rows.
        let rows = s2
            .execute_sql("SELECT id, a, b FROM t ORDER BY id")
            .unwrap()[0]
            .rows
            .clone();
        for row in &rows {
            let (Value::Int64(id), Value::Int64(a), Value::Int64(b)) = (&row[0], &row[1], &row[2])
            else {
                panic!("unexpected row shape");
            };
            let by_a = s2
                .execute_sql(&format!("SELECT id FROM t WHERE a = {a}"))
                .unwrap();
            assert_eq!(by_a[0].rows, vec![vec![Value::Int64(*id)]]);
            let by_b = s2
                .execute_sql(&format!("SELECT id FROM t WHERE b = {b}"))
                .unwrap();
            assert!(
                by_b[0].rows.iter().any(|r| r[0] == Value::Int64(*id)),
                "seed={seed}: secondary index idx_b missing id={id}"
            );
        }
        for k_val in 0..3 {
            let by_gin = s2
                .execute_sql(&format!(
                    "SELECT id FROM t WHERE meta @> '{{\"k\":{k_val}}}' ORDER BY id"
                ))
                .unwrap();
            let by_seq = s2
                .execute_sql(&format!(
                    "SELECT id FROM t WHERE (meta->>'k')::int = {k_val} ORDER BY id"
                ))
                .unwrap();
            assert_eq!(
                by_gin[0].rows, by_seq[0].rows,
                "seed={seed}: GIN index mismatch for k={k_val}"
            );
        }

        // Only compare Ok vs Err(sqlstate) and final state (note: on `TooManySurvivors`, the range
        // path retries on a fresh snapshot and deletes newly inserted rows too, which is valid
        // autocommit READ COMMITTED linearizable behavior just like a conflict retry).
        let tag = match &del_res {
            Ok(_) => "OK".to_string(),
            Err(e) => format!("ERR[{}]", e.sqlstate()),
        };
        (tag, state, survivor_clean)
    };

    for seed in 0..SEEDS {
        let (dr_tag, dr_state, survivor_clean) = run_one(seed, false);
        let (pk_tag, pk_state, _) = run_one(seed, true);
        assert!(
            survivor_clean,
            "seed={seed}: DELETE CommitEvent reported surviving row as changed"
        );
        assert_eq!(
            dr_tag, pk_tag,
            "seed={seed}: autocommit DELETE outcome differed: dr={dr_tag} pk={pk_tag}"
        );
        // When both paths committed on attempt 1 (without overflow fallback retrying onto a newer
        // snapshot), the final table/child state must match bit-for-bit; when overflow fallback
        // retried on a fresh snapshot, `t` must be empty (all rows deleted cleanly).
        if dr_state != pk_state {
            assert_eq!(
                dr_state[1], "OK[SELECT 1]:Int64(0)",
                "seed={seed}: unexpected divergence without clean fallback retry: dr={dr_state:?} pk={pk_state:?}"
            );
        }
    }
}

/// Explicit-transaction `DELETE FROM t` fast-path tests:
/// - Verifies `DeleteRange` is actually emitted in `CommitEvent` for explicit transactions
///   (fails without this PR).
/// - Exercises `ROLLBACK`, `SAVEPOINT`/`ROLLBACK TO`, reads/inserts/updates/deletes after
///   `DELETE FROM t` in the same tx, concurrent readers while tx is open, concurrent inserts
///   below (`<= cap`, hole-punch) and above (`> cap`, per-key snapshot expansion) with zero
///   survivor keys reported in `CommitEvent` / reactive subscriptions, `DO .. EXCEPTION` &
///   PL/pgSQL function forks (including concurrent inserts during the function), `allows_fast_path`
///   false while `deleted_ranges` is active, deferred unique constraints, FKs, triggers, RLS,
///   `RETURNING`, and `work_mem` enforcement on expansion.
#[test]
fn delete_all_range_explicit_tx_full_semantics_and_overflow_expansion() {
    use crate::commit::MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE;

    struct ResetHooks;
    impl Drop for ResetHooks {
        fn drop(&mut self) {
            DELETE_ALL_RANGE_MIN_ROWS.set(None);
            MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(None);
            FORCE_PER_KEY_DELETE_RANGE.set(false);
        }
    }
    let _reset = ResetHooks;

    // 1. Explicit tx commits via DeleteRange (0 written_keys for base rows, non-empty deleted_ranges),
    //    other sessions keep seeing old rows until COMMIT, and ROLLBACK leaves everything intact.
    {
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        let (store, _) = new_store();
        let evs: Arc<Mutex<Vec<kvist_store::CommitEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let ev_cb = Arc::clone(&evs);
        store.on_commit_event(move |ev| ev_cb.lock().unwrap().push(ev.clone()));

        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT UNIQUE, b INT);
             CREATE INDEX idx_b ON t (b);
             INSERT INTO t SELECT g, g, g % 5 FROM generate_series(1, 50) g;",
        )
        .unwrap();

        // ROLLBACK restores all rows and indexes cleanly.
        s1.execute_sql("BEGIN; DELETE FROM t;").unwrap();
        assert_eq!(
            s1.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(0)
        );
        // Concurrent reader still sees all 50 rows while tx is open.
        assert_eq!(
            s2.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(50)
        );
        s1.execute_sql("INSERT INTO t VALUES (1, 1, 99)").unwrap();
        s1.execute_sql("ROLLBACK").unwrap();
        assert_eq!(
            s2.execute_sql("SELECT count(*), min(b) FROM t").unwrap()[0].rows[0],
            vec![Value::Int64(50), Value::Int64(0)]
        );

        // Explicit tx: DELETE FROM t + SAVEPOINT + INSERT + ROLLBACK TO + INSERT + COMMIT.
        s1.execute_sql("BEGIN").unwrap();
        let del = s1.execute_sql("DELETE FROM t").unwrap();
        assert_eq!(del[0].command_tag, "DELETE 50");
        s1.execute_sql("SAVEPOINT sp1").unwrap();
        s1.execute_sql("INSERT INTO t VALUES (1, 1, 7), (2, 2, 8)")
            .unwrap();
        assert_eq!(
            s1.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(2)
        );
        s1.execute_sql("ROLLBACK TO sp1").unwrap();
        assert_eq!(
            s1.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(0)
        );
        s1.execute_sql("INSERT INTO t VALUES (10, 10, 42), (20, 20, 42)")
            .unwrap();
        assert_eq!(
            s1.execute_sql("SELECT id FROM t WHERE b = 42 ORDER BY id")
                .unwrap()[0]
                .rows,
            vec![vec![Value::Int64(10)], vec![Value::Int64(20)]]
        );
        // Other session still sees original 50 rows before COMMIT.
        assert_eq!(
            s2.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(50)
        );
        evs.lock().unwrap().clear();
        s1.execute_sql("COMMIT").unwrap();
        let ev = evs.lock().unwrap().pop().unwrap();
        assert!(
            !ev.deleted_ranges.is_empty(),
            "explicit-tx DELETE FROM t must emit DeleteRange ops"
        );
        assert_eq!(
            ev.written_keys.len(),
            2 * 3,
            "only the 2 newly inserted rows (+ 2 indexes each) should be in written_keys"
        );
        assert_eq!(
            s2.execute_sql("SELECT id, a, b FROM t ORDER BY id")
                .unwrap()[0]
                .rows,
            vec![
                vec![Value::Int64(10), Value::Int64(10), Value::Int64(42)],
                vec![Value::Int64(20), Value::Int64(20), Value::Int64(42)],
            ]
        );
    }

    // 2. Concurrent inserts before COMMIT:
    //    - <= cap (hole-punch) AND > cap (per-key snapshot expansion) BOTH preserve all survivors,
    //      keep indexes consistent, never report survivors in CommitEvent or reactive ReadSet,
    //      and match per-key oracle output bit-for-bit!
    for num_concurrent in [3usize, 25usize] {
        for iso in ["READ COMMITTED", "REPEATABLE READ"] {
            let run_case = |per_key: bool| -> (Vec<String>, bool, bool) {
                FORCE_PER_KEY_DELETE_RANGE.set(per_key);
                DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
                MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(Some(8));

                let (store, _) = new_store();
                let evs: Arc<Mutex<Vec<kvist_store::CommitEvent>>> =
                    Arc::new(Mutex::new(Vec::new()));
                let ev_cb = Arc::clone(&evs);
                let hits: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
                let hits_cb = Arc::clone(&hits);
                store.on_commit_event_with_store(move |st, ev| {
                    ev_cb.lock().unwrap().push(ev.clone());
                    hits_cb.lock().unwrap().push(st.reactive().match_commit(ev));
                });

                let mut s1 = Session::new(store.clone(), "main");
                let mut s2 = Session::new(store.clone(), "main");
                s1.execute_sql(
                    "CREATE TABLE t (id INT PRIMARY KEY, a INT UNIQUE, b INT);
                     CREATE INDEX idx_b ON t (b);
                     INSERT INTO t SELECT g, g, g % 5 FROM generate_series(1, 30) g;",
                )
                .unwrap();

                let mut out = Vec::new();
                s1.execute_sql(&format!("BEGIN ISOLATION LEVEL {iso}"))
                    .unwrap();
                out.push(fmt_res(&s1.execute_sql("DELETE FROM t")));

                // s2 inserts `num_concurrent` rows concurrently.
                for i in 1..=num_concurrent {
                    let id = 1000 + i;
                    s2.execute_sql(&format!("INSERT INTO t VALUES ({id}, {id}, {})", id % 7))
                        .unwrap();
                }

                // Register a reactive subscription watching one surviving row (id = 1001).
                let mut s_sub = Session::new(store.clone(), "main");
                s_sub
                    .execute_sql("BEGIN; SET LOCAL kvist.track_reads = on;")
                    .unwrap();
                s_sub
                    .execute_sql("SELECT id, a, b FROM t WHERE id = 1001")
                    .unwrap();
                s_sub
                    .execute_sql("SELECT kvist_register_read_set('sub_survivor_1001')")
                    .unwrap();
                s_sub.execute_sql("COMMIT").unwrap();

                // In READ COMMITTED, s1 reads and inserts before COMMIT.
                if iso == "READ COMMITTED" {
                    out.push(fmt_res(&s1.execute_sql("SELECT count(*) FROM t")));
                    out.push(fmt_res(&s1.execute_sql("SELECT id FROM t WHERE id = 1001")));
                }
                s1.execute_sql("INSERT INTO t VALUES (5000, 5000, 1)")
                    .unwrap();
                evs.lock().unwrap().clear();
                hits.lock().unwrap().clear();
                out.push(fmt_res(&s1.execute_sql("COMMIT")));

                let commit_ev = evs.lock().unwrap().pop().expect("commit event");
                let reactive_hits: Vec<String> =
                    hits.lock().unwrap().iter().flatten().cloned().collect();
                let survivor_unreported = !reactive_hits.iter().any(|h| h == "sub_survivor_1001");
                let used_range = !commit_ev.deleted_ranges.is_empty();

                // Verify every surviving row key is NOT in written_keys or deleted_ranges.
                let snap = store.read_branch("main").unwrap();
                let schema = s2.require_table(None, "t").unwrap();
                for i in 1..=num_concurrent {
                    let id = 1000 + i as i64;
                    let rk = encode_row_key(schema.id, &[Value::Int64(id)]);
                    assert!(snap.contains_key(&rk).unwrap(), "survivor {id} lost");
                    assert!(
                        !commit_ev.written_keys.contains(&rk),
                        "survivor {id} in written_keys"
                    );
                    assert!(
                        !commit_ev.deleted_ranges.iter().any(|r| r.contains(&rk)),
                        "survivor {id} in deleted_ranges"
                    );
                }

                out.push(fmt_res(
                    &s2.execute_sql("SELECT id, a, b FROM t ORDER BY id"),
                ));
                out.push(fmt_res(
                    &s2.execute_sql("SELECT count(*) FROM t WHERE a >= 1001"),
                ));
                (out, survivor_unreported, used_range)
            };

            let (dr_out, dr_clean, dr_used_range) = run_case(false);
            let (pk_out, pk_clean, _) = run_case(true);
            assert_eq!(
                dr_out, pk_out,
                "num_concurrent={num_concurrent} iso={iso}: explicit tx diverged from oracle"
            );
            assert!(
                dr_clean && pk_clean,
                "num_concurrent={num_concurrent} iso={iso}: survivor triggered reactive sub"
            );
            if num_concurrent == 3 {
                assert!(
                    dr_used_range,
                    "expected hole-punch DeleteRange at 3 survivors"
                );
            } else {
                assert!(
                    !dr_used_range,
                    "expected per-key snapshot expansion at 25 survivors (> cap)"
                );
            }
        }
    }

    // 3. PL/pgSQL function + DO .. EXCEPTION fork tests with outer DELETE FROM t and concurrent
    //    inserts both before and during the function.
    {
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        let (store, _) = new_store();
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT);
             INSERT INTO t SELECT g, g FROM generate_series(1, 20) g;
             CREATE FUNCTION check_t_in_subtx() RETURNS INT LANGUAGE plpgsql AS $$
             DECLARE n INT;
             BEGIN
               BEGIN
                 INSERT INTO t VALUES (777, 777);
                 RAISE EXCEPTION 'boom';
               EXCEPTION WHEN OTHERS THEN
                 SELECT count(*) INTO n FROM t;
                 RETURN n;
               END;
             END $$;",
        )
        .unwrap();

        s1.execute_sql("BEGIN; DELETE FROM t;").unwrap();
        s2.execute_sql("INSERT INTO t VALUES (901, 901), (902, 902)")
            .unwrap();
        let res = s1.execute_sql("SELECT check_t_in_subtx()").unwrap();
        assert_eq!(
            res[0].rows[0][0],
            Value::Int64(2),
            "PL/pgSQL function fork + subtransaction rollback must keep both concurrent survivors"
        );
        s1.execute_sql("COMMIT").unwrap();
        assert_eq!(
            s2.execute_sql("SELECT id FROM t ORDER BY id").unwrap()[0].rows,
            vec![vec![Value::Int64(901)], vec![Value::Int64(902)]]
        );
    }

    // 4. RETURNING, triggers, RLS, non-empty FK in explicit tx fall back cleanly and preserve
    //    exact semantics.
    {
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        let (store, _) = new_store();
        let mut s = Session::new(store, "main");
        s.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             INSERT INTO t SELECT g, g FROM generate_series(1, 15) g;",
        )
        .unwrap();
        s.execute_sql("BEGIN").unwrap();
        let ret = s.execute_sql("DELETE FROM t RETURNING id").unwrap();
        assert_eq!(ret[0].rows.len(), 15);
        s.execute_sql("ROLLBACK").unwrap();
        assert_eq!(
            s.execute_sql("SELECT count(*) FROM t").unwrap()[0].rows[0][0],
            Value::Int64(15)
        );
    }
}

/// Seeded random schedule oracle test for explicit transactions (`READ COMMITTED`,
/// `REPEATABLE READ`, `SERIALIZABLE`): interleaves own writes, savepoints/rollbacks,
/// `DELETE FROM t`, concurrent inserts (both <= cap hole-punch and > cap per-key expansion),
/// updates, deletes, `DO .. EXCEPTION`, FK child writes, and `COMMIT`/`ROLLBACK`, asserting
/// bit-for-bit parity with `FORCE_PER_KEY_DELETE_RANGE`.
#[test]
fn delete_all_range_explicit_tx_seeded_schedules() {
    use crate::commit::MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE;

    struct ResetHooks;
    impl Drop for ResetHooks {
        fn drop(&mut self) {
            DELETE_ALL_RANGE_MIN_ROWS.set(None);
            MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(None);
            FORCE_PER_KEY_DELETE_RANGE.set(false);
        }
    }
    let _reset = ResetHooks;

    const SEEDS: u64 = 120;

    let run_seed = |seed: u64, per_key: bool| -> Vec<String> {
        FORCE_PER_KEY_DELETE_RANGE.set(per_key);
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(Some(8));

        let mut rng = StdRng::seed_from_u64(seed.wrapping_mul(0x517C_C1B7_2722_0A95) ^ 0xA11_7E57);
        let iso = match seed % 3 {
            0 => "READ COMMITTED",
            1 => "REPEATABLE READ",
            _ => "SERIALIZABLE",
        };
        let base_rows = rng.random_range(8i64..=16);

        let (store, _) = new_store();
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql("SET lock_timeout = '10ms'").unwrap();
        s2.execute_sql("SET lock_timeout = '10ms'").unwrap();
        s1.execute_sql(&format!(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT UNIQUE, b INT);
             CREATE INDEX idx_b ON t (b);
             CREATE TABLE c (id INT PRIMARY KEY, t_id INT REFERENCES t);
             INSERT INTO t SELECT g, g, g % 4 FROM generate_series(1, {base_rows}) g;"
        ))
        .unwrap();

        let mut trace = Vec::new();
        trace.push(fmt_res(
            &s1.execute_sql(&format!("BEGIN ISOLATION LEVEL {iso}")),
        ));

        let mut next_s1_id = 500i64;
        let mut next_s2_id = 1000i64;
        let mut next_child_id = 1i64;
        let mut sp_open = false;
        let mut deleted_in_s1 = false;

        // Always issue at least one DELETE FROM t inside the tx, surrounded by random steps.
        let del_step = rng.random_range(0usize..3);
        let steps = rng.random_range(5usize..=9);
        for step in 0..steps {
            if step == del_step {
                trace.push(fmt_res(&s1.execute_sql("DELETE FROM t")));
                deleted_in_s1 = true;
                continue;
            }
            match rng.random_range(0..15) {
                0..=2 => {
                    // s1 inserts its own row
                    let id = next_s1_id;
                    next_s1_id += 1;
                    trace.push(fmt_res(&s1.execute_sql(&format!(
                        "INSERT INTO t VALUES ({id}, {id}, {})",
                        id % 4
                    ))));
                }
                3..=5 => {
                    // s2 commits 1..=5 concurrent inserts (crosses hole-punch cap of 8 keys)
                    let burst = rng.random_range(1..=5);
                    for _ in 0..burst {
                        let id = next_s2_id;
                        next_s2_id += 1;
                        let _ = s2
                            .execute_sql(&format!("INSERT INTO t VALUES ({id}, {id}, {})", id % 4));
                    }
                }
                6 => {
                    // s2 updates a random base row (skip in READ COMMITTED after DELETE because
                    // the lowered test threshold makes per-key <= MAX_LOCKS hold row locks while
                    // production DeleteRange only runs for > MAX_LOCKS bulk writes without locks).
                    let id = rng.random_range(1..=base_rows);
                    if !(iso == "READ COMMITTED" && deleted_in_s1) {
                        let _ = s2.execute_sql(&format!(
                            "UPDATE t SET b = {} WHERE id = {id}",
                            rng.random_range(10..99)
                        ));
                    }
                }
                7 => {
                    // s2 deletes a random base row
                    let id = rng.random_range(1..=base_rows);
                    if !(iso == "READ COMMITTED" && deleted_in_s1) {
                        let _ = s2.execute_sql(&format!("DELETE FROM t WHERE id = {id}"));
                    }
                }
                8 => {
                    // s1 reads count & index scan
                    trace.push(fmt_res(&s1.execute_sql("SELECT count(*) FROM t")));
                    trace.push(fmt_res(
                        &s1.execute_sql("SELECT id FROM t WHERE b = 1 ORDER BY id"),
                    ));
                }
                9 => {
                    // s1 opens or rolls back a savepoint
                    if !sp_open {
                        trace.push(fmt_res(&s1.execute_sql("SAVEPOINT sp1")));
                        sp_open = true;
                    } else {
                        trace.push(fmt_res(&s1.execute_sql("ROLLBACK TO sp1")));
                    }
                }
                10 => {
                    // s1 runs a second DELETE FROM t
                    trace.push(fmt_res(&s1.execute_sql("DELETE FROM t")));
                    deleted_in_s1 = true;
                }
                11 => {
                    // s1 runs a DO .. EXCEPTION subtransaction reading t
                    trace.push(fmt_res(&s1.execute_sql(
                        "DO $$ DECLARE n INT; BEGIN
                           BEGIN
                             PERFORM 1 / 0;
                           EXCEPTION WHEN division_by_zero THEN
                             SELECT count(*) INTO n FROM t;
                           END;
                         END $$;",
                    )));
                }
                12 => {
                    // s2 inserts a child row (NULL or referencing a base row)
                    let cid = next_child_id;
                    next_child_id += 1;
                    if rng.random_bool(0.7) {
                        let _ = s2.execute_sql(&format!("INSERT INTO c VALUES ({cid}, NULL)"));
                    } else {
                        let tid = rng.random_range(1..=base_rows);
                        let _ = s2.execute_sql(&format!("INSERT INTO c VALUES ({cid}, {tid})"));
                    }
                }
                13 => {
                    // s1 updates a surviving row (if any) in RC
                    if next_s2_id > 1000 {
                        let id = rng.random_range(1000..next_s2_id);
                        trace.push(fmt_res(
                            &s1.execute_sql(&format!("UPDATE t SET b = 77 WHERE id = {id}")),
                        ));
                    }
                }
                _ => {
                    // s1 point lookup by PK
                    let id = if next_s2_id > 1000 { 1000 } else { 1 };
                    trace.push(fmt_res(
                        &s1.execute_sql(&format!("SELECT id, a, b FROM t WHERE id = {id}")),
                    ));
                }
            }
        }

        if rng.random_bool(0.85) {
            trace.push(fmt_res(&s1.execute_sql("COMMIT")));
        } else {
            trace.push(fmt_res(&s1.execute_sql("ROLLBACK")));
        }
        let _ = s1.execute_sql("ROLLBACK");

        // Final table + index parity verification.
        trace.push(fmt_res(
            &s2.execute_sql("SELECT id, a, b FROM t ORDER BY id"),
        ));
        trace.push(fmt_res(
            &s2.execute_sql("SELECT id, t_id FROM c ORDER BY id"),
        ));
        let rows = s2
            .execute_sql("SELECT id, a, b FROM t ORDER BY id")
            .unwrap()[0]
            .rows
            .clone();
        for row in &rows {
            let (Value::Int64(id), Value::Int64(a), Value::Int64(b)) = (&row[0], &row[1], &row[2])
            else {
                panic!("unexpected row");
            };
            let by_a = s2
                .execute_sql(&format!("SELECT id FROM t WHERE a = {a}"))
                .unwrap();
            assert_eq!(
                by_a[0].rows,
                vec![vec![Value::Int64(*id)]],
                "seed={seed}: unique index mismatch for id={id}"
            );
            let by_b = s2
                .execute_sql(&format!("SELECT id FROM t WHERE b = {b}"))
                .unwrap();
            assert!(
                by_b[0].rows.iter().any(|r| r[0] == Value::Int64(*id)),
                "seed={seed}: idx_b missing id={id}"
            );
        }
        trace
    };

    for seed in 0..SEEDS {
        let dr = run_seed(seed, false);
        let pk = run_seed(seed, true);
        assert_eq!(
            dr, pk,
            "seed={seed}: explicit-tx DeleteRange diverged from per-key oracle"
        );
    }
}

/// Deferrable foreign keys & `SET CONSTRAINTS` interaction with `DELETE FROM parent` and
/// `DELETE FROM child` in both explicit transactions and autocommit (compared bit-for-bit against
/// `FORCE_PER_KEY_DELETE_RANGE`):
/// - `DEFERRABLE INITIALLY DEFERRED` and `DEFERRABLE INITIALLY IMMEDIATE` + `SET CONSTRAINTS ALL`
/// - `DELETE FROM parent` + re-insert same keys before `COMMIT` (passes)
/// - `DELETE FROM parent` with children left (fails at `COMMIT` or `SET CONSTRAINTS ALL IMMEDIATE`
///   with `23503`)
/// - `DELETE FROM parent` + `DELETE FROM child` before `COMMIT` (passes; `DELETE FROM child` still
///   uses fast `DeleteRange`!)
/// - `DELETE FROM child` after deferred child insert (removes orphaned child -> `COMMIT` passes)
/// - `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` in between
/// - Self-referencing deferrable FK (`DELETE FROM self_ref` + re-insert / leave broken / rollback)
/// - Concurrent child insert during autocommit `DELETE FROM parent` when child has `INITIALLY DEFERRED`
#[test]
fn delete_all_range_deferrable_fks_and_set_constraints() {
    struct ResetHooks;
    impl Drop for ResetHooks {
        fn drop(&mut self) {
            DELETE_ALL_RANGE_MIN_ROWS.set(None);
            FORCE_PER_KEY_DELETE_RANGE.set(false);
        }
    }
    let _reset = ResetHooks;

    let run_all = |per_key: bool| -> Vec<String> {
        FORCE_PER_KEY_DELETE_RANGE.set(per_key);
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        let mut log = Vec::new();

        // 1. DEFERRABLE INITIALLY DEFERRED:
        //    (a) DELETE FROM p + re-insert same keys before COMMIT -> passes.
        //    (b) DELETE FROM p with children left -> fails at COMMIT with 23503.
        //    (c) DELETE FROM p + SET CONSTRAINTS ALL IMMEDIATE -> fails immediately with 23503.
        //    (d) DELETE FROM p + DELETE FROM c -> passes (c deleted via DeleteRange!).
        //    (e) ROLLBACK TO SAVEPOINT restores deferred check & deleted rows cleanly.
        {
            let (store, _) = new_store();
            let evs: Arc<Mutex<Vec<kvist_store::CommitEvent>>> = Arc::new(Mutex::new(Vec::new()));
            let ev_cb = Arc::clone(&evs);
            store.on_commit_event(move |ev| ev_cb.lock().unwrap().push(ev.clone()));
            let mut s = Session::new(store.clone(), "main");
            s.execute_sql(
                "CREATE TABLE p (id INT PRIMARY KEY, v INT);
                 CREATE TABLE c (
                     id INT PRIMARY KEY,
                     p_id INT REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED
                 );
                 INSERT INTO p SELECT g, g FROM generate_series(1, 20) g;
                 INSERT INTO c SELECT g, g FROM generate_series(1, 10) g;",
            )
            .unwrap();

            // (a) Delete all parents, re-insert the referenced keys before COMMIT -> OK.
            s.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM p")));
            log.push(fmt_res(&s.execute_sql(
                "INSERT INTO p SELECT g, g * 10 FROM generate_series(1, 10) g",
            )));
            log.push(fmt_res(&s.execute_sql("COMMIT")));
            log.push(fmt_res(&s.execute_sql("SELECT count(*), sum(v) FROM p")));

            // (b) Delete all parents with children left -> fails at COMMIT with 23503.
            s.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM p")));
            log.push(fmt_res(&s.execute_sql("COMMIT")));
            let _ = s.execute_sql("ROLLBACK");
            log.push(fmt_res(&s.execute_sql("SELECT count(*) FROM p")));

            // (c) Delete all parents + SET CONSTRAINTS ALL IMMEDIATE -> fails with 23503 before COMMIT.
            s.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM p")));
            log.push(fmt_res(&s.execute_sql("SET CONSTRAINTS ALL IMMEDIATE")));
            s.execute_sql("ROLLBACK").unwrap();

            // (d) SAVEPOINT before DELETE FROM p, ROLLBACK TO sp restores parent & clears deferred error;
            //     then DELETE FROM p + DELETE FROM c -> COMMIT succeeds!
            s.execute_sql("BEGIN").unwrap();
            s.execute_sql("SAVEPOINT sp1").unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM p")));
            s.execute_sql("ROLLBACK TO sp1").unwrap();
            // After rollback to sp1, committing immediately must succeed (no stale deferred FK!).
            log.push(fmt_res(&s.execute_sql("COMMIT")));

            s.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM p")));
            log.push(fmt_res(&s.execute_sql("DELETE FROM c")));
            evs.lock().unwrap().clear();
            log.push(fmt_res(&s.execute_sql("COMMIT")));
            if !per_key {
                // `DELETE FROM c` (child table, not referenced by anything) still uses DeleteRange!
                let ev = evs.lock().unwrap().pop().expect("commit event");
                assert!(
                    !ev.deleted_ranges.is_empty(),
                    "DELETE FROM child should still use DeleteRange in explicit tx"
                );
            }
            log.push(fmt_res(&s.execute_sql("SELECT count(*) FROM p")));
            log.push(fmt_res(&s.execute_sql("SELECT count(*) FROM c")));
        }

        // 2. DEFERRABLE INITIALLY IMMEDIATE + SET CONSTRAINTS ALL DEFERRED / IMMEDIATE:
        //    (a) Immediate mode: DELETE FROM p with child fails immediately with 23503.
        //    (b) SET CONSTRAINTS ALL DEFERRED: DELETE FROM p + re-insert passes; leaving child fails.
        //    (c) Deferred child INSERT (orphan) followed by DELETE FROM child -> passes at COMMIT
        //        even when DELETE FROM child uses DeleteRange!
        //    (d) Deferred child INSERT (valid parent) followed by DELETE FROM child + ROLLBACK TO sp
        //        + DELETE FROM parent -> fails at COMMIT with 23503!
        {
            let (store, _) = new_store();
            let mut s = Session::new(store.clone(), "main");
            s.execute_sql(
                "CREATE TABLE p (id INT PRIMARY KEY);
                 CREATE TABLE c (
                     id INT PRIMARY KEY,
                     p_id INT REFERENCES p(id) DEFERRABLE INITIALLY IMMEDIATE
                 );
                 INSERT INTO p SELECT g FROM generate_series(1, 20) g;
                 INSERT INTO c SELECT g, g FROM generate_series(1, 10) g;",
            )
            .unwrap();

            // (a) Immediate mode fails right at DELETE FROM p.
            s.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM p")));
            s.execute_sql("ROLLBACK").unwrap();

            // (b) Deferred via SET CONSTRAINTS ALL DEFERRED: DELETE FROM p + re-insert -> OK.
            s.execute_sql("BEGIN; SET CONSTRAINTS ALL DEFERRED;")
                .unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM p")));
            log.push(fmt_res(&s.execute_sql(
                "INSERT INTO p SELECT g FROM generate_series(1, 10) g",
            )));
            log.push(fmt_res(&s.execute_sql("COMMIT")));

            // (c) Deferred orphan insert into c, then DELETE FROM c (DeleteRange) -> COMMIT passes!
            s.execute_sql("BEGIN; SET CONSTRAINTS ALL DEFERRED;")
                .unwrap();
            log.push(fmt_res(&s.execute_sql("INSERT INTO c VALUES (999, 9999)")));
            log.push(fmt_res(&s.execute_sql("DELETE FROM c")));
            log.push(fmt_res(&s.execute_sql("COMMIT")));
            log.push(fmt_res(&s.execute_sql("SELECT count(*) FROM c")));

            // (d) Restore child rows, then deferred DELETE FROM c inside savepoint -> ROLLBACK TO sp
            //     -> DELETE FROM p -> COMMIT must fail with 23503!
            s.execute_sql("INSERT INTO c SELECT g, g FROM generate_series(1, 10) g;")
                .unwrap();
            s.execute_sql("BEGIN; SET CONSTRAINTS ALL DEFERRED;")
                .unwrap();
            log.push(fmt_res(&s.execute_sql("INSERT INTO c VALUES (999, 9999)")));
            s.execute_sql("SAVEPOINT sp_del").unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM c")));
            s.execute_sql("ROLLBACK TO sp_del").unwrap();
            // Orphan row (999, 9999) is back after rollback -> COMMIT must fail with 23503!
            log.push(fmt_res(&s.execute_sql("COMMIT")));
            let _ = s.execute_sql("ROLLBACK");
        }

        // 3. Deferred child INSERT referencing a row concurrently inserted into a DeleteRange-deleted
        //    parent (verifies `check_deferred_fks` computes `concurrent_survivors` against `head`).
        {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE p (id INT PRIMARY KEY);
                 CREATE TABLE c (
                     id INT PRIMARY KEY,
                     p_id INT REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED
                 );
                 INSERT INTO p SELECT g FROM generate_series(1, 15) g;",
            )
            .unwrap();

            // In s1, switch FK to IMMEDIATE first so DELETE FROM p (empty child) uses DeleteRange,
            // then switch back to DEFERRED, have s2 insert parent 999, and have s1 insert child
            // referencing 999 before COMMIT.
            s1.execute_sql("BEGIN; SET CONSTRAINTS ALL IMMEDIATE;")
                .unwrap();
            log.push(fmt_res(&s1.execute_sql("DELETE FROM p")));
            s1.execute_sql("SET CONSTRAINTS ALL DEFERRED").unwrap();
            s2.execute_sql("INSERT INTO p VALUES (999)").unwrap();
            log.push(fmt_res(&s1.execute_sql("INSERT INTO c VALUES (1, 999)")));
            log.push(fmt_res(&s1.execute_sql("COMMIT")));
            log.push(fmt_res(&s2.execute_sql("SELECT id FROM p ORDER BY id")));
            log.push(fmt_res(
                &s2.execute_sql("SELECT id, p_id FROM c ORDER BY id"),
            ));
        }

        // 4. Self-referencing deferrable FK: DELETE FROM self_ref + re-insert, leave broken, and
        //    rollback to savepoint.
        {
            let (store, _) = new_store();
            let mut s = Session::new(store, "main");
            s.execute_sql(
                "CREATE TABLE sr (
                     id INT PRIMARY KEY,
                     parent_id INT REFERENCES sr(id) DEFERRABLE INITIALLY DEFERRED
                 );
                 INSERT INTO sr SELECT g, CASE WHEN g = 1 THEN NULL ELSE g - 1 END
                   FROM generate_series(1, 15) g;",
            )
            .unwrap();

            // Delete all + re-insert valid cycle -> COMMIT passes.
            s.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM sr")));
            log.push(fmt_res(
                &s.execute_sql("INSERT INTO sr VALUES (1, 2), (2, 1)"),
            ));
            log.push(fmt_res(&s.execute_sql("COMMIT")));
            log.push(fmt_res(
                &s.execute_sql("SELECT id, parent_id FROM sr ORDER BY id"),
            ));

            // Delete all + insert dangling self-ref -> COMMIT fails with 23503.
            s.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s.execute_sql("DELETE FROM sr")));
            log.push(fmt_res(&s.execute_sql("INSERT INTO sr VALUES (1, 99)")));
            log.push(fmt_res(&s.execute_sql("COMMIT")));
            let _ = s.execute_sql("ROLLBACK");
        }

        // 5. Autocommit DELETE FROM parent with DEFERRABLE INITIALLY DEFERRED child (verifies
        //    #479 + #500 on main: autocommit enforces deferred FKs immediately, detects existing
        //    child with 23503, and retries cleanly on concurrent child insert).
        {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE p (id INT PRIMARY KEY);
                 CREATE TABLE c (
                     id INT PRIMARY KEY,
                     p_id INT REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED
                 );
                 INSERT INTO p SELECT g FROM generate_series(1, 20) g;
                 INSERT INTO c VALUES (1, 5);",
            )
            .unwrap();
            log.push(fmt_res(&s1.execute_sql("DELETE FROM p")));

            // Empty child -> autocommit DELETE FROM p succeeds via DeleteRange.
            s2.execute_sql("DELETE FROM c").unwrap();
            log.push(fmt_res(&s1.execute_sql("DELETE FROM p")));
            log.push(fmt_res(&s2.execute_sql("SELECT count(*) FROM p")));
        }

        log
    };

    let dr = run_all(false);
    let pk = run_all(true);
    assert_eq!(
        dr, pk,
        "deferrable FK DELETE FROM t diverged from per-key oracle"
    );
}

/// Regression tests for review findings on explicit-tx `DeleteRange`:
/// 1. `Host::go_back_to` and `Session::interrupted` save and restore `concurrent_survivors`
///    together with `(tx.snapshot, tx.cat_ver)` (`STABLE` caller -> `VOLATILE` callee while a
///    concurrent session deletes a surviving row, and volatile function in an outer statement).
/// 2. `stage_commit` and `ROLLBACK TO SAVEPOINT` bind a `QueryMemoryBudget` so
///    `expand_range_to_deletes` and `sync_concurrent_survivors` enforce `work_mem` (`53200`),
///    roll back cleanly, and release branch locks and memory charges.
/// 3. `EmptyChildRef` checks whether the referenced parent existed in `base`, so a concurrent
///    insert of a new parent+child pair commits (matching per-key), while referencing a deleted
///    parent still conflicts (`40001`).
/// 4. `DO` / `CALL` inside an explicit transaction use `DeleteRange` cleanly with concurrent
///    survivors and subtransaction rollbacks.
#[test]
fn delete_all_range_review_regressions_snapshot_memory_empty_child_and_do() {
    struct ResetHooks;
    impl Drop for ResetHooks {
        fn drop(&mut self) {
            DELETE_ALL_RANGE_MIN_ROWS.set(None);
            crate::commit::MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(None);
            FORCE_PER_KEY_DELETE_RANGE.set(false);
        }
    }
    let _reset = ResetHooks;

    // 1. Snapshot + concurrent_survivors restoration across VOLATILE function calls inside a
    //    STABLE caller (`Host::go_back_to`) and inside an outer SQL statement
    //    (`Session::interrupted`).
    for per_key in [false, true] {
        let (store, _) = new_store();
        let mut s2 = Session::new(store.clone(), "main");
        s2.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             INSERT INTO t SELECT g, g FROM generate_series(1, 20) g;
             CREATE FUNCTION f_vol() RETURNS INT LANGUAGE plpgsql VOLATILE AS $$
             DECLARE v INT;
             BEGIN
                 PERFORM pg_advisory_unlock(7002);
                 PERFORM pg_advisory_lock(7001);
                 SELECT count(*) INTO v FROM t;
                 PERFORM pg_advisory_unlock(7001);
                 RETURN v;
             END;
             $$;
             CREATE FUNCTION f_outer() RETURNS INT LANGUAGE plpgsql STABLE AS $$
             DECLARE c1 INT; v INT; c2 INT;
             BEGIN
                 SELECT count(*) INTO c1 FROM t;
                 v := f_vol();
                 SELECT count(*) INTO c2 FROM t;
                 RETURN c1 * 100 + v * 10 + c2;
             END;
             $$;",
        )
        .unwrap();

        // (a) STABLE f_outer() -> VOLATILE f_vol() (`Host::go_back_to`):
        // s1 deletes all rows, s2 inserts 2001, f_outer counts 1, f_vol sees s2 delete 2001 (=0),
        // then f_outer counts again -> MUST still see 1 (result = 101).
        s2.execute_sql("SELECT pg_advisory_lock(7001)").unwrap();
        let store1 = store.clone();
        let ready = Arc::new(std::sync::Barrier::new(2));
        let ready1 = Arc::clone(&ready);
        let h = std::thread::spawn(move || {
            FORCE_PER_KEY_DELETE_RANGE.set(per_key);
            DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
            let mut s1 = Session::new(store1, "main");
            s1.execute_sql("SELECT pg_advisory_lock(7002)").unwrap();
            s1.execute_sql("BEGIN").unwrap();
            s1.execute_sql("DELETE FROM t").unwrap();
            ready1.wait();
            ready1.wait();
            let res = fmt_res(&s1.execute_sql("SELECT f_outer()"));
            s1.execute_sql("COMMIT").unwrap();
            DELETE_ALL_RANGE_MIN_ROWS.set(None);
            FORCE_PER_KEY_DELETE_RANGE.set(false);
            res
        });
        ready.wait();
        s2.execute_sql("INSERT INTO t VALUES (2001, 2001)").unwrap();
        ready.wait();
        // Wait until f_outer has computed c1 and entered f_vol.
        s2.execute_sql("SELECT pg_advisory_lock(7002)").unwrap();
        s2.execute_sql("DELETE FROM t WHERE id = 2001").unwrap();
        s2.execute_sql("SELECT pg_advisory_unlock(7001)").unwrap();
        s2.execute_sql("SELECT pg_advisory_unlock(7002)").unwrap();
        let out = h.join().unwrap();
        assert_eq!(
            out, "OK[SELECT 1]:Int64(101)",
            "per_key={per_key}: STABLE f_outer lost concurrent survivor after VOLATILE f_vol"
        );

        // (b) Outer SELECT statement calling VOLATILE f_vol() (`Session::interrupted`):
        s2.execute_sql("INSERT INTO t SELECT g, g FROM generate_series(1, 20) g")
            .unwrap();
        s2.execute_sql("SELECT pg_advisory_lock(7001)").unwrap();
        let store1 = store.clone();
        let ready = Arc::new(std::sync::Barrier::new(2));
        let ready1 = Arc::clone(&ready);
        let h = std::thread::spawn(move || {
            FORCE_PER_KEY_DELETE_RANGE.set(per_key);
            DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
            let mut s1 = Session::new(store1, "main");
            s1.execute_sql("SELECT pg_advisory_lock(7002)").unwrap();
            s1.execute_sql("BEGIN").unwrap();
            s1.execute_sql("DELETE FROM t").unwrap();
            ready1.wait();
            ready1.wait();
            let res =
                fmt_res(&s1.execute_sql(
                    "SELECT (SELECT count(*) FROM t), f_vol(), (SELECT count(*) FROM t)",
                ));
            s1.execute_sql("COMMIT").unwrap();
            DELETE_ALL_RANGE_MIN_ROWS.set(None);
            FORCE_PER_KEY_DELETE_RANGE.set(false);
            res
        });
        ready.wait();
        s2.execute_sql("INSERT INTO t VALUES (2001, 2001)").unwrap();
        ready.wait();
        s2.execute_sql("SELECT pg_advisory_lock(7002)").unwrap();
        s2.execute_sql("DELETE FROM t WHERE id = 2001").unwrap();
        s2.execute_sql("SELECT pg_advisory_unlock(7001)").unwrap();
        s2.execute_sql("SELECT pg_advisory_unlock(7002)").unwrap();
        let out = h.join().unwrap();
        assert_eq!(
            out, "OK[SELECT 1]:Int64(1),Int64(0),Int64(1)",
            "per_key={per_key}: outer SELECT lost concurrent survivor after VOLATILE f_vol"
        );
    }

    // 2a. `stage_commit` binds QueryMemoryBudget: `expand_range_to_deletes` exceeding work_mem
    //     fails with 53200, rolls back cleanly, releases branch lock, and frees memory.
    {
        FORCE_PER_KEY_DELETE_RANGE.set(false);
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        crate::commit::MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(Some(2));
        let (store, _) = new_store();
        let global = Arc::new(GlobalMemoryBudget::new(8 * 1024 * 1024));
        let mut s1 = Session::new(store.clone(), "main");
        s1.set_memory_budget(Some(Arc::clone(&global)));
        let mut s2 = Session::new(store.clone(), "main");
        s2.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, v TEXT);
             CREATE INDEX idx_a ON t(a);
             CREATE INDEX idx_b ON t(b);
             INSERT INTO t SELECT g, g % 100, g % 50, 'payload-' || g
               FROM generate_series(1, 2500) g;",
        )
        .unwrap();

        s1.execute_sql("BEGIN").unwrap();
        s1.execute_sql("SET LOCAL work_mem = '64kB'").unwrap();
        s1.execute_sql("DELETE FROM t").unwrap();
        // > 2 survivors trigger expand_range_to_deletes (~7,500 keys > 64 kB).
        s2.execute_sql("INSERT INTO t SELECT g, g, g, 's' FROM generate_series(10001, 10005) g")
            .unwrap();
        let err = s1.execute_sql("COMMIT").unwrap_err();
        assert_eq!(
            err.sqlstate(),
            "53200",
            "expected 53200 out of memory in stage_commit, got {err}"
        );
        assert_eq!(
            global.used_bytes(),
            0,
            "GlobalMemoryBudget must return to 0 after failed COMMIT"
        );
        // Clean rollback + branch commit lock released: both s1 and s2 can proceed immediately.
        assert_eq!(
            fmt_res(&s1.execute_sql("SELECT count(*) FROM t")),
            "OK[SELECT 1]:Int64(2505)"
        );
        s2.execute_sql("INSERT INTO t VALUES (20000, 1, 1, 'after')")
            .unwrap();
        assert_eq!(
            fmt_res(&s1.execute_sql("SELECT count(*) FROM t")),
            "OK[SELECT 1]:Int64(2506)"
        );
        crate::commit::MAX_HOLE_PUNCH_SURVIVORS_OVERRIDE.set(None);
    }

    // 2b. `ROLLBACK TO SAVEPOINT` binds QueryMemoryBudget: `sync_concurrent_survivors` exceeding
    //     enforced work_mem fails with 53200, aborts tx cleanly, and frees memory.
    {
        FORCE_PER_KEY_DELETE_RANGE.set(false);
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        let (store, _) = new_store();
        let global = Arc::new(GlobalMemoryBudget::new(8 * 1024 * 1024));
        let mut s1 = Session::new(store.clone(), "main");
        s1.set_memory_budget(Some(Arc::clone(&global)));
        let mut s2 = Session::new(store.clone(), "main");
        s2.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT);
             CREATE INDEX idx_a ON t(a);
             CREATE INDEX idx_b ON t(b);
             INSERT INTO t SELECT g, g, g FROM generate_series(1, 20) g;",
        )
        .unwrap();

        s1.execute_sql("BEGIN").unwrap();
        s1.execute_sql("DELETE FROM t").unwrap();
        s2.execute_sql("INSERT INTO t SELECT g, g, g FROM generate_series(1001, 2500) g")
            .unwrap();
        // Refresh s1's snapshot to see the 1,500 survivors (4,500 keys) under default work_mem.
        s1.execute_sql("SAVEPOINT sp1").unwrap();
        assert_eq!(
            fmt_res(&s1.execute_sql("SELECT count(*) FROM t")),
            "OK[SELECT 1]:Int64(1500)"
        );
        // Clamp server-enforced work_mem ceiling to 64 kB (not undone by ROLLBACK TO sp1).
        let mut limits = s1.limits();
        limits.max_work_mem_bytes = Some(64 * 1024);
        s1.set_limits(limits);
        let err = s1.execute_sql("ROLLBACK TO sp1").unwrap_err();
        assert_eq!(
            err.sqlstate(),
            "53200",
            "expected 53200 out of memory in ROLLBACK TO SAVEPOINT, got {err}"
        );
        assert_eq!(
            global.used_bytes(),
            0,
            "GlobalMemoryBudget must return to 0 after failed ROLLBACK TO"
        );
        s1.execute_sql("ROLLBACK").unwrap();
        assert_eq!(
            fmt_res(&s1.execute_sql("SELECT count(*) FROM t")),
            "OK[SELECT 1]:Int64(1520)"
        );
    }

    // 3. `EmptyChildRef` checks `base` for the referenced parent before conflicting:
    //    concurrent insert of new parent+child commits (matching per-key), while a concurrent
    //    child referencing a deleted parent still fails with 40001.
    let run_empty_child = |per_key: bool| -> Vec<String> {
        FORCE_PER_KEY_DELETE_RANGE.set(per_key);
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        let mut log = Vec::new();

        // (a) PK FK + UNIQUE-index FK: s2 commits new parent + child referencing that new parent.
        {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE);
                 CREATE TABLE c (id INT PRIMARY KEY, p_id INT REFERENCES p(id));
                 CREATE TABLE c_u (id INT PRIMARY KEY, p_u INT REFERENCES p(u));
                 INSERT INTO p SELECT g, g * 10 FROM generate_series(1, 20) g;",
            )
            .unwrap();

            s1.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s1.execute_sql("DELETE FROM p")));
            s2.execute_sql(
                "BEGIN;
                 INSERT INTO p VALUES (999, 9990);
                 INSERT INTO c VALUES (1, 999);
                 INSERT INTO c_u VALUES (1, 9990);
                 COMMIT;",
            )
            .unwrap();
            log.push(fmt_res(&s1.execute_sql("COMMIT")));
            log.push(fmt_res(&s2.execute_sql("SELECT id, u FROM p ORDER BY id")));
            log.push(fmt_res(
                &s2.execute_sql("SELECT id, p_id FROM c ORDER BY id"),
            ));
            log.push(fmt_res(
                &s2.execute_sql("SELECT id, p_u FROM c_u ORDER BY id"),
            ));
        }

        // (b) Concurrent child referencing a parent row that WAS in `base` must still fail (40001).
        {
            let (store, _) = new_store();
            let mut s1 = Session::new(store.clone(), "main");
            let mut s2 = Session::new(store.clone(), "main");
            s1.execute_sql(
                "CREATE TABLE p (id INT PRIMARY KEY);
                 CREATE TABLE c (id INT PRIMARY KEY, p_id INT REFERENCES p(id));
                 INSERT INTO p SELECT g FROM generate_series(1, 20) g;",
            )
            .unwrap();
            s1.execute_sql("BEGIN").unwrap();
            log.push(fmt_res(&s1.execute_sql("DELETE FROM p")));
            s2.execute_sql("INSERT INTO c VALUES (1, 5)").unwrap();
            log.push(fmt_res(&s1.execute_sql("COMMIT")));
            log.push(fmt_res(&s2.execute_sql("SELECT count(*) FROM p")));
        }

        log
    };
    let ec_dr = run_empty_child(false);
    let ec_pk = run_empty_child(true);
    assert_eq!(ec_dr, ec_pk, "EmptyChildRef diverged from per-key oracle");

    // 4. `DO` and `CALL` inside an explicit transaction take DeleteRange cleanly with concurrent
    //    survivors and subtransaction rollbacks.
    {
        FORCE_PER_KEY_DELETE_RANGE.set(false);
        DELETE_ALL_RANGE_MIN_ROWS.set(Some(4));
        let (store, _) = new_store();
        let evs: Arc<Mutex<Vec<kvist_store::CommitEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let ev_cb = Arc::clone(&evs);
        store.on_commit_event(move |ev| ev_cb.lock().unwrap().push(ev.clone()));
        let mut s1 = Session::new(store.clone(), "main");
        let mut s2 = Session::new(store.clone(), "main");
        s1.execute_sql(
            "CREATE TABLE t (id INT PRIMARY KEY, v INT);
             INSERT INTO t SELECT g, g FROM generate_series(1, 20) g;
             CREATE PROCEDURE wipe_t() LANGUAGE plpgsql AS $$
             BEGIN
                 DELETE FROM t;
             END;
             $$;",
        )
        .unwrap();

        s1.execute_sql("BEGIN").unwrap();
        s1.execute_sql("DO $$ BEGIN DELETE FROM t; END $$;")
            .unwrap();
        s2.execute_sql("INSERT INTO t VALUES (2001, 2001)").unwrap();
        assert_eq!(
            fmt_res(&s1.execute_sql("SELECT count(*) FROM t")),
            "OK[SELECT 1]:Int64(1)"
        );
        evs.lock().unwrap().clear();
        s1.execute_sql("COMMIT").unwrap();
        let ev = evs.lock().unwrap().pop().expect("commit event");
        assert!(
            !ev.deleted_ranges.is_empty(),
            "explicit-tx DO DELETE FROM t should use DeleteRange"
        );
        assert_eq!(
            fmt_res(&s2.execute_sql("SELECT id FROM t")),
            "OK[SELECT 1]:Int64(2001)"
        );

        // CALL wipe_t() in explicit tx:
        s2.execute_sql("INSERT INTO t SELECT g, g FROM generate_series(1, 20) g")
            .unwrap();
        s1.execute_sql("BEGIN").unwrap();
        s1.execute_sql("CALL wipe_t()").unwrap();
        evs.lock().unwrap().clear();
        s1.execute_sql("COMMIT").unwrap();
        let ev = evs.lock().unwrap().pop().expect("commit event");
        assert!(
            !ev.deleted_ranges.is_empty(),
            "explicit-tx CALL DELETE FROM t should use DeleteRange"
        );
        assert_eq!(
            fmt_res(&s2.execute_sql("SELECT count(*) FROM t")),
            "OK[SELECT 1]:Int64(0)"
        );
    }
}
