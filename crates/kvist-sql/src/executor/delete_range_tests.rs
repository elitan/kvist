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
