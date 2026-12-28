use std::sync::Arc;
use std::time::{Duration, Instant};

use kvist_sql::ast::JoinType;
use kvist_sql::eval::sql_like;
use kvist_sql::multimodal::{
    HnswSearch, VectorMetric, fts_bm25_search, fts_insert_doc, hnsw_insert,
};
use kvist_sql::vectorized::{JoinKeys, vectorized_hash_join, vectorized_hash_join_multi};
use kvist_sql::{BranchTier, Interrupt, Session, SessionLimits, Value};
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig, WriteBatch};

fn test_store() -> KvistStore {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap()
}

fn show(s: &mut Session, name: &str) -> String {
    let res = s.execute_sql(&format!("SHOW {name}")).unwrap();
    res[0].rows[0][0].to_pg_text()
}

#[test]
fn pg17_transaction_timeout_guc_aborts_active_statement_and_rolls_back() {
    let store = test_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql("CREATE TABLE items (id INT PRIMARY KEY, v TEXT)")
        .unwrap();

    // Default is 0; validation rejects invalid durations with 22023.
    assert_eq!(show(&mut s, "transaction_timeout"), "0");
    let bad = s
        .execute_sql("SET transaction_timeout = '-5s'")
        .unwrap_err();
    assert_eq!(bad.sqlstate(), "22023");

    s.execute_sql("SET transaction_timeout = '80ms'").unwrap();
    assert_eq!(show(&mut s, "transaction_timeout"), "80ms");

    // Non-transactional autocommit statement is not limited by transaction_timeout.
    s.execute_sql("SELECT pg_sleep(0.12)").unwrap();

    // Active statement inside BEGIN exceeds transaction_timeout -> 25P04 & uncommitted work gone!
    s.execute_sql("BEGIN; INSERT INTO items VALUES (1, 'uncommitted')")
        .unwrap();
    let t0 = Instant::now();
    let err = s.execute_sql("SELECT pg_sleep(2)").unwrap_err();
    assert_eq!(err.sqlstate(), "25P04");
    assert_eq!(
        err.to_string(),
        "terminating transaction due to transaction timeout"
    );
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "must abort promptly, took {:?}",
        t0.elapsed()
    );
    // Transaction was cleanly rolled back; uncommitted row must not exist.
    assert_eq!(s.tx_status_byte(), b'I');
    let cnt = s.execute_sql("SELECT count(*) FROM items").unwrap();
    assert_eq!(cnt[0].rows[0][0], Value::Int64(0));

    // Elapsed wall-clock between statements also aborts COMMIT with 25P04 and rolls back!
    s.execute_sql("BEGIN; INSERT INTO items VALUES (2, 'expired_before_commit')")
        .unwrap();
    std::thread::sleep(Duration::from_millis(110));
    let commit_err = s.execute_sql("COMMIT").unwrap_err();
    assert_eq!(commit_err.sqlstate(), "25P04");
    assert_eq!(s.tx_status_byte(), b'I');
    let cnt = s.execute_sql("SELECT count(*) FROM items").unwrap();
    assert_eq!(cnt[0].rows[0][0], Value::Int64(0));

    // Expired aborted transaction (b'E') reports 25P04 (not 25P02 or silent ROLLBACK) and clears tx!
    s.execute_sql("BEGIN").unwrap();
    assert_eq!(
        s.execute_sql("SELECT 1 / 0").unwrap_err().sqlstate(),
        "22012"
    );
    assert_eq!(s.tx_status_byte(), b'E');
    std::thread::sleep(Duration::from_millis(110));
    assert_eq!(s.execute_sql("SELECT 1").unwrap_err().sqlstate(), "25P04");
    assert_eq!(s.tx_status_byte(), b'I');

    s.execute_sql("BEGIN").unwrap();
    assert_eq!(
        s.execute_sql("SELECT 1 / 0").unwrap_err().sqlstate(),
        "22012"
    );
    std::thread::sleep(Duration::from_millis(110));
    assert_eq!(s.execute_sql("COMMIT").unwrap_err().sqlstate(), "25P04");
    assert_eq!(s.tx_status_byte(), b'I');
}

#[test]
fn transaction_timeout_vs_statement_timeout_stricter_deadline_wins_and_set_local_restores() {
    let store = test_store();
    let mut s = Session::new(store, "main");

    // 1. transaction_timeout (60ms) < statement_timeout (500ms) -> 25P04 wins.
    s.execute_sql("SET statement_timeout = '500ms'; SET transaction_timeout = '60ms'")
        .unwrap();
    s.execute_sql("BEGIN").unwrap();
    let err = s.execute_sql("SELECT pg_sleep(2)").unwrap_err();
    assert_eq!(err.sqlstate(), "25P04");

    // 2. statement_timeout (50ms) < transaction_timeout (1s) -> 57014 wins.
    s.execute_sql("SET statement_timeout = '50ms'; SET transaction_timeout = '1s'")
        .unwrap();
    s.execute_sql("BEGIN").unwrap();
    let err = s.execute_sql("SELECT pg_sleep(2)").unwrap_err();
    assert_eq!(err.sqlstate(), "57014");
    s.execute_sql("ROLLBACK").unwrap();

    // 3. SET LOCAL transaction_timeout scopes to one transaction and restores on COMMIT.
    s.execute_sql("SET statement_timeout = 0; SET transaction_timeout = 0")
        .unwrap();
    s.execute_sql("BEGIN; SET LOCAL transaction_timeout = '50ms'")
        .unwrap();
    assert_eq!(show(&mut s, "transaction_timeout"), "50ms");
    s.execute_sql("COMMIT").unwrap();
    assert_eq!(show(&mut s, "transaction_timeout"), "0");
}

#[test]
fn branch_tier_standard_enforces_non_overridable_ceilings_while_protected_is_unrestricted() {
    let store = test_store();
    let standard_cfg = SessionLimits {
        tier: BranchTier::Standard,
        default_statement_timeout: Some(Duration::from_millis(120)),
        max_statement_timeout: Some(Duration::from_millis(200)),
        default_idle_in_transaction_timeout: None,
        max_idle_in_transaction_timeout: Some(Duration::from_secs(5)),
        default_transaction_timeout: None,
        max_transaction_timeout: Some(Duration::from_millis(250)),
        default_lock_timeout: None,
        max_lock_timeout: Some(Duration::from_millis(300)),
        ..SessionLimits::for_tier(BranchTier::Standard)
    };

    // Standard tier starts at default (clamped to ceiling) or ceiling when default is None.
    let mut std_sess = Session::new(store.clone(), "main").with_limits(
        SessionLimits::resolve_for_tier(BranchTier::Standard, standard_cfg),
    );
    assert_eq!(show(&mut std_sess, "statement_timeout"), "120ms");
    assert_eq!(
        show(&mut std_sess, "idle_in_transaction_session_timeout"),
        "5s"
    );
    assert_eq!(show(&mut std_sess, "transaction_timeout"), "250ms");
    assert_eq!(show(&mut std_sess, "lock_timeout"), "300ms");

    // Client can tighten below ceiling.
    std_sess
        .execute_sql("SET statement_timeout = '60ms'")
        .unwrap();
    assert_eq!(show(&mut std_sess, "statement_timeout"), "60ms");

    // Client can raise up to ceiling.
    std_sess
        .execute_sql("SET statement_timeout = '180ms'")
        .unwrap();
    assert_eq!(show(&mut std_sess, "statement_timeout"), "180ms");

    // Trying to disable (0) or exceed ('1h') clamps cleanly to the ceiling.
    std_sess.execute_sql("SET statement_timeout = 0").unwrap();
    assert_eq!(show(&mut std_sess, "statement_timeout"), "200ms");
    let cs = std_sess
        .execute_sql("SELECT current_setting('statement_timeout')")
        .unwrap();
    assert_eq!(cs[0].rows[0][0], Value::Text("200ms".into()));

    std_sess
        .execute_sql("SET statement_timeout = '1h'")
        .unwrap();
    assert_eq!(show(&mut std_sess, "statement_timeout"), "200ms");

    let sc = std_sess
        .execute_sql("SELECT set_config('transaction_timeout', '0', false)")
        .unwrap();
    assert_eq!(sc[0].rows[0][0], Value::Text("250ms".into()));

    // Ceiling is actually enforced at runtime even after `SET statement_timeout = 0`.
    let t0 = Instant::now();
    let err = std_sess.execute_sql("SELECT pg_sleep(2)").unwrap_err();
    assert_eq!(err.sqlstate(), "57014");
    assert!(t0.elapsed() < Duration::from_secs(1));

    // Protected tier (`main`) is completely unrestricted.
    let mut prot_sess = Session::new(store, "main").with_limits(SessionLimits::resolve_for_tier(
        BranchTier::Protected,
        standard_cfg,
    ));
    assert_eq!(show(&mut prot_sess, "statement_timeout"), "0");
    assert_eq!(show(&mut prot_sess, "transaction_timeout"), "0");
    prot_sess
        .execute_sql("SET statement_timeout = '1h'")
        .unwrap();
    assert_eq!(show(&mut prot_sess, "statement_timeout"), "1h");
    prot_sess.execute_sql("SET statement_timeout = 0").unwrap();
    assert_eq!(show(&mut prot_sess, "statement_timeout"), "0");
}

#[test]
fn interrupt_aborts_non_matching_hash_join_probes_and_outer_tails() {
    // Disjoint keys: 0 rows match, so probe loops previously never ticked!
    let left: Vec<Vec<Value>> = (0..5_000).map(|i| vec![Value::Int64(i)]).collect();
    let right: Vec<Vec<Value>> = (10_000..15_000).map(|i| vec![Value::Int64(i)]).collect();

    let cancelled = || {
        let interrupt = Interrupt::default();
        interrupt.terminate();
        interrupt
    };

    // 1. Int64 Inner Join fast path (disjoint keys).
    let int_keys = JoinKeys::for_columns(&left, 0, &right, 0).unwrap();
    let err = vectorized_hash_join(
        &left,
        &right,
        (0, 0, int_keys),
        1,
        1,
        JoinType::Inner,
        &mut |l, r| Ok(Some([l, r].concat())),
        &cancelled(),
    )
    .unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");

    // 2. General path (FULL join with non-matching keys).
    let left_txt: Vec<Vec<Value>> = (0..5_000)
        .map(|i| vec![Value::Text(format!("l{i}"))])
        .collect();
    let right_txt: Vec<Vec<Value>> = (0..5_000)
        .map(|i| vec![Value::Text(format!("r{i}"))])
        .collect();
    let gen_keys = JoinKeys::for_columns(&left_txt, 0, &right_txt, 0).unwrap();
    let err = vectorized_hash_join(
        &left_txt,
        &right_txt,
        (0, 0, gen_keys),
        1,
        1,
        JoinType::Full,
        &mut |l, r| Ok(Some([l, r].concat())),
        &cancelled(),
    )
    .unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");

    // 3. Multi-key hash join (disjoint composite keys).
    let left2: Vec<Vec<Value>> = (0..5_000)
        .map(|i| vec![Value::Int64(i), Value::Int64(i)])
        .collect();
    let right2: Vec<Vec<Value>> = (10_000..15_000)
        .map(|i| vec![Value::Int64(i), Value::Int64(i)])
        .collect();
    let k0 = JoinKeys::for_columns(&left2, 0, &right2, 0).unwrap();
    let k1 = JoinKeys::for_columns(&left2, 1, &right2, 1).unwrap();
    let err = vectorized_hash_join_multi(
        &left2,
        &right2,
        &[(0, 0, k0), (1, 1, k1)],
        2,
        2,
        JoinType::Right,
        &mut |l, r| Ok(Some([l, r].concat())),
        &cancelled(),
    )
    .unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");
}

#[test]
fn interrupt_aborts_hnsw_bm25_and_jsonpath_scans() {
    let store = test_store();
    let ok_interrupt = Interrupt::default();
    let mut wb = WriteBatch::new("main");
    for i in 0u32..32 {
        let rk = i.to_be_bytes();
        hnsw_insert(
            &store.read_branch("main").unwrap(),
            &mut wb,
            (1, 1),
            VectorMetric::L2,
            &rk,
            &[i as f32, (i * 2) as f32],
            &ok_interrupt,
        )
        .unwrap();
        fts_insert_doc(&mut wb, 1, 2, &rk, "rust database isolation timeout search");
    }
    store.commit(wb).unwrap();

    let view = store.read_branch("main").unwrap();
    let terminated = Interrupt::default();
    terminated.terminate();

    // HNSW insert aborts immediately on terminated interrupt.
    let mut wb2 = WriteBatch::new("main");
    let err = hnsw_insert(
        &view,
        &mut wb2,
        (1, 1),
        VectorMetric::L2,
        &999u32.to_be_bytes(),
        &[1.0, 2.0],
        &terminated,
    )
    .unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");

    // HNSW nearest & exact search abort immediately on terminated interrupt.
    let mut search =
        HnswSearch::new(&view, 1, 1, &[1.0, 2.0], VectorMetric::L2, &terminated).unwrap();
    let err = search.nearest(10).unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");

    // BM25 FTS search aborts immediately on terminated interrupt.
    let err = fts_bm25_search(&view, 1, 2, "rust database isolation", 10, &terminated).unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");

    // JSONPath evaluation on an array of empty/missing-key objects respects statement_timeout.
    let mut s = Session::new(store, "main");
    s.execute_sql("SET statement_timeout = '1ms'").unwrap();
    let big_arr = format!("[{}]", vec!["{}"; 4_000].join(","));
    // Run a cross-join of jsonb_path_exists so even non-matching member steps tick and abort.
    let sql = format!(
        "SELECT count(*) FROM generate_series(1, 200) g WHERE jsonb_path_exists('{big_arr}'::jsonb, '$[*].missing')"
    );
    let err = s.execute_sql(&sql).unwrap_err();
    assert_eq!(err.sqlstate(), "57014");
}

#[test]
fn like_and_ilike_avoid_pathological_backtracking_and_preserve_unicode_and_escapes() {
    let long_a = "a".repeat(200_000);
    let t0 = Instant::now();
    assert!(!sql_like(&long_a, "%a%a%a%a%a%a%a%a%b", false).unwrap());
    assert!(!sql_like(&long_a, "%a%a%a%a%a%a%a%a%b%", false).unwrap());
    assert!(!sql_like(&long_a, &format!("%{}b%", "a".repeat(5_000)), false).unwrap());
    assert!(!sql_like(&long_a, "%_a_b%", false).unwrap());
    assert!(!sql_like(&long_a, "%A%A%A%A%A%A%A%A%B", true).unwrap());
    assert!(
        t0.elapsed() < Duration::from_millis(250),
        "pathological LIKE/ILIKE took {:?}",
        t0.elapsed()
    );

    // Unicode, case folding (including Greek final sigma), overlapping anchors, and escape parity.
    assert!(sql_like("ÅSA", "%åsa%", true).unwrap());
    assert!(!sql_like("ÅSA", "%åsa%", false).unwrap());
    assert!(sql_like("ΑΣ", "ΑΣ", true).unwrap());
    assert!(sql_like("héllo", "_é%", false).unwrap());
    assert!(sql_like("héllo", "%ll_", false).unwrap());
    assert!(!sql_like("ab", "a%a", false).unwrap());
    assert!(sql_like("aa", "a%a", false).unwrap());
    assert!(!sql_like("a", "_%_", false).unwrap());
    assert!(sql_like("ab", "_%_", false).unwrap());
    assert!(sql_like("a%c", r"a\%c", false).unwrap());
    assert!(!sql_like("abc", r"a\%c", false).unwrap());
    assert!(sql_like(r"a\", r"a\\", false).unwrap());
    assert_eq!(
        sql_like("ab", r"a\", false).unwrap_err().sqlstate(),
        "22025"
    );

    // Pathological backtracking with trailing escape / timeout aborts cleanly via count_work.
    let mut s = Session::new(test_store(), "main");
    s.execute_sql("SET statement_timeout = '1ms'").unwrap();
    let err = s
        .execute_sql(
            "SELECT count(*) FROM generate_series(1, 500) g WHERE repeat('a', 5000) LIKE ('%' || repeat('a', 500) || '\\')",
        )
        .unwrap_err();
    assert!(
        matches!(err.sqlstate(), "57014" | "22025"),
        "expected timeout or invalid escape, got {err} ({})",
        err.sqlstate()
    );
}

#[test]
fn concurrent_sql_regex_queries_share_bounded_cache_cleanly() {
    let store = test_store();
    std::thread::scope(|scope| {
        for tid in 0..4 {
            let store = store.clone();
            scope.spawn(move || {
                let mut s = Session::new(store, "main");
                for i in 0..100 {
                    let sql = format!("SELECT 'row_{tid}_{i}' ~ '^row_{tid}_[0-9]+$'");
                    let res = s.execute_sql(&sql).unwrap();
                    assert_eq!(res[0].rows[0][0], Value::Bool(true));
                }
            });
        }
    });
}

#[test]
fn session_holds_locks_and_standard_single_core_scan_matches_parallel_scan() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let store = test_store();
    let mut s = Session::new(store.clone(), "main")
        .with_limits(SessionLimits::for_tier(BranchTier::Standard));
    s.execute_sql(
        "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL);
         INSERT INTO t SELECT g, g * 3 FROM generate_series(1, 2000) AS g;",
    )
    .unwrap();

    // 1. Lock-holder detection: read-only BEGIN holds no locks; UPDATE, FOR UPDATE, and advisory
    // locks report `holds_locks() == true` and clear cleanly on COMMIT / ROLLBACK / unlock.
    assert!(!s.holds_locks());
    assert!(!s.in_write_transaction());

    s.execute_sql("BEGIN; SELECT count(*) FROM t;").unwrap();
    assert!(!s.holds_locks());
    assert!(!s.in_write_transaction());
    s.execute_sql("COMMIT;").unwrap();

    s.execute_sql("BEGIN; UPDATE t SET v = v + 1 WHERE id = 1;")
        .unwrap();
    assert!(s.holds_locks());
    assert!(s.in_write_transaction());
    s.execute_sql("ROLLBACK;").unwrap();
    assert!(!s.holds_locks());
    assert!(!s.in_write_transaction());

    s.execute_sql("BEGIN; SELECT v FROM t WHERE id = 2 FOR UPDATE;")
        .unwrap();
    assert!(s.holds_locks());
    s.execute_sql("COMMIT;").unwrap();
    assert!(!s.holds_locks());

    s.execute_sql("SELECT pg_advisory_lock(42);").unwrap();
    assert!(s.holds_locks());
    s.execute_sql("SELECT pg_advisory_unlock(42);").unwrap();
    assert!(!s.holds_locks());

    // Regression: DISCARD ALL releases session advisory locks and clears holds_locks().
    s.execute_sql("SELECT pg_advisory_lock(43);").unwrap();
    assert!(s.holds_locks());
    s.execute_sql("DISCARD ALL;").unwrap();
    assert!(!s.holds_locks());

    // Regression: PL/pgSQL EXCEPTION subtransaction rollback clears xact advisory locks,
    // and reused function forks never resurrect unlocked session advisory locks.
    s.execute_sql(
        "CREATE FUNCTION grab_xact_and_fail() RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             BEGIN
                 PERFORM pg_advisory_xact_lock(777);
                 RAISE EXCEPTION 'boom';
             EXCEPTION WHEN others THEN
                 RETURN 1;
             END;
         END;
         $$;
         CREATE FUNCTION grab_session_lock() RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_lock(888);
             RETURN 1;
         END;
         $$;
         CREATE FUNCTION noop_fn() RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             RETURN 1;
         END;
         $$;",
    )
    .unwrap();
    s.execute_sql("BEGIN; SELECT grab_xact_and_fail();")
        .unwrap();
    assert!(
        !s.holds_locks(),
        "rolled-back PL/pgSQL subtransaction must not leave holds_locks() set"
    );
    s.execute_sql("COMMIT;").unwrap();

    s.execute_sql("SELECT grab_session_lock(), pg_advisory_unlock(888), noop_fn();")
        .unwrap();
    assert!(
        !s.holds_locks(),
        "reused function fork after pg_advisory_unlock must not resurrect holds_locks()"
    );

    s.execute_sql("BEGIN; SAVEPOINT sp1; SELECT pg_advisory_xact_lock(99);")
        .unwrap();
    assert!(s.holds_locks());
    s.execute_sql("ROLLBACK TO SAVEPOINT sp1;").unwrap();
    assert!(!s.holds_locks());
    s.execute_sql("COMMIT;").unwrap();

    // 2. Single-core scan preference when protected_active > 0 produces exact same results as
    // parallel scan on both clean snapshot and uncommitted transaction overlay (inserts/updates/deletes).
    let protected_active = Arc::new(AtomicUsize::new(0));
    s.interrupt()
        .set_protected_active_counter(Arc::clone(&protected_active));
    assert!(!s.interrupt().is_protected_active());

    let par_clean = s
        .execute_sql("SELECT count(*), sum(v) FROM t WHERE v % 2 = 0")
        .unwrap();
    protected_active.store(1, Ordering::Relaxed);
    assert!(s.interrupt().is_protected_active());
    let single_clean = s
        .execute_sql("SELECT count(*), sum(v) FROM t WHERE v % 2 = 0")
        .unwrap();
    assert_eq!(par_clean[0].rows, single_clean[0].rows);

    // Dirty overlay (insert + update + delete + boundary keys) must match identically too.
    s.execute_sql(
        "BEGIN;
         INSERT INTO t VALUES (0, 100), (2001, 200);
         UPDATE t SET v = 999 WHERE id = 500;
         DELETE FROM t WHERE id = 1000;",
    )
    .unwrap();
    protected_active.store(0, Ordering::Relaxed);
    let par_dirty = s
        .execute_sql("SELECT count(*), sum(v) FROM t WHERE v > 10")
        .unwrap();
    protected_active.store(1, Ordering::Relaxed);
    let single_dirty = s
        .execute_sql("SELECT count(*), sum(v) FROM t WHERE v > 10")
        .unwrap();
    assert_eq!(par_dirty[0].rows, single_dirty[0].rows);
    s.execute_sql("ROLLBACK;").unwrap();
}
