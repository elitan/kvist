//! Correctness, edge-case, and scan-reduction tests for bounded `UNION [ALL]` execution.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

use super::union_limit::{DISABLE_UNION_LIMIT, UNION_LIMIT_HITS};
use super::*;
use crate::interrupt::BranchTier;
use crate::memory::{GlobalMemoryBudget, QueryMemoryBudget, enter_query};
use crate::parser::parse_one;

fn session() -> Session {
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let clock = Arc::new(SystemClock);
    let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
    Session::new(store, "main")
}

fn run_fast_and_legacy(
    s: &mut Session,
    sql: &str,
    params: &[Value],
) -> (SqlResult<QueryResult>, SqlResult<QueryResult>, usize) {
    let stmt = parse_one(sql).unwrap_or_else(|e| panic!("parse failed for `{sql}`: {e}"));
    UNION_LIMIT_HITS.set(0);
    DISABLE_UNION_LIMIT.set(false);
    let fast = s.execute_stmt(&stmt, params);
    let hits = UNION_LIMIT_HITS.get();

    DISABLE_UNION_LIMIT.set(true);
    s.as_written.set(true);
    let legacy = s.execute_stmt(&stmt, params);
    s.as_written.set(false);
    DISABLE_UNION_LIMIT.set(false);
    (fast, legacy, hits)
}

fn assert_matches_legacy(
    s: &mut Session,
    sql: &str,
    params: &[Value],
    expect_hit: bool,
) -> QueryResult {
    let (fast, legacy, hits) = run_fast_and_legacy(s, sql, params);
    let fast = fast.unwrap_or_else(|e| panic!("fast path failed for `{sql}`: {e}"));
    let legacy = legacy.unwrap_or_else(|e| panic!("legacy path failed for `{sql}`: {e}"));
    assert_eq!(
        fast.columns
            .iter()
            .map(|c| (&c.name, &c.data_type))
            .collect::<Vec<_>>(),
        legacy
            .columns
            .iter()
            .map(|c| (&c.name, &c.data_type))
            .collect::<Vec<_>>(),
        "columns mismatch for `{sql}`"
    );
    assert_eq!(fast.rows, legacy.rows, "rows mismatch for `{sql}`");
    if expect_hit {
        assert!(hits > 0, "expected bounded UNION fast path hit for `{sql}`");
    }
    fast
}

fn assert_both_err(s: &mut Session, sql: &str, params: &[Value], expected_code: &str) {
    let (fast, legacy, _) = run_fast_and_legacy(s, sql, params);
    let fe = fast.expect_err(&format!("expected fast error for `{sql}`"));
    let le = legacy.expect_err(&format!("expected legacy error for `{sql}`"));
    assert_eq!(
        fe.sqlstate(),
        expected_code,
        "fast sqlstate for `{sql}`: {fe}"
    );
    assert_eq!(
        le.sqlstate(),
        expected_code,
        "legacy sqlstate for `{sql}`: {le}"
    );
}

fn setup_feed_tables(s: &mut Session) {
    s.execute_sql(
        "CREATE TABLE orders (
            id INT PRIMARY KEY,
            account_id INT NOT NULL,
            ts INT NOT NULL,
            note TEXT
        );
        CREATE INDEX idx_orders_ts ON orders (ts DESC, id DESC);
        CREATE INDEX idx_orders_acct_ts ON orders (account_id, ts DESC, id DESC);
        CREATE TABLE events (
            id INT PRIMARY KEY,
            account_id INT NOT NULL,
            ts INT NOT NULL,
            note TEXT
        );
        CREATE INDEX idx_events_ts ON events (ts DESC, id DESC);
        CREATE INDEX idx_events_acct_ts ON events (account_id, ts DESC, id DESC);
        INSERT INTO orders SELECT i, (i % 5) + 1, i * 2, 'ord-' || i FROM generate_series(1, 500) i;
        INSERT INTO events SELECT i, (i % 5) + 1, i * 2 + 1, 'evt-' || i FROM generate_series(1, 500) i;",
    )
    .unwrap();
}

/// Proves both unordered and ordered `UNION ALL ... LIMIT` take the bounded path and avoid full
/// table reads (would fail without the change).
#[test]
fn union_all_limit_stops_early_and_uses_branch_indexes() {
    let mut s = session();
    setup_feed_tables(&mut s);

    // Unordered: stops after first branch reaches LIMIT, never running an erroring second branch.
    UNION_LIMIT_HITS.set(0);
    let res = s
        .execute_sql("(SELECT id, ts FROM orders) UNION ALL (SELECT 1 / 0, ts FROM events) LIMIT 5")
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(res.rows.len(), 5);
    assert!(UNION_LIMIT_HITS.get() > 0);

    // Unordered with OFFSET crossing into second branch matches legacy.
    assert_matches_legacy(
        &mut s,
        "(SELECT id, ts FROM orders) UNION ALL (SELECT id, ts FROM events) LIMIT 10 OFFSET 495",
        &[],
        true,
    );

    // Ordered: uses branch indexes and merges top-K across both tables.
    let res = assert_matches_legacy(
        &mut s,
        "(SELECT id, ts, note FROM orders) UNION ALL (SELECT id, ts, note FROM events) ORDER BY ts DESC, id DESC LIMIT 20 OFFSET 5",
        &[],
        true,
    );
    assert_eq!(res.rows.len(), 20);
    // Highest ts is 1001 (events id=500), 1000 (orders id=500), ... offset 5 starts at ts=996.
    assert_eq!(res.rows[0][1], Value::Int64(996));
    assert_eq!(res.rows[19][1], Value::Int64(977));

    // Verify far fewer rows are scanned via scan budget:
    // running with a small scan budget that cannot fit 1000 full-table rows succeeds on fast path.
    let ordered_sql = "(SELECT id, ts FROM orders) UNION ALL (SELECT id, ts FROM events) ORDER BY ts DESC, id DESC LIMIT 10";
    let stmt = parse_one(ordered_sql).unwrap();
    let res = crate::interrupt::with_budget(200, 200, || s.execute_stmt(&stmt, &[]))
        .expect("bounded ordered UNION ALL should stay well under 200-row scan budget");
    assert_eq!(res.rows.len(), 10);

    let unordered_sql =
        "(SELECT id, ts FROM orders) UNION ALL (SELECT id, ts FROM events) LIMIT 10";
    let stmt = parse_one(unordered_sql).unwrap();
    let res = crate::interrupt::with_budget(100, 100, || s.execute_stmt(&stmt, &[]))
        .expect("bounded unordered UNION ALL should stay well under 100-row scan budget");
    assert_eq!(res.rows.len(), 10);
}

/// Outer `SELECT * FROM (a UNION ALL b)`, views, and CTEs with `WHERE` + `ORDER BY` + `LIMIT`.
#[test]
fn union_all_in_subquery_view_and_cte() {
    let mut s = session();
    setup_feed_tables(&mut s);
    s.execute_sql(
        "CREATE VIEW feed AS
            SELECT id, account_id, ts, note FROM orders
            UNION ALL
            SELECT id, account_id, ts, note FROM events;
         CREATE VIEW feed_sorted AS
            SELECT id, account_id, ts, note FROM orders
            UNION ALL
            SELECT id, account_id, ts, note FROM events
            ORDER BY ts DESC, id DESC;",
    )
    .unwrap();

    for sql in [
        "SELECT * FROM (SELECT id, account_id, ts FROM orders UNION ALL SELECT id, account_id, ts FROM events) AS u LIMIT 15",
        "SELECT * FROM (SELECT id, account_id, ts FROM orders UNION ALL SELECT id, account_id, ts FROM events) AS u ORDER BY ts DESC, id DESC LIMIT 15 OFFSET 3",
        "SELECT * FROM (SELECT id, account_id, ts FROM orders UNION ALL SELECT id, account_id, ts FROM events) AS u WHERE account_id = 3 ORDER BY ts DESC, id DESC LIMIT 15",
        "SELECT * FROM (SELECT id, account_id, ts FROM orders UNION ALL SELECT id, account_id, ts FROM events) AS u(fid, facct, fts) WHERE u.facct = 2 ORDER BY u.fts DESC, u.fid DESC LIMIT 10",
        "SELECT * FROM feed LIMIT 10",
        "SELECT * FROM feed ORDER BY ts DESC, id DESC LIMIT 15 OFFSET 4",
        "SELECT * FROM feed WHERE account_id = 1 ORDER BY ts DESC, id DESC LIMIT 15",
        "SELECT id, ts FROM feed WHERE account_id = 4 ORDER BY ts DESC, id DESC LIMIT 12",
        "SELECT * FROM feed_sorted LIMIT 10",
        "SELECT * FROM feed_sorted WHERE account_id = 2 LIMIT 10",
        "WITH f AS (SELECT id, account_id, ts FROM orders UNION ALL SELECT id, account_id, ts FROM events) SELECT * FROM f WHERE account_id = 5 ORDER BY ts DESC, id DESC LIMIT 10",
    ] {
        assert_matches_legacy(&mut s, sql, &[], true);
    }

    // Prove view + WHERE + ORDER BY + LIMIT stays within a tight scan budget (fails without fix).
    let stmt =
        parse_one("SELECT * FROM feed WHERE account_id = 1 ORDER BY ts DESC, id DESC LIMIT 10")
            .unwrap();
    let res = crate::interrupt::with_budget(200, 200, || s.execute_stmt(&stmt, &[]))
        .expect("view UNION ALL with WHERE+ORDER BY+LIMIT should stay under 200-row scan budget");
    assert_eq!(res.rows.len(), 10);
}

/// Type coercion across parts, unknown literals, UTF-8, NULLS FIRST/LAST, and lossy widening.
#[test]
fn union_all_types_collation_nulls_and_errors() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE ti4 (id INT PRIMARY KEY, v INT4, s VARCHAR(10));
         CREATE TABLE tnum (id INT PRIMARY KEY, v NUMERIC, s TEXT);
         CREATE TABLE ti8 (id INT PRIMARY KEY, v INT8, y INT);
         CREATE TABLE tf8 (id INT PRIMARY KEY, v FLOAT8, y INT);
         INSERT INTO ti4 VALUES (1, 10, 'ä'), (2, NULL, 'z'), (3, -5, '🚀'), (4, 100, 'a');
         INSERT INTO ti4 SELECT i, i, 'm' || i FROM generate_series(10, 90) i;
         INSERT INTO tnum VALUES (10, 10.5, 'ö'), (11, NULL, 'b'), (12, -5.5, 'α'), (13, 2, 'Z');
         INSERT INTO tnum SELECT i, i + 0.25, 'n' || i FROM generate_series(20, 100) i;
         INSERT INTO ti8 VALUES (1, 9007199254740992, 100), (2, 9007199254740993, 1);
         INSERT INTO ti8 SELECT i, 9007199254740995 + i, i FROM generate_series(10, 90) i;
         INSERT INTO tf8 VALUES (10, 9007199254740994.0, 5);
         INSERT INTO tf8 SELECT i, 9007199254741100.0 + i, i FROM generate_series(20, 100) i;",
    )
    .unwrap();

    for sql in [
        // int4 + numeric -> numeric (even when right branch skipped!)
        "SELECT v FROM ti4 UNION ALL SELECT v FROM tnum LIMIT 2",
        "SELECT id, v FROM ti4 UNION ALL SELECT id, v FROM tnum ORDER BY v ASC, id ASC LIMIT 5",
        "SELECT id, v FROM ti4 UNION ALL SELECT id, v FROM tnum ORDER BY v ASC NULLS FIRST, id ASC LIMIT 5",
        "SELECT id, v FROM ti4 UNION ALL SELECT id, v FROM tnum ORDER BY v DESC NULLS LAST, id ASC LIMIT 5",
        "SELECT id, v FROM ti4 UNION ALL SELECT id, v FROM tnum ORDER BY v DESC NULLS FIRST, id ASC LIMIT 5",
        // varchar + text with UTF-8
        "SELECT id, s FROM ti4 UNION ALL SELECT id, s FROM tnum ORDER BY s ASC, id ASC LIMIT 5",
        "SELECT id, s FROM ti4 UNION ALL SELECT id, s FROM tnum ORDER BY s DESC, id ASC LIMIT 5",
        // Lossy int8 -> float8 widening: 9007199254740992 and 9007199254740993 tie as float8,
        // so secondary key y=1 MUST beat y=100!
        "SELECT v, y FROM ti8 UNION ALL SELECT v, y FROM tf8 ORDER BY v ASC, y ASC LIMIT 1",
        "SELECT v, y FROM ti8 UNION ALL SELECT v, y FROM tf8 ORDER BY v ASC, y ASC LIMIT 2",
        // Wildcard *, shadowed alias, constant leading sort key
        "SELECT * FROM ti4 UNION ALL SELECT * FROM tnum ORDER BY 2 DESC NULLS LAST, 1 ASC LIMIT 4",
        "SELECT 'left' AS kind, id, v FROM ti4 UNION ALL SELECT 'right' AS kind, id, v FROM tnum ORDER BY kind, v DESC NULLS LAST, id ASC LIMIT 4",
        "SELECT '9' AS x FROM ti4 UNION ALL SELECT v AS x FROM ti4 ORDER BY x ASC LIMIT 5",
        "SELECT NULL AS x FROM ti4 UNION ALL SELECT v AS x FROM ti4 LIMIT 2",
    ] {
        assert_matches_legacy(&mut s, sql, &[], true);
    }

    // VALUES and tiny constant queries fall back cleanly and match legacy.
    for sql in [
        "(VALUES ('9'), ('100')) UNION ALL (VALUES (10)) ORDER BY 1 ASC LIMIT 2",
        "SELECT '9' AS x UNION ALL SELECT 10 AS x ORDER BY x ASC LIMIT 1",
        "SELECT NULL AS x UNION ALL SELECT 42 AS x LIMIT 1",
    ] {
        assert_matches_legacy(&mut s, sql, &[], false);
    }

    // Shadowed column name: SELECT b AS a, a AS b
    s.execute_sql(
        "CREATE TABLE sh1 (a INT, b INT);
         CREATE TABLE sh2 (a INT, b INT);
         INSERT INTO sh1 VALUES (1, 100), (2, 50), (3, 200);
         INSERT INTO sh1 SELECT i, i FROM generate_series(10, 80) i;
         INSERT INTO sh2 VALUES (75, 1), (150, 2);
         INSERT INTO sh2 SELECT i, i FROM generate_series(10, 80) i;",
    )
    .unwrap();
    assert_matches_legacy(
        &mut s,
        "SELECT b AS a, a AS b FROM sh1 UNION ALL SELECT a, b FROM sh2 ORDER BY a DESC LIMIT 3",
        &[],
        true,
    );

    // Check output column type when right branch is skipped (LIMIT 1 and LIMIT 0).
    let res = assert_matches_legacy(
        &mut s,
        "SELECT 1::int4 AS x FROM ti4 UNION ALL SELECT 1.5::numeric AS x FROM tnum LIMIT 1",
        &[],
        true,
    );
    assert_eq!(res.columns[0].data_type, DataType::Numeric);
    let res0 = assert_matches_legacy(
        &mut s,
        "SELECT 1::int4 AS x FROM ti4 UNION ALL SELECT 1.5::numeric AS x FROM tnum LIMIT 0",
        &[],
        false,
    );
    assert_eq!(res0.columns[0].data_type, DataType::Numeric);
    assert!(res0.rows.is_empty());

    // Errors still reported even with LIMIT 0 / LIMIT 1.
    assert_both_err(
        &mut s,
        "SELECT 1 UNION ALL SELECT 1, 2 LIMIT 0",
        &[],
        "42601",
    );
    assert_both_err(
        &mut s,
        "SELECT 1 UNION ALL SELECT 1, 2 LIMIT 1",
        &[],
        "42601",
    );
    assert_both_err(
        &mut s,
        "SELECT 1 UNION ALL SELECT '2020-01-01'::date LIMIT 0",
        &[],
        "42804",
    );
    assert_both_err(
        &mut s,
        "SELECT 1 UNION ALL SELECT '2020-01-01'::date LIMIT 1",
        &[],
        "42804",
    );
    assert_both_err(
        &mut s,
        "SELECT 1 UNION ALL SELECT 2 ORDER BY 5 LIMIT 0",
        &[],
        "42P10",
    );
}

/// Inner ORDER BY/LIMIT/OFFSET/DISTINCT/GROUP BY/window, nested set ops, plain UNION, LIMIT params.
#[test]
fn union_nested_plain_and_limit_variants() {
    let mut s = session();
    setup_feed_tables(&mut s);

    for sql in [
        // Inner ORDER BY / LIMIT / OFFSET
        "(SELECT id, ts FROM orders ORDER BY id ASC LIMIT 30) UNION ALL (SELECT id, ts FROM events ORDER BY id ASC LIMIT 30) LIMIT 10 OFFSET 5",
        "(SELECT id, ts FROM orders ORDER BY id ASC LIMIT 30) UNION ALL (SELECT id, ts FROM events ORDER BY id ASC LIMIT 30) ORDER BY ts DESC, id DESC LIMIT 10",
        // Inner DISTINCT / GROUP BY / window
        "(SELECT DISTINCT account_id FROM orders) UNION ALL (SELECT DISTINCT account_id FROM events) ORDER BY account_id DESC LIMIT 4",
        "(SELECT account_id, count(*) AS c FROM orders GROUP BY account_id) UNION ALL (SELECT account_id, count(*) AS c FROM events GROUP BY account_id) ORDER BY c DESC, account_id ASC LIMIT 5",
        "(SELECT id, row_number() OVER (ORDER BY ts DESC) AS rn FROM orders) UNION ALL (SELECT id, row_number() OVER (ORDER BY ts DESC) AS rn FROM events) ORDER BY rn ASC, id ASC LIMIT 6",
        // 3-way UNION ALL
        "(SELECT id, ts FROM orders WHERE id <= 20) UNION ALL (SELECT id, ts FROM events WHERE id <= 20) UNION ALL (SELECT id + 1000, ts FROM orders WHERE id > 490) ORDER BY ts DESC, id DESC LIMIT 12 OFFSET 2",
        // Mixed EXCEPT / INTERSECT
        "(SELECT id FROM orders WHERE id <= 20 EXCEPT SELECT id FROM events WHERE id <= 10) UNION ALL (SELECT id FROM events WHERE id <= 5) ORDER BY 1 DESC LIMIT 8",
        "(SELECT id FROM orders WHERE id <= 20 UNION ALL SELECT id FROM events WHERE id <= 20) EXCEPT SELECT id FROM orders WHERE id <= 15 ORDER BY 1 ASC LIMIT 5",
        // Plain UNION (distinct)
        "(SELECT id, ts FROM orders WHERE id <= 30) UNION (SELECT id, ts FROM orders WHERE id BETWEEN 20 AND 50) ORDER BY ts DESC, id DESC LIMIT 15 OFFSET 3",
        "(SELECT account_id FROM orders) UNION (SELECT account_id FROM events) ORDER BY account_id DESC LIMIT 3",
        "(SELECT account_id FROM orders) UNION (SELECT account_id FROM events) LIMIT 3",
        // LIMIT ALL / LIMIT NULL / FETCH FIRST
        "(SELECT id, ts FROM orders WHERE id <= 10) UNION ALL (SELECT id, ts FROM events WHERE id <= 10) ORDER BY ts DESC LIMIT ALL",
        "(SELECT id, ts FROM orders WHERE id <= 10) UNION ALL (SELECT id, ts FROM events WHERE id <= 10) ORDER BY ts DESC LIMIT NULL",
        "(SELECT id, ts FROM orders) UNION ALL (SELECT id, ts FROM events) ORDER BY ts DESC, id DESC FETCH FIRST 7 ROWS ONLY",
    ] {
        assert_matches_legacy(&mut s, sql, &[], false);
    }

    // Parameterized LIMIT $1 OFFSET $2: positive, 0, NULL, negative
    let param_sql = "(SELECT id, ts FROM orders) UNION ALL (SELECT id, ts FROM events) ORDER BY ts DESC, id DESC LIMIT $1 OFFSET $2";
    assert_matches_legacy(
        &mut s,
        param_sql,
        &[Value::Int64(10), Value::Int64(2)],
        true,
    );
    assert_matches_legacy(
        &mut s,
        param_sql,
        &[Value::Int64(0), Value::Int64(0)],
        false,
    );
    assert_matches_legacy(&mut s, param_sql, &[Value::Null, Value::Int64(990)], false);
    assert_both_err(
        &mut s,
        param_sql,
        &[Value::Int64(-1), Value::Int64(0)],
        "2201W",
    );
    assert_both_err(
        &mut s,
        param_sql,
        &[Value::Int64(5), Value::Int64(-1)],
        "2201X",
    );
}

/// Volatile functions: unordered stops early; ordered does not evaluate volatile sort keys twice.
#[test]
fn union_all_volatile_functions() {
    let mut s = session();
    s.execute_sql(
        "CREATE SEQUENCE seq1;
         CREATE SEQUENCE seq2;
         CREATE TABLE t1 (id INT PRIMARY KEY);
         CREATE TABLE t2 (id INT PRIMARY KEY);
         INSERT INTO t1 SELECT i FROM generate_series(1, 50) i;
         INSERT INTO t2 SELECT i FROM generate_series(1, 50) i;",
    )
    .unwrap();

    // Unordered LIMIT 3 calls nextval only 3 times (stops early).
    let res = s
        .execute_sql(
            "SELECT nextval('seq1') FROM t1 UNION ALL SELECT nextval('seq1') FROM t2 LIMIT 3",
        )
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(res.rows.len(), 3);
    let cur = s.execute_sql("SELECT lastval()").unwrap().pop().unwrap();
    assert_eq!(cur.rows[0][0], Value::Int64(3));

    // Ordered by volatile expression: must call nextval once per row (100 total), never twice!
    let res = s
        .execute_sql(
            "SELECT nextval('seq2') AS v FROM t1 UNION ALL SELECT nextval('seq2') AS v FROM t2 ORDER BY v DESC LIMIT 3",
        )
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        res.rows,
        vec![
            vec![Value::Int64(100)],
            vec![Value::Int64(99)],
            vec![Value::Int64(98)],
        ]
    );
    let cur = s.execute_sql("SELECT lastval()").unwrap().pop().unwrap();
    assert_eq!(cur.rows[0][0], Value::Int64(100));
}

/// Trap 1: Enum columns are stored as text, so ORDER BY an enum column across both parts MUST use
/// enum definition order, never alphabetical text order!
#[test]
fn union_all_order_by_enum_uses_enum_order() {
    let mut s = session();
    s.execute_sql(
        "CREATE TYPE prio AS ENUM ('urgent', 'high', 'medium', 'low');
         CREATE TABLE t1 (id INT PRIMARY KEY, p prio);
         CREATE TABLE t2 (id INT PRIMARY KEY, p prio);
         CREATE INDEX idx_t1_p ON t1 (p);
         CREATE INDEX idx_t2_p ON t2 (p);
         INSERT INTO t1 VALUES (1, 'low'), (2, 'urgent'), (3, 'medium');
         INSERT INTO t2 VALUES (4, 'high'), (5, 'low'), (6, 'urgent');",
    )
    .unwrap();

    for sql in [
        "SELECT id, p FROM t1 UNION ALL SELECT id, p FROM t2 ORDER BY p ASC, id ASC LIMIT 4",
        "SELECT id, p FROM t1 UNION ALL SELECT id, p FROM t2 ORDER BY p DESC, id ASC LIMIT 4",
        "SELECT * FROM (SELECT id, p FROM t1 UNION ALL SELECT id, p FROM t2) AS u ORDER BY u.p ASC, u.id ASC LIMIT 4",
    ] {
        let res = assert_matches_legacy(&mut s, sql, &[], false);
        assert_eq!(res.rows.len(), 4);
    }

    // Explicitly check enum order ('urgent' < 'high' < 'medium' < 'low'), NOT alphabetical.
    let res = s
        .execute_sql(
            "SELECT id, p FROM t1 UNION ALL SELECT id, p FROM t2 ORDER BY p ASC, id ASC LIMIT 4",
        )
        .unwrap()
        .pop()
        .unwrap();
    let got: Vec<(i32, String)> = res
        .rows
        .iter()
        .map(|r| (r[0].as_i64().unwrap().unwrap() as i32, r[1].to_pg_text()))
        .collect();
    assert_eq!(
        got,
        vec![
            (2, "urgent".into()),
            (6, "urgent".into()),
            (4, "high".into()),
            (3, "medium".into()),
        ]
    );
}

/// Trap 2 & Same-tx: RLS (including `as_of_commit`) and uncommitted transaction writes.
#[test]
fn union_all_rls_as_of_commit_and_same_tx() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE a (id INT PRIMARY KEY, tenant INT NOT NULL, ts INT NOT NULL);
         CREATE TABLE b (id INT PRIMARY KEY, tenant INT NOT NULL, ts INT NOT NULL);
         CREATE INDEX idx_a_ts ON a (ts DESC, id DESC);
         CREATE INDEX idx_b_ts ON b (ts DESC, id DESC);
         INSERT INTO a SELECT i, i % 2, i * 10 FROM generate_series(1, 100) i;
         INSERT INTO b SELECT i, i % 2, i * 10 + 5 FROM generate_series(1, 100) i;",
    )
    .unwrap();
    let commit_before_rls = s.store.branch_head(&s.branch).unwrap();

    // Tighten RLS AFTER commit_before_rls so `as_of_commit` must still enforce today's policy!
    s.execute_sql(
        "ALTER TABLE a ENABLE ROW LEVEL SECURITY;
         ALTER TABLE b ENABLE ROW LEVEL SECURITY;
         CREATE POLICY pa ON a FOR SELECT TO reader USING (tenant = 1);
         CREATE POLICY pb ON b FOR SELECT TO reader USING (tenant = 1);
         SET ROLE reader;",
    )
    .unwrap();

    for sql in [
        "SELECT id, tenant, ts FROM a UNION ALL SELECT id, tenant, ts FROM b LIMIT 10",
        "SELECT id, tenant, ts FROM a UNION ALL SELECT id, tenant, ts FROM b ORDER BY ts DESC, id DESC LIMIT 10",
        "SELECT * FROM (SELECT id, tenant, ts FROM a UNION ALL SELECT id, tenant, ts FROM b) u ORDER BY u.ts DESC, u.id DESC LIMIT 10",
    ] {
        let res = assert_matches_legacy(&mut s, sql, &[], true);
        assert!(res.rows.iter().all(|r| r[1] == Value::Int64(1)));
    }

    // Pin `kvist.as_of_commit` to commit before RLS was enabled: today's policy must still apply!
    s.execute_sql(&format!(
        "SET kvist.as_of_commit = '{}'",
        commit_before_rls.0
    ))
    .unwrap();
    for sql in [
        "SELECT id, tenant, ts FROM a UNION ALL SELECT id, tenant, ts FROM b LIMIT 10",
        "SELECT id, tenant, ts FROM a UNION ALL SELECT id, tenant, ts FROM b ORDER BY ts DESC, id DESC LIMIT 10",
    ] {
        let res = assert_matches_legacy(&mut s, sql, &[], true);
        assert!(res.rows.iter().all(|r| r[1] == Value::Int64(1)));
    }
    s.execute_sql("RESET kvist.as_of_commit; RESET ROLE;")
        .unwrap();

    // Same-transaction uncommitted rows (insert, update, delete)
    s.execute_sql("BEGIN").unwrap();
    s.execute_sql("INSERT INTO a VALUES (999, 1, 999999)")
        .unwrap();
    s.execute_sql("DELETE FROM b WHERE id = 50").unwrap();
    s.execute_sql("UPDATE a SET ts = 999998 WHERE id = 1")
        .unwrap();
    let res = assert_matches_legacy(
        &mut s,
        "SELECT id, ts FROM a UNION ALL SELECT id, ts FROM b ORDER BY ts DESC, id DESC LIMIT 5",
        &[],
        true,
    );
    assert_eq!(res.rows[0], vec![Value::Int64(999), Value::Int64(999999)]);
    assert_eq!(res.rows[1], vec![Value::Int64(1), Value::Int64(999998)]);
    s.execute_sql("ROLLBACK").unwrap();
}

/// Trap 3 & Trap 5: `NeedsOffload` propagates unchanged, and memory tracker returns to 0.
#[test]
fn union_all_needs_offload_and_memory_release() {
    let mut s = session();
    setup_feed_tables(&mut s);

    // Memory tracking: tracker returns to 0 after success and after error.
    let global = Arc::new(GlobalMemoryBudget::new(64 * 1024 * 1024));
    for sql in [
        "(SELECT id, ts, note FROM orders) UNION ALL (SELECT id, ts, note FROM events) LIMIT 20",
        "(SELECT id, ts, note FROM orders) UNION ALL (SELECT id, ts, note FROM events) ORDER BY ts DESC, id DESC LIMIT 20",
        "(SELECT id, ts, note FROM orders) UNION (SELECT id, ts, note FROM events) ORDER BY ts DESC, id DESC LIMIT 20",
    ] {
        let q = QueryMemoryBudget::new(
            BranchTier::Standard,
            32 * 1024 * 1024,
            Some(Arc::clone(&global)),
            None,
        );
        let _guard = enter_query(q);
        s.execute_sql(sql).unwrap();
    }
    assert_eq!(global.used_bytes(), 0);

    // NeedsOffload: when inline guard triggers offload during UNION ALL, NeedsOffload propagates.
    {
        let _inline = kvist_store::enter_inline_guard();
        kvist_store::mark_offload_triggered();
        let stmt = parse_one(
            "(SELECT id, ts FROM orders) UNION ALL (SELECT id, ts FROM events) ORDER BY ts DESC LIMIT 5",
        )
        .unwrap();
        let err = s
            .execute_stmt(&stmt, &[])
            .expect_err("expected NeedsOffload");
        assert!(err.is_needs_offload(), "got {err}");
    }
}

/// Regression tests for review findings 1-5:
/// DISTINCT ON in nested Query, untyped params, startup/plan errors in skipped branches & LIMIT 0,
/// SERIALIZABLE read tracking, and bailouts on tiny tables / 120 branches / large cap.
#[test]
fn union_limit_review_findings_regressions() {
    let io = || Arc::new(SimIo::new());
    let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default())
        .unwrap();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "SET statement_timeout = '10s';
         CREATE TABLE t1 (a INT, b INT);
         CREATE TABLE t2 (a INT, b INT);
         CREATE TABLE t3 (id INT PRIMARY KEY);
         CREATE TABLE tiny1 (a INT, b INT);
         CREATE TABLE tiny2 (a INT, b INT);
         INSERT INTO t1 SELECT (i % 10) + 1, i * 3 FROM generate_series(1, 120) i;
         INSERT INTO t2 SELECT (i % 10) + 1, i * 3 + 1 FROM generate_series(1, 120) i;
         INSERT INTO tiny1 SELECT i, i * 2 FROM generate_series(1, 10) i;
         INSERT INTO tiny2 SELECT i, i * 2 + 1 FROM generate_series(1, 10) i;
         CREATE MATERIALIZED VIEW mv_unpop AS SELECT a, b FROM t1 WITH NO DATA;
         CREATE VIEW v_over_mv AS SELECT a, b FROM mv_unpop;",
    )
    .unwrap();

    // Finding 1: DISTINCT ON inside parenthesized Query (with CTE and doubly nested) must not 42P10.
    for sql in [
        "(WITH _w AS (SELECT 1) SELECT DISTINCT ON (a) a, b FROM t1 ORDER BY a, b DESC) UNION ALL SELECT a, b FROM t2 ORDER BY b DESC LIMIT 2",
        "(WITH _w AS (SELECT 1) SELECT DISTINCT ON (a) a, b FROM t1) UNION ALL SELECT a, b FROM t2 ORDER BY b DESC LIMIT 2",
        "((SELECT DISTINCT ON (a) a, b FROM t1)) UNION ALL SELECT a, b FROM t2 ORDER BY b DESC, a ASC LIMIT 3",
    ] {
        assert_matches_legacy(&mut s, sql, &[], false);
    }

    // Finding 2: Untyped parameters in projections must fall back so runtime types govern order/casts.
    let res = assert_matches_legacy(
        &mut s,
        "SELECT $1 UNION ALL SELECT $2 ORDER BY 1 LIMIT 2",
        &[Value::Int64(100), Value::Int64(20)],
        false,
    );
    assert_eq!(
        res.rows,
        vec![vec![Value::Int64(20)], vec![Value::Int64(100)]]
    );

    let half = crate::numeric::PgNumeric::parse("1.5").unwrap();
    let res = assert_matches_legacy(
        &mut s,
        "SELECT $1 UNION ALL SELECT 10 LIMIT 1",
        &[Value::Numeric(half.clone())],
        false,
    );
    assert_eq!(res.rows, vec![vec![Value::Numeric(half.clone())]]);

    // Same untyped parameter cases over >100-row tables (must still bail out cleanly).
    let res = assert_matches_legacy(
        &mut s,
        "SELECT $1 FROM t1 UNION ALL SELECT $2 FROM t2 ORDER BY 1 LIMIT 2",
        &[Value::Int64(100), Value::Int64(20)],
        false,
    );
    assert_eq!(
        res.rows,
        vec![vec![Value::Int64(20)], vec![Value::Int64(20)]]
    );
    let res = assert_matches_legacy(
        &mut s,
        "SELECT $1 FROM t1 UNION ALL SELECT a FROM t2 LIMIT 1",
        &[Value::Numeric(half.clone())],
        false,
    );
    assert_eq!(res.rows, vec![vec![Value::Numeric(half)]]);

    // Finding 3: Skipped branches and LIMIT 0 must still surface PG startup/plan/set-op errors.
    for (sql, code) in [
        (
            "SELECT a, b FROM t1 UNION ALL SELECT a, b FROM mv_unpop LIMIT 1",
            "55000",
        ),
        (
            "SELECT a, b FROM t1 UNION ALL SELECT a, b FROM mv_unpop LIMIT 0",
            "55000",
        ),
        (
            "SELECT a, b FROM t1 UNION ALL SELECT a, b FROM v_over_mv LIMIT 1",
            "55000",
        ),
        (
            "SELECT a FROM t1 UNION ALL SELECT 'abc'::int FROM t2 LIMIT 1",
            "22P02",
        ),
        (
            "SELECT a FROM t1 UNION ALL SELECT 'abc'::int FROM t2 LIMIT 0",
            "22P02",
        ),
        (
            "SELECT a FROM t1 UNION ALL (SELECT a FROM t2 EXCEPT SELECT a, b FROM t2) LIMIT 1",
            "42601",
        ),
        (
            "SELECT a FROM t1 UNION ALL (SELECT a FROM t2 INTERSECT SELECT '2020-01-01'::date FROM t2) LIMIT 1",
            "42804",
        ),
        (
            "SELECT a FROM t1 UNION ALL (VALUES (1), (1, 2)) LIMIT 1",
            "42601",
        ),
    ] {
        assert_both_err(&mut s, sql, &[], code);
    }

    // Finding 4: SERIALIZABLE read tracking must not skip branch 2 (SSI conflict must fire).
    let mut s1 = Session::new(store.clone(), "main");
    let mut s2 = Session::new(store.clone(), "main");
    s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    UNION_LIMIT_HITS.set(0);
    let r = s1
        .execute_sql("SELECT a FROM t1 UNION ALL SELECT a FROM t2 LIMIT 1")
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(r.rows.len(), 1);
    assert_eq!(
        UNION_LIMIT_HITS.get(),
        0,
        "SERIALIZABLE must bail out of bounded UNION"
    );
    s1.execute_sql("INSERT INTO t3 VALUES (1)").unwrap();

    s2.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    s2.execute_sql("SELECT id FROM t3").unwrap();
    s2.execute_sql("INSERT INTO t2 VALUES (999, 999)").unwrap();
    s2.execute_sql("COMMIT").unwrap();

    let commit_err = s1
        .execute_sql("COMMIT")
        .expect_err("SERIALIZABLE conflict on second UNION branch must fail");
    assert_eq!(commit_err.sqlstate(), "40001", "got {commit_err}");

    // Finding 5: Tiny tables, 120 branches, and cap > estimated rows bail out cleanly.
    let (_, _, hits_tiny) = run_fast_and_legacy(
        &mut s,
        "SELECT a, b FROM tiny1 UNION ALL SELECT a, b FROM tiny2 ORDER BY b DESC, a ASC LIMIT 5",
        &[],
    );
    assert_eq!(hits_tiny, 0, "tiny tables should skip ordered pushdown");

    let many_sql = (0..120)
        .map(|i| format!("SELECT a, b + {i} AS b FROM tiny1"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ")
        + " ORDER BY b DESC, a ASC LIMIT 10";
    let (fast, legacy, hits_many) = run_fast_and_legacy(&mut s, &many_sql, &[]);
    assert_eq!(fast.unwrap().rows, legacy.unwrap().rows);
    assert_eq!(
        hits_many, 0,
        "120 tiny branches should skip ordered pushdown"
    );

    let (fast, legacy, hits_big_cap) = run_fast_and_legacy(
        &mut s,
        "SELECT a, b FROM t1 UNION ALL SELECT a, b FROM t2 ORDER BY b DESC, a ASC LIMIT 50000",
        &[],
    );
    assert_eq!(fast.unwrap().rows, legacy.unwrap().rows);
    assert_eq!(
        hits_big_cap, 0,
        "cap exceeding estimated rows should skip ordered pushdown"
    );
}

/// Deterministic randomized differential check of bounded UNION [ALL] vs legacy execution,
/// covering untyped params, DISTINCT ON in nested queries, SERIALIZABLE, NULLS, casts, and views.
#[test]
fn union_limit_random_differential() {
    let mut s = session();
    s.execute_sql(
        "SET statement_timeout = '10s';
         CREATE TABLE ra (id INT PRIMARY KEY, k INT, v INT, num NUMERIC, txt TEXT);
         CREATE TABLE rb (id INT PRIMARY KEY, k INT, v INT, num NUMERIC, txt VARCHAR(16));
         CREATE INDEX idx_ra_v ON ra (v DESC, id DESC);
         CREATE INDEX idx_rb_v ON rb (v DESC, id DESC);
         INSERT INTO ra SELECT i, i % 7, CASE WHEN i % 11 = 0 THEN NULL ELSE (i * 13) % 200 END, i + 0.5, 'a-' || (i % 19) FROM generate_series(1, 110) i;
         INSERT INTO rb SELECT i, i % 7, CASE WHEN i % 9 = 0 THEN NULL ELSE (i * 17) % 200 END, i + 0.25, 'b-' || (i % 19) FROM generate_series(1, 110) i;
         CREATE VIEW rv AS SELECT id, k, v FROM ra UNION ALL SELECT id, k, v FROM rb;",
    )
    .unwrap();

    let mut seed: u64 = 0x51A7_1047_4474_0001;
    let mut next = || -> usize {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed as usize
    };

    for i in 0..120 {
        let serializable = i % 15 == 0;
        if serializable {
            s.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
        }
        let kind = next() % 6;
        let lim = [0usize, 1, 2, 5, 15, 250][next() % 6];
        let off = [0usize, 0, 1, 4][next() % 4];
        let dir = if next() % 2 == 0 { "ASC" } else { "DESC" };
        let nulls = ["", " NULLS FIRST", " NULLS LAST"][next() % 3];
        let op = if next() % 4 == 0 {
            "UNION"
        } else {
            "UNION ALL"
        };
        let tail = format!("ORDER BY 2 {dir}{nulls}, 1 ASC LIMIT {lim} OFFSET {off}");

        match kind {
            0 => {
                // Plain two-table UNION [ALL] with type widening
                let col_a = ["v", "num", "txt"][next() % 3];
                let col_b = match col_a {
                    "v" => ["v", "num"][next() % 2],
                    "num" => ["v", "num"][next() % 2],
                    _ => "txt",
                };
                let sql =
                    format!("SELECT id, {col_a} FROM ra {op} SELECT id, {col_b} FROM rb {tail}");
                assert_matches_legacy(&mut s, &sql, &[], false);
            }
            1 => {
                // Nested Query with DISTINCT ON + CTE
                let sql = format!(
                    "(WITH _c AS (SELECT 1) SELECT DISTINCT ON (k) id, v FROM ra ORDER BY k, id) {op} (SELECT id, v FROM rb) {tail}"
                );
                assert_matches_legacy(&mut s, &sql, &[], false);
            }
            2 => {
                // Untyped parameters in projection
                let p1 = Value::Int64((next() % 200) as i64);
                let p2 = Value::Int64((next() % 200) as i64);
                let sql =
                    format!("SELECT id, $1 AS x FROM ra {op} SELECT id, $2 AS x FROM rb {tail}");
                assert_matches_legacy(&mut s, &sql, &[p1, p2], false);
            }
            3 => {
                // View with optional WHERE
                let wh = if next() % 2 == 0 {
                    format!("WHERE k = {}", next() % 7)
                } else {
                    String::new()
                };
                let sql = format!("SELECT id, v FROM rv {wh} {tail}");
                assert_matches_legacy(&mut s, &sql, &[], false);
            }
            4 => {
                // Unordered LIMIT (compare row count & column types; order is unspecified)
                let sql = format!(
                    "SELECT id, v FROM ra {op} SELECT id, num FROM rb LIMIT {lim} OFFSET {off}"
                );
                let (fast, legacy, _) = run_fast_and_legacy(&mut s, &sql, &[]);
                let fast = fast.unwrap();
                let legacy = legacy.unwrap();
                assert_eq!(fast.columns.len(), legacy.columns.len());
                for (fc, lc) in fast.columns.iter().zip(&legacy.columns) {
                    assert_eq!(fc.data_type, lc.data_type);
                }
                assert_eq!(fast.rows.len(), legacy.rows.len());
            }
            _ => {
                // Subquery wrapper
                let sql = format!(
                    "SELECT id, v FROM (SELECT id, v FROM ra {op} SELECT id, v FROM rb) sub {tail}"
                );
                assert_matches_legacy(&mut s, &sql, &[], false);
            }
        }

        if serializable {
            s.execute_sql("ROLLBACK").unwrap();
        }
    }
}
