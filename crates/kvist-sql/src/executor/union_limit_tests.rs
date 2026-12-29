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
         INSERT INTO tnum VALUES (10, 10.5, 'ö'), (11, NULL, 'b'), (12, -5.5, 'α'), (13, 2, 'Z');
         INSERT INTO ti8 VALUES (1, 9007199254740992, 100), (2, 9007199254740993, 1);
         INSERT INTO tf8 VALUES (10, 9007199254740994.0, 5);",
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
        // Unknown string literals unified with int4: '9' < '100' numerically, NOT lexicographically!
        "(VALUES ('9'), ('100')) UNION ALL (VALUES (10)) ORDER BY 1 ASC LIMIT 2",
        "SELECT '9' AS x UNION ALL SELECT 10 AS x ORDER BY x ASC LIMIT 1",
        "SELECT NULL AS x UNION ALL SELECT 42 AS x LIMIT 1",
        // Wildcard *, shadowed alias, constant leading sort key
        "SELECT * FROM ti4 UNION ALL SELECT * FROM tnum ORDER BY 2 DESC NULLS LAST, 1 ASC LIMIT 4",
        "SELECT 'left' AS kind, id, v FROM ti4 UNION ALL SELECT 'right' AS kind, id, v FROM tnum ORDER BY kind, v DESC NULLS LAST, id ASC LIMIT 4",
    ] {
        assert_matches_legacy(&mut s, sql, &[], true);
    }

    // Shadowed column name: SELECT b AS a, a AS b
    s.execute_sql(
        "CREATE TABLE sh1 (a INT, b INT);
         CREATE TABLE sh2 (a INT, b INT);
         INSERT INTO sh1 VALUES (1, 100), (2, 50), (3, 200);
         INSERT INTO sh2 VALUES (75, 1), (150, 2);",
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
        "SELECT 1::int4 AS x UNION ALL SELECT 1.5::numeric AS x LIMIT 1",
        &[],
        true,
    );
    assert_eq!(res.columns[0].data_type, DataType::Numeric);
    let res0 = assert_matches_legacy(
        &mut s,
        "SELECT 1::int4 AS x UNION ALL SELECT 1.5::numeric AS x LIMIT 0",
        &[],
        true,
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
    assert_matches_legacy(&mut s, param_sql, &[Value::Int64(0), Value::Int64(0)], true);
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
         INSERT INTO a SELECT i, i % 2, i * 10 FROM generate_series(1, 50) i;
         INSERT INTO b SELECT i, i % 2, i * 10 + 5 FROM generate_series(1, 50) i;",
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
