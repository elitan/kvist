//! Correctness, edge-case, EXPLAIN, and scan-reduction tests for `RIGHT JOIN` -> `LEFT JOIN`
//! normalization.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

use super::right_joins::RIGHT_JOIN_NORMALIZED;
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

fn run_both(
    s: &mut Session,
    sql: &str,
    params: &[Value],
) -> (SqlResult<QueryResult>, SqlResult<QueryResult>, usize) {
    let stmt = parse_one(sql).unwrap_or_else(|e| panic!("parse failed for `{sql}`: {e}"));
    RIGHT_JOIN_NORMALIZED.set(0);
    s.as_written.set(false);
    let fast = s.execute_stmt(&stmt, params);
    let hits = RIGHT_JOIN_NORMALIZED.get();

    s.as_written.set(true);
    let orig = s.execute_stmt(&stmt, params);
    s.as_written.set(false);
    (fast, orig, hits)
}

fn assert_matches_as_written(
    s: &mut Session,
    sql: &str,
    params: &[Value],
    expect_normalized: bool,
) -> QueryResult {
    let stmt = parse_one(sql).unwrap_or_else(|e| panic!("parse failed for `{sql}`: {e}"));
    RIGHT_JOIN_NORMALIZED.set(0);
    s.as_written.set(false);
    let fast = s
        .execute_stmt(&stmt, params)
        .unwrap_or_else(|e| panic!("normalized failed for `{sql}`: {e}"));
    let hits = RIGHT_JOIN_NORMALIZED.get();

    s.as_written.set(true);
    let orig = s
        .execute_stmt(&stmt, params)
        .unwrap_or_else(|e| panic!("as_written failed for `{sql}`: {e}"));
    s.as_written.set(false);

    assert_eq!(
        fast.columns
            .iter()
            .map(|c| (&c.name, &c.data_type))
            .collect::<Vec<_>>(),
        orig.columns
            .iter()
            .map(|c| (&c.name, &c.data_type))
            .collect::<Vec<_>>(),
        "columns mismatch for `{sql}`"
    );
    assert_eq!(fast.rows, orig.rows, "rows mismatch for `{sql}`");
    if expect_normalized {
        assert!(hits > 0, "expected RIGHT JOIN normalization for `{sql}`");
    }
    fast
}

fn setup_pk_tables(s: &mut Session) {
    s.execute_sql(
        "CREATE TABLE accounts (id INT PRIMARY KEY, name TEXT);
         CREATE TABLE users (id INT PRIMARY KEY, account_id INT NOT NULL, email TEXT);
         CREATE INDEX idx_users_acct ON users (account_id);
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT NOT NULL, total INT NOT NULL);
         CREATE INDEX idx_orders_user ON orders (user_id);
         INSERT INTO accounts SELECT i, 'acct-' || i FROM generate_series(1, 50) i;
         INSERT INTO users SELECT i, (i % 50) + 1, 'u' || i || '@x.test' FROM generate_series(1, 500) i;
         INSERT INTO orders SELECT i, (i % 450) + 1, i * 10 FROM generate_series(1, 1000) i;",
    )
    .unwrap();
}

/// Proves PK lookup works on `orders RIGHT JOIN users WHERE users.id = $1` AND on `FULL JOIN`
/// with a right-side filter, and stays within a tight scan budget (fails without the change).
#[test]
fn right_join_and_filtered_full_join_use_pk_lookup() {
    let mut s = session();
    setup_pk_tables(&mut s);

    // 1. RIGHT JOIN with PK filter (matched user, unmatched user 499, missing user 9999, NULL)
    let sql = "SELECT o.id, o.total, u.id AS uid, u.email
               FROM orders o RIGHT JOIN users u ON o.user_id = u.id
               WHERE u.id = $1
               ORDER BY o.id";
    for param in [
        Value::Int64(42),
        Value::Int64(499),
        Value::Int64(9999),
        Value::Null,
    ] {
        assert_matches_as_written(&mut s, sql, std::slice::from_ref(&param), true);
    }

    // Must stay far below full-scan cost (1500 total rows across orders+users).
    let stmt = parse_one(sql).unwrap();
    let res = crate::interrupt::with_budget(50, 50, || s.execute_stmt(&stmt, &[Value::Int64(42)]))
        .expect("RIGHT JOIN PK lookup should read only ~few rows, not 1500");
    assert!(!res.rows.is_empty());

    // Unmatched user (id=499 has no orders): still returns 1 row with NULLs on left.
    let res_unmatched =
        crate::interrupt::with_budget(50, 50, || s.execute_stmt(&stmt, &[Value::Int64(499)]))
            .expect("RIGHT JOIN PK lookup for unmatched user should stay under budget");
    assert_eq!(res_unmatched.rows.len(), 1);
    assert_eq!(res_unmatched.rows[0][0], Value::Null);
    assert_eq!(res_unmatched.rows[0][2], Value::Int64(499));

    // EXPLAIN makes sense: shows Left join and PkLookup on users.
    let explain = s
        .execute_sql(
            "EXPLAIN SELECT o.id, u.email FROM orders o RIGHT JOIN users u ON o.user_id = u.id WHERE u.id = 42",
        )
        .unwrap()
        .pop()
        .unwrap();
    let plan: String = explain
        .rows
        .iter()
        .map(|r| r[0].to_pg_text())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan.contains("(Left)"),
        "expected Left join in EXPLAIN:\n{plan}"
    );
    assert!(
        plan.contains("PkLookup on users") || plan.contains("Index"),
        "expected indexed lookup on users in EXPLAIN:\n{plan}"
    );

    // 2. FULL JOIN with a right-side filter reduces FULL -> RIGHT -> LEFT and uses PK lookup too!
    let full_sql = "SELECT o.id, o.total, u.id AS uid, u.email
                    FROM orders o FULL JOIN users u ON o.user_id = u.id
                    WHERE u.id = $1
                    ORDER BY o.id";
    for param in [Value::Int64(42), Value::Int64(499), Value::Int64(9999)] {
        assert_matches_as_written(&mut s, full_sql, std::slice::from_ref(&param), true);
    }
    let full_stmt = parse_one(full_sql).unwrap();
    let full_res =
        crate::interrupt::with_budget(50, 50, || s.execute_stmt(&full_stmt, &[Value::Int64(42)]))
            .expect("FULL JOIN with right-side PK filter should stay under 50-row budget");
    assert_eq!(full_res.rows, res.rows);
}

/// `*` column order, `a.*`/`b.*`, `ORDER BY 1`, aliases, self-join, subqueries, and views.
#[test]
fn right_join_star_order_aliases_views_and_subqueries() {
    let mut s = session();
    setup_pk_tables(&mut s);
    s.execute_sql(
        "CREATE VIEW user_orders_r AS
            SELECT o.id AS order_id, o.total, u.id AS user_id, u.email
            FROM orders o RIGHT JOIN users u ON o.user_id = u.id;",
    )
    .unwrap();

    for sql in [
        "SELECT * FROM orders RIGHT JOIN users ON orders.user_id = users.id WHERE users.id IN (10, 499) ORDER BY users.id, orders.id",
        "SELECT *, users.email AS e2 FROM orders RIGHT JOIN users ON orders.user_id = users.id WHERE users.id = 499 ORDER BY 4, 1",
        "SELECT o.*, u.* FROM orders o RIGHT JOIN users u ON o.user_id = u.id WHERE u.id IN (10, 499) ORDER BY u.id, o.id",
        "SELECT * FROM users u1 RIGHT JOIN users u2 ON u1.account_id = u2.id WHERE u2.id = 10 ORDER BY u1.id",
        "SELECT * FROM (SELECT id, user_id FROM orders WHERE total > 500) o RIGHT JOIN users u ON o.user_id = u.id WHERE u.id IN (10, 499) ORDER BY u.id, o.id",
        "SELECT * FROM user_orders_r WHERE user_id IN (10, 499) ORDER BY user_id, order_id",
        "SELECT * FROM orders RIGHT JOIN users ON orders.user_id = users.id WHERE users.id = 499 ORDER BY 4",
    ] {
        assert_matches_as_written(&mut s, sql, &[], true);
    }

    // View lookup with WHERE pushed into RIGHT JOIN stays within scan budget!
    let stmt =
        parse_one("SELECT * FROM user_orders_r WHERE user_id = 42 ORDER BY order_id").unwrap();
    let res = crate::interrupt::with_budget(50, 50, || s.execute_stmt(&stmt, &[]))
        .expect("view with RIGHT JOIN + outer PK filter should stay under 50-row budget");
    assert!(!res.rows.is_empty());
}

/// `USING` and `NATURAL RIGHT JOIN`: merged column comes from right side and `*` order stays exact.
#[test]
fn right_join_using_and_natural() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE tl (id INT PRIMARY KEY, k INT, lval TEXT);
         CREATE TABLE tr (k INT, id INT PRIMARY KEY, rval TEXT);
         CREATE TABLE t_empty (a INT);
         CREATE TABLE t_other (b INT PRIMARY KEY);
         CREATE TABLE t_i8 (id BIGINT PRIMARY KEY, rval TEXT);
         INSERT INTO tl VALUES (1, 10, 'l1'), (2, 20, 'l2'), (3, 99, 'l3');
         INSERT INTO tr VALUES (10, 1, 'r1'), (20, 2, 'r2'), (30, 4, 'r4'), (99, 5, 'r5');
         INSERT INTO t_other VALUES (100), (200);
         INSERT INTO t_i8 VALUES (1, 'big1'), (9, 'big9');",
    )
    .unwrap();

    for sql in [
        // USING (id): merged `id` comes from tr (so id=4, 5 are NOT NULL even though tl.id IS NULL!)
        "SELECT * FROM tl RIGHT JOIN tr USING (id) WHERE id > 0 ORDER BY id",
        "SELECT id, tl.id AS lid, tr.id AS rid, lval, rval FROM tl RIGHT JOIN tr USING (id) WHERE id > 0 ORDER BY id",
        "SELECT id, tl.id AS lid, tr.id AS rid, lval, rval FROM tl RIGHT JOIN tr USING (id) WHERE id = 4",
        "SELECT id, tl.id AS lid, tr.id AS rid, lval, rval FROM tl RIGHT JOIN tr USING (id) WHERE tr.id = 4",
        // NATURAL RIGHT JOIN: common columns (id, k) in tl's order (id first, k second — NOT tr's k, id!)
        "SELECT * FROM tl NATURAL RIGHT JOIN tr WHERE id > 0 ORDER BY id, k",
        "SELECT id, k, tl.id AS lid, tr.id AS rid, lval, rval FROM tl NATURAL RIGHT JOIN tr WHERE id > 0 ORDER BY id, k",
        // NATURAL RIGHT JOIN with zero common columns when left table is empty
        "SELECT * FROM t_empty NATURAL RIGHT JOIN t_other WHERE b > 0 ORDER BY b",
    ] {
        assert_matches_as_written(&mut s, sql, &[], true);
    }

    // Unfiltered tiny USING / NATURAL RIGHT JOINs also match as_written (gain guard skips swap).
    for sql in [
        "SELECT * FROM tl RIGHT JOIN tr USING (id) ORDER BY id",
        "SELECT * FROM tl NATURAL RIGHT JOIN tr ORDER BY id, k",
        "SELECT * FROM t_empty NATURAL RIGHT JOIN t_other ORDER BY b",
    ] {
        assert_matches_as_written(&mut s, sql, &[], false);
    }

    // Different types in USING (INT4 vs INT8): must still match as_written exactly (safe fallback).
    assert_matches_as_written(
        &mut s,
        "SELECT * FROM tl RIGHT JOIN t_i8 USING (id) ORDER BY id",
        &[],
        false,
    );
}

/// Whole-row references, join chains (flattened & wrapped), and LATERAL (left untouched).
#[test]
fn right_join_whole_rows_chains_and_lateral() {
    let mut s = session();
    setup_pk_tables(&mut s);

    // Whole-row references: unmatched left table `o` must be NULL (not a tuple of NULLs).
    assert_matches_as_written(
        &mut s,
        "SELECT o, u, to_jsonb(o), to_jsonb(u), o IS NULL, u IS NULL
         FROM orders o RIGHT JOIN users u ON o.user_id = u.id
         WHERE u.id IN (10, 499)
         ORDER BY u.id, o.id",
        &[],
        true,
    );

    // Multi-join chains:
    for sql in [
        // RIGHT then LEFT
        "SELECT o.id, u.id, a.name FROM orders o RIGHT JOIN users u ON o.user_id = u.id LEFT JOIN accounts a ON a.id = u.account_id WHERE u.id IN (10, 499) ORDER BY u.id, o.id",
        // RIGHT then INNER
        "SELECT o.id, u.id, a.name FROM orders o RIGHT JOIN users u ON o.user_id = u.id INNER JOIN accounts a ON a.id = u.account_id WHERE u.id IN (10, 499) ORDER BY u.id, o.id",
        // RIGHT then RIGHT (flattens to accounts LEFT JOIN users LEFT JOIN orders!)
        "SELECT * FROM orders o RIGHT JOIN users u ON o.user_id = u.id RIGHT JOIN accounts a ON u.account_id = a.id WHERE a.id = 5 ORDER BY a.id, u.id, o.id",
        // INNER then RIGHT (wraps inner join on right of LEFT JOIN)
        "SELECT * FROM orders o INNER JOIN users u ON o.user_id = u.id RIGHT JOIN accounts a ON u.account_id = a.id WHERE a.id IN (5, 49) ORDER BY a.id, u.id, o.id",
        // LEFT then RIGHT referencing leftmost table (wraps left join on right of LEFT JOIN)
        "SELECT a.id, u.id, o.id FROM accounts a LEFT JOIN users u ON u.account_id = a.id RIGHT JOIN orders o ON o.user_id = u.id WHERE o.id IN (1, 2, 3) ORDER BY o.id, u.id, a.id",
    ] {
        assert_matches_as_written(&mut s, sql, &[], true);
    }

    // 3-way RIGHT JOIN chain flattens to `accounts LEFT JOIN users LEFT JOIN orders` and matches
    // the exact EXPLAIN plan of the handwritten LEFT JOIN chain!
    let chain_r = s
        .execute_sql(
            "EXPLAIN SELECT o.id, u.id, a.id FROM orders o RIGHT JOIN users u ON o.user_id = u.id RIGHT JOIN accounts a ON u.account_id = a.id WHERE a.id = 5",
        )
        .unwrap()
        .pop()
        .unwrap();
    let chain_l = s
        .execute_sql(
            "EXPLAIN SELECT o.id, u.id, a.id FROM accounts a LEFT JOIN users u ON u.account_id = a.id LEFT JOIN orders o ON o.user_id = u.id WHERE a.id = 5",
        )
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(chain_r.rows, chain_l.rows);

    // LATERAL in query: left untouched, exact match with as_written.
    assert_matches_as_written(
        &mut s,
        "SELECT u.id, l.cnt, a.id FROM users u LEFT JOIN LATERAL (SELECT count(*) AS cnt FROM orders o WHERE o.user_id = u.id) l ON true RIGHT JOIN accounts a ON a.id = u.account_id WHERE a.id = 5 ORDER BY u.id",
        &[],
        false,
    );

    // Flattening guard: bare column name in p_ab that also exists on C must NOT be flattened into
    // C's scope (would cause "ambiguous column" or wrong match).
    s.execute_sql(
        "CREATE TABLE f_orders (id INT PRIMARY KEY, customer_id INT);
         CREATE TABLE f_items (id INT PRIMARY KEY, order_id INT, tag INT);
         CREATE TABLE f_customers (id INT PRIMARY KEY, order_id INT, tag INT);
         INSERT INTO f_orders VALUES (1, 10), (2, 20);
         INSERT INTO f_items VALUES (100, 1, 7), (101, 2, 8);
         INSERT INTO f_customers VALUES (10, 999, 7), (20, 1, 9), (30, 2, 7);",
    )
    .unwrap();
    assert_matches_as_written(
        &mut s,
        "SELECT c.id, o.id, i.id
         FROM f_orders o
         LEFT JOIN f_items i ON o.id = order_id
         RIGHT JOIN f_customers c ON c.id = o.customer_id
         ORDER BY c.id, o.id, i.id",
        &[],
        true,
    );

    // Flattening guard: qualified alias in p_ab referencing an outer correlated table whose alias
    // matches C must NOT be captured by inner C after flattening.
    assert_matches_as_written(
        &mut s,
        "SELECT c.id, (
            SELECT count(*)
            FROM f_orders o
            LEFT JOIN f_items i ON o.id = i.order_id AND i.tag = c.tag
            RIGHT JOIN f_customers c ON c.id = o.customer_id
         ) AS cnt
         FROM f_customers c
         ORDER BY c.id",
        &[],
        true,
    );
}

/// Traps: enums, RLS + `kvist.as_of_commit`, same-transaction rows, `NeedsOffload`, memory tracking.
#[test]
fn right_join_traps_enum_rls_tx_offload_and_memory() {
    let mut s = session();
    s.execute_sql(
        "CREATE TYPE prio AS ENUM ('urgent', 'high', 'medium', 'low');
         CREATE TABLE a (id INT PRIMARY KEY, b_id INT, tenant INT NOT NULL, p prio);
         CREATE TABLE b (id INT PRIMARY KEY, tenant INT NOT NULL, p prio);
         CREATE INDEX idx_a_bid ON a (b_id);
         INSERT INTO b VALUES (1, 1, 'low'), (2, 1, 'urgent'), (3, 2, 'high'), (4, 1, 'medium');
         INSERT INTO a VALUES (10, 1, 1, 'medium'), (11, 2, 1, 'low'), (12, 2, 2, 'urgent');",
    )
    .unwrap();

    // Enum order in WHERE and ORDER BY
    assert_matches_as_written(
        &mut s,
        "SELECT a.id, b.id, b.p FROM a RIGHT JOIN b ON a.b_id = b.id WHERE b.p < 'low'::prio ORDER BY b.p ASC, b.id ASC, a.id ASC",
        &[],
        true,
    );

    // RLS + `as_of_commit`: enable RLS AFTER taking commit id, verify today's policy applies!
    let cid = s.store.branch_head(&s.branch).unwrap();
    s.execute_sql(
        "ALTER TABLE a ENABLE ROW LEVEL SECURITY;
         ALTER TABLE b ENABLE ROW LEVEL SECURITY;
         CREATE POLICY pa ON a FOR SELECT TO rls_u USING (tenant = 1);
         CREATE POLICY pb ON b FOR SELECT TO rls_u USING (tenant = 1);
         SET ROLE rls_u;",
    )
    .unwrap();
    let res = assert_matches_as_written(
        &mut s,
        "SELECT a.id, a.tenant, b.id, b.tenant FROM a RIGHT JOIN b ON a.b_id = b.id WHERE b.id = 2 ORDER BY a.id",
        &[],
        true,
    );
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0][0], Value::Int64(11));

    s.execute_sql(&format!("SET kvist.as_of_commit = '{}'", cid.0))
        .unwrap();
    let res_as_of = assert_matches_as_written(
        &mut s,
        "SELECT a.id, a.tenant, b.id, b.tenant FROM a RIGHT JOIN b ON a.b_id = b.id WHERE b.id = 2 ORDER BY a.id",
        &[],
        true,
    );
    assert_eq!(res_as_of.rows, res.rows);
    s.execute_sql("RESET kvist.as_of_commit; RESET ROLE;")
        .unwrap();

    // Same-transaction uncommitted rows
    s.execute_sql("BEGIN").unwrap();
    s.execute_sql("INSERT INTO b VALUES (99, 1, 'urgent')")
        .unwrap();
    s.execute_sql("INSERT INTO a VALUES (990, 99, 1, 'high')")
        .unwrap();
    let tx_res = assert_matches_as_written(
        &mut s,
        "SELECT a.id, b.id FROM a RIGHT JOIN b ON a.b_id = b.id WHERE b.id = 99",
        &[],
        true,
    );
    assert_eq!(tx_res.rows, vec![vec![Value::Int64(990), Value::Int64(99)]]);
    s.execute_sql("ROLLBACK").unwrap();

    // Memory tracking returns to 0
    let global = Arc::new(GlobalMemoryBudget::new(64 * 1024 * 1024));
    {
        let q = QueryMemoryBudget::new(
            BranchTier::Standard,
            32 * 1024 * 1024,
            Some(Arc::clone(&global)),
            None,
        );
        let _guard = enter_query(q);
        s.execute_sql("SELECT * FROM a RIGHT JOIN b ON a.b_id = b.id WHERE b.id = 2")
            .unwrap();
    }
    assert_eq!(global.used_bytes(), 0);

    // NeedsOffload propagates unchanged
    {
        let _inline = kvist_store::enter_inline_guard();
        kvist_store::mark_offload_triggered();
        let stmt =
            parse_one("SELECT * FROM a RIGHT JOIN b ON a.b_id = b.id WHERE b.id = 2").unwrap();
        let err = s
            .execute_stmt(&stmt, &[])
            .expect_err("expected NeedsOffload");
        assert!(err.is_needs_offload(), "got {err}");
    }
}

/// Regression tests for review findings 1-4 and SERIALIZABLE isolation:
/// subqueries in ON with outer alias shadowing, ambiguous `*` + USING, unfiltered small-left/huge-right
/// gain guard & join-free fast exit, and duplicate USING columns on one side.
#[test]
fn right_join_review_findings_regressions() {
    let io = || Arc::new(SimIo::new());
    let store = KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default())
        .unwrap();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "SET statement_timeout = '10s';
         CREATE TABLE tr_a (id INT, v INT);
         CREATE TABLE tr_b (id INT, v INT);
         CREATE TABLE tr_c (id INT, v INT);
         INSERT INTO tr_a VALUES (1, 10);
         INSERT INTO tr_b VALUES (1, 20), (2, 20);
         INSERT INTO tr_c VALUES (1, 30), (2, 30);

         CREATE TABLE u_a (id INT, k INT, x INT);
         CREATE TABLE u_b (id INT, k INT, y INT);
         CREATE TABLE u_c (id INT, k INT, z INT);
         INSERT INTO u_a VALUES (1, 100, 10), (2, 200, 11);
         INSERT INTO u_b VALUES (1, 999, 20), (3, 100, 21);
         INSERT INTO u_c VALUES (1, 100, 30), (3, 999, 31);

         CREATE TABLE small_t (id INT PRIMARY KEY, k INT, v INT);
         CREATE TABLE big_t (id INT PRIMARY KEY, k INT, v INT);
         INSERT INTO small_t SELECT i, i, i * 10 FROM generate_series(1, 50) i;
         INSERT INTO big_t SELECT i, (i % 50) + 1, i * 10 FROM generate_series(1, 250) i;",
    )
    .unwrap();

    // Finding 1: subquery in ON referencing A while an outer query shares alias A must NOT flatten.
    for (sql, expected) in [
        (
            "SELECT tr_a.id, (
                 SELECT count(tr_b.id)
                 FROM tr_a
                 RIGHT JOIN tr_b ON tr_a.id = tr_b.id
                 RIGHT JOIN tr_c ON tr_b.id = tr_c.id AND EXISTS (SELECT 1 WHERE tr_a.id IS NOT NULL)
                 WHERE tr_c.v > o.v
             ) AS cnt
             FROM (VALUES (999)) AS tr_a(id) CROSS JOIN (VALUES (0)) AS o(v)",
            vec![vec![Value::Int64(999), Value::Int64(1)]],
        ),
        (
            "SELECT tr_a.id, (
                 SELECT count(tr_b.id)
                 FROM tr_a
                 RIGHT JOIN tr_b ON tr_a.id = tr_b.id
                 RIGHT JOIN tr_c ON tr_b.id = tr_c.id AND (SELECT tr_a.id) IS NOT NULL
                 WHERE tr_c.v > o.v
             ) AS cnt
             FROM (VALUES (999)) AS tr_a(id) CROSS JOIN (VALUES (0)) AS o(v)",
            vec![vec![Value::Int64(999), Value::Int64(1)]],
        ),
        (
            "SELECT tr_a.id, (
                 SELECT count(tr_b.id)
                 FROM tr_a
                 RIGHT JOIN tr_b ON tr_a.id = tr_b.id
                 RIGHT JOIN tr_c ON tr_b.id = tr_c.id AND tr_c.id IN (SELECT tr_a.id)
                 WHERE tr_c.v > o.v
             ) AS cnt
             FROM (VALUES (2)) AS tr_a(id) CROSS JOIN (VALUES (0)) AS o(v)",
            vec![vec![Value::Int64(2), Value::Int64(1)]],
        ),
    ] {
        let res = assert_matches_as_written(&mut s, sql, &[], true);
        assert_eq!(res.rows, expected, "wrong rows for `{sql}`");
    }

    // Finding 2: `*` with USING when a 3rd table shares the merged column name must bail out
    // cleanly (no 42702 retry, EXPLAIN stays `(Right)`).
    let (fast, orig, hits) = run_both(
        &mut s,
        "SELECT * FROM u_a RIGHT JOIN u_b USING (id) LEFT JOIN u_c ON u_b.y = u_c.z ORDER BY u_b.id, u_c.id",
        &[],
    );
    assert_eq!(hits, 0, "ambiguous * + USING must bail out without rewrite");
    assert_eq!(fast.unwrap().rows, orig.unwrap().rows);
    let plan = s
        .execute_sql(
            "EXPLAIN SELECT * FROM u_a RIGHT JOIN u_b USING (id) LEFT JOIN u_c ON u_b.y = u_c.z",
        )
        .unwrap()
        .pop()
        .unwrap();
    let plan_txt: String = plan
        .rows
        .iter()
        .map(|r| r[0].to_pg_text())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_txt.contains("(Right)"),
        "EXPLAIN must stay (Right) when * + USING bails out, got:\n{plan_txt}"
    );

    // Finding 3: unfiltered small RIGHT JOIN big skips rewrite (no gain); unfiltered big RIGHT JOIN
    // small and filtered RIGHT JOIN rewrite.
    let (f, o, hits_small_big) = run_both(
        &mut s,
        "SELECT small_t.id, big_t.v FROM small_t RIGHT JOIN big_t ON small_t.id = big_t.k + 1000 ORDER BY big_t.id LIMIT 10",
        &[],
    );
    assert_eq!(
        hits_small_big, 0,
        "unfiltered small RIGHT JOIN big should not swap"
    );
    assert_eq!(f.unwrap().rows, o.unwrap().rows);

    assert_matches_as_written(
        &mut s,
        "SELECT big_t.id, small_t.v FROM big_t RIGHT JOIN small_t ON big_t.k = small_t.id ORDER BY small_t.id, big_t.id LIMIT 10",
        &[],
        true,
    );
    assert_matches_as_written(
        &mut s,
        "SELECT small_t.id, big_t.v FROM small_t RIGHT JOIN big_t ON small_t.id = big_t.k WHERE big_t.id = 10 ORDER BY small_t.id",
        &[],
        true,
    );

    // Finding 4: duplicate USING column on one side after a RIGHT JOIN must bail out.
    let (f, o, hits_dup_using) = run_both(
        &mut s,
        "SELECT u_a.x, u_b.y, u_c.z FROM u_a RIGHT JOIN u_b ON u_a.id = u_b.id JOIN u_c USING (k) ORDER BY u_a.x, u_b.y, u_c.z",
        &[],
    );
    assert_eq!(
        hits_dup_using, 0,
        "duplicate USING column on one side must bail out"
    );
    assert_eq!(f.unwrap().rows, o.unwrap().rows);

    // SERIALIZABLE isolation: SSI conflict still fires on a normalized RIGHT JOIN.
    let mut s1 = Session::new(store.clone(), "main");
    let mut s2 = Session::new(store, "main");
    s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    let r = s1
        .execute_sql(
            "SELECT big_t.id, small_t.id FROM big_t RIGHT JOIN small_t ON big_t.k = small_t.id WHERE small_t.id = 10",
        )
        .unwrap()
        .pop()
        .unwrap();
    assert!(!r.rows.is_empty());
    s1.execute_sql("INSERT INTO small_t VALUES (999, 999, 999)")
        .unwrap();

    s2.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    s2.execute_sql("SELECT id FROM small_t WHERE id = 999")
        .unwrap();
    s2.execute_sql("INSERT INTO big_t VALUES (999, 10, 999)")
        .unwrap();
    s2.execute_sql("COMMIT").unwrap();

    let err = s1
        .execute_sql("COMMIT")
        .expect_err("SERIALIZABLE conflict on normalized RIGHT JOIN must fail");
    assert_eq!(err.sqlstate(), "40001", "got {err}");
}

/// Deterministic randomized differential check (fast vs as_written, plus describe vs execute)
/// covering multi-join chains, USING/NATURAL, `*`, whole-row refs, outer alias shadowing, and
/// subqueries in ON clauses.
#[test]
fn right_join_random_differential() {
    use std::collections::BTreeMap;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 as usize
        }
        fn below(&mut self, n: usize) -> usize {
            self.next() % n
        }
        fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
            &items[self.below(items.len())]
        }
    }

    fn bag(qr: &QueryResult) -> BTreeMap<Vec<Option<String>>, usize> {
        let mut out = BTreeMap::new();
        for r in &qr.rows {
            let key: Vec<Option<String>> = r
                .iter()
                .map(|v| match v {
                    Value::Null => None,
                    other => Some(other.to_pg_text()),
                })
                .collect();
            *out.entry(key).or_default() += 1;
        }
        out
    }

    let mut s = session();
    s.execute_sql(
        "SET statement_timeout = '10s';
         CREATE TABLE r_t0 (id INT, k INT, v INT, s TEXT);
         CREATE TABLE r_t1 (k INT, id INT, v INT, s TEXT);
         CREATE TABLE r_t2 (id INT, k INT, v INT, s TEXT);
         CREATE TABLE r_t3 (id BIGINT, k INT, v INT, s VARCHAR(16));
         CREATE TABLE r_sub (id INT, k INT);
         CREATE INDEX idx_rt0_id ON r_t0 (id);
         CREATE INDEX idx_rt1_k ON r_t1 (k);
         INSERT INTO r_t0 VALUES (1, 1, 10, 'a'), (2, 2, NULL, 'b'), (NULL, 1, 30, 'c'), (4, 3, 20, NULL);
         INSERT INTO r_t1 VALUES (1, 1, 10, 'a'), (2, 3, 20, 'b'), (NULL, 2, 30, 'c'), (4, 4, NULL, 'a');
         INSERT INTO r_t2 VALUES (1, 2, 10, 'a'), (2, 1, 20, 'b'), (3, 3, 30, 'c');
         INSERT INTO r_t3 VALUES (1, 1, 10, 'a'), (2, 2, 20, 'b'), (5, NULL, 30, 'c');
         INSERT INTO r_sub VALUES (1, 1), (2, 2), (NULL, 1), (3, NULL);",
    )
    .unwrap();

    let mut rng = Rng(0x4810_FACE_1048_1001);
    let tables_pool = ["r_t0", "r_t1", "r_t2", "r_t3"];
    let cols_pool = ["id", "k", "v"];

    let pred = |rng: &mut Rng, scope: &[usize], aliases: &[String]| -> String {
        let t1 = *rng.pick(scope);
        let t2 = *rng.pick(scope);
        let c1 = format!("{}.{}", aliases[t1], rng.pick(&cols_pool));
        let c2 = format!("{}.{}", aliases[t2], rng.pick(&cols_pool));
        let v = *rng.pick(&["1", "2", "3", "10", "NULL"]);
        match rng.below(11) {
            0..=2 => format!("{c1} = {c2}"),
            3..=4 => format!("{c1} = {v}"),
            5 => format!("{c1} IS NULL"),
            6 => format!("{c1} IS NOT NULL"),
            7 => format!("EXISTS (SELECT 1 WHERE {c1} IS NOT NULL)"),
            8 => format!("EXISTS (SELECT 1 FROM r_sub s WHERE s.id = {c1})"),
            9 => format!("{c1} IN (SELECT s.id FROM r_sub s WHERE s.k = {c2})"),
            _ => format!("({c1} + 1) = {c2}"),
        }
    };

    let mut hits_total = 0usize;
    for q_idx in 0..240 {
        let n = 2 + rng.below(3); // 2..=4 tables
        let aliases: Vec<String> = (0..n).map(|i| format!("t{i}")).collect();
        let mut items: Vec<(String, Vec<usize>)> = (0..n)
            .map(|i| {
                (
                    format!("{} {}", rng.pick(&tables_pool), aliases[i]),
                    vec![i],
                )
            })
            .collect();
        let mut used_using = false;

        while items.len() > 1 {
            let pos = if items.len() > 2 && rng.below(3) == 0 {
                rng.below(items.len() - 1)
            } else {
                0
            };
            let (l_sql, l_idxs) = items.remove(pos);
            let (r_sql, r_idxs) = items.remove(pos);
            let jtype = *rng.pick(&["RIGHT", "RIGHT", "RIGHT", "LEFT", "FULL", "INNER"]);
            let l_wrap = if l_idxs.len() > 1 && (pos > 0 || rng.below(3) == 0) {
                format!("({l_sql})")
            } else {
                l_sql
            };
            let r_wrap = if r_idxs.len() > 1 {
                format!("({r_sql})")
            } else {
                r_sql
            };
            let mut both = l_idxs.clone();
            both.extend_from_slice(&r_idxs);

            let mode = rng.below(8);
            let joined = if l_idxs.len() == 1 && r_idxs.len() == 1 && mode == 0 {
                used_using = true;
                let ucol = *rng.pick(&["id", "k", "id, k"]);
                format!("{l_wrap} {jtype} JOIN {r_wrap} USING ({ucol})")
            } else if l_idxs.len() == 1 && r_idxs.len() == 1 && mode == 1 {
                used_using = true;
                format!("{l_wrap} NATURAL {jtype} JOIN {r_wrap}")
            } else {
                let lt = *rng.pick(&l_idxs);
                let rt = *rng.pick(&r_idxs);
                let on = match rng.below(4) {
                    0..=1 => format!(
                        "{}.{} = {}.{}",
                        aliases[lt],
                        rng.pick(&cols_pool),
                        aliases[rt],
                        rng.pick(&cols_pool)
                    ),
                    2 => format!(
                        "{}.id = {}.id AND {}",
                        aliases[lt],
                        aliases[rt],
                        pred(&mut rng, &both, &aliases)
                    ),
                    _ => pred(&mut rng, &both, &aliases),
                };
                format!("{l_wrap} {jtype} JOIN {r_wrap} ON {on}")
            };
            items.insert(pos, (joined, both));
        }
        let from_sql = items.pop().unwrap().0;
        let all: Vec<usize> = (0..n).collect();
        let where_sql = if rng.below(4) == 0 {
            String::new()
        } else {
            format!(" WHERE {}", pred(&mut rng, &all, &aliases))
        };

        let sql = match rng.below(6) {
            0..=1 => format!("SELECT * FROM {from_sql}{where_sql}"),
            2 if !used_using => format!(
                "SELECT t0.id, t1.id, to_jsonb(t0), to_jsonb(t1), t0 IS NULL, t1 IS NULL FROM {from_sql}{where_sql}"
            ),
            3 => {
                // Correlated outer query reusing alias `t0` + outer column `_o.v`
                let cond = if where_sql.is_empty() {
                    " WHERE _o.v = 0".to_string()
                } else {
                    format!("{where_sql} AND _o.v = 0")
                };
                format!(
                    "SELECT t0.id, (SELECT count(*) FROM {from_sql}{cond}) AS cnt FROM r_sub t0 CROSS JOIN (VALUES (0)) AS _o(v)"
                )
            }
            4 => format!(
                "SELECT t0.k, count(*), count(t1.v) FROM {from_sql}{where_sql} GROUP BY t0.k"
            ),
            _ => {
                let cols: Vec<String> = aliases
                    .iter()
                    .enumerate()
                    .map(|(i, a)| format!("{a}.id AS id{i}, {a}.k AS k{i}"))
                    .collect();
                format!("SELECT {} FROM {from_sql}{where_sql}", cols.join(", "))
            }
        };

        let (fast, orig, hits) = run_both(&mut s, &sql, &[]);
        hits_total += hits;
        match (&fast, &orig) {
            (Ok(f), Ok(o)) => {
                assert_eq!(
                    f.columns
                        .iter()
                        .map(|c| (&c.name, &c.data_type))
                        .collect::<Vec<_>>(),
                    o.columns
                        .iter()
                        .map(|c| (&c.name, &c.data_type))
                        .collect::<Vec<_>>(),
                    "q={q_idx} cols mismatch for `{sql}`"
                );
                assert_eq!(bag(f), bag(o), "q={q_idx} rows mismatch for `{sql}`");
                if hits > 0 {
                    let stmt = parse_one(&sql).unwrap();
                    let desc = s.describe(&stmt, &[]);
                    let mut exec_cols = f.columns.clone();
                    s.name_types(&stmt, &[], &mut exec_cols);
                    assert_eq!(
                        desc.iter()
                            .map(|c| (&c.name, &c.data_type, c.own_oid))
                            .collect::<Vec<_>>(),
                        exec_cols
                            .iter()
                            .map(|c| (&c.name, &c.data_type, c.own_oid))
                            .collect::<Vec<_>>(),
                        "q={q_idx} describe != execute for `{sql}`"
                    );
                }
            }
            (Err(_), Err(_)) => {}
            _ => panic!("q={q_idx} fast/orig mismatch for `{sql}`:\nfast={fast:?}\norig={orig:?}"),
        }
    }
    assert!(hits_total > 0, "expected randomized differential hits");
}
