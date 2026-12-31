//! Correctness and path-selection tests for typed `IN (SELECT ...)` sets in streaming
//! aggregation, parallel filter, `LIMIT` scans, `UPDATE`, and `DELETE`.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

use super::parallel_filter::FOUND;
use super::streaming_agg_tests::DISABLE_STREAMING_AGG;
use super::*;
use crate::memory::{QueryMemoryBudget, enter_query};

fn new_store() -> KvistStore {
    let io = || Arc::new(SimIo::new());
    KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default()).unwrap()
}

fn fmt_rows(res: &[QueryResult]) -> Vec<Vec<String>> {
    res.last()
        .unwrap()
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Null => "NULL".to_string(),
                    Value::Float64(f) if f.is_nan() => "NaN".to_string(),
                    Value::Float64(f) => format!("{f:?}"),
                    v => v.to_pg_text(),
                })
                .collect()
        })
        .collect()
}

fn assert_agg_matches_general(s: &mut Session, sql: &str) -> Vec<Vec<String>> {
    let fast = fmt_rows(&s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
    DISABLE_STREAMING_AGG.set(true);
    let slow = fmt_rows(&s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
    DISABLE_STREAMING_AGG.set(false);
    assert_eq!(fast, slow, "streaming agg mismatch for: {sql}");
    fast
}

/// Large `IN (SELECT ...)` runs inside `StreamingAgg` (not materializing outer rows in
/// `scan_matching`), and matches the general path across agg, GROUP BY, DISTINCT, NOT IN,
/// `= ANY`, `<> ALL`, `OR`, row values, and empty subqueries.
#[test]
fn streaming_agg_in_subquery_runs_without_materializing_outer() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, role TEXT, tag INT);
         INSERT INTO users SELECT g, CASE WHEN g % 4 = 0 THEN 'admin' ELSE 'user' END, g % 10
         FROM generate_series(1, 1000) g;
         CREATE TABLE orders (
             id INT PRIMARY KEY,
             user_id INT,
             status TEXT,
             cents INT
         );
         CREATE INDEX ON orders (user_id);
         INSERT INTO orders SELECT
             g,
             CASE WHEN g % 25 = 0 THEN NULL ELSE ((g * 7) % 1000) + 1 END,
             CASE g % 3 WHEN 0 THEN 'paid' WHEN 1 THEN 'open' ELSE 'void' END,
             g % 100
         FROM generate_series(1, 3000) g;",
    )
    .unwrap();

    // Large admin set (250 user_ids -> ~720 orders): streaming agg should NOT fall back to
    // materializing `orders` in `scan_matching` (only inner `users` may appear in FOUND).
    let sql = "SELECT count(*), sum(cents) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin')";
    FOUND.take();
    let got = assert_agg_matches_general(&mut s, sql);
    let found = FOUND.take();
    // `orders` matching count (~720) must not be materialized by `scan_matching` when streaming
    // agg handled the query (the second call inside assert_agg_matches_general had
    // DISABLE_STREAMING_AGG=true, so check directly with streaming enabled).
    FOUND.take();
    let fast = fmt_rows(&s.execute_sql(sql).unwrap());
    assert_eq!(fast, got);
    let fast_found = FOUND.take();
    assert!(
        !fast_found
            .iter()
            .any(|&(n, _)| n == fast[0][0].parse::<usize>().unwrap()),
        "expected streaming agg to handle orders without scan_matching, got FOUND={fast_found:?} (prev={found:?})"
    );

    for q in [
        "SELECT status, count(*), sum(cents) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') GROUP BY status ORDER BY status",
        "SELECT DISTINCT status FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') ORDER BY status",
        "SELECT count(*) FROM orders WHERE user_id = ANY (SELECT id FROM users WHERE role = 'admin')",
        "SELECT count(*) FROM orders WHERE user_id <> ALL (SELECT id FROM users WHERE role = 'admin')",
        "SELECT count(*) FROM orders WHERE user_id NOT IN (SELECT id FROM users WHERE role = 'admin')",
        "SELECT count(*) FROM orders WHERE NOT (user_id IN (SELECT id FROM users WHERE role = 'admin'))",
        // NOT IN with NULLs on right side -> 0 rows
        "SELECT count(*) FROM orders WHERE user_id NOT IN (SELECT NULLIF(id, 4) FROM users WHERE role = 'admin')",
        // NOT IN with ONLY NULLs on right side -> 0 rows
        "SELECT count(*) FROM orders WHERE user_id NOT IN (SELECT NULL::int FROM users WHERE id <= 5)",
        // IN with NULLs on right side -> matches non-NULL hits, drops outer NULLs
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT NULLIF(id, 4) FROM users WHERE role = 'admin')",
        // Empty subquery: IN -> 0, NOT IN -> ALL rows INCLUDING outer NULLs!
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id < 0)",
        "SELECT count(*) FROM orders WHERE user_id NOT IN (SELECT id FROM users WHERE id < 0)",
        // OR around IN / NOT IN (including NULLs)
        "SELECT count(*) FROM orders WHERE status = 'paid' OR user_id IN (SELECT id FROM users WHERE role = 'admin')",
        "SELECT count(*) FROM orders WHERE status = 'paid' OR user_id NOT IN (SELECT NULLIF(id, 4) FROM users WHERE role = 'admin')",
        // Multi-column row values with NULLs
        "SELECT count(*) FROM orders WHERE (user_id, cents % 10) IN (SELECT id, tag FROM users WHERE role = 'admin')",
        "SELECT count(*) FROM orders WHERE (user_id, cents % 10) NOT IN (SELECT NULLIF(id, 4), tag FROM users WHERE role = 'admin')",
        // Small set (indexed lookup inside streaming agg)
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id <= 3)",
        // Correlated subquery (left to general path, exact result)
        "SELECT count(*) FROM orders o WHERE o.id <= 100 AND o.user_id IN (SELECT u.id FROM users u WHERE u.tag = o.cents % 10 AND u.role = 'admin')",
    ] {
        assert_agg_matches_general(&mut s, q);
    }

    // Explicit sanity checks matching PostgreSQL 18 on NULL + empty subquery.
    assert_eq!(
        fmt_rows(
            &s.execute_sql(
                "SELECT count(*) FROM orders WHERE user_id NOT IN (SELECT id FROM users WHERE id < 0)"
            )
            .unwrap()
        ),
        vec![vec!["3000"]]
    );
    assert_eq!(
        fmt_rows(
            &s.execute_sql(
                "SELECT count(*) FROM orders WHERE user_id NOT IN (SELECT NULLIF(id, 4) FROM users WHERE role = 'admin')"
            )
            .unwrap()
        ),
        vec![vec!["0"]]
    );
}

/// Cross-type comparisons: int4/int8 (incl. > i32::MAX), numeric, float8 (-0.0 and NaN),
/// text/varchar/char(n), uuid, COLLATE, and enum ordering (`with_enum_order`).
#[test]
fn typed_in_subquery_cross_types_floats_collation_and_enums() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TYPE prio AS ENUM ('low', 'mid', 'high');
         CREATE TABLE outer_t (
             id INT PRIMARY KEY,
             i4 INT4,
             i8 INT8,
             num NUMERIC,
             f8 FLOAT8,
             txt TEXT,
             vc VARCHAR(16),
             ch CHAR(4),
             u UUID,
             p prio
         );
         INSERT INTO outer_t SELECT
             g,
             CASE WHEN g % 30 = 0 THEN NULL ELSE g % 200 END,
             CASE WHEN g % 50 = 0 THEN 5000000000::int8 + (g % 5) ELSE (g % 200)::int8 END,
             CASE g % 10
                 WHEN 0 THEN NULL
                 WHEN 1 THEN -0.0::numeric
                 WHEN 2 THEN 10.00::numeric
                 WHEN 3 THEN 10.5::numeric
                 WHEN 4 THEN 'NaN'::numeric
                 ELSE (g % 200)::numeric
             END,
             CASE g % 8
                 WHEN 0 THEN NULL
                 WHEN 1 THEN -0.0::float8
                 WHEN 2 THEN 0.0::float8
                 WHEN 3 THEN 'NaN'::float8
                 ELSE ((g % 40) * 0.5)::float8
             END,
             CASE WHEN g % 20 = 0 THEN NULL ELSE 'val_' || (g % 100) END,
             'val_' || (g % 100),
             CASE g % 4 WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' ELSE 'd' END,
             md5((g % 100)::text)::uuid,
             CASE g % 3 WHEN 0 THEN 'low'::prio WHEN 1 THEN 'mid'::prio ELSE 'high'::prio END
         FROM generate_series(1, 500) g;

         CREATE TABLE inner_t (
             id INT PRIMARY KEY,
             i4 INT4,
             i8 INT8,
             num NUMERIC,
             f8 FLOAT8,
             txt TEXT,
             vc VARCHAR(16),
             ch CHAR(4),
             u UUID,
             p prio
         );
         INSERT INTO inner_t SELECT
             g,
             g,
             CASE WHEN g = 50 THEN 5000000000::int8 ELSE g::int8 END,
             CASE g
                 WHEN 1 THEN 0.00::numeric
                 WHEN 2 THEN 10.0::numeric
                 WHEN 3 THEN 'NaN'::numeric
                 ELSE g::numeric
             END,
             CASE g
                 WHEN 1 THEN 0.0::float8
                 WHEN 2 THEN -0.0::float8
                 WHEN 3 THEN 'NaN'::float8
                 ELSE (g * 0.5)::float8
             END,
             'val_' || g,
             'val_' || g,
             CASE g % 2 WHEN 0 THEN 'a' ELSE 'b' END,
             md5(g::text)::uuid,
             CASE g % 2 WHEN 0 THEN 'high'::prio ELSE 'low'::prio END
         FROM generate_series(1, 60) g;",
    )
    .unwrap();

    for q in [
        // int4 vs int8 (including values > i32::MAX)
        "SELECT count(*) FROM outer_t WHERE i4 IN (SELECT i8 FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE i8 IN (SELECT i4 FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE i8 IN (SELECT i8 FROM inner_t)",
        // int / numeric / float8 with -0.0 and NaN
        "SELECT count(*) FROM outer_t WHERE num IN (SELECT i4 FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE i4 IN (SELECT num FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE f8 IN (SELECT i4 FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE f8 IN (SELECT f8 FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE f8 IN (SELECT num FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE num IN (SELECT f8 FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE num IN (SELECT num FROM inner_t)",
        // text / varchar / char(n) / COLLATE
        "SELECT count(*) FROM outer_t WHERE txt IN (SELECT vc FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE vc IN (SELECT txt FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE ch IN (SELECT ch FROM inner_t)",
        "SELECT count(*) FROM outer_t WHERE txt COLLATE \"C\" IN (SELECT txt COLLATE \"C\" FROM inner_t)",
        // uuid
        "SELECT count(*) FROM outer_t WHERE u IN (SELECT u FROM inner_t)",
        // enum comparison AND enum min/max ordering (`with_enum_order`)
        "SELECT min(p), max(p), count(*) FROM outer_t WHERE p IN (SELECT p FROM inner_t)",
        "SELECT p, count(*) FROM outer_t WHERE i4 IN (SELECT i4 FROM inner_t) GROUP BY p ORDER BY p",
    ] {
        assert_agg_matches_general(&mut s, q);
    }

    // Verify enum min/max respects declaration order ('low' < 'mid' < 'high'), not alphabetical!
    let enum_res = fmt_rows(
        &s.execute_sql("SELECT min(p), max(p) FROM outer_t WHERE i4 IN (SELECT i4 FROM inner_t)")
            .unwrap(),
    );
    assert_eq!(enum_res, vec![vec!["low", "high"]]);
}

/// Volatile function inside uncorrelated `IN (SELECT ...)` runs ONCE per statement across
/// StreamingAgg, plain SELECT, SELECT LIMIT, UPDATE, and DELETE.
#[test]
fn volatile_subquery_runs_once_per_statement() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE SEQUENCE subq_calls;
         CREATE TABLE t (id INT PRIMARY KEY, k INT, v INT);
         INSERT INTO t SELECT g, g % 100, 0 FROM generate_series(1, 500) g;
         CREATE TABLE s (id INT PRIMARY KEY, k INT);
         INSERT INTO s SELECT g, g FROM generate_series(1, 50) g;",
    )
    .unwrap();

    for (label, sql) in [
        (
            "agg",
            "SELECT count(*) FROM t WHERE k IN (SELECT k + (nextval('subq_calls') * 0)::int FROM s)",
        ),
        (
            "select",
            "SELECT id FROM t WHERE k IN (SELECT k + (nextval('subq_calls') * 0)::int FROM s)",
        ),
        (
            "limit",
            "SELECT id FROM t WHERE k IN (SELECT k + (nextval('subq_calls') * 0)::int FROM s) LIMIT 10",
        ),
        (
            "update",
            "UPDATE t SET v = 1 WHERE k IN (SELECT k + (nextval('subq_calls') * 0)::int FROM s)",
        ),
        (
            "delete",
            "DELETE FROM t WHERE k IN (SELECT k + (nextval('subq_calls') * 0)::int FROM s) AND id > 450",
        ),
    ] {
        s.execute_sql("SELECT setval('subq_calls', 1, false)")
            .unwrap();
        s.execute_sql(sql).unwrap();
        let calls = fmt_rows(&s.execute_sql("SELECT last_value FROM subq_calls").unwrap());
        assert_eq!(
            calls,
            vec![vec!["50"]],
            "{label}: subquery must run once (50 rows), got {calls:?}"
        );
    }
}

/// Plain SELECT with and without LIMIT, ORDER BY pk ASC/DESC LIMIT, sparse/0-match LIMIT,
/// same-transaction uncommitted rows, UPDATE, and DELETE.
#[test]
fn select_limit_tx_update_and_delete_with_in_subquery() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, role TEXT);
         INSERT INTO users SELECT g, CASE WHEN g % 3 = 0 THEN 'admin' ELSE 'user' END
         FROM generate_series(1, 400) g;
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, v INT);
         CREATE INDEX ON orders (user_id);
         INSERT INTO orders SELECT g, (g % 400) + 1, g FROM generate_series(1, 1200) g;",
    )
    .unwrap();

    // Plain SELECT without LIMIT
    let all = fmt_rows(
        &s.execute_sql(
            "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') ORDER BY id",
        )
        .unwrap(),
    );
    assert_eq!(all.len(), 399);

    // SELECT with LIMIT (stops early without parallel full-table scan)
    FOUND.take();
    let lim = fmt_rows(
        &s.execute_sql(
            "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') LIMIT 10",
        )
        .unwrap(),
    );
    assert_eq!(lim.len(), 10);
    assert_eq!(lim, all[..10]);
    // Only inner `users` (if any) may be in FOUND, not all 399 matching rows of `orders`.
    let found = FOUND.take();
    assert!(!found.iter().any(|&(n, _)| n == 399), "FOUND={found:?}");

    // ORDER BY pk ASC / DESC LIMIT
    let asc = fmt_rows(
        &s.execute_sql(
            "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') ORDER BY id ASC LIMIT 7",
        )
        .unwrap(),
    );
    assert_eq!(asc, all[..7]);
    let desc = fmt_rows(
        &s.execute_sql(
            "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') ORDER BY id DESC LIMIT 7",
        )
        .unwrap(),
    );
    let want_desc: Vec<_> = all.iter().rev().take(7).cloned().collect();
    assert_eq!(desc, want_desc);

    // Sparse / 0-match LIMIT (exercises FallbackParallel)
    let none = fmt_rows(
        &s.execute_sql(
            "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') AND v < 0 LIMIT 5",
        )
        .unwrap(),
    );
    assert!(none.is_empty());

    // Same-transaction writes on both tables visible to agg, LIMIT, UPDATE, and DELETE
    s.execute_sql(
        "BEGIN;
         INSERT INTO users VALUES (999, 'admin');
         DELETE FROM users WHERE id = 3;
         INSERT INTO orders VALUES (9001, 999, 10), (9002, 999, 20);
         DELETE FROM orders WHERE id = 2;",
    )
    .unwrap();
    assert_agg_matches_general(
        &mut s,
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin')",
    );
    let tx_desc = fmt_rows(
        &s.execute_sql(
            "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') ORDER BY id DESC LIMIT 2",
        )
        .unwrap(),
    );
    assert_eq!(tx_desc, vec![vec!["9002"], vec!["9001"]]);

    s.execute_sql(
        "UPDATE orders SET v = -1 WHERE user_id IN (SELECT id FROM users WHERE role = 'admin')",
    )
    .unwrap();
    let updated = fmt_rows(
        &s.execute_sql("SELECT count(*) FROM orders WHERE v = -1")
            .unwrap(),
    );
    assert_eq!(updated, vec![vec!["398"]]);

    s.execute_sql(
        "DELETE FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin')",
    )
    .unwrap();
    let left = fmt_rows(
        &s.execute_sql("SELECT count(*) FROM orders WHERE v = -1")
            .unwrap(),
    );
    assert_eq!(left, vec![vec!["0"]]);
    s.execute_sql("ROLLBACK").unwrap();
}

/// RLS on BOTH tables, leakproof ordering (hidden rows never trigger division by zero),
/// and time-travel `SET kvist.as_of_commit` still enforcing HEAD RLS policies.
#[test]
fn rls_both_tables_leakproof_and_as_of_commit() {
    let store = new_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, role TEXT, visible BOOL);
         INSERT INTO users SELECT g, CASE WHEN g % 2 = 0 THEN 'admin' ELSE 'user' END, g <= 100
         FROM generate_series(1, 300) g;
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, tenant_id INT, divisor INT);
         INSERT INTO orders SELECT
             g,
             (g % 300) + 1,
             CASE WHEN g <= 200 THEN 1 ELSE 2 END,
             CASE WHEN g <= 200 THEN 1 ELSE 0 END
         FROM generate_series(1, 600) g;",
    )
    .unwrap();
    let pre_rls_commit = store.branch_head("main").unwrap();

    s.execute_sql(
        "ALTER TABLE orders ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_ord ON orders FOR ALL TO alice USING (tenant_id = 1);
         ALTER TABLE users ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_usr ON users FOR ALL TO alice USING (visible = true);
         SET ROLE alice;",
    )
    .unwrap();

    // RLS on both tables + non-leakproof `1 / divisor = 1` (hidden rows have divisor = 0!).
    for q in [
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin')",
        "SELECT count(*) FROM orders WHERE 1 / divisor = 1 AND user_id IN (SELECT id FROM users WHERE role = 'admin')",
        "SELECT count(*) FROM orders WHERE user_id NOT IN (SELECT id FROM users WHERE role = 'admin')",
    ] {
        assert_agg_matches_general(&mut s, q);
    }
    // Exact count: orders 1..=200 have user_id = (g % 300) + 1 = 2..=201; visible admins are even ids in 1..=100 -> 50 matches.
    let cnt = fmt_rows(
        &s.execute_sql(
            "SELECT count(*) FROM orders WHERE 1 / divisor = 1 AND user_id IN (SELECT id FROM users WHERE role = 'admin')",
        )
        .unwrap(),
    );
    assert_eq!(cnt, vec![vec!["50"]]);

    // Time-travel to commit BEFORE RLS was enabled: HEAD's RLS must STILL apply!
    s.execute_sql(&format!("SET kvist.as_of_commit = {}", pre_rls_commit.0))
        .unwrap();
    let as_of_cnt = fmt_rows(
        &s.execute_sql(
            "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin')",
        )
        .unwrap(),
    );
    assert_eq!(as_of_cnt, vec![vec!["50"]]);
    let as_of_lim = fmt_rows(
        &s.execute_sql(
            "SELECT id FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') LIMIT 5",
        )
        .unwrap(),
    );
    assert_eq!(as_of_lim.len(), 5);
    s.execute_sql("SET kvist.as_of_commit = 'latest'").unwrap();
}

/// READ COMMITTED concurrent re-check in UPDATE and DELETE with `WHERE x IN (SELECT ...)`.
#[test]
fn read_committed_recheck_in_update_and_delete() {
    let store = new_store();
    let mut s1 = Session::new(store.clone(), "main");
    let mut s2 = Session::new(store, "main");
    s1.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, role TEXT);
         INSERT INTO users SELECT g, CASE WHEN g <= 100 THEN 'admin' ELSE 'user' END
         FROM generate_series(1, 300) g;
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, v INT);
         INSERT INTO orders SELECT g, (g % 300) + 1, 0 FROM generate_series(1, 600) g;",
    )
    .unwrap();

    // s1 begins READ COMMITTED and updates a user/order row, committing before s2 runs.
    s1.execute_sql("BEGIN ISOLATION LEVEL READ COMMITTED")
        .unwrap();
    s2.execute_sql("BEGIN ISOLATION LEVEL READ COMMITTED")
        .unwrap();
    // Establish s2's transaction first.
    s2.execute_sql("SELECT count(*) FROM orders").unwrap();

    // s1 promotes user 201 to 'admin' and commits.
    s1.execute_sql("UPDATE users SET role = 'admin' WHERE id = 201; COMMIT;")
        .unwrap();

    // s2 (READ COMMITTED) must see user 201 as 'admin' in both UPDATE and DELETE.
    s2.execute_sql(
        "UPDATE orders SET v = 7 WHERE user_id IN (SELECT id FROM users WHERE role = 'admin')",
    )
    .unwrap();
    let hit = fmt_rows(
        &s2.execute_sql("SELECT count(*) FROM orders WHERE user_id = 201 AND v = 7")
            .unwrap(),
    );
    assert_eq!(hit, vec![vec!["2"]]);
    s2.execute_sql(
        "DELETE FROM orders WHERE user_id IN (SELECT id FROM users WHERE role = 'admin') AND user_id = 201",
    )
    .unwrap();
    let left = fmt_rows(
        &s2.execute_sql("SELECT count(*) FROM orders WHERE user_id = 201")
            .unwrap(),
    );
    assert_eq!(left, vec![vec!["0"]]);
    s2.execute_sql("COMMIT").unwrap();
}

/// Memory reservations for typed `InList` count in the active query budget and release cleanly
/// on normal completion, OOM, and parallel worker errors.
#[test]
fn memory_tracker_releases_on_success_oom_and_worker_error() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE u (id INT PRIMARY KEY, tag TEXT);
         INSERT INTO u SELECT g, repeat('x', 80) || g FROM generate_series(1, 500) g;
         CREATE TABLE o (id INT PRIMARY KEY, tag TEXT, d INT);
         INSERT INTO o SELECT g, repeat('x', 80) || (g % 500 + 1), CASE WHEN g = 400 THEN 0 ELSE 1 END
         FROM generate_series(1, 600) g;",
    )
    .unwrap();

    // 1. Normal completion returns tracked bytes to 0.
    let budget = Arc::new(QueryMemoryBudget::new(
        BranchTier::default(),
        8 * 1024 * 1024,
        None,
        None,
    ));
    {
        let _g = enter_query(Arc::clone(&budget));
        let res = fmt_rows(
            &s.execute_sql("SELECT count(*) FROM o WHERE tag IN (SELECT tag FROM u)")
                .unwrap(),
        );
        assert_eq!(res, vec![vec!["600"]]);
    }
    assert_eq!(budget.used_bytes(), 0, "memory leaked after normal query");

    // 2. Worker error (division by zero) releases all tracked memory cleanly.
    let err_budget = Arc::new(QueryMemoryBudget::new(
        BranchTier::default(),
        8 * 1024 * 1024,
        None,
        None,
    ));
    {
        let _g = enter_query(Arc::clone(&err_budget));
        let err = s
            .execute_sql("SELECT count(*) FROM o WHERE tag IN (SELECT tag FROM u) AND 1 / d = 1")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "22012");
    }
    assert_eq!(
        err_budget.used_bytes(),
        0,
        "memory leaked after parallel worker error"
    );

    // 3. Tight `work_mem` triggers OutOfMemory cleanly and releases all tracked bytes.
    s.execute_sql("SET work_mem = '64kB'").unwrap();
    let err = s
        .execute_sql("SELECT count(*) FROM o WHERE tag IN (SELECT tag FROM u)")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "53200", "expected OOM (53200), got {err:?}");
    s.execute_sql("RESET work_mem").unwrap();

    // Also verify `TypedSet::build` directly tracks bytes and releases them to 0 on OOM.
    let rows: Vec<Vec<Value>> = (0..500)
        .map(|i| vec![Value::Text(format!("{}{i}", "x".repeat(80)))])
        .collect();
    let tight = Arc::new(QueryMemoryBudget::new(
        BranchTier::default(),
        4 * 1024,
        None,
        None,
    ));
    {
        let _g = enter_query(Arc::clone(&tight));
        let keys = JoinKeys::for_kinds(crate::vectorized::TEXT, crate::vectorized::TEXT);
        let err = super::subquery::TypedSet::build(
            &rows,
            keys,
            crate::vectorized::TEXT,
            &Interrupt::default(),
        )
        .err();
        assert!(
            matches!(err, Some(SqlError::OutOfMemory(_))),
            "expected OutOfMemory from TypedSet::build, got {err:?}"
        );
    }
    assert_eq!(tight.used_bytes(), 0, "memory leaked after TypedSet OOM");
}

/// `NeedsOffload` from the store propagates unchanged through streaming agg and LIMIT scans.
#[test]
fn needs_offload_propagates_unchanged() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE u (id INT PRIMARY KEY);
         INSERT INTO u SELECT g FROM generate_series(1, 300) g;
         CREATE TABLE o (id INT PRIMARY KEY, uid INT);
         CREATE INDEX ON o (uid);
         INSERT INTO o SELECT g, (g % 300) + 1 FROM generate_series(1, 600) g;",
    )
    .unwrap();

    for sql in [
        "SELECT count(*) FROM o WHERE uid IN (SELECT id FROM u)",
        "SELECT count(*) FROM o WHERE uid IN (SELECT id FROM u) AND id > 0",
        "SELECT id FROM o WHERE uid IN (SELECT id FROM u) LIMIT 5",
    ] {
        let stmt = parse_sql(sql).unwrap().pop().unwrap();
        let res = {
            let _fault = kvist_store::enter_thread_inline_fault_inject(1);
            let _guard = kvist_store::enter_inline_guard();
            s.execute_checked(&stmt, &[], Vec::new(), |_| Ok(()))
        };
        assert!(
            res.as_ref().is_err_and(SqlError::is_needs_offload),
            "expected NeedsOffload for {sql}, got {res:?}"
        );
    }
}

#[derive(Default)]
struct CountingIo {
    disk: SimIo,
    reads: std::sync::atomic::AtomicU64,
}

impl kvist_store::StorageIo for CountingIo {
    fn read_at(&self, o: u64, b: &mut [u8]) -> kvist_store::Result<usize> {
        let n = self.disk.read_at(o, b)?;
        self.reads.fetch_add(
            n.div_ceil(kvist_store::PAGE_SIZE) as u64,
            std::sync::atomic::Ordering::SeqCst,
        );
        Ok(n)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> kvist_store::Result<()> {
        self.disk.write_at(o, b)
    }
    fn sync(&self) -> kvist_store::Result<()> {
        self.disk.sync()
    }
    fn len(&self) -> kvist_store::Result<u64> {
        self.disk.len()
    }
    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.disk.truncate(len)
    }
}

/// Inside a `BEGIN` block, a 1-key `IN (SELECT ...)` aggregate keeps using the secondary index
/// (tiny page-read count, not a full table scan), and under `SERIALIZABLE` two concurrent sessions
/// touching disjoint keys both commit without a false `40001`.
#[test]
fn in_tx_1key_agg_uses_index_and_serializable_disjoint_commits() {
    let counting = Arc::new(CountingIo::default());
    let data_io: Arc<dyn kvist_store::StorageIo> = Arc::clone(&counting) as _;
    let wal_io: Arc<dyn kvist_store::StorageIo> = Arc::new(SimIo::new());
    let store = KvistStore::open_with_io(
        Arc::clone(&data_io),
        Arc::clone(&wal_io),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s1 = Session::new(store.clone(), "main");
    let mut s2 = Session::new(store.clone(), "main");
    s1.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY);
         INSERT INTO users SELECT g FROM generate_series(1, 500) g;
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, pad TEXT);
         CREATE INDEX orders_uid_idx ON orders (user_id);
         INSERT INTO orders SELECT g, (g % 500) + 1, repeat('p', 200) FROM generate_series(1, 3000) g;
         CREATE TABLE audit (id INT PRIMARY KEY);",
    )
    .unwrap();

    // 1. Two-session SERIALIZABLE with disjoint keys: both commit cleanly (no false 40001).
    s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    let c1 = fmt_rows(
        &s1.execute_sql(
            "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id = 1)",
        )
        .unwrap(),
    );
    assert_eq!(c1, vec![vec!["6"]]);
    // s2 inserts an order for disjoint user_id = 9999 and commits.
    s2.execute_sql("INSERT INTO orders VALUES (99999, 9999, 'disjoint')")
        .unwrap();
    // s1 writes to another table and commits: must NOT fail with 40001!
    s1.execute_sql("INSERT INTO audit VALUES (1); COMMIT;")
        .unwrap();

    // Colliding key (user_id = 1) under SERIALIZABLE MUST conflict with 40001.
    s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE")
        .unwrap();
    s1.execute_sql(
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id = 1)",
    )
    .unwrap();
    s2.execute_sql("INSERT INTO orders VALUES (99998, 1, 'collide')")
        .unwrap();
    let err = s1
        .execute_sql("INSERT INTO audit VALUES (2); COMMIT;")
        .unwrap_err();
    assert_eq!(
        err.sqlstate(),
        "40001",
        "expected 40001 conflict, got {err:?}"
    );
    let _ = s1.execute_sql("ROLLBACK");

    // 2. Page reads of the 1-key aggregate inside BEGIN stay an index lookup (far below a full scan).
    store.checkpoint().unwrap();
    drop(s1);
    drop(s2);
    drop(store);

    let cold_idx = KvistStore::open_with_io(
        Arc::clone(&data_io),
        Arc::clone(&wal_io),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s_idx = Session::new(cold_idx, "main");
    s_idx
        .execute_sql("SELECT count(*) FROM users WHERE id = 2")
        .unwrap();
    s_idx.execute_sql("BEGIN").unwrap();
    let p0 = counting.reads.load(std::sync::atomic::Ordering::SeqCst);
    let c_idx = fmt_rows(
        &s_idx
            .execute_sql(
                "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id = 2)",
            )
            .unwrap(),
    );
    let idx_pages = counting.reads.load(std::sync::atomic::Ordering::SeqCst) - p0;
    assert_eq!(c_idx, vec![vec!["6"]]);
    s_idx.execute_sql("COMMIT").unwrap();
    drop(s_idx);

    let cold_full = KvistStore::open_with_io(
        Arc::clone(&data_io),
        Arc::clone(&wal_io),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s_full = Session::new(cold_full, "main");
    s_full
        .execute_sql("SELECT count(*) FROM users WHERE id = 2")
        .unwrap();
    s_full.execute_sql("BEGIN").unwrap();
    let p1 = counting.reads.load(std::sync::atomic::Ordering::SeqCst);
    let c_full = fmt_rows(
        &s_full
            .execute_sql("SELECT count(pad) FROM orders WHERE user_id + 0 = 2")
            .unwrap(),
    );
    let full_pages = counting.reads.load(std::sync::atomic::Ordering::SeqCst) - p1;
    assert_eq!(c_full, vec![vec!["6"]]);
    s_full.execute_sql("COMMIT").unwrap();

    assert!(
        full_pages >= 50 && idx_pages * 4 < full_pages,
        "1-key IN agg inside BEGIN should use index lookup, not full scan: idx_pages={idx_pages}, full_pages={full_pages}"
    );
}

/// `NeedsOffload` inside `try_compile_conditions_guarded` (`subqueries_can_wait`) propagates
/// unchanged when ordering multiple conjuncts with a subquery.
#[test]
fn needs_offload_propagates_from_compile_conditions_guarded() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE u (id INT PRIMARY KEY);
         INSERT INTO u SELECT g FROM generate_series(1, 300) g;
         CREATE TABLE o (id INT PRIMARY KEY, uid INT, v INT);
         INSERT INTO o SELECT g, (g % 300) + 1, g % 10 FROM generate_series(1, 600) g;",
    )
    .unwrap();

    // Put the subquery FIRST and a column comparison SECOND so `conditions.is_sorted_by_key(is_late)`
    // is false and `try_compile_conditions_guarded` calls `subqueries_can_wait`.
    let stmt = parse_sql("SELECT count(*) FROM o WHERE uid IN (SELECT id FROM u) AND v = 1")
        .unwrap()
        .pop()
        .unwrap();
    // Sweep fault injection points so at least one hits inside `subqueries_can_wait` (after table load).
    let mut saw_offload = false;
    for at in 1..=12 {
        let res = {
            let _fault = kvist_store::enter_thread_inline_fault_inject(at);
            let _guard = kvist_store::enter_inline_guard();
            s.execute_checked(&stmt, &[], Vec::new(), |_| Ok(()))
        };
        if res.as_ref().is_err_and(SqlError::is_needs_offload) {
            saw_offload = true;
        } else {
            assert!(
                res.is_ok(),
                "expected Ok or NeedsOffload at fault {at}, got {res:?}"
            );
        }
    }
    assert!(saw_offload, "expected NeedsOffload during fault sweep");
    // Retry outside inline guard must succeed cleanly (no poisoned cache).
    let ok = fmt_rows(
        &s.execute_sql("SELECT count(*) FROM o WHERE uid IN (SELECT id FROM u) AND v = 1")
            .unwrap(),
    );
    assert_eq!(ok, vec![vec!["60"]]);
}

/// Measure cold-cache page reads and SERIALIZABLE disjoint-key behavior for 1-key `IN (SELECT ...)`
/// aggregates when the outer table has an active RLS policy.
#[test]
fn rls_outer_1key_in_agg_uses_index_and_serializable_disjoint_commits() {
    use std::sync::atomic::Ordering;

    let counting = Arc::new(CountingIo::default());
    let data_io: Arc<dyn kvist_store::StorageIo> = Arc::clone(&counting) as _;
    let wal_io: Arc<dyn kvist_store::StorageIo> = Arc::new(SimIo::new());
    let store = KvistStore::open_with_io(
        Arc::clone(&data_io),
        Arc::clone(&wal_io),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();

    let mut admin = Session::new(store.clone(), "main");
    admin
        .execute_sql(
            "CREATE TABLE users (id INT PRIMARY KEY, note TEXT);
             INSERT INTO users SELECT g, 'u' || g FROM generate_series(1, 500) g;
             CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, tenant TEXT, amount INT, pad TEXT);
             CREATE INDEX orders_uid_idx ON orders (user_id);
             INSERT INTO orders
             SELECT g, (g % 500) + 1, CASE WHEN (g / 500) % 2 = 0 THEN 't1' ELSE 't2' END, (g % 10) + 1, repeat('p', 200)
             FROM generate_series(1, 3000) g;
             ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
             ALTER TABLE orders FORCE ROW LEVEL SECURITY;
             CREATE POLICY ord_t1 ON orders FOR SELECT TO app USING (tenant = 't1');
             CREATE POLICY ord_ins ON orders FOR INSERT WITH CHECK (true);
             CREATE TABLE audit (id INT PRIMARY KEY);",
        )
        .unwrap();

    // 1. Two-session SERIALIZABLE under RLS with disjoint keys: both commit (no false 40001).
    let mut s1 = Session::new(store.clone(), "main");
    let mut s2 = Session::new(store.clone(), "main");
    s1.execute_sql("SET ROLE app; BEGIN ISOLATION LEVEL SERIALIZABLE;")
        .unwrap();
    let c1 = fmt_rows(
        &s1.execute_sql(
            "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id = 2)",
        )
        .unwrap(),
    );
    assert_eq!(c1, vec![vec!["3"]]);
    // s2 inserts a row for disjoint user_id = 9999 (even in tenant 't1') and commits.
    s2.execute_sql("INSERT INTO orders VALUES (99999, 9999, 't1', 5, 'disjoint')")
        .unwrap();
    s1.execute_sql("INSERT INTO audit VALUES (1); COMMIT;")
        .unwrap();

    // Colliding key (user_id = 2) under SERIALIZABLE + RLS must still raise 40001.
    s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE;")
        .unwrap();
    s1.execute_sql(
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id = 2)",
    )
    .unwrap();
    s2.execute_sql("INSERT INTO orders VALUES (99998, 2, 't1', 5, 'collide')")
        .unwrap();
    let err = s1
        .execute_sql("INSERT INTO audit VALUES (2); COMMIT;")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "40001", "expected 40001, got {err:?}");
    let _ = s1.execute_sql("ROLLBACK");

    store.checkpoint().unwrap();
    drop(admin);
    drop(s1);
    drop(s2);
    drop(store);

    let measure = |in_tx: bool, sql: &str| -> (u64, Vec<Vec<String>>) {
        let cold = KvistStore::open_with_io(
            Arc::clone(&data_io),
            Arc::clone(&wal_io),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(cold, "main");
        s.execute_sql("SET ROLE app").unwrap();
        // Warm catalog + users table so we measure orders page reads.
        s.execute_sql("SELECT count(*) FROM users").unwrap();
        if in_tx {
            s.execute_sql("BEGIN").unwrap();
        }
        let p0 = counting.reads.load(Ordering::SeqCst);
        let rows = fmt_rows(&s.execute_sql(sql).unwrap());
        let pages = counting.reads.load(Ordering::SeqCst) - p0;
        if in_tx {
            s.execute_sql("COMMIT").unwrap();
        }
        (pages, rows)
    };

    let (full_out, full_r) = measure(false, "SELECT count(pad) FROM orders WHERE user_id + 0 = 2");
    let (in_out, in_out_r) = measure(
        false,
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id = 2)",
    );
    let (in_tx, in_tx_r) = measure(
        true,
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id = 2)",
    );
    let (bar_out, bar_out_r) = measure(
        false,
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id = 2) AND 1 / amount >= 0",
    );
    let (bar_tx, bar_tx_r) = measure(
        true,
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE id = 2) AND 1 / amount >= 0",
    );
    let (any_out, any_out_r) = measure(
        false,
        "SELECT count(*) FROM orders WHERE user_id = ANY (SELECT id FROM users WHERE id = 2)",
    );
    let (any_tx, any_tx_r) = measure(
        true,
        "SELECT count(*) FROM orders WHERE user_id = ANY (SELECT id FROM users WHERE id = 2)",
    );
    let (unidx_sub_out, unidx_sub_out_r) = measure(
        false,
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE note = 'u2')",
    );
    let (unidx_sub_tx, unidx_sub_tx_r) = measure(
        true,
        "SELECT count(*) FROM orders WHERE user_id IN (SELECT id FROM users WHERE note = 'u2')",
    );

    for r in [
        &full_r,
        &in_out_r,
        &in_tx_r,
        &bar_out_r,
        &bar_tx_r,
        &any_out_r,
        &any_tx_r,
        &unidx_sub_out_r,
        &unidx_sub_tx_r,
    ] {
        assert_eq!(r, &vec![vec!["4".to_string()]]);
    }
    assert!(
        full_out >= 50
            && in_out * 4 < full_out
            && in_tx * 4 < full_out
            && unidx_sub_out * 4 < full_out
            && unidx_sub_tx * 4 < full_out,
        "1-key IN agg under RLS should use index outside & inside tx: full={full_out}, in_out={in_out}, in_tx={in_tx}, unidx_sub_out={unidx_sub_out}, unidx_sub_tx={unidx_sub_tx}"
    );
    assert!(
        bar_out * 4 < full_out && bar_tx * 4 < full_out,
        "1-key IN agg + barrier under RLS should use index: full={full_out}, bar_out={bar_out}, bar_tx={bar_tx}"
    );
    let _ = (any_out, any_tx);
}
