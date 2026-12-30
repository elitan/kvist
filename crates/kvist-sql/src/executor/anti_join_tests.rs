//! Correctness and path-selection tests for `LEFT JOIN ... WHERE r.col IS NULL` anti-join
//! (streaming parallel anti-join and hash anti-join).

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

use super::anti_join::{ANTI_JOIN_HITS, DISABLE_ANTI_JOIN};
use super::*;
use crate::memory::GlobalMemoryBudget;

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

fn assert_matches_full_join(s: &mut Session, sql: &str) -> (Vec<Vec<String>>, (usize, usize)) {
    ANTI_JOIN_HITS.set((0, 0));
    let fast = fmt_rows(&s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
    let hits = ANTI_JOIN_HITS.get();
    DISABLE_ANTI_JOIN.set(true);
    let slow = fmt_rows(&s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
    DISABLE_ANTI_JOIN.set(false);
    assert_eq!(fast, slow, "anti-join mismatch for: {sql}");
    (fast, hits)
}

#[test]
fn streaming_and_hash_anti_join_core_cases() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, role TEXT, lim INT);
         INSERT INTO users SELECT
             g,
             CASE WHEN g % 3 = 0 THEN 'admin' WHEN g % 3 = 1 THEN 'vip' ELSE 'user' END,
             g % 20
         FROM generate_series(1, 300) g;
         CREATE TABLE orders (
             id INT PRIMARY KEY,
             user_id INT,
             req INT NOT NULL,
             x INT,
             note TEXT
         );
         -- Users 1..=250 have orders; users 251..=300 have none. Some orders have NULL user_id or NULL note.
         INSERT INTO orders SELECT
             g,
             CASE WHEN g % 40 = 0 THEN NULL ELSE ((g - 1) % 250) + 1 END,
             g,
             g % 30,
             CASE WHEN g % 5 = 0 THEN NULL ELSE 'n' || g END
         FROM generate_series(1, 800) g;",
    )
    .unwrap();

    // 1. Primary key tested IS NULL -> streaming anti-join hits!
    let (cnt, hits) = assert_matches_full_join(
        &mut s,
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL",
    );
    assert_eq!(cnt, vec![vec!["50"]]);
    assert_eq!(hits.0, 1, "expected streaming anti-join hit, got {hits:?}");

    // 2. NOT NULL column tested IS NULL -> streaming anti-join hits!
    let (cnt, hits) = assert_matches_full_join(
        &mut s,
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.req IS NULL",
    );
    assert_eq!(cnt, vec![vec!["50"]]);
    assert_eq!(hits.0, 1);

    // 3. Join column itself tested IS NULL -> streaming anti-join hits!
    let (cnt, hits) = assert_matches_full_join(
        &mut s,
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.user_id IS NULL",
    );
    assert_eq!(cnt, vec![vec!["50"]]);
    assert_eq!(hits.0, 1);

    // 4. Nullable non-join column tested IS NULL -> MUST NOT use anti-join!
    let (rows, hits) = assert_matches_full_join(
        &mut s,
        "SELECT u.id, o.id, o.note FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.note IS NULL ORDER BY u.id, o.id",
    );
    assert_eq!(
        hits,
        (0, 0),
        "nullable non-join column must not trigger anti-join"
    );
    // Matched rows with o.note IS NULL still keep non-NULL o.id!
    assert!(rows.iter().any(|r| r[1] != "NULL" && r[2] == "NULL"));

    // 5. OR around the test -> MUST NOT use anti-join!
    let (_, hits) = assert_matches_full_join(
        &mut s,
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL OR u.role = 'admin'",
    );
    assert_eq!(hits, (0, 0));

    // 6. Selected columns of the missing side are all NULL.
    let (sel, hits) = assert_matches_full_join(
        &mut s,
        "SELECT u.id, o.id, o.user_id, o.req, o.note FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL ORDER BY u.id LIMIT 5",
    );
    assert_eq!(hits.0, 1);
    assert_eq!(
        sel,
        vec![
            vec!["251", "NULL", "NULL", "NULL", "NULL"],
            vec!["252", "NULL", "NULL", "NULL", "NULL"],
            vec!["253", "NULL", "NULL", "NULL", "NULL"],
            vec!["254", "NULL", "NULL", "NULL", "NULL"],
            vec!["255", "NULL", "NULL", "NULL", "NULL"],
        ]
    );

    // 7. Extra conditions in ON (right-only, left-only, cross-table) and WHERE.
    for q in [
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND o.x > 15 WHERE o.id IS NULL",
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND u.role = 'vip' WHERE o.id IS NULL",
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND 1 / (u.id - 260) > 0 WHERE o.id IS NULL",
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND o.x > u.lim WHERE o.id IS NULL",
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL AND u.role = 'admin'",
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL AND o.x IS NULL",
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL AND o.x = 5",
        "SELECT u.role, count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL GROUP BY u.role ORDER BY u.role",
        "SELECT u.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL LIMIT 10",
        // Derived table on right (Tier B hash anti-join via join column)
        "SELECT count(*) FROM users u LEFT JOIN (SELECT user_id, x FROM orders WHERE x > 10) o ON o.user_id = u.id WHERE o.user_id IS NULL",
        // Empty left / empty right
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL AND u.id < 0",
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND o.x < 0 WHERE o.id IS NULL",
    ] {
        assert_matches_full_join(&mut s, q);
    }
    // Cross-table residual ON must hit Tier B (hash anti-join).
    let (_, hits) = assert_matches_full_join(
        &mut s,
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND o.x > u.lim WHERE o.id IS NULL",
    );
    assert_eq!(hits, (0, 1), "expected Tier B hash anti-join hit");
}

#[test]
fn anti_join_multiple_joins() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE accounts (id INT PRIMARY KEY, active BOOL);
         INSERT INTO accounts SELECT g, g % 2 = 0 FROM generate_series(1, 50) g;
         CREATE TABLE users (id INT PRIMARY KEY, acct_id INT);
         INSERT INTO users SELECT g, (g % 50) + 1 FROM generate_series(1, 300) g;
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT);
         INSERT INTO orders SELECT g, ((g - 1) % 240) + 1 FROM generate_series(1, 600) g;
         CREATE TABLE profiles (id INT PRIMARY KEY, user_id INT, order_id INT, bio TEXT);
         INSERT INTO profiles SELECT g, g, g, 'b' || g FROM generate_series(1, 300) g;",
    )
    .unwrap();

    for q in [
        // INNER JOIN followed by anti-join
        "SELECT count(*) FROM accounts a JOIN users u ON u.acct_id = a.id LEFT JOIN orders o ON o.user_id = u.id WHERE a.active AND o.id IS NULL",
        // Anti-join followed by another LEFT JOIN not referencing o
        "SELECT u.id, o.id, p.bio FROM users u LEFT JOIN orders o ON o.user_id = u.id LEFT JOIN profiles p ON p.user_id = u.id WHERE o.id IS NULL ORDER BY u.id LIMIT 10",
        // Later LEFT JOIN references o -> still exact
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id LEFT JOIN profiles p ON p.order_id = o.id WHERE o.id IS NULL",
        // Later RIGHT JOIN -> must NOT drop rows prematurely
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id RIGHT JOIN profiles p ON p.user_id = u.id WHERE o.id IS NULL",
    ] {
        assert_matches_full_join(&mut s, q);
    }
}

#[test]
fn anti_join_cross_types_floats_enums_and_multi_key() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TYPE prio AS ENUM ('low', 'mid', 'high');
         CREATE TABLE l (
             id INT PRIMARY KEY,
             i4 INT4,
             i8 INT8,
             num NUMERIC,
             f8 FLOAT8,
             txt TEXT,
             ch CHAR(4),
             u UUID,
             k2 INT,
             p prio
         );
         INSERT INTO l SELECT
             g,
             CASE WHEN g % 15 = 0 THEN NULL ELSE g % 100 END,
             CASE WHEN g % 25 = 0 THEN 5000000000::int8 + (g % 3) ELSE (g % 100)::int8 END,
             CASE g % 8 WHEN 0 THEN NULL WHEN 1 THEN -0.0::numeric WHEN 2 THEN 10.00::numeric WHEN 3 THEN 10.5::numeric WHEN 4 THEN 'NaN'::numeric ELSE (g % 100)::numeric END,
             CASE g % 6 WHEN 0 THEN NULL WHEN 1 THEN -0.0::float8 WHEN 2 THEN 0.0::float8 WHEN 3 THEN 'NaN'::float8 ELSE (g % 30)::float8 END,
             CASE WHEN g % 12 = 0 THEN NULL ELSE 't_' || (g % 80) END,
             CASE g % 4 WHEN 0 THEN 'a' WHEN 1 THEN 'b' WHEN 2 THEN 'c' ELSE 'd' END,
             md5((g % 80)::text)::uuid,
             g % 5,
             CASE g % 3 WHEN 0 THEN 'low'::prio WHEN 1 THEN 'mid'::prio ELSE 'high'::prio END
         FROM generate_series(1, 250) g;

         CREATE TABLE r (
             id INT PRIMARY KEY,
             i4 INT4,
             i8 INT8,
             num NUMERIC,
             f8 FLOAT8,
             vc VARCHAR(16),
             ch CHAR(4),
             u UUID,
             k2 INT,
             p prio
         );
         INSERT INTO r SELECT
             g,
             g % 70,
             CASE WHEN g = 10 THEN 5000000000::int8 ELSE (g % 70)::int8 END,
             CASE g % 10 WHEN 0 THEN NULL WHEN 1 THEN 0.00::numeric WHEN 2 THEN 10.0::numeric WHEN 3 THEN 'NaN'::numeric ELSE (g % 70)::numeric END,
             CASE g % 7 WHEN 0 THEN NULL WHEN 1 THEN 0.0::float8 WHEN 2 THEN -0.0::float8 WHEN 3 THEN 'NaN'::float8 ELSE (g % 20)::float8 END,
             't_' || (g % 60),
             CASE g % 2 WHEN 0 THEN 'a' ELSE 'b' END,
             md5((g % 60)::text)::uuid,
             g % 5,
             CASE g % 3 WHEN 0 THEN 'low'::prio WHEN 1 THEN 'mid'::prio ELSE 'high'::prio END
         FROM generate_series(1, 500) g;",
    )
    .unwrap();

    for q in [
        "SELECT count(*) FROM l LEFT JOIN r ON r.i8 = l.i4 WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.i4 = l.i8 WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.i8 = l.i8 WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.i4 = l.num WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.num = l.i4 WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.f8 = l.f8 WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.f8 = l.num WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.num = l.f8 WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.vc = l.txt WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.ch = l.ch WHERE r.id IS NULL",
        "SELECT count(*) FROM l LEFT JOIN r ON r.u = l.u WHERE r.id IS NULL",
        // Multi-key anti-join
        "SELECT count(*) FROM l LEFT JOIN r ON r.i4 = l.i4 AND r.k2 = l.k2 WHERE r.id IS NULL",
        // Enum ordering in ON + ORDER BY (`with_enum_order`)
        "SELECT l.p, count(*) FROM l LEFT JOIN r ON r.i4 = l.i4 AND r.p > 'low'::prio WHERE r.id IS NULL GROUP BY l.p ORDER BY l.p",
    ] {
        assert_matches_full_join(&mut s, q);
    }
}

#[test]
fn anti_join_tx_rls_as_of_memory_and_offload() {
    let store = new_store();
    let global = Arc::new(GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut s = Session::new(store.clone(), "main").with_memory_budget(Arc::clone(&global));
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, tenant INT, pad TEXT);
         INSERT INTO users SELECT g, CASE WHEN g <= 100 THEN 1 ELSE 2 END, 'u' || g FROM generate_series(1, 250) g;
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, tenant INT, divisor INT, pad TEXT);
         INSERT INTO orders SELECT
             g,
             ((g - 1) % 200) + 1,
             CASE WHEN g <= 400 THEN 1 ELSE 2 END,
             CASE WHEN g <= 400 THEN 1 ELSE 0 END,
             repeat('p', 200) || g
         FROM generate_series(1, 600) g;",
    )
    .unwrap();
    let pre_rls = store.branch_head("main").unwrap();

    // Same-transaction writes on both sides
    s.execute_sql(
        "BEGIN;
         INSERT INTO users VALUES (999, 1, 'u999');
         INSERT INTO orders VALUES (9001, 250, 1, 1, 'new');
         DELETE FROM orders WHERE user_id = 1;",
    )
    .unwrap();
    assert_matches_full_join(
        &mut s,
        "SELECT u.id FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL ORDER BY u.id",
    );
    s.execute_sql("ROLLBACK").unwrap();

    // Memory tracking: releases cleanly on success, on parallel worker error, and enforces work_mem OOM.
    assert_matches_full_join(
        &mut s,
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL",
    );
    assert_eq!(global.used_bytes(), 0);

    // Parallel worker error (division by zero) must release every worker's reservation!
    let div_err = s.execute_sql(
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND 1 / (o.id - 300) = 999 WHERE o.id IS NULL",
    );
    assert!(div_err.is_err(), "expected division-by-zero error");
    assert_eq!(global.used_bytes(), 0);

    // Tight work_mem must fail with OutOfMemory (53200) inside streaming anti-join and release all bytes.
    s.execute_sql("SET work_mem = '64kB'").unwrap();
    let oom = s
        .execute_sql(
            "SELECT count(*) FROM users u LEFT JOIN orders o ON o.pad = u.pad WHERE o.id IS NULL",
        )
        .unwrap_err();
    assert_eq!(
        oom.sqlstate(),
        "53200",
        "expected OutOfMemory (53200) under tight work_mem, got {oom:?}"
    );
    s.execute_sql("RESET work_mem").unwrap();
    assert_eq!(global.used_bytes(), 0);

    // NeedsOffload propagation
    let stmt = parse_sql(
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL",
    )
    .unwrap()
    .pop()
    .unwrap();
    let res = {
        let _fault = kvist_store::enter_thread_inline_fault_inject(1);
        let _guard = kvist_store::enter_inline_guard();
        s.execute_checked(&stmt, &[], Vec::new(), |_| Ok(()))
    };
    assert!(
        res.as_ref().is_err_and(SqlError::is_needs_offload),
        "expected NeedsOffload, got {res:?}"
    );

    // RLS on both tables + leakproof check (`1 / o.divisor = 1` must not error on hidden rows!)
    s.execute_sql(
        "ALTER TABLE users ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_u ON users FOR ALL TO alice USING (tenant = 1);
         ALTER TABLE orders ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_o ON orders FOR ALL TO alice USING (tenant = 1);
         SET ROLE alice;",
    )
    .unwrap();
    assert_matches_full_join(
        &mut s,
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id AND 1 / o.divisor = 1 WHERE o.id IS NULL",
    );

    // Time-travel `SET kvist.as_of_commit` before RLS was enabled must STILL enforce HEAD RLS!
    s.execute_sql(&format!("SET kvist.as_of_commit = {}", pre_rls.0))
        .unwrap();
    assert_matches_full_join(
        &mut s,
        "SELECT count(*) FROM users u LEFT JOIN orders o ON o.user_id = u.id WHERE o.id IS NULL",
    );
    s.execute_sql("SET kvist.as_of_commit = 'latest'").unwrap();
}

/// Regression tests for review findings on both streaming and hash anti-join paths:
/// 1. Composite columns (and domains over composites) can evaluate `IS NULL` to true for a real
///    match (`ROW(NULL, NULL)`), even when `NOT NULL`, PK, or join key, so anti-join must skip them.
/// 2. Non-leakproof residual `ON` predicates (e.g. `1 / re.div = 1`) must still raise errors on
///    later rows in the same hash bucket instead of hiding them by stopping at the first match.
#[test]
fn anti_join_composite_is_null_and_failing_on_errors() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TYPE pair AS (a INT, b INT);
         CREATE DOMAIN pair_dom AS pair;
         CREATE TABLE u (id INT PRIMARY KEY);
         INSERT INTO u VALUES (1), (2);
         CREATE TABLE r_small (id INT PRIMARY KEY, uid INT, p pair NOT NULL, pd pair_dom NOT NULL);
         INSERT INTO r_small VALUES
             (1, 1, ROW(NULL, NULL)::pair, ROW(NULL, NULL)::pair_dom);
         -- Large right table (> MIN_ROWS) to exercise the streaming anti-join candidate check too.
         CREATE TABLE r_big (id INT PRIMARY KEY, uid INT, p pair NOT NULL, pd pair_dom NOT NULL);
         INSERT INTO r_big SELECT
             g,
             CASE WHEN g = 1 THEN 1 ELSE 100 + g END,
             CASE WHEN g = 1 THEN ROW(NULL, NULL)::pair ELSE ROW(g, g)::pair END,
             CASE WHEN g = 1 THEN ROW(NULL, NULL)::pair_dom ELSE ROW(g, g)::pair_dom END
         FROM generate_series(1, 600) g;",
    )
    .unwrap();

    // 1. Composite NOT NULL, domain over composite, and composite join key on both small (hash)
    //    and large (streaming) right tables must NOT drop the real `(1, 1)` match!
    for (tbl, col) in [
        ("r_small", "p"),
        ("r_small", "pd"),
        ("r_big", "p"),
        ("r_big", "pd"),
    ] {
        let sql = format!(
            "SELECT u.id, r.id FROM u LEFT JOIN {tbl} r ON r.uid = u.id WHERE r.{col} IS NULL ORDER BY u.id"
        );
        let (rows, hits) = assert_matches_full_join(&mut s, &sql);
        assert_eq!(rows, vec![vec!["1", "1"], vec!["2", "NULL"]], "{sql}");
        assert_eq!(hits, (0, 0), "composite column must skip anti-join: {sql}");
    }

    // Composite column used as the join key itself (with derived table + plain table).
    s.execute_sql(
        "CREATE TABLE u_comp (id INT PRIMARY KEY, p pair);
         INSERT INTO u_comp VALUES (1, ROW(NULL, NULL)::pair), (2, ROW(1, 2)::pair);
         CREATE TABLE r_comp (id INT PRIMARY KEY, p pair NOT NULL);
         INSERT INTO r_comp SELECT
             g,
             CASE WHEN g = 1 THEN ROW(NULL, NULL)::pair ELSE ROW(g, g)::pair END
         FROM generate_series(1, 600) g;",
    )
    .unwrap();
    let (_, hits) = assert_matches_full_join(
        &mut s,
        "SELECT u.id, r.id FROM u_comp u LEFT JOIN r_comp r ON r.p = u.p WHERE r.p IS NULL ORDER BY u.id",
    );
    assert_eq!(hits, (0, 0));

    // 2. Failing ON predicate on a later row in the same hash bucket must raise 22012 on both
    //    small (hash anti-join) and large (streaming + hash) tables!
    s.execute_sql(
        "CREATE TABLE le (id INT PRIMARY KEY, k INT);
         INSERT INTO le VALUES (1, 1), (2, 1);
         CREATE TABLE re_small (id INT PRIMARY KEY, uid INT, div INT);
         INSERT INTO re_small VALUES (1, 1, 1), (2, 1, 0);
         CREATE TABLE re_big (id INT PRIMARY KEY, uid INT, div INT);
         INSERT INTO re_big SELECT
             g,
             CASE WHEN g <= 2 THEN 1 ELSE 100 + g END,
             CASE WHEN g = 2 THEN 0 ELSE 1 END
         FROM generate_series(1, 600) g;",
    )
    .unwrap();

    for sql in [
        // Hash anti-join with cross-table residual ON (`1 / re.div = le.k`): row 1 matches first,
        // row 2 in the same bucket divides by zero -> MUST raise 22012!
        "SELECT le.id FROM le LEFT JOIN re_small re ON re.uid = le.id AND 1 / re.div = le.k WHERE re.id IS NULL",
        "SELECT le.id FROM le LEFT JOIN re_big re ON re.uid = le.id AND 1 / re.div = le.k WHERE re.id IS NULL",
        // Right-only failing ON on streaming anti-join (`1 / re.div = 1`): MUST raise 22012!
        "SELECT le.id FROM le LEFT JOIN re_big re ON re.uid = le.id AND 1 / re.div = 1 WHERE re.id IS NULL",
        "SELECT le.id FROM le LEFT JOIN re_small re ON re.uid = le.id AND 1 / re.div = 1 WHERE re.id IS NULL",
    ] {
        let fast_err = s.execute_sql(sql).unwrap_err();
        DISABLE_ANTI_JOIN.set(true);
        let slow_err = s.execute_sql(sql).unwrap_err();
        DISABLE_ANTI_JOIN.set(false);
        assert_eq!(
            fast_err.sqlstate(),
            "22012",
            "fast path must raise 22012 for: {sql}"
        );
        assert_eq!(
            slow_err.sqlstate(),
            "22012",
            "slow path must raise 22012 for: {sql}"
        );
    }
}
