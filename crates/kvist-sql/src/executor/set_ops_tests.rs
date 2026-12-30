//! Correctness, path-selection, and trap-coverage tests for `EXCEPT` and `INTERSECT` with compact
//! typed `foldhash` sets and parallel streaming.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

use super::set_ops::{DISABLE_SET_OP_FAST, SET_OP_HITS};
use super::*;
use crate::memory::GlobalMemoryBudget;

fn new_store() -> KvistStore {
    let io = || Arc::new(SimIo::new());
    KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default()).unwrap()
}

fn fmt_sorted(res: &[QueryResult]) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> = res
        .last()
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
        .collect();
    rows.sort();
    rows
}

fn assert_matches_baseline(
    s: &mut Session,
    sql: &str,
) -> (Vec<Vec<String>>, (usize, usize, usize)) {
    SET_OP_HITS.set((0, 0, 0));
    let fast = fmt_sorted(&s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
    let hits = SET_OP_HITS.get();
    DISABLE_SET_OP_FAST.set(true);
    let slow = fmt_sorted(&s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}")));
    DISABLE_SET_OP_FAST.set(false);
    assert_eq!(fast, slow, "set-op mismatch for: {sql}");
    (fast, hits)
}

#[test]
fn except_and_intersect_streaming_precedence_and_distinct_on() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, grp INT, role TEXT);
         INSERT INTO users SELECT
             g,
             g % 25,
             CASE WHEN g % 3 = 0 THEN 'admin' ELSE 'user' END
         FROM generate_series(1, 300) g;
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, status TEXT, grp INT);
         INSERT INTO orders SELECT
             g,
             CASE WHEN g % 50 = 0 THEN NULL ELSE ((g - 1) % 240) + 1 END,
             CASE WHEN g % 4 = 0 THEN 'refunded' ELSE 'paid' END,
             g % 20
         FROM generate_series(1, 700) g;
         CREATE TABLE comments (id INT PRIMARY KEY, user_id INT);
         INSERT INTO comments SELECT
             g,
             CASE WHEN g % 60 = 0 THEN NULL ELSE ((g - 1) % 260) + 1 END
         FROM generate_series(1, 600) g;",
    )
    .unwrap();

    // 1. Both-sides parallel streaming EXCEPT (`users EXCEPT orders`).
    let (rows, hits) = assert_matches_baseline(
        &mut s,
        "SELECT id FROM users EXCEPT SELECT user_id FROM orders",
    );
    assert_eq!(rows.len(), 60);
    assert_eq!(hits.0, 1, "expected both-side streaming hit, got {hits:?}");

    // 2. Both-sides parallel streaming INTERSECT with WHERE.
    let (rows, hits) = assert_matches_baseline(
        &mut s,
        "SELECT user_id FROM orders WHERE status = 'refunded' INTERSECT SELECT user_id FROM comments",
    );
    assert!(!rows.is_empty());
    assert_eq!(hits.0, 1, "expected both-side streaming hit, got {hits:?}");

    // 3. Multi-column EXCEPT / INTERSECT (streaming).
    let (_, hits) = assert_matches_baseline(
        &mut s,
        "SELECT id, grp FROM users EXCEPT SELECT user_id, grp FROM orders",
    );
    assert_eq!(hits.0, 1);
    let (_, hits) = assert_matches_baseline(
        &mut s,
        "SELECT user_id, grp FROM orders INTERSECT SELECT id, grp FROM users",
    );
    assert_eq!(hits.0, 1);

    // 4. Right-only streaming (indexed left `id <= 280` + full right table).
    let (_, hits) = assert_matches_baseline(
        &mut s,
        "SELECT id FROM users WHERE id <= 280 EXCEPT SELECT user_id FROM orders",
    );
    assert_eq!(hits.1, 1, "expected right-only streaming hit, got {hits:?}");

    // 5. Operator precedence (PostgreSQL: INTERSECT binds tighter than UNION/EXCEPT;
    //    EXCEPT is left-associative).
    for q in [
        "SELECT id FROM users EXCEPT SELECT user_id FROM orders EXCEPT SELECT user_id FROM comments",
        "SELECT id FROM users EXCEPT SELECT user_id FROM orders INTERSECT SELECT user_id FROM comments",
        "(SELECT id FROM users EXCEPT SELECT user_id FROM orders) INTERSECT SELECT user_id FROM comments",
        "SELECT id FROM users INTERSECT SELECT user_id FROM comments EXCEPT SELECT user_id FROM orders WHERE status = 'refunded'",
        "SELECT id FROM users WHERE role = 'admin' UNION SELECT user_id FROM comments EXCEPT SELECT user_id FROM orders",
        // NULL equality semantics (NULL = NULL in EXCEPT and INTERSECT, deduped to 1 NULL)
        "SELECT user_id FROM orders EXCEPT SELECT id FROM users",
        "SELECT user_id FROM orders EXCEPT SELECT user_id FROM comments",
        "SELECT user_id FROM orders INTERSECT SELECT user_id FROM comments",
        // Empty sides / all-match / 0-match
        "SELECT id FROM users WHERE id < 0 EXCEPT SELECT user_id FROM orders",
        "SELECT id FROM users EXCEPT SELECT user_id FROM orders WHERE id < 0",
        "SELECT id FROM users WHERE id < 0 INTERSECT SELECT user_id FROM orders",
        "SELECT id FROM users INTERSECT SELECT user_id FROM orders WHERE id < 0",
        // Query leaves with DISTINCT ON, ORDER BY + LIMIT, OFFSET -> must skip streaming & stay exact!
        "(SELECT DISTINCT ON (grp) id FROM users ORDER BY grp, id DESC) EXCEPT SELECT user_id FROM orders",
        "SELECT id FROM users EXCEPT (SELECT DISTINCT ON (grp) user_id FROM orders ORDER BY grp, id)",
        "(SELECT id FROM users ORDER BY id DESC LIMIT 40) INTERSECT (SELECT user_id FROM orders ORDER BY id LIMIT 200)",
        "SELECT id FROM users EXCEPT (SELECT user_id FROM orders ORDER BY id LIMIT 50 OFFSET 10)",
        // EXCEPT ALL / INTERSECT ALL stay exact
        "SELECT grp FROM users EXCEPT ALL SELECT grp FROM orders",
        "SELECT grp FROM users INTERSECT ALL SELECT grp FROM orders",
    ] {
        assert_matches_baseline(&mut s, q);
    }

    // Verify DISTINCT ON on right side does NOT hit streaming (hits.0 == 0 && hits.1 == 0).
    let (_, hits) = assert_matches_baseline(
        &mut s,
        "SELECT id FROM users EXCEPT (SELECT DISTINCT ON (grp) user_id FROM orders ORDER BY grp, id)",
    );
    assert_eq!(hits.0 + hits.1, 0, "DISTINCT ON leaf must skip streaming");
}

#[test]
fn except_and_intersect_types_untyped_params_enums_and_floats() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TYPE prio AS ENUM ('low', 'mid', 'high');
         CREATE TABLE a (
             id INT PRIMARY KEY,
             i4 INT4,
             i8 INT8,
             num NUMERIC,
             f8 FLOAT8,
             txt TEXT,
             ch CHAR(4),
             u UUID,
             p prio
         );
         INSERT INTO a SELECT
             g,
             CASE WHEN g % 10 = 0 THEN NULL ELSE g % 80 END,
             CASE WHEN g % 20 = 0 THEN 5000000000::int8 + (g % 3) ELSE (g % 80)::int8 END,
             CASE g % 6 WHEN 0 THEN NULL WHEN 1 THEN -0.0::numeric WHEN 2 THEN 10.00::numeric WHEN 3 THEN 'NaN'::numeric ELSE (g % 50)::numeric END,
             CASE g % 6 WHEN 0 THEN NULL WHEN 1 THEN -0.0::float8 WHEN 2 THEN 0.0::float8 WHEN 3 THEN 'NaN'::float8 ELSE (g % 30)::float8 END,
             CASE WHEN g % 12 = 0 THEN NULL ELSE 's_' || (g % 70) END,
             CASE g % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END,
             md5((g % 70)::text)::uuid,
             CASE g % 3 WHEN 0 THEN 'low'::prio WHEN 1 THEN 'mid'::prio ELSE 'high'::prio END
         FROM generate_series(1, 550) g;

         CREATE TABLE b (
             id INT PRIMARY KEY,
             i4 INT4,
             i8 INT8,
             num NUMERIC,
             f8 FLOAT8,
             vc VARCHAR(16),
             ch CHAR(4),
             u UUID,
             p prio
         );
         INSERT INTO b SELECT
             g,
             CASE WHEN g % 15 = 0 THEN NULL ELSE g % 50 END,
             CASE WHEN g = 20 THEN 5000000000::int8 ELSE (g % 50)::int8 END,
             CASE g % 7 WHEN 0 THEN NULL WHEN 1 THEN 0.00::numeric WHEN 2 THEN 10.0::numeric WHEN 3 THEN 'NaN'::numeric ELSE (g % 40)::numeric END,
             CASE g % 7 WHEN 0 THEN NULL WHEN 1 THEN 0.0::float8 WHEN 2 THEN -0.0::float8 WHEN 3 THEN 'NaN'::float8 ELSE (g % 20)::float8 END,
             CASE WHEN g % 15 = 0 THEN NULL ELSE 's_' || (g % 50) END,
             CASE g % 2 WHEN 0 THEN 'a' ELSE 'b' END,
             md5((g % 50)::text)::uuid,
             CASE g % 3 WHEN 0 THEN 'low'::prio WHEN 1 THEN 'mid'::prio ELSE 'high'::prio END
         FROM generate_series(1, 600) g;",
    )
    .unwrap();

    for q in [
        "SELECT i4 FROM a EXCEPT SELECT i8 FROM b",
        "SELECT i8 FROM a INTERSECT SELECT i4 FROM b",
        "SELECT i8 FROM a EXCEPT SELECT i8 FROM b",
        "SELECT i4 FROM a EXCEPT SELECT num FROM b",
        "SELECT num FROM a INTERSECT SELECT num FROM b",
        "SELECT f8 FROM a EXCEPT SELECT f8 FROM b",
        "SELECT f8 FROM a INTERSECT SELECT f8 FROM b",
        "SELECT txt FROM a EXCEPT SELECT vc FROM b",
        "SELECT ch FROM a INTERSECT SELECT ch FROM b",
        "SELECT u FROM a EXCEPT SELECT u FROM b",
        // Untyped literal / NULL literal on left must fall back & coerce cleanly
        "SELECT '10' EXCEPT SELECT i4 FROM b",
        "SELECT NULL INTERSECT SELECT i4 FROM b",
        // Enum ordering in WHERE (`with_enum_order`: 'low' < 'mid' < 'high', not alphabetical)
        "SELECT i4 FROM a WHERE p > 'low'::prio EXCEPT SELECT i4 FROM b WHERE p > 'mid'::prio",
        "SELECT p FROM a WHERE p > 'low'::prio INTERSECT SELECT p FROM b WHERE p >= 'mid'::prio",
    ] {
        assert_matches_baseline(&mut s, q);
    }

    // Untyped parameter `$1` in projection must fall back cleanly and coerce to right's type.
    let stmt_p = crate::parser::parse_one("SELECT $1 EXCEPT SELECT i4 FROM b").unwrap();
    SET_OP_HITS.set((0, 0, 0));
    let fast_p = fmt_sorted(&[s
        .execute_checked(&stmt_p, &[Value::Text("75".into())], vec![None], |_| Ok(()))
        .unwrap()]);
    assert_eq!(SET_OP_HITS.get().0 + SET_OP_HITS.get().1, 0);
    DISABLE_SET_OP_FAST.set(true);
    let slow_p = fmt_sorted(&[s
        .execute_checked(&stmt_p, &[Value::Text("75".into())], vec![None], |_| Ok(()))
        .unwrap()]);
    DISABLE_SET_OP_FAST.set(false);
    assert_eq!(fast_p, slow_p);
    assert_eq!(fast_p, vec![vec!["75"]]);

    // Untyped parameter `$1` in WHERE clause of a streaming candidate.
    let stmt_w =
        crate::parser::parse_one("SELECT i4 FROM a WHERE i4 > $1 EXCEPT SELECT i4 FROM b").unwrap();
    SET_OP_HITS.set((0, 0, 0));
    let fast_w = fmt_sorted(&[s
        .execute_checked(&stmt_w, &[Value::Text("40".into())], vec![None], |_| Ok(()))
        .unwrap()]);
    assert_eq!(SET_OP_HITS.get().0 + SET_OP_HITS.get().1, 0);
    DISABLE_SET_OP_FAST.set(true);
    let slow_w = fmt_sorted(&[s
        .execute_checked(&stmt_w, &[Value::Text("40".into())], vec![None], |_| Ok(()))
        .unwrap()]);
    DISABLE_SET_OP_FAST.set(false);
    assert_eq!(fast_w, slow_w);

    // Composite values (`ROW(NULL, NULL)` vs SQL `NULL` vs distinct composite values) stay exact.
    s.execute_sql(
        "CREATE TYPE pair AS (x INT, y INT);
         CREATE TABLE ca (id INT PRIMARY KEY, p pair);
         INSERT INTO ca VALUES (1, NULL), (2, ROW(NULL, NULL)::pair), (3, ROW(1, NULL)::pair), (4, ROW(1, 2)::pair);
         CREATE TABLE cb (id INT PRIMARY KEY, p pair);
         INSERT INTO cb VALUES (1, ROW(NULL, NULL)::pair), (2, ROW(1, 2)::pair);",
    )
    .unwrap();
    for q in [
        "SELECT p FROM ca EXCEPT SELECT p FROM cb",
        "SELECT p FROM ca INTERSECT SELECT p FROM cb",
    ] {
        assert_matches_baseline(&mut s, q);
    }
}

#[test]
fn except_intersect_tx_rls_as_of_memory_tracking_and_offload() {
    let store = new_store();
    let global = Arc::new(GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut s = Session::new(store.clone(), "main").with_memory_budget(Arc::clone(&global));
    s.execute_sql(
        "CREATE TABLE a (id INT PRIMARY KEY, tenant INT, divisor INT, pad TEXT);
         INSERT INTO a SELECT
             g,
             CASE WHEN g <= 300 THEN 1 ELSE 2 END,
             CASE WHEN g <= 300 THEN 1 ELSE 0 END,
             repeat('a', 200) || g
         FROM generate_series(1, 550) g;
         CREATE TABLE b (id INT PRIMARY KEY, a_id INT, tenant INT, divisor INT, pad TEXT);
         INSERT INTO b SELECT
             g,
             ((g - 1) % 450) + 1,
             CASE WHEN g <= 350 THEN 1 ELSE 2 END,
             CASE WHEN g <= 350 THEN 1 ELSE 0 END,
             repeat('b', 200) || g
         FROM generate_series(1, 600) g;",
    )
    .unwrap();
    let pre_rls = store.branch_head("main").unwrap();

    // Same-transaction writes on both sides
    s.execute_sql(
        "BEGIN;
         INSERT INTO a VALUES (999, 1, 1, 'new_a');
         INSERT INTO b VALUES (9001, 500, 1, 1, 'new_b');
         DELETE FROM b WHERE a_id = 1;",
    )
    .unwrap();
    assert_matches_baseline(&mut s, "SELECT id FROM a EXCEPT SELECT a_id FROM b");
    s.execute_sql("ROLLBACK").unwrap();

    // `is_tracking_reads()` (live query read tracking) must skip streaming and stay exact.
    SET_OP_HITS.set((0, 0, 0));
    s.track_reads = true;
    let tracked = s
        .execute_sql("SELECT id FROM a EXCEPT SELECT a_id FROM b")
        .unwrap();
    s.track_reads = false;
    assert_eq!(
        SET_OP_HITS.get().0 + SET_OP_HITS.get().1,
        0,
        "read tracking must skip streaming"
    );
    let plain = s
        .execute_sql("SELECT id FROM a EXCEPT SELECT a_id FROM b")
        .unwrap();
    assert_eq!(fmt_sorted(&tracked), fmt_sorted(&plain));

    // Memory tracking: normal completion, parallel worker error, and tight `work_mem` OOM all
    // return `global.used_bytes()` cleanly to 0.
    assert_eq!(global.used_bytes(), 0);
    let div_err =
        s.execute_sql("SELECT id FROM a EXCEPT SELECT a_id FROM b WHERE 1 / (id - 300) = 999");
    assert!(div_err.is_err(), "expected division-by-zero error");
    assert_eq!(global.used_bytes(), 0);

    s.execute_sql("SET work_mem = '64kB'").unwrap();
    let oom = s
        .execute_sql("SELECT pad FROM a EXCEPT SELECT pad FROM b")
        .unwrap_err();
    assert_eq!(
        oom.sqlstate(),
        "53200",
        "expected OutOfMemory (53200), got {oom:?}"
    );
    s.execute_sql("RESET work_mem").unwrap();
    assert_eq!(global.used_bytes(), 0);

    // NeedsOffload propagation unchanged + retry succeeds (no cache poisoned).
    let stmt = parse_sql("SELECT id FROM a EXCEPT SELECT a_id FROM b")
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
    let after = fmt_sorted(
        &s.execute_sql("SELECT id FROM a EXCEPT SELECT a_id FROM b")
            .unwrap(),
    );
    assert_eq!(after.len(), 100);

    // RLS on both tables + leakproof order (`1 / divisor = 1` must not error on hidden rows!)
    // + `SET kvist.as_of_commit` enforcing HEAD RLS policies (#471).
    s.execute_sql(
        "ALTER TABLE a ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_a ON a FOR ALL TO alice USING (tenant = 1);
         ALTER TABLE b ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_b ON b FOR ALL TO alice USING (tenant = 1);
         SET ROLE alice;",
    )
    .unwrap();
    assert_matches_baseline(
        &mut s,
        "SELECT id FROM a WHERE 1 / divisor = 1 EXCEPT SELECT a_id FROM b WHERE 1 / divisor = 1",
    );
    assert_matches_baseline(
        &mut s,
        "SELECT id FROM a WHERE 1 / divisor = 1 INTERSECT SELECT a_id FROM b WHERE 1 / divisor = 1",
    );

    // Time-travel `SET kvist.as_of_commit` before RLS was enabled must STILL enforce HEAD RLS!
    s.execute_sql(&format!("SET kvist.as_of_commit = {}", pre_rls.0))
        .unwrap();
    assert_matches_baseline(&mut s, "SELECT id FROM a EXCEPT SELECT a_id FROM b");
    s.execute_sql("SET kvist.as_of_commit = 'latest'").unwrap();
}
