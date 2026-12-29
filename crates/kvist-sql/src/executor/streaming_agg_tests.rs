//! Differential and edge-case tests for single-table streaming `GROUP BY` using shared `Groups` /
//! `Totals` against the general aggregation path (`DISABLE_STREAMING_AGG`).

use std::cell::Cell;
use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

use super::*;

thread_local! {
    /// Force `plan_streaming_agg` to return `None` so tests can compare against the general path.
    pub(crate) static DISABLE_STREAMING_AGG: Cell<bool> = const { Cell::new(false) };
    /// Number of queries completed by `run_streaming_agg`.
    pub(crate) static STREAMING_AGG_HITS: Cell<usize> = const { Cell::new(0) };
}

fn new_store() -> KvistStore {
    let io = || Arc::new(SimIo::new());
    KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default()).unwrap()
}

fn seed_session() -> Session {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "SET statement_timeout = '60s';
         CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TYPE pair_t AS (a INT, b TEXT);
         CREATE TABLE items (
             id INT PRIMARY KEY,
             g_small INT,
             g_many INT,
             t_small TEXT,
             t_many TEXT,
             u UUID,
             ts TIMESTAMP,
             f FLOAT8,
             num NUMERIC,
             flag BOOL,
             m mood,
             j JSONB,
             arr INT[],
             p pair_t,
             val INT,
             big BIGINT,
             pad CHAR(4),
             wide TEXT
         );
         INSERT INTO items SELECT
             i,
             CASE WHEN i % 17 = 0 THEN NULL ELSE i % 10 END,
             CASE WHEN i % 23 = 0 THEN NULL ELSE (i * 37) % 120 END,
             CASE WHEN i % 19 = 0 THEN NULL ELSE 's' || (i % 7) END,
             CASE WHEN i % 29 = 0 THEN NULL ELSE 'k' || ((i * 13) % 80) END,
             CASE WHEN i % 31 = 0 THEN NULL ELSE md5(((i * 11) % 60)::text)::uuid END,
             CASE WHEN i % 37 = 0 THEN NULL ELSE '2024-01-01'::timestamp + ((i % 40) * interval '1 hour') END,
             CASE i % 8 WHEN 0 THEN NULL WHEN 1 THEN -0.0::float8 WHEN 2 THEN 0.0::float8 WHEN 3 THEN 'NaN'::float8 ELSE ((i % 16) * 0.25)::float8 END,
             CASE i % 6 WHEN 0 THEN NULL WHEN 1 THEN 1.0::numeric WHEN 2 THEN 1.00::numeric ELSE ((i % 20) * 0.5)::numeric END,
             CASE WHEN i % 5 = 0 THEN NULL ELSE (i % 2 = 0) END,
             CASE i % 4 WHEN 0 THEN NULL WHEN 1 THEN 'happy'::mood WHEN 2 THEN 'sad'::mood ELSE 'ok'::mood END,
             CASE WHEN i % 9 = 0 THEN NULL ELSE jsonb_build_object('k', i % 15) END,
             CASE WHEN i % 11 = 0 THEN NULL ELSE ARRAY[i % 5, i % 3] END,
             CASE WHEN i % 13 = 0 THEN NULL ELSE ROW(i % 6, 'p' || (i % 3))::pair_t END,
             CASE WHEN i % 7 = 0 THEN NULL ELSE (i % 50) - 25 END,
             CASE WHEN i % 10 = 0 THEN NULL ELSE (i % 7)::bigint * 1000000000000000::bigint END,
             CASE i % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'a ' ELSE 'a  ' END,
             repeat('w', 40) || (i % 5)
         FROM generate_series(1, 2600) i;
         CREATE TABLE empty_t (id INT PRIMARY KEY, k INT, t TEXT, v INT);",
    )
    .unwrap();
    s
}

type SnapshotResult = Result<(Vec<(String, DataType)>, Vec<Vec<String>>), &'static str>;

fn run_snapshot(s: &mut Session, sql: &str) -> SnapshotResult {
    let fmt = |v: &Value| match v {
        Value::Null => "NULL".to_string(),
        Value::Float64(f) if f.is_nan() => "NaN".to_string(),
        Value::Float64(f) => format!("{:?}", f),
        v => v.to_pg_text(),
    };
    let res = s.execute_sql(sql).map(|mut out| {
        let r = out.pop().unwrap();
        let cols = r
            .columns
            .into_iter()
            .map(|c| (c.name, c.data_type))
            .collect();
        let rows = r
            .rows
            .into_iter()
            .map(|row| row.iter().map(fmt).collect())
            .collect();
        (cols, rows)
    });
    res.map_err(|e| e.sqlstate())
}

fn assert_matches_general(s: &mut Session, sql: &str) {
    let streaming = run_snapshot(s, sql);
    DISABLE_STREAMING_AGG.set(true);
    let general = run_snapshot(s, sql);
    DISABLE_STREAMING_AGG.set(false);
    assert_eq!(streaming, general, "mismatch for SQL: {sql}");
}

struct Rng(u64);

impl Rng {
    fn next_usize(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % n
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.next_usize(items.len())]
    }
}

#[test]
fn randomized_streaming_group_by_matches_general_path() {
    let mut s = seed_session();
    let mut rng = Rng(0x517c_c1b7_2722_0a95);

    let keys = [
        "g_small",
        "g_many",
        "t_small",
        "t_many",
        "u",
        "ts",
        "f",
        "num",
        "flag",
        "m",
        "j",
        "arr",
        "p",
        "pad",
        "g_small + 1",
        "CASE WHEN val > 0 THEN 'pos' ELSE 'nonpos' END",
    ];
    let aggs = [
        "count(*)",
        "count(val)",
        "count(t_small)",
        "count(DISTINCT val)",
        "count(DISTINCT t_small)",
        "sum(val)",
        "avg(val)",
        "sum(big)",
        "sum(num)",
        "avg(num)",
        "sum(f)",
        "avg(f)",
        "min(val)",
        "max(val)",
        "min(t_many)",
        "max(t_many)",
        "min(m)",
        "max(m)",
        "min(u)",
        "max(ts)",
        "bool_and(flag)",
        "bool_or(flag)",
        "bit_and(val)",
        "bit_or(val)",
        "bit_xor(val)",
        "sum(val + 2)",
    ];
    let wheres = [
        "",
        "WHERE id > 100",
        "WHERE val > 0 AND g_small IS NOT NULL",
        "WHERE g_many < 50",
        "WHERE t_small = 's1' OR t_small IS NULL",
        "WHERE id < 0",
        "WHERE id <= 10",
    ];

    for _ in 0..350 {
        let n_keys = rng.next_usize(3) + 1;
        let mut gcols = Vec::with_capacity(n_keys);
        for _ in 0..n_keys {
            let k = rng.pick(&keys);
            if !gcols.contains(&k) {
                gcols.push(k);
            }
        }
        let n_aggs = rng.next_usize(3) + 1;
        let mut proj: Vec<String> = Vec::new();
        // Sometimes omit grouped columns from SELECT list (`kept` empty or partial).
        for (idx, k) in gcols.iter().enumerate() {
            if idx == 0 && rng.next_usize(4) == 0 {
                continue;
            }
            proj.push((*k).to_string());
        }
        for _ in 0..n_aggs {
            proj.push(rng.pick(&aggs).to_string());
        }
        let where_sql = rng.pick(&wheres);
        let order_sql = match rng.next_usize(4) {
            0 => "",
            1 => " ORDER BY 1 LIMIT 15",
            2 => " ORDER BY 1 DESC NULLS FIRST LIMIT 10",
            _ => " ORDER BY 1 LIMIT 5 OFFSET 2",
        };
        let sql = format!(
            "SELECT {} FROM items {} GROUP BY {}{}",
            proj.join(", "),
            where_sql,
            gcols.join(", "),
            order_sql
        );
        assert_matches_general(&mut s, &sql);
    }
}

#[test]
fn edge_cases_exact_order_types_and_values() {
    let mut s = seed_session();
    let cases = [
        // Exact numeric 1.0 vs 1.00 first-seen text preserved in group key.
        "SELECT num, count(*), sum(num), avg(num) FROM items GROUP BY num",
        // -0.0, 0.0, NaN grouping and float sums.
        "SELECT f, count(*), sum(f), avg(f), min(f), max(f) FROM items GROUP BY f",
        // Byte-exact text and trailing spaces (`CHAR(4)`).
        "SELECT pad, count(*), min(pad), max(pad) FROM items GROUP BY pad",
        // Enum min/max order.
        "SELECT g_small, min(m), max(m), count(*) FROM items GROUP BY g_small",
        // Jsonb, array, and composite keys.
        "SELECT j, count(*), sum(val) FROM items GROUP BY j",
        "SELECT arr, count(*), sum(val) FROM items GROUP BY arr",
        "SELECT p, count(*), sum(val) FROM items GROUP BY p",
        // Small vs large int & text group transitions (<=32 / >32, <=16 / >16) with NULLs.
        "SELECT g_small, count(*), sum(val) FROM items GROUP BY g_small",
        "SELECT g_many, count(*), sum(val), avg(val) FROM items GROUP BY g_many",
        "SELECT t_small, count(*), sum(val) FROM items GROUP BY t_small",
        "SELECT t_many, count(*), sum(val) FROM items GROUP BY t_many",
        // UUID & Timestamp typed keys.
        "SELECT u, count(*), min(id), max(id) FROM items GROUP BY u",
        "SELECT ts, count(*), sum(val) FROM items GROUP BY ts",
        // Bigint sum overflowing i64 -> Numeric promotion.
        "SELECT g_small, sum(big), avg(big) FROM items GROUP BY g_small",
        // Empty `kept` (grouped column not in projection).
        "SELECT count(*), sum(val) FROM items GROUP BY g_many",
        // Duplicate column references and arithmetic in projection.
        "SELECT g_small, g_small, g_small + 10, count(*) + sum(val) FROM items GROUP BY g_small",
        // Empty table with and without GROUP BY.
        "SELECT k, count(*), sum(v) FROM empty_t GROUP BY k",
        "SELECT count(*), sum(v), avg(v), min(t), max(t) FROM empty_t",
        // Multi-column key with NULLs and mixed types.
        "SELECT g_small, t_small, u, count(*) FROM items GROUP BY g_small, t_small, u",
        // Error in WHERE / SELECT list (division by zero).
        "SELECT g_small, count(*) FROM items WHERE 1 / (id - 10) > 0 GROUP BY g_small",
        "SELECT g_small, 1 / (count(*) - count(*)) FROM items GROUP BY g_small",
    ];
    for sql in cases {
        assert_matches_general(&mut s, sql);
    }
}

#[test]
fn short_rows_after_add_column_default_406() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE short_t (id INT PRIMARY KEY, k INT);
         INSERT INTO short_t SELECT i, i % 50 FROM generate_series(1, 2500) i;
         ALTER TABLE short_t ADD COLUMN tag TEXT DEFAULT 'def-tag';
         ALTER TABLE short_t ADD COLUMN weight INT DEFAULT 7;
         INSERT INTO short_t SELECT i, i % 50, 'new-' || (i % 5), 3 FROM generate_series(2501, 2700) i;",
    )
    .unwrap();

    for sql in [
        "SELECT tag, count(*), sum(weight) FROM short_t GROUP BY tag",
        "SELECT k, tag, count(*), sum(weight), avg(weight) FROM short_t GROUP BY k, tag",
        "SELECT weight, count(*) FROM short_t GROUP BY weight",
    ] {
        assert_matches_general(&mut s, sql);
    }
}

#[test]
fn pending_writes_savepoints_and_as_of() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE tx_t (id INT PRIMARY KEY, k INT, t TEXT, v INT);
         INSERT INTO tx_t SELECT i, i % 60, 't' || (i % 40), i % 10 FROM generate_series(1, 2400) i;",
    )
    .unwrap();
    let before = run_snapshot(&mut s, "SELECT k, count(*), sum(v) FROM tx_t GROUP BY k");

    s.execute_sql(
        "BEGIN;
         INSERT INTO tx_t VALUES (3000, 999, 'added', 100), (3001, NULL, NULL, 50);
         UPDATE tx_t SET v = v + 10 WHERE id <= 50;
         DELETE FROM tx_t WHERE id BETWEEN 100 AND 150;",
    )
    .unwrap();
    assert_matches_general(&mut s, "SELECT k, count(*), sum(v) FROM tx_t GROUP BY k");
    assert_matches_general(&mut s, "SELECT t, count(*), sum(v) FROM tx_t GROUP BY t");

    s.execute_sql("SAVEPOINT sp1; INSERT INTO tx_t VALUES (3002, 999, 'rolled', 500);")
        .unwrap();
    assert_matches_general(&mut s, "SELECT k, count(*), sum(v) FROM tx_t GROUP BY k");
    s.execute_sql("ROLLBACK TO SAVEPOINT sp1;").unwrap();
    assert_matches_general(&mut s, "SELECT k, count(*), sum(v) FROM tx_t GROUP BY k");
    s.execute_sql("ROLLBACK;").unwrap();

    let after = run_snapshot(&mut s, "SELECT k, count(*), sum(v) FROM tx_t GROUP BY k");
    assert_eq!(before, after);

    // Table-level `AS OF` snapshot must see the pre-update state identically on both paths.
    let ts_before = s.execute_sql("SELECT now()").unwrap().pop().unwrap().rows[0][0].to_pg_text();
    std::thread::sleep(std::time::Duration::from_millis(20));
    s.execute_sql("UPDATE tx_t SET v = v + 1000 WHERE id <= 200;")
        .unwrap();
    let as_of_sql = format!("SELECT k, count(*), sum(v) FROM tx_t AS OF '{ts_before}' GROUP BY k");
    assert_matches_general(&mut s, &as_of_sql);
    let as_of_res = run_snapshot(&mut s, &as_of_sql);
    assert_eq!(before, as_of_res);
}

#[test]
fn serializable_conflict_and_prepared_params() {
    let store = new_store();
    let mut s1 = Session::new(store.clone(), "main");
    let mut s2 = Session::new(store, "main");
    s1.execute_sql(
        "CREATE TABLE ser_t (id INT PRIMARY KEY, k INT, v INT);
         INSERT INTO ser_t SELECT i, i % 50, i % 10 FROM generate_series(1, 2200) i;",
    )
    .unwrap();

    // Prepared/parameterized statement (`$1`).
    let stmt = crate::parse_one(
        "SELECT k, count(*), sum(v) FROM ser_t WHERE v > $1 GROUP BY k ORDER BY k LIMIT 5",
    )
    .unwrap();
    let r1 = s1.execute_stmt(&stmt, &[Value::Int64(5)]).unwrap();
    DISABLE_STREAMING_AGG.set(true);
    let r2 = s1.execute_stmt(&stmt, &[Value::Int64(5)]).unwrap();
    DISABLE_STREAMING_AGG.set(false);
    assert_eq!(r1.rows, r2.rows);
    assert_eq!(r1.columns.len(), r2.columns.len());

    // SERIALIZABLE read range must be recorded when streaming GROUP BY runs in a transaction.
    s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE;")
        .unwrap();
    s2.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE;")
        .unwrap();
    s1.execute_sql("SELECT k, count(*) FROM ser_t GROUP BY k")
        .unwrap();
    s2.execute_sql("SELECT k, count(*) FROM ser_t GROUP BY k")
        .unwrap();
    s1.execute_sql("INSERT INTO ser_t VALUES (5000, 1, 1)")
        .unwrap();
    s2.execute_sql("INSERT INTO ser_t VALUES (5001, 2, 2)")
        .unwrap();
    s1.execute_sql("COMMIT;").unwrap();
    let err = s2.execute_sql("COMMIT;").unwrap_err();
    assert_eq!(err.sqlstate(), "40001");
}

#[test]
fn live_query_read_tracking_and_forget_column_mask() {
    let mut s = seed_session();

    // Live query tracking falls back cleanly and still returns identical results.
    let expected = run_snapshot(
        &mut s,
        "SELECT g_many, count(*), sum(val) FROM items GROUP BY g_many",
    );
    s.execute_sql("SET kvist.track_reads = on;").unwrap();
    let tracked = run_snapshot(
        &mut s,
        "SELECT g_many, count(*), sum(val) FROM items GROUP BY g_many",
    );
    let has_reads = s.last_read_set.borrow().as_ref().is_some_and(|rs| {
        !rs.ranges.is_empty() || !rs.keys.is_empty() || !rs.full_table_scans.is_empty()
    });
    s.execute_sql("SET kvist.track_reads = off;").unwrap();
    assert_eq!(tracked, expected);
    assert!(has_reads);

    // `forget_column` confirms `mask` covers kept columns (retry fills `missed_column`).
    for col in ["t_many", "g_many", "val"] {
        s.forget_column = Some(col.to_string());
        let sql = "SELECT t_many, g_many, sum(val) FROM items GROUP BY t_many, g_many";
        let got = run_snapshot(&mut s, sql);
        assert!(
            !s.missed_column.take().is_empty(),
            "expected miss for {col}"
        );
        s.forget_column = None;
        let want = run_snapshot(&mut s, sql);
        assert_eq!(got, want, "mismatch after retry for {col}");
    }
}

#[test]
fn cancel_interrupt_and_single_core_preview_branch() {
    let mut s = seed_session();

    // Preview branch (`BranchTier::Standard`) while protected branch is busy runs on 1 core
    // and returns identical rows and order.
    let protected = Arc::new(std::sync::atomic::AtomicUsize::new(1));
    s.limits.tier = BranchTier::Standard;
    s.interrupt.set_protected_active_counter(protected);
    assert_matches_general(
        &mut s,
        "SELECT g_many, count(*), sum(val) FROM items GROUP BY g_many",
    );
    assert_matches_general(
        &mut s,
        "SELECT t_many, count(*), min(u) FROM items GROUP BY t_many",
    );

    // Terminated/cancelled interrupt aborts streaming GROUP BY promptly.
    s.interrupt.terminate();
    let err = s
        .execute_sql("SELECT g_many, count(*) FROM items GROUP BY g_many")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");
}

#[test]
fn unexpected_stored_value_kinds_promote_without_error() {
    use crate::catalog::encode_row_key;
    use crate::numeric::PgNumeric;
    use crate::types::encode_row;
    use kvist_store::WriteBatch;

    // Test both in the first scan part (id = 5) and in a later scan part (id = 2590).
    for target_id in [5i64, 2590i64] {
        let mut s = Session::new(new_store(), "main");
        s.execute_sql(
            "CREATE TABLE odd_t (id INT PRIMARY KEY, ki INT, kt TEXT, ku UUID, v INT);
             INSERT INTO odd_t SELECT i, i % 40, 'k' || (i % 40), md5((i % 40)::text)::uuid, i % 10
             FROM generate_series(1, 2600) i;",
        )
        .unwrap();

        let table = s.load_table_cached("odd_t").unwrap().unwrap();
        let raw_key = s.scope_physical_key(&encode_row_key(table.id, &[Value::Int64(target_id)]));

        // Overwrite row with "wrong" value kinds: Numeric in INT key, Int64 in TEXT key,
        // Text in UUID key, and Numeric in INT sum/avg column.
        let mixed_row = vec![
            Value::Int64(target_id),
            Value::Numeric(PgNumeric::parse("42.5").unwrap()),
            Value::Int64(999),
            Value::Text("legacy-uuid-text".into()),
            Value::Numeric(PgNumeric::parse("1.25").unwrap()),
        ];
        let mut batch = WriteBatch::new("main");
        batch.put(raw_key.clone(), encode_row(&mixed_row));
        s.store().commit(batch).unwrap();

        for sql in [
            "SELECT ki, count(*), sum(v), avg(v) FROM odd_t GROUP BY ki",
            "SELECT kt, count(*), sum(v), avg(v) FROM odd_t GROUP BY kt",
            "SELECT ku, count(*), sum(v), avg(v) FROM odd_t GROUP BY ku",
            "SELECT ki, count(*) FROM odd_t GROUP BY ki",
            "SELECT kt, count(*) FROM odd_t GROUP BY kt",
            "SELECT ku, count(*) FROM odd_t GROUP BY ku",
            "SELECT id % 50, sum(v), avg(v) FROM odd_t GROUP BY 1",
        ] {
            assert_matches_general(&mut s, sql);
        }

        // Also test a genuinely non-summable Text value inside INT column `v`: must raise
        // PostgreSQL 42883 (same as general path), never an internal error.
        let bad_sum_row = vec![
            Value::Int64(target_id),
            Value::Int64(1),
            Value::Text("k1".into()),
            Value::Uuid(uuid::Uuid::nil()),
            Value::Text("not-a-number".into()),
        ];
        let mut batch2 = WriteBatch::new("main");
        batch2.put(raw_key, encode_row(&bad_sum_row));
        s.store().commit(batch2).unwrap();

        assert_matches_general(&mut s, "SELECT ki, sum(v) FROM odd_t GROUP BY ki");
        let err = s
            .execute_sql("SELECT ki, sum(v) FROM odd_t GROUP BY ki")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "42883");
    }
}

#[test]
fn rls_policy_group_by_distinct_and_having_see_only_visible_rows() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE allowed_tenants (role_name TEXT, tenant_id INT);
         INSERT INTO allowed_tenants VALUES ('app_user', 1), ('other_user', 2);
         CREATE TABLE rls_t (
             id INT PRIMARY KEY,
             tenant_id INT NOT NULL,
             k INT NOT NULL,
             t TEXT NOT NULL,
             v INT NOT NULL,
             pin INT NOT NULL
         );
         INSERT INTO rls_t SELECT
             i,
             1 + (i % 4),
             i % 50,
             't' || (i % 40),
             i % 10,
             CASE WHEN 1 + (i % 4) = 1 THEN 1 ELSE 0 END
         FROM generate_series(1, 2400) i;
         ALTER TABLE rls_t ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_plain ON rls_t FOR SELECT TO app_user USING (tenant_id = 1);",
    )
    .unwrap();

    // Expected sums/counts when only tenant_id = 1 is visible (600 of 2400 rows).
    let expected_total = run_snapshot(
        &mut s,
        "SELECT count(*), sum(v) FROM rls_t WHERE tenant_id = 1",
    );

    s.execute_sql("SET ROLE app_user;").unwrap();
    let queries = [
        "SELECT k, count(*), sum(v) FROM rls_t GROUP BY k ORDER BY k",
        "SELECT t, count(*), sum(v) FROM rls_t GROUP BY t ORDER BY t",
        "SELECT k, t, count(*) FROM rls_t GROUP BY k, t ORDER BY k, t",
        "SELECT DISTINCT k FROM rls_t ORDER BY k",
        "SELECT DISTINCT t FROM rls_t ORDER BY t",
        "SELECT k, count(*), sum(v) FROM rls_t GROUP BY k HAVING count(*) > 5 ORDER BY k",
        // Leaky predicate must not run on hidden rows (pin = 0 for tenant_id != 1).
        "SELECT k, count(*) FROM rls_t WHERE 1 / pin > 0 GROUP BY k ORDER BY k",
    ];
    assert_eq!(
        run_snapshot(&mut s, "SELECT count(*), sum(v) FROM rls_t"),
        expected_total
    );
    for sql in queries {
        assert_matches_general(&mut s, sql);
    }

    // Switch to a subquery policy and re-verify all queries.
    s.execute_sql(
        "RESET ROLE;
         DROP POLICY p_plain ON rls_t;
         CREATE POLICY p_subq ON rls_t FOR SELECT TO app_user
             USING (tenant_id IN (SELECT tenant_id FROM allowed_tenants WHERE role_name = current_user));
         SET ROLE app_user;",
    )
    .unwrap();
    assert_eq!(
        run_snapshot(&mut s, "SELECT count(*), sum(v) FROM rls_t"),
        expected_total
    );
    for sql in queries {
        assert_matches_general(&mut s, sql);
    }
}

#[test]
fn having_pure_functions_and_select_distinct_match_general_path() {
    let mut s = seed_session();
    let cases = [
        // HAVING with GROUP BY (compiled and non-compiled predicates, filtering out all/some/none).
        "SELECT g_small, count(*), sum(val) FROM items GROUP BY g_small HAVING count(*) > 200",
        "SELECT g_many, count(*), sum(val) FROM items GROUP BY g_many HAVING sum(val) > 50 ORDER BY 3 DESC, 1 LIMIT 15",
        "SELECT g_many, count(*) FROM items GROUP BY g_many HAVING count(*) > 999999",
        "SELECT t_many, count(*) FROM items GROUP BY t_many HAVING lower(t_many) > 'k40'",
        // HAVING referencing grouped column not in SELECT list.
        "SELECT count(*) FROM items GROUP BY g_small HAVING g_small > 5",
        // HAVING without GROUP BY (non-empty and empty table).
        "SELECT count(*), sum(val) FROM items HAVING count(*) > 100",
        "SELECT count(*), sum(val) FROM items HAVING count(*) < 0",
        "SELECT count(*), sum(v) FROM empty_t HAVING count(*) = 0",
        "SELECT count(*), sum(v) FROM empty_t HAVING count(*) > 0",
        // Error in SELECT must NOT fire for groups filtered out by HAVING.
        "SELECT g_small, 1 / (g_small - 1) FROM items GROUP BY g_small HAVING g_small > 2",
        // Error in HAVING MUST fire even if an earlier group passes HAVING and fails in SELECT.
        "SELECT g_small, 1 / (g_small - 1) FROM items GROUP BY g_small HAVING 1 / (g_small - 2) >= -100",
        // Pure functions & `%` in GROUP BY, WHERE, and aggregate args.
        "SELECT date_trunc('day', ts), count(*), sum(val) FROM items GROUP BY 1",
        "SELECT date_trunc('hour', ts), count(*), sum(abs(val)) FROM items WHERE id % 3 = 0 GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 15",
        "SELECT id % 13, lower(t_small), count(*), sum(val % 7) FROM items GROUP BY 1, 2",
        "SELECT coalesce(g_small, -1), count(*) FROM items GROUP BY 1",
        // SELECT DISTINCT: typed int/text/uuid, multi-col, expressions, edge-case values, empty.
        "SELECT DISTINCT g_small FROM items",
        "SELECT DISTINCT g_many FROM items",
        "SELECT DISTINCT t_many FROM items",
        "SELECT DISTINCT u FROM items",
        "SELECT DISTINCT g_small, t_small FROM items",
        "SELECT DISTINCT date_trunc('day', ts) FROM items",
        "SELECT DISTINCT num FROM items",
        "SELECT DISTINCT f FROM items",
        "SELECT DISTINCT pad FROM items",
        "SELECT DISTINCT m FROM items ORDER BY m",
        "SELECT DISTINCT j FROM items",
        "SELECT DISTINCT arr FROM items",
        "SELECT DISTINCT p FROM items",
        "SELECT DISTINCT 42 FROM items",
        "SELECT DISTINCT 42 FROM empty_t",
        "SELECT DISTINCT k FROM empty_t",
        // SELECT DISTINCT with LIMIT + OFFSET, with and without ORDER BY (high and low cardinality).
        "SELECT DISTINCT g_many FROM items LIMIT 20",
        "SELECT DISTINCT g_many FROM items LIMIT 20 OFFSET 10",
        "SELECT DISTINCT g_small FROM items LIMIT 20",
        "SELECT DISTINCT t_many FROM items WHERE val > 0 LIMIT 15 OFFSET 5",
        "SELECT DISTINCT g_many FROM items ORDER BY g_many DESC LIMIT 20 OFFSET 5",
        "SELECT DISTINCT g_many FROM items LIMIT 0",
        // SELECT DISTINCT ON stays on the general path and still matches.
        "SELECT DISTINCT ON (g_small) g_small, id, val FROM items ORDER BY g_small, id LIMIT 10",
        // SELECT DISTINCT combined with GROUP BY and HAVING.
        "SELECT DISTINCT count(*) FROM items GROUP BY g_small HAVING count(*) > 100",
        // Volatile function stays on general path cleanly.
        "SELECT g_small, count(*) FROM items WHERE random() >= 0.0 GROUP BY g_small",
    ];
    for sql in cases {
        assert_matches_general(&mut s, sql);
    }

    // User-defined function stays on the general path and returns identical results.
    s.execute_sql(
        "CREATE FUNCTION double_it(x INT) RETURNS INT LANGUAGE SQL AS $$ SELECT x * 2 $$;",
    )
    .unwrap();
    for sql in [
        "SELECT double_it(g_small), count(*) FROM items GROUP BY 1",
        "SELECT DISTINCT double_it(g_small) FROM items",
        "SELECT g_small, sum(double_it(val)) FROM items GROUP BY g_small HAVING count(*) > 100",
    ] {
        assert_matches_general(&mut s, sql);
    }
}

#[test]
fn distinct_spelling_order_probe_boundary_having_rls_tx_and_serializable() {
    // 1. DISTINCT spelling & discovery order for -0.0/0.0, NaN, numeric 1.0/1.00, NULLs.
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "CREATE TABLE sp_a (id INT PRIMARY KEY, f FLOAT8, n NUMERIC, k INT, t TEXT);
         INSERT INTO sp_a VALUES
             (1, '-0.0'::float8, 1.0, 30, 'z'),
             (2, '0.0'::float8, 1.00, NULL, NULL),
             (3, 'NaN'::float8, NULL, 10, 'a'),
             (4, 'NaN'::float8, 1.000, 30, 'z'),
             (5, NULL, 1.0, 20, 'm'),
             (6, '-0.0'::float8, NULL, 10, 'a');
         CREATE TABLE sp_b (id INT PRIMARY KEY, f FLOAT8, n NUMERIC);
         INSERT INTO sp_b VALUES
             (1, '0.0'::float8, 1.00),
             (2, '-0.0'::float8, 1.0),
             (3, NULL, NULL),
             (4, 'NaN'::float8, 1.000);",
    )
    .unwrap();
    for sql in [
        "SELECT DISTINCT f FROM sp_a",
        "SELECT DISTINCT n FROM sp_a",
        "SELECT DISTINCT f FROM sp_b",
        "SELECT DISTINCT n FROM sp_b",
        "SELECT DISTINCT k FROM sp_a",
        "SELECT DISTINCT t FROM sp_a",
        "SELECT DISTINCT k, t FROM sp_a",
        "SELECT DISTINCT f, n FROM sp_a",
    ] {
        assert_matches_general(&mut s, sql);
    }
    // Verify exact first-seen spelling is returned.
    assert_eq!(
        run_snapshot(&mut s, "SELECT DISTINCT n FROM sp_a")
            .unwrap()
            .1,
        vec![vec!["1.0"], vec!["NULL"]]
    );
    assert_eq!(
        run_snapshot(&mut s, "SELECT DISTINCT n FROM sp_b")
            .unwrap()
            .1,
        vec![vec!["1.00"], vec!["NULL"]]
    );
    assert_eq!(
        run_snapshot(&mut s, "SELECT DISTINCT f FROM sp_a")
            .unwrap()
            .1,
        vec![vec!["-0.0"], vec!["NaN"], vec!["NULL"]]
    );
    assert_eq!(
        run_snapshot(&mut s, "SELECT DISTINCT f FROM sp_b")
            .unwrap()
            .1,
        vec![vec!["0.0"], vec!["NULL"], vec!["NaN"]]
    );

    // 2. LIMIT + OFFSET across the 4,096-row early-stop probe cap, and errors before/after stop.
    s.execute_sql(
        "CREATE TABLE probe_t (id INT PRIMARY KEY, k INT, d INT);
         INSERT INTO probe_t SELECT
             i,
             CASE WHEN i <= 4500 THEN (i % 5) + 1 ELSE 100 + (i % 40) END,
             CASE WHEN i = 4800 THEN 0 ELSE 1 END
         FROM generate_series(1, 5200) i;",
    )
    .unwrap();
    for sql in [
        // Hits the 4,096-row probe cap (only 5 groups in first 4,500 rows) and falls back cleanly.
        "SELECT DISTINCT k FROM probe_t LIMIT 10",
        "SELECT DISTINCT k FROM probe_t LIMIT 10 OFFSET 3",
        // Fewer total distinct values than LIMIT.
        "SELECT DISTINCT k FROM probe_t WHERE id <= 4500 LIMIT 10 OFFSET 2",
        // Satisfied well within the probe cap.
        "SELECT DISTINCT k FROM probe_t LIMIT 3 OFFSET 1",
        // With ORDER BY, early stop does not apply, so row 4800's error fires identically.
        "SELECT DISTINCT k FROM probe_t WHERE 1 / d > 0 ORDER BY k LIMIT 3",
        "SELECT DISTINCT k + (1 / d) FROM probe_t ORDER BY 1 LIMIT 3",
    ] {
        assert_matches_general(&mut s, sql);
    }
    // Error BEFORE early stop (row 3 has d = 0): both streaming and general raise 22012.
    s.execute_sql(
        "CREATE TABLE err_early (id INT PRIMARY KEY, d INT);
         INSERT INTO err_early SELECT i, CASE WHEN i = 3 THEN 0 ELSE 1 END
         FROM generate_series(1, 500) i;",
    )
    .unwrap();
    for sql in [
        "SELECT DISTINCT id FROM err_early WHERE 1 / d > 0 LIMIT 10",
        "SELECT DISTINCT id + (1 / d) FROM err_early LIMIT 10",
    ] {
        assert_matches_general(&mut s, sql);
        assert_eq!(run_snapshot(&mut s, sql).unwrap_err(), "22012");
    }
    // Error AFTER early stop (rows 1..4500 have 5 distinct k; row 4800 has d = 0):
    // early stop returns 3 rows without scanning row 4800 (matching PostgreSQL 18).
    assert_eq!(
        run_snapshot(
            &mut s,
            "SELECT DISTINCT k FROM probe_t WHERE 1 / d > 0 LIMIT 3"
        )
        .unwrap()
        .1
        .len(),
        3
    );
    assert_eq!(
        run_snapshot(&mut s, "SELECT DISTINCT k + (1 / d) FROM probe_t LIMIT 3")
            .unwrap()
            .1
            .len(),
        3
    );

    // 3. HAVING with subquery & HAVING error in a later group vs SELECT error in an earlier group.
    s.execute_sql(
        "CREATE TABLE hav_t (id INT PRIMARY KEY, k INT, txt TEXT);
         INSERT INTO hav_t VALUES
             (1, 1, '10'), (2, 1, '10'),
             (3, 2, 'bad'), (4, 2, 'bad'),
             (5, 3, '30');",
    )
    .unwrap();
    for sql in [
        // Group 1 passes HAVING and would fail SELECT (22012), group 2 fails HAVING (22P02):
        // HAVING runs for all groups before SELECT projection, so 22P02 wins.
        "SELECT k, 1 / (k - 1) FROM hav_t GROUP BY k, txt HAVING txt::int > 0",
        // Subqueries in HAVING (with and without GROUP BY).
        "SELECT k, count(*) FROM hav_t GROUP BY k HAVING count(*) >= (SELECT count(*) / 3 FROM hav_t)",
        "SELECT count(*) FROM hav_t HAVING count(*) > (SELECT 2)",
        "SELECT count(*) FROM hav_t HAVING count(*) > (SELECT 99)",
    ] {
        assert_matches_general(&mut s, sql);
    }
    assert_eq!(
        run_snapshot(
            &mut s,
            "SELECT k, 1 / (k - 1) FROM hav_t GROUP BY k, txt HAVING txt::int > 0"
        )
        .unwrap_err(),
        "22P02"
    );

    // 4. RLS with NO user WHERE where SELECT list fails only on hidden rows (must NOT fail).
    s.execute_sql(
        "CREATE TABLE rls_secret (
             id INT PRIMARY KEY,
             tenant_id INT NOT NULL,
             k INT NOT NULL,
             pin INT NOT NULL
         );
         INSERT INTO rls_secret SELECT
             i,
             CASE WHEN i % 3 = 0 THEN 1 ELSE 2 END,
             i % 25,
             CASE WHEN i % 3 = 0 THEN 1 ELSE 0 END
         FROM generate_series(1, 1500) i;
         ALTER TABLE rls_secret ENABLE ROW LEVEL SECURITY;
         CREATE POLICY rls_only_t1 ON rls_secret FOR SELECT TO rls_reader USING (tenant_id = 1);
         SET ROLE rls_reader;",
    )
    .unwrap();
    for sql in [
        "SELECT DISTINCT 1 / pin, k FROM rls_secret",
        "SELECT DISTINCT 1 / pin, k FROM rls_secret LIMIT 5",
        "SELECT k, sum(1 / pin) FROM rls_secret GROUP BY k ORDER BY k",
        "SELECT k, 1 / min(pin) FROM rls_secret GROUP BY k HAVING count(*) > 5 ORDER BY k",
    ] {
        assert_matches_general(&mut s, sql);
        assert!(
            run_snapshot(&mut s, sql).is_ok(),
            "hidden row leaked: {sql}"
        );
    }
    s.execute_sql("RESET ROLE;").unwrap();

    // 5. Inside a transaction with uncommitted INSERT/UPDATE/DELETE + SAVEPOINT.
    s.execute_sql(
        "BEGIN;
         INSERT INTO sp_a VALUES (7, 2.5, 2.50, 99, 'new'), (8, 2.5, 2.5, 99, 'new');
         UPDATE sp_a SET k = 77 WHERE id = 1;
         DELETE FROM sp_a WHERE id = 3;
         SAVEPOINT sp1;
         INSERT INTO sp_a VALUES (9, 3.5, 3.50, 88, 'sp');",
    )
    .unwrap();
    for sql in [
        "SELECT DISTINCT k FROM sp_a",
        "SELECT DISTINCT k FROM sp_a LIMIT 3",
        "SELECT DISTINCT k FROM sp_a LIMIT 3 OFFSET 1",
        "SELECT k % 10, count(*) FROM sp_a GROUP BY 1 HAVING count(*) >= 1",
        "SELECT DISTINCT n FROM sp_a",
    ] {
        assert_matches_general(&mut s, sql);
    }
    s.execute_sql("ROLLBACK TO SAVEPOINT sp1;").unwrap();
    for sql in [
        "SELECT DISTINCT k FROM sp_a",
        "SELECT DISTINCT k FROM sp_a LIMIT 3",
        "SELECT k, count(*) FROM sp_a GROUP BY k HAVING count(*) >= 2",
    ] {
        assert_matches_general(&mut s, sql);
    }
    s.execute_sql("ROLLBACK;").unwrap();

    // 6. SERIALIZABLE conflict detection for HAVING, pure functions, and early-stop DISTINCT LIMIT.
    let store = new_store();
    let mut s1 = Session::new(store.clone(), "main");
    let mut s2 = Session::new(store, "main");
    s1.execute_sql(
        "CREATE TABLE ser_d (id INT PRIMARY KEY, k INT);
         CREATE TABLE ser_log (id INT PRIMARY KEY);
         INSERT INTO ser_d SELECT i, i FROM generate_series(1, 500) i;",
    )
    .unwrap();
    for (idx, query) in [
        "SELECT DISTINCT k FROM ser_d LIMIT 5",
        "SELECT k % 10, count(*) FROM ser_d GROUP BY 1 HAVING count(*) > 5",
    ]
    .into_iter()
    .enumerate()
    {
        s1.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE;")
            .unwrap();
        s1.execute_sql(query).unwrap();
        // Concurrent session writes a row far past the LIMIT 5 early-stop prefix.
        s2.execute_sql(&format!(
            "INSERT INTO ser_d VALUES ({}, {});",
            10_000 + idx,
            10_000 + idx
        ))
        .unwrap();
        s1.execute_sql(&format!("INSERT INTO ser_log VALUES ({idx});"))
            .unwrap();
        let err = s1.execute_sql("COMMIT;").unwrap_err();
        assert_eq!(
            err.sqlstate(),
            "40001",
            "expected SSI conflict for: {query}"
        );
    }
}

#[test]
fn randomized_having_functions_and_distinct_match_general_path() {
    let mut s = seed_session();
    let mut rng = Rng(0x243f_6a88_85a3_08d3);

    let keys = [
        "g_small",
        "g_many",
        "t_small",
        "t_many",
        "u",
        "ts",
        "f",
        "num",
        "pad",
        "date_trunc('day', ts)",
        "date_trunc('hour', ts)",
        "id % 17",
        "lower(t_small)",
        "coalesce(g_small, -1)",
    ];
    let aggs = [
        "count(*)",
        "count(val)",
        "sum(val)",
        "avg(val)",
        "sum(abs(val))",
        "min(t_small)",
        "max(m)",
        "count(DISTINCT t_small)",
    ];
    let wheres = [
        "",
        "WHERE id % 2 = 0",
        "WHERE lower(t_small) >= 's2' OR t_small IS NULL",
        "WHERE val > -10 AND g_many < 90",
        "WHERE id < 0",
    ];
    let havings = [
        "",
        "HAVING count(*) > 5",
        "HAVING count(*) >= 20",
        "HAVING sum(val) > 0",
        "HAVING count(*) > 99999",
    ];

    for i in 0..200 {
        let where_sql = rng.pick(&wheres);
        let sql = if i % 2 == 0 {
            let k1 = rng.pick(&keys);
            let k2 = rng.pick(&keys);
            let a = rng.pick(&aggs);
            let h = rng.pick(&havings);
            let ord = match rng.next_usize(3) {
                0 => "",
                1 => " ORDER BY 1 LIMIT 15",
                _ => " ORDER BY 2 DESC, 1 LIMIT 10 OFFSET 2",
            };
            if rng.next_usize(3) == 0 && k1 != k2 {
                format!("SELECT {k1}, {k2}, {a} FROM items {where_sql} GROUP BY 1, 2 {h}{ord}")
            } else {
                format!("SELECT {k1}, {a} FROM items {where_sql} GROUP BY 1 {h}{ord}")
            }
        } else {
            let k1 = rng.pick(&keys);
            let k2 = rng.pick(&keys);
            let ord = match rng.next_usize(4) {
                0 => "",
                1 => " LIMIT 20",
                2 => " LIMIT 15 OFFSET 5",
                _ => " ORDER BY 1 LIMIT 15 OFFSET 3",
            };
            if rng.next_usize(3) == 0 && k1 != k2 {
                format!("SELECT DISTINCT {k1}, {k2} FROM items {where_sql}{ord}")
            } else {
                format!("SELECT DISTINCT {k1} FROM items {where_sql}{ord}")
            }
        };
        assert_matches_general(&mut s, &sql);
    }
}

/// Format a result with exact bit patterns for floats so `-0.0` vs `+0.0` and last-ULP rounding
/// differences are caught.
fn run_exact_bytes(s: &mut Session, sql: &str) -> SnapshotResult {
    let fmt = |v: &Value| match v {
        Value::Null => "NULL".to_string(),
        Value::Float64(f) => format!("f64:{:#018x}", f.to_bits()),
        Value::Timestamp(us) => format!("tstz:{us}"),
        Value::LocalTimestamp(us) => format!("ts:{us}"),
        v => v.to_pg_text(),
    };
    s.execute_sql(sql)
        .map(|mut out| {
            let r = out.pop().unwrap();
            let cols = r
                .columns
                .into_iter()
                .map(|c| (c.name, c.data_type))
                .collect();
            let rows = r
                .rows
                .into_iter()
                .map(|row| row.iter().map(fmt).collect())
                .collect();
            (cols, rows)
        })
        .map_err(|e| e.sqlstate())
}

#[test]
fn one_thread_and_multi_thread_identical_for_all_aggregates() {
    let mut s = Session::new(new_store(), "main");
    s.execute_sql(
        "SET statement_timeout = '60s';
         CREATE TYPE mood2 AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE agg_all (
             id INT PRIMARY KEY,
             g INT,
             t TEXT,
             u UUID,
             ts TIMESTAMP,
             tstz TIMESTAMPTZ,
             val INT,
             num NUMERIC,
             f FLOAT8,
             iv INTERVAL,
             flag BOOL,
             m mood2,
             bits INT
         );
         INSERT INTO agg_all SELECT
             i,
             CASE WHEN i % 41 = 0 THEN NULL ELSE i % 35 END,
             CASE WHEN i % 43 = 0 THEN NULL ELSE 'grp_' || (i % 35) END,
             CASE WHEN i % 47 = 0 THEN NULL ELSE md5((i % 35)::text)::uuid END,
             CASE WHEN i % 53 = 0 THEN NULL ELSE '2024-01-01 00:00:00'::timestamp + ((i % 25) * interval '1 hour') END,
             CASE WHEN i % 59 = 0 THEN NULL ELSE '2024-01-01 00:00:00+00'::timestamptz + ((i % 25) * interval '1 hour') END,
             CASE WHEN i % 13 = 0 THEN NULL ELSE (i % 50) - 25 END,
             CASE i % 7
                 WHEN 0 THEN NULL
                 WHEN 1 THEN 1.0::numeric
                 WHEN 2 THEN 1.00::numeric
                 WHEN 3 THEN 'NaN'::numeric
                 ELSE ((i % 19) * 0.125)::numeric
             END,
             CASE i % 9
                 WHEN 0 THEN NULL
                 WHEN 1 THEN '-0.0'::float8
                 WHEN 2 THEN 0.0::float8
                 WHEN 3 THEN 'NaN'::float8
                 WHEN 4 THEN 1e16::float8
                 WHEN 5 THEN -1e16::float8
                 ELSE ((i % 17) * 0.1)::float8
             END,
             CASE WHEN i % 11 = 0 THEN NULL ELSE ((i % 7) * interval '15 minutes') END,
             CASE WHEN i % 5 = 0 THEN NULL ELSE (i % 2 = 0) END,
             CASE i % 4 WHEN 0 THEN NULL WHEN 1 THEN 'happy'::mood2 WHEN 2 THEN 'sad'::mood2 ELSE 'ok'::mood2 END,
             CASE WHEN i % 8 = 0 THEN NULL ELSE (i % 255) END
         FROM generate_series(1, 2600) i;",
    )
    .unwrap();

    // Queries where 1-thread, multi-thread, AND general path must all match bit-for-bit and in
    // exact discovery order.
    let exact_all_three = [
        "SELECT g, count(*), count(val), count(DISTINCT t), sum(val), avg(val) FROM agg_all GROUP BY g",
        "SELECT t, count(*), sum(val), avg(val), min(val), max(val) FROM agg_all GROUP BY t",
        "SELECT u, count(*), sum(val), min(t), max(t) FROM agg_all GROUP BY u",
        "SELECT ts, count(*), sum(val) FROM agg_all GROUP BY ts",
        "SELECT tstz, count(*), sum(val) FROM agg_all GROUP BY tstz",
        "SELECT g, sum(num), avg(num), min(num), max(num) FROM agg_all GROUP BY g",
        "SELECT g, min(f), max(f) FROM agg_all GROUP BY g",
        "SELECT g, sum(iv), avg(iv) FROM agg_all GROUP BY g",
        "SELECT g, bool_and(flag), every(flag), bool_or(flag) FROM agg_all GROUP BY g",
        "SELECT g, bit_and(bits), bit_or(bits), bit_xor(bits) FROM agg_all GROUP BY g",
        "SELECT g, string_agg(t, ','), string_agg(DISTINCT t, '|') FROM agg_all GROUP BY g",
        "SELECT g, array_agg(val), array_agg(DISTINCT val) FROM agg_all GROUP BY g",
        "SELECT g, min(m), max(m) FROM agg_all GROUP BY g",
        "SELECT g, t, count(*), sum(val) FROM agg_all GROUP BY g, t",
        "SELECT date_trunc('day', ts), count(*), sum(val) FROM agg_all GROUP BY 1",
        "SELECT t, count(*), sum(val) FROM agg_all GROUP BY t HAVING count(*) > 60 AND t IS NOT NULL",
        "SELECT t, count(*) FROM agg_all GROUP BY t HAVING sum(val) > 0",
        "SELECT DISTINCT g FROM agg_all",
        "SELECT DISTINCT t FROM agg_all",
        "SELECT DISTINCT u FROM agg_all",
        "SELECT DISTINCT ts FROM agg_all",
        "SELECT DISTINCT tstz FROM agg_all",
        "SELECT DISTINCT num FROM agg_all",
        "SELECT DISTINCT f FROM agg_all",
    ];
    for sql in exact_all_three {
        let multi = run_exact_bytes(&mut s, sql);
        let lone = kvist_store::with_single_scan_thread(|| run_exact_bytes(&mut s, sql));
        DISABLE_STREAMING_AGG.set(true);
        let general = run_exact_bytes(&mut s, sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(lone, multi, "1-thread vs multi-thread mismatch for: {sql}");
        assert_eq!(multi, general, "streaming vs general mismatch for: {sql}");
    }

    // Float sum/avg (non-associative 1e16 + 0.1 - 1e16): fixed 8-part merge order guarantees
    // 1-thread and 8-thread return bit-for-bit identical results regardless of load.
    for sql in [
        "SELECT g, sum(f), avg(f) FROM agg_all WHERE f IS NOT NULL AND f = f GROUP BY g",
        "SELECT t, sum(f), avg(f) FROM agg_all GROUP BY t",
        "SELECT g, sum(f) FROM agg_all GROUP BY g HAVING count(*) > 10",
    ] {
        let multi = run_exact_bytes(&mut s, sql);
        let lone = kvist_store::with_single_scan_thread(|| run_exact_bytes(&mut s, sql));
        assert_eq!(
            lone, multi,
            "float sum/avg must be bit-identical between 1-thread and multi-thread: {sql}"
        );
    }

    // Randomized 3-way check (multi-thread == lone-worker == general path).
    let mut rng = Rng(0x7777_1234_abcd_ef01);
    let keys = ["g", "t", "u", "ts", "tstz", "num", "m"];
    let aggs = [
        "count(*)",
        "sum(val)",
        "avg(val)",
        "sum(num)",
        "min(t)",
        "max(m)",
        "bool_or(flag)",
        "bit_xor(bits)",
        "count(DISTINCT val)",
    ];
    let havings = ["", "HAVING count(*) > 50", "HAVING sum(val) >= 0"];
    for _ in 0..60 {
        let k = rng.pick(&keys);
        let a = rng.pick(&aggs);
        let h = rng.pick(&havings);
        let sql = format!("SELECT {k}, {a} FROM agg_all GROUP BY {k} {h}");
        let multi = run_exact_bytes(&mut s, &sql);
        let lone = kvist_store::with_single_scan_thread(|| run_exact_bytes(&mut s, &sql));
        DISABLE_STREAMING_AGG.set(true);
        let general = run_exact_bytes(&mut s, &sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(lone, multi, "1-thread vs multi-thread mismatch: {sql}");
        assert_eq!(multi, general, "streaming vs general mismatch: {sql}");
    }
}

#[test]
fn key_only_promotion_timestamp_and_having_error_order() {
    use crate::catalog::encode_row_key;
    use crate::types::encode_row;
    use kvist_store::WriteBatch;

    // 1. Legacy Value::Timestamp inside a LocalTimestamp (TIMESTAMP) column triggers key_only
    // promotion cleanly in both first and later scan parts, across 1-thread and multi-thread.
    for target_id in [5i64, 2550i64] {
        let mut s = Session::new(new_store(), "main");
        s.execute_sql(
            "CREATE TABLE ts_odd (id INT PRIMARY KEY, ts TIMESTAMP, t TEXT, v INT);
             INSERT INTO ts_odd SELECT
                 i,
                 '2024-01-01 00:00:00'::timestamp + ((i % 30) * interval '1 hour'),
                 'k' || (i % 30),
                 i % 7
             FROM generate_series(1, 2600) i;",
        )
        .unwrap();
        let table = s.load_table_cached("ts_odd").unwrap().unwrap();
        let raw_key = s.scope_physical_key(&encode_row_key(table.id, &[Value::Int64(target_id)]));
        let legacy_row = vec![
            Value::Int64(target_id),
            Value::Timestamp(1_704_067_200_000_000),
            Value::Int64(12345), // wrong value kind in TEXT key_only column
            Value::Int64(3),
        ];
        let mut wb = WriteBatch::new("main");
        wb.put(raw_key, encode_row(&legacy_row));
        s.store().commit(wb).unwrap();

        for sql in [
            "SELECT ts, count(*), sum(v) FROM ts_odd GROUP BY ts",
            "SELECT t, count(*), sum(v) FROM ts_odd GROUP BY t",
            "SELECT DISTINCT ts FROM ts_odd",
            "SELECT DISTINCT t FROM ts_odd",
            "SELECT t, count(*) FROM ts_odd GROUP BY t HAVING count(*) > 10",
        ] {
            let multi = run_snapshot(&mut s, sql);
            let lone = kvist_store::with_single_scan_thread(|| run_snapshot(&mut s, sql));
            DISABLE_STREAMING_AGG.set(true);
            let general = run_snapshot(&mut s, sql);
            DISABLE_STREAMING_AGG.set(false);
            assert_eq!(lone, multi, "lone vs multi mismatch: {sql}");
            assert_eq!(multi, general, "streaming vs general mismatch: {sql}");
        }
    }

    // 2. HAVING evaluates for all groups before projecting any passing group, and preserves text
    // keys across the zero-clone swap path.
    let mut s = seed_session();
    for sql in [
        // Projection fails on first group ('s1'), HAVING fails on later group ('s5'):
        // HAVING must run for all groups first and raise its error (22012) before projection's (22P02).
        "SELECT t_small, CASE WHEN t_small = 's1' THEN 'bad'::int ELSE 1 END, count(*)
         FROM items GROUP BY t_small
         HAVING CASE WHEN t_small = 's5' THEN 1 / 0 ELSE count(*) END > 0",
        // HAVING filters out the group whose projection would fail: must succeed with exact keys.
        "SELECT t_small, CASE WHEN t_small = 's1' THEN 1 / 0 ELSE length(t_small) END, count(*)
         FROM items GROUP BY t_small
         HAVING t_small IS NOT NULL AND t_small <> 's1'",
        // Pure key_only text + HAVING with compiled condition.
        "SELECT t_many, count(*), sum(val) FROM items GROUP BY t_many HAVING count(*) > 25",
    ] {
        let multi = run_snapshot(&mut s, sql);
        let lone = kvist_store::with_single_scan_thread(|| run_snapshot(&mut s, sql));
        DISABLE_STREAMING_AGG.set(true);
        let general = run_snapshot(&mut s, sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(lone, multi, "lone vs multi mismatch: {sql}");
        assert_eq!(multi, general, "streaming vs general mismatch: {sql}");
    }
}

#[test]
fn streaming_agg_filter_correctness_and_edge_cases() {
    let mut s = seed_session();
    s.execute_sql(
        "CREATE TYPE ord_status AS ENUM ('draft', 'paid', 'archived');
         CREATE TABLE orders_f (
             id INT PRIMARY KEY,
             acct INT,
             st ord_status,
             amt INT,
             amt_f FLOAT8,
             amt_n NUMERIC,
             ok BOOL,
             tag TEXT
         );
         CREATE INDEX orders_f_acct_idx ON orders_f (acct);
         CREATE INDEX orders_f_amt_idx ON orders_f (amt);
         INSERT INTO orders_f SELECT
             i,
             CASE WHEN i % 19 = 0 THEN NULL ELSE i % 12 END,
             CASE i % 4
                 WHEN 0 THEN 'draft'::ord_status
                 WHEN 1 THEN 'paid'::ord_status
                 WHEN 2 THEN 'archived'::ord_status
                 ELSE NULL
             END,
             CASE WHEN i % 11 = 0 THEN NULL WHEN i % 13 = 0 THEN 0 ELSE (i % 40) - 10 END,
             CASE WHEN i % 9 = 0 THEN NULL ELSE ((i % 25) - 5) * 0.25::float8 END,
             CASE WHEN i % 7 = 0 THEN NULL ELSE ((i % 30) - 10) * 0.5::numeric END,
             CASE WHEN i % 5 = 0 THEN NULL ELSE (i % 2 = 0) END,
             CASE WHEN i % 8 = 0 THEN NULL ELSE 't' || (i % 6) END
         FROM generate_series(1, 2600) i;
         CREATE SEQUENCE f_seq;
         CREATE TABLE filter_ref (k INT PRIMARY KEY);
         INSERT INTO filter_ref VALUES (1), (3), (5);",
    )
    .unwrap();

    // 1. Streaming path MUST run for single-table FILTER queries (global + GROUP BY + HAVING + ORDER BY + DISTINCT + enum).
    let must_stream = [
        // Global aggregates: two equal aggregates with different filters, NULL filters, multiple types.
        "SELECT count(*) FILTER (WHERE st = 'paid'),
                count(*) FILTER (WHERE st = 'draft'),
                count(*),
                sum(amt) FILTER (WHERE st = 'paid'),
                sum(amt) FILTER (WHERE st = 'archived'),
                avg(amt) FILTER (WHERE ok),
                min(amt) FILTER (WHERE amt > 0),
                max(amt) FILTER (WHERE amt < 0),
                bool_and(ok) FILTER (WHERE st = 'paid'),
                bool_or(ok) FILTER (WHERE st = 'draft'),
                array_agg(amt) FILTER (WHERE id <= 40 AND ok),
                string_agg(tag, ',') FILTER (WHERE id <= 40 AND st = 'paid')
         FROM orders_f",
        // DISTINCT + FILTER
        "SELECT count(DISTINCT amt) FILTER (WHERE st = 'paid'),
                sum(DISTINCT amt) FILTER (WHERE ok),
                string_agg(DISTINCT tag, '|') FILTER (WHERE st = 'archived'),
                array_agg(DISTINCT tag) FILTER (WHERE ok)
         FROM orders_f",
        // GROUP BY + multiple FILTERs + all-filtered-out groups + HAVING + ORDER BY filtered agg
        "SELECT acct,
                count(*) FILTER (WHERE st = 'paid') AS c_paid,
                count(*) FILTER (WHERE st = 'draft') AS c_draft,
                sum(amt) FILTER (WHERE st = 'paid') AS s_paid,
                sum(amt) FILTER (WHERE ok) AS s_ok,
                avg(amt_n) FILTER (WHERE amt > 0) AS avg_n,
                min(amt) FILTER (WHERE st = 'archived') AS min_a,
                max(amt) FILTER (WHERE st = 'archived') AS max_a,
                bool_and(ok) FILTER (WHERE st = 'paid') AS ba
         FROM orders_f
         GROUP BY acct
         HAVING count(*) FILTER (WHERE st = 'paid') > 20
         ORDER BY count(*) FILTER (WHERE st = 'archived') DESC, acct NULLS LAST",
        // All rows filtered out inside existing groups (groups must still appear with 0 / NULL)
        "SELECT acct,
                count(*) FILTER (WHERE amt > 999999),
                sum(amt) FILTER (WHERE NULL::boolean),
                min(amt) FILTER (WHERE false),
                bool_and(ok) FILTER (WHERE false),
                array_agg(amt) FILTER (WHERE false),
                string_agg(tag, ',') FILTER (WHERE false)
         FROM orders_f
         GROUP BY acct
         ORDER BY acct NULLS LAST",
        // Index-only / Ends interaction: must NOT skip FILTER on indexed count or min/max!
        "SELECT count(*) FILTER (WHERE st = 'paid') FROM orders_f",
        "SELECT count(*) FILTER (WHERE st = 'paid') FROM orders_f WHERE acct = 3",
        "SELECT min(id) FILTER (WHERE st = 'paid'), max(id) FILTER (WHERE st = 'draft') FROM orders_f",
        "SELECT min(amt) FILTER (WHERE st = 'paid'), max(amt) FILTER (WHERE st = 'draft') FROM orders_f",
        // Enum ordering in FILTER (draft < paid < archived; alphabetically archived < draft < paid!)
        "SELECT count(*) FILTER (WHERE st < 'paid'),
                count(*) FILTER (WHERE st > 'paid'),
                min(st) FILTER (WHERE st > 'draft'),
                max(st) FILTER (WHERE st < 'archived')
         FROM orders_f",
        "SELECT acct,
                count(*) FILTER (WHERE st < 'paid'),
                min(st) FILTER (WHERE st > 'draft'),
                max(st) FILTER (WHERE st < 'archived')
         FROM orders_f
         GROUP BY acct
         ORDER BY acct NULLS LAST",
        // Float / numeric sums with FILTER (must be bit-identical between 1-thread and multi-thread)
        "SELECT acct, sum(amt_f) FILTER (WHERE ok), avg(amt_f) FILTER (WHERE st = 'paid'),
                sum(amt_n) FILTER (WHERE ok)
         FROM orders_f
         GROUP BY acct
         ORDER BY acct NULLS LAST",
        // Empty input table: global emits 1 row (0 / NULL); GROUP BY emits 0 rows
        "SELECT count(*) FILTER (WHERE v > 0), sum(v) FILTER (WHERE v > 0),
                min(v) FILTER (WHERE v > 0), array_agg(v) FILTER (WHERE v > 0),
                string_agg(t, ',') FILTER (WHERE v > 0)
         FROM empty_t",
        "SELECT k, count(*) FILTER (WHERE v > 0), sum(v) FILTER (WHERE v > 0)
         FROM empty_t GROUP BY k",
        // Division by zero guarded by FILTER or WHERE must NOT error
        "SELECT sum(100 / amt) FILTER (WHERE amt <> 0),
                count(*) FILTER (WHERE amt = 0)
         FROM orders_f",
        "SELECT acct, sum(100 / amt) FILTER (WHERE amt <> 0)
         FROM orders_f
         GROUP BY acct
         ORDER BY acct NULLS LAST",
        "SELECT count(*) FILTER (WHERE 100 / amt > 0)
         FROM orders_f
         WHERE amt <> 0",
        // HAVING using filtered aggregate not in SELECT
        "SELECT acct, count(*) FROM orders_f
         GROUP BY acct
         HAVING sum(amt) FILTER (WHERE st = 'paid') > 100
         ORDER BY acct NULLS LAST",
    ];
    for sql in must_stream {
        STREAMING_AGG_HITS.set(0);
        let multi = run_snapshot(&mut s, sql);
        assert!(
            STREAMING_AGG_HITS.get() > 0,
            "expected streaming path to run for: {sql}"
        );
        let lone = kvist_store::with_single_scan_thread(|| run_snapshot(&mut s, sql));
        DISABLE_STREAMING_AGG.set(true);
        let general = run_snapshot(&mut s, sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(lone, multi, "1-thread vs multi-thread mismatch: {sql}");
        assert_eq!(multi, general, "streaming vs general mismatch: {sql}");
    }

    // Verify exact enum ordering counts against PostgreSQL 18 semantics:
    // For i in 1..=2600: i%4==0 -> draft (650), i%4==1 -> paid (650), i%4==2 -> archived (650), i%4==3 -> NULL (650).
    let enum_row = run_snapshot(
        &mut s,
        "SELECT count(*) FILTER (WHERE st < 'paid'),
                count(*) FILTER (WHERE st > 'paid'),
                min(st) FILTER (WHERE st > 'draft'),
                max(st) FILTER (WHERE st < 'archived')
         FROM orders_f",
    )
    .unwrap()
    .1;
    assert_eq!(enum_row, vec![vec!["650", "650", "paid", "paid"]]);

    // 2. Fallback cases (subqueries, volatile, ORDER BY inside agg, json_agg) must match general path cleanly.
    let fallbacks = [
        "SELECT count(*) FILTER (WHERE acct IN (SELECT k FROM filter_ref)) FROM orders_f",
        "SELECT count(*) FILTER (WHERE EXISTS (SELECT 1 FROM filter_ref r WHERE r.k = orders_f.acct)) FROM orders_f",
        "SELECT string_agg(tag, ',' ORDER BY id DESC) FILTER (WHERE id <= 50 AND st = 'paid') FROM orders_f",
        "SELECT json_agg(amt) FILTER (WHERE id <= 30 AND ok), jsonb_agg(tag) FILTER (WHERE id <= 30 AND st = 'paid') FROM orders_f",
        "SELECT acct, json_agg(amt) FILTER (WHERE id <= 60 AND ok) FROM orders_f GROUP BY acct ORDER BY acct NULLS LAST",
    ];
    for sql in fallbacks {
        STREAMING_AGG_HITS.set(0);
        let res = run_snapshot(&mut s, sql);
        assert_eq!(
            STREAMING_AGG_HITS.get(),
            0,
            "expected general path fallback for: {sql}"
        );
        DISABLE_STREAMING_AGG.set(true);
        let general = run_snapshot(&mut s, sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(res, general, "fallback mismatch: {sql}");
    }

    // Volatile function in FILTER must run on the general path and evaluate once per WHERE-passing row.
    s.execute_sql("SELECT setval('f_seq', 1, false)").unwrap();
    STREAMING_AGG_HITS.set(0);
    let vol_rows = s
        .execute_sql(
            "SELECT count(*) FILTER (WHERE nextval('f_seq') > 0) FROM orders_f WHERE id <= 10",
        )
        .unwrap()
        .pop()
        .unwrap()
        .rows;
    assert_eq!(STREAMING_AGG_HITS.get(), 0);
    assert_eq!(vol_rows, vec![vec![Value::Int64(10)]]);
    let seq_val = s
        .execute_sql("SELECT currval('f_seq')")
        .unwrap()
        .pop()
        .unwrap()
        .rows;
    assert_eq!(seq_val, vec![vec![Value::Int64(10)]]);

    // 3. Error cases: FILTER evaluated for every WHERE-passing row; division by zero raises 22012.
    for err_sql in [
        "SELECT count(*) FILTER (WHERE 100 / amt > 0) FROM orders_f",
        "SELECT acct, count(*) FILTER (WHERE 100 / amt > 0) FROM orders_f GROUP BY acct",
        "SELECT sum(100 / amt) FILTER (WHERE amt >= 0) FROM orders_f",
    ] {
        let streaming = run_snapshot(&mut s, err_sql);
        DISABLE_STREAMING_AGG.set(true);
        let general = run_snapshot(&mut s, err_sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(streaming, Err("22012"), "expected 22012 for: {err_sql}");
        assert_eq!(streaming, general);
    }

    // 4. Prepared statements (parameterized queries) with parameters inside FILTER.
    let prep_stmt = crate::parser::parse_one(
        "SELECT acct, count(*) FILTER (WHERE tag = $1), sum(amt) FILTER (WHERE amt > $2)
         FROM orders_f GROUP BY acct ORDER BY acct NULLS LAST",
    )
    .unwrap();
    let prep_params = [Value::Text("t1".into()), Value::Int64(10)];
    STREAMING_AGG_HITS.set(0);
    let prep = s.execute_stmt(&prep_stmt, &prep_params).unwrap().rows;
    assert!(STREAMING_AGG_HITS.get() > 0);
    DISABLE_STREAMING_AGG.set(true);
    let prep_gen = s.execute_stmt(&prep_stmt, &prep_params).unwrap().rows;
    DISABLE_STREAMING_AGG.set(false);
    assert_eq!(prep, prep_gen);

    // 5. Same-transaction uncommitted INSERT / UPDATE / DELETE visible to FILTER streaming agg.
    s.execute_sql(
        "BEGIN;
         INSERT INTO orders_f VALUES (9999, 99, 'paid', 777, 1.5, 2.5, true, 'tx');
         UPDATE orders_f SET st = 'paid' WHERE id = 4;
         DELETE FROM orders_f WHERE id = 1;",
    )
    .unwrap();
    for sql in [
        "SELECT count(*) FILTER (WHERE st = 'paid'), sum(amt) FILTER (WHERE tag = 'tx') FROM orders_f",
        "SELECT acct, count(*) FILTER (WHERE st = 'paid'), sum(amt) FILTER (WHERE st = 'paid')
         FROM orders_f GROUP BY acct ORDER BY acct NULLS LAST",
    ] {
        STREAMING_AGG_HITS.set(0);
        let st_res = run_snapshot(&mut s, sql);
        assert!(STREAMING_AGG_HITS.get() > 0);
        DISABLE_STREAMING_AGG.set(true);
        let gen_res = run_snapshot(&mut s, sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(st_res, gen_res, "tx mismatch: {sql}");
    }
    s.execute_sql("ROLLBACK").unwrap();

    // 6. Memory tracker accounting: tracks real bytes, enforces work_mem (53200), and returns to 0
    //    on success, OOM, and FILTER runtime errors.
    let global = Arc::new(crate::memory::GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut ms = Session::new(s.store().clone(), "main").with_memory_budget(Arc::clone(&global));
    let ok = run_snapshot(
        &mut ms,
        "SELECT id, count(*) FILTER (WHERE st = 'paid'), sum(amt) FILTER (WHERE ok)
         FROM orders_f GROUP BY id ORDER BY id LIMIT 10",
    );
    assert!(ok.is_ok());
    assert!(
        global.stats().peak_used_bytes > 0,
        "expected memory tracker to record bytes"
    );
    assert_eq!(global.used_bytes(), 0);
    let err = run_snapshot(
        &mut ms,
        "SELECT acct, count(*) FILTER (WHERE 100 / amt > 0) FROM orders_f GROUP BY acct",
    );
    assert_eq!(err, Err("22012"));
    assert_eq!(global.used_bytes(), 0);
    ms.execute_sql("SET work_mem = '64kB'").unwrap();
    let oom = run_snapshot(
        &mut ms,
        "SELECT id, count(*) FILTER (WHERE st = 'paid'), sum(amt) FILTER (WHERE ok)
         FROM orders_f GROUP BY id",
    );
    assert_eq!(oom, Err("53200"));
    assert_eq!(global.used_bytes(), 0);

    // 6b. FILTER on jsonb, array, numeric, and timestamp columns (global + GROUP BY).
    s.execute_sql(
        "CREATE TABLE rich_f (
             id INT PRIMARY KEY,
             g INT,
             jb JSONB,
             arr INT[],
             num NUMERIC,
             ts TIMESTAMP
         );
         INSERT INTO rich_f SELECT
             i,
             i % 10,
             CASE WHEN i % 5 = 0 THEN NULL ELSE jsonb_build_object('tier', CASE WHEN i % 2 = 0 THEN 'pro' ELSE 'free' END, 'n', i % 7) END,
             CASE WHEN i % 6 = 0 THEN NULL ELSE ARRAY[i % 4, (i + 1) % 4] END,
             CASE WHEN i % 7 = 0 THEN NULL ELSE (i % 100) * 1.25::numeric END,
             CASE WHEN i % 8 = 0 THEN NULL ELSE '2026-01-01 00:00:00'::timestamp + ((i % 30) * INTERVAL '1 day') END
         FROM generate_series(1, 2200) i;",
    )
    .unwrap();
    for sql in [
        "SELECT count(*) FILTER (WHERE jb->>'tier' = 'pro'),
                sum(num) FILTER (WHERE jb->>'tier' = 'pro'),
                avg(num) FILTER (WHERE num > 25.0),
                min(ts) FILTER (WHERE arr @> ARRAY[1]),
                max(ts) FILTER (WHERE ts >= '2026-01-10 00:00:00'::timestamp),
                count(*) FILTER (WHERE arr[1] = 2)
         FROM rich_f",
        "SELECT g,
                count(*) FILTER (WHERE jb->>'tier' = 'pro'),
                sum(num) FILTER (WHERE num >= 50.0),
                min(ts) FILTER (WHERE arr @> ARRAY[2]),
                max(num) FILTER (WHERE ts < '2026-01-15 00:00:00'::timestamp)
         FROM rich_f
         GROUP BY g
         ORDER BY g",
    ] {
        STREAMING_AGG_HITS.set(0);
        let multi = run_snapshot(&mut s, sql);
        assert!(
            STREAMING_AGG_HITS.get() > 0,
            "expected streaming for: {sql}"
        );
        DISABLE_STREAMING_AGG.set(true);
        let general = run_snapshot(&mut s, sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(multi, general, "rich_f mismatch: {sql}");
    }

    // 7. RLS + FILTER (including time-travel `kvist.as_of_commit` after RLS is enabled).
    s.execute_sql(
        "CREATE TABLE rls_f (id INT PRIMARY KEY, owner TEXT, secret INT);
         INSERT INTO rls_f VALUES (1, 'alice', 10), (2, 'alice', 20), (3, 'bob', 0), (4, 'bob', 30);",
    )
    .unwrap();
    let before_rls = s
        .execute_sql("SELECT kvist_current_commit()")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .to_pg_text();
    s.execute_sql(
        "ALTER TABLE rls_f ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_alice ON rls_f FOR SELECT TO alice USING (owner = 'alice');",
    )
    .unwrap();
    // Normal RLS: hidden bob row (secret=0) must NOT be seen or cause 1/0 in FILTER!
    s.execute_sql("BEGIN; SET LOCAL ROLE alice;").unwrap();
    let rls_ok = run_snapshot(
        &mut s,
        "SELECT count(*) FILTER (WHERE 100 / secret > 0), sum(secret) FILTER (WHERE secret > 15) FROM rls_f",
    )
    .unwrap()
    .1;
    assert_eq!(rls_ok, vec![vec!["2", "20"]]);
    s.execute_sql("COMMIT;").unwrap();
    // Time-travel `as_of_commit` before RLS was enabled must STILL enforce today's RLS policy!
    s.execute_sql(&format!(
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL kvist.as_of_commit = '{before_rls}';"
    ))
    .unwrap();
    let rls_hist = run_snapshot(
        &mut s,
        "SELECT count(*) FILTER (WHERE owner = 'bob'), count(*) FILTER (WHERE owner = 'alice') FROM rls_f",
    )
    .unwrap()
    .1;
    assert_eq!(rls_hist, vec![vec!["0", "2"]]);
    s.execute_sql("COMMIT;").unwrap();

    // 8. Inline NeedsOffload propagates unchanged (never swallowed or downgraded to fallback).
    {
        let _guard = kvist_store::enter_inline_guard();
        let res = s.execute_sql(
            "SELECT acct, count(*) FILTER (WHERE st = 'paid'), sum(amt) FILTER (WHERE ok)
             FROM orders_f GROUP BY acct",
        );
        assert!(
            matches!(res, Err(ref e) if e.is_needs_offload()),
            "expected NeedsOffload under inline guard on 2600-row scan, got {res:?}"
        );
    }

    // 9. Cancellation aborts streaming FILTER aggregation promptly (57P01).
    s.interrupt.terminate();
    let cancel_err = s
        .execute_sql("SELECT count(*) FILTER (WHERE st = 'paid') FROM orders_f")
        .unwrap_err();
    assert_eq!(cancel_err.sqlstate(), "57P01");
}

#[test]
fn streaming_window_over_group_by_correctness_and_edge_cases() {
    let mut s = seed_session();
    s.execute_sql(
        "CREATE TYPE w_status AS ENUM ('draft', 'paid', 'archived');
         CREATE TABLE orders_w (
             id INT PRIMARY KEY,
             acct INT,
             region TEXT,
             st w_status,
             amt INT,
             ts TIMESTAMP
         );
         CREATE INDEX orders_w_acct_idx ON orders_w (acct);
         INSERT INTO orders_w SELECT
             i,
             CASE WHEN i % 23 = 0 THEN NULL ELSE i % 15 END,
             CASE WHEN i % 17 = 0 THEN NULL ELSE 'r' || (i % 4) END,
             CASE i % 4
                 WHEN 0 THEN 'draft'::w_status
                 WHEN 1 THEN 'paid'::w_status
                 WHEN 2 THEN 'archived'::w_status
                 ELSE NULL
             END,
             CASE WHEN i % 11 = 0 THEN NULL ELSE (i % 50) - 10 END,
             '2026-01-01 00:00:00'::timestamp + ((i % 7) * interval '1 day')
         FROM generate_series(1, 2600) i;",
    )
    .unwrap();

    // 1. Queries that MUST stream GROUP BY first, then evaluate windows over grouped rows.
    let must_stream = [
        // Classic dashboard leaderboard: window over GROUP BY + ORDER BY window result + LIMIT
        "SELECT acct, sum(amt) AS total, rank() OVER (ORDER BY sum(amt) DESC) AS rnk
         FROM orders_w
         GROUP BY acct
         ORDER BY rnk, acct NULLS LAST
         LIMIT 5 OFFSET 2",
        // ORDER BY a window expression NOT in SELECT list
        "SELECT acct, sum(amt) AS total
         FROM orders_w
         GROUP BY acct
         ORDER BY rank() OVER (ORDER BY sum(amt) DESC), acct NULLS LAST
         LIMIT 6",
        // HAVING filters groups BEFORE window functions evaluate
        "SELECT acct, count(*) AS cnt, sum(amt) AS total,
                rank() OVER (ORDER BY sum(amt) DESC) AS rnk,
                count(*) OVER () AS kept_groups
         FROM orders_w
         GROUP BY acct
         HAVING sum(amt) > 2000
         ORDER BY rnk, acct NULLS LAST",
        // HAVING filters out ALL groups -> 0 rows
        "SELECT acct, sum(amt), rank() OVER (ORDER BY sum(amt) DESC)
         FROM orders_w
         GROUP BY acct
         HAVING count(*) > 999999",
        // DISTINCT runs AFTER window functions
        "SELECT DISTINCT rank() OVER (ORDER BY count(*) DESC) AS rnk
         FROM orders_w
         GROUP BY acct
         ORDER BY rnk",
        // Several windows (different partitions, frames, running sums, share of total)
        "SELECT region, acct, sum(amt) AS total,
                rank() OVER (PARTITION BY region ORDER BY sum(amt) DESC) AS reg_rnk,
                dense_rank() OVER (ORDER BY sum(amt) DESC) AS global_drnk,
                row_number() OVER (PARTITION BY region ORDER BY acct NULLS LAST) AS rn,
                sum(sum(amt)) OVER (PARTITION BY region) AS reg_total,
                sum(sum(amt)) OVER () AS grand_total
         FROM orders_w
         GROUP BY region, acct
         ORDER BY region NULLS LAST, acct NULLS LAST",
        // Grouped expressions (in SELECT and in OVER PARTITION BY / ORDER BY)
        "SELECT date_trunc('day', ts) AS day, sum(amt) AS total,
                rank() OVER (ORDER BY sum(amt) DESC) AS rnk,
                sum(sum(amt)) OVER (ORDER BY date_trunc('day', ts)) AS running
         FROM orders_w
         GROUP BY date_trunc('day', ts)
         ORDER BY day",
        "SELECT acct % 5 AS bucket, sum(amt),
                rank() OVER (PARTITION BY acct % 2 ORDER BY sum(amt) DESC)
         FROM orders_w
         WHERE acct IS NOT NULL
         GROUP BY acct % 5, acct % 2
         ORDER BY bucket, 3",
        // Grouping columns NOT selected (neither in SELECT nor in OVER; and only in OVER)
        "SELECT sum(amt) AS total, rank() OVER (ORDER BY sum(amt) DESC) AS rnk
         FROM orders_w
         GROUP BY acct
         ORDER BY rnk, total DESC NULLS LAST",
        "SELECT sum(amt) AS total, rank() OVER (ORDER BY acct DESC NULLS LAST) AS rnk
         FROM orders_w
         GROUP BY acct
         ORDER BY rnk",
        // Window over GROUP BY without any aggregate function (pure grouping + window)
        "SELECT acct, row_number() OVER (ORDER BY acct NULLS LAST) AS rn
         FROM orders_w
         GROUP BY acct
         ORDER BY rn",
        // Global (no GROUP BY) + window, including IndexCount (`count(*)`) and Ends (`max(id)`)
        "SELECT count(*), rank() OVER (ORDER BY count(*) DESC) FROM orders_w",
        "SELECT max(id), rank() OVER (ORDER BY max(id) DESC) FROM orders_w",
        "SELECT count(*), sum(amt), rank() OVER (ORDER BY sum(amt) DESC) FROM orders_w HAVING count(*) > 0",
        "SELECT count(*), rank() OVER (ORDER BY count(*) DESC) FROM orders_w HAVING count(*) < 0",
        // Empty input table: global emits 1 row; GROUP BY emits 0 rows
        "SELECT count(*), rank() OVER (ORDER BY count(*) DESC) FROM empty_t",
        "SELECT k, sum(v), rank() OVER (ORDER BY sum(v) DESC) FROM empty_t GROUP BY k",
        // Enum ordering in OVER (ORDER BY st) and OVER (ORDER BY min(st))
        "SELECT st, count(*), rank() OVER (ORDER BY st DESC NULLS LAST) AS rnk
         FROM orders_w
         GROUP BY st
         ORDER BY rnk",
        "SELECT acct, min(st) AS first_st, rank() OVER (ORDER BY min(st) ASC NULLS LAST) AS rnk
         FROM orders_w
         WHERE st IS NOT NULL
         GROUP BY acct
         ORDER BY rnk, acct NULLS LAST",
    ];
    for sql in must_stream {
        STREAMING_AGG_HITS.set(0);
        let multi = run_snapshot(&mut s, sql);
        assert!(
            STREAMING_AGG_HITS.get() > 0,
            "expected streaming path to run for: {sql}"
        );
        let lone = kvist_store::with_single_scan_thread(|| run_snapshot(&mut s, sql));
        DISABLE_STREAMING_AGG.set(true);
        let general = run_snapshot(&mut s, sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(lone, multi, "1-thread vs multi-thread mismatch: {sql}");
        assert_eq!(multi, general, "streaming vs general mismatch: {sql}");
    }

    // Verify exact PostgreSQL 18 enum order for `rank() OVER (ORDER BY st DESC NULLS LAST)`:
    // Enum order: draft < paid < archived => DESC NULLS LAST: archived(1), paid(2), draft(3), NULL(4).
    let enum_ranks = run_snapshot(
        &mut s,
        "SELECT st, rank() OVER (ORDER BY st DESC NULLS LAST) AS rnk
         FROM orders_w
         GROUP BY st
         ORDER BY rnk",
    )
    .unwrap()
    .1;
    assert_eq!(
        enum_ranks,
        vec![
            vec!["archived", "1"],
            vec!["paid", "2"],
            vec!["draft", "3"],
            vec!["NULL", "4"],
        ]
    );

    // 2. Illegal window queries must match general path errors (42803).
    for bad_sql in [
        "SELECT acct, count(*) FROM orders_w GROUP BY acct HAVING rank() OVER (ORDER BY count(*)) = 1",
        "SELECT sum(rank() OVER (ORDER BY id)) FROM orders_w",
        "SELECT sum(amt) OVER (ORDER BY acct) FROM orders_w GROUP BY acct",
    ] {
        let streaming = run_snapshot(&mut s, bad_sql);
        DISABLE_STREAMING_AGG.set(true);
        let general = run_snapshot(&mut s, bad_sql);
        DISABLE_STREAMING_AGG.set(false);
        assert!(streaming.is_err(), "expected error for: {bad_sql}");
        assert_eq!(streaming, general, "error mismatch for: {bad_sql}");
    }

    // 3. Parameterized query with window over GROUP BY.
    let stmt = crate::parser::parse_one(
        "SELECT acct, sum(amt), rank() OVER (ORDER BY sum(amt) DESC) AS rnk
         FROM orders_w
         WHERE amt > $1
         GROUP BY acct
         HAVING count(*) > $2
         ORDER BY rnk, acct NULLS LAST",
    )
    .unwrap();
    let params = [Value::Int64(0), Value::Int64(50)];
    STREAMING_AGG_HITS.set(0);
    let prep = s.execute_stmt(&stmt, &params).unwrap().rows;
    assert!(STREAMING_AGG_HITS.get() > 0);
    DISABLE_STREAMING_AGG.set(true);
    let prep_gen = s.execute_stmt(&stmt, &params).unwrap().rows;
    DISABLE_STREAMING_AGG.set(false);
    assert_eq!(prep, prep_gen);

    // 4. Same-transaction uncommitted INSERT / UPDATE / DELETE visible to streaming window-over-GROUP BY.
    s.execute_sql(
        "BEGIN;
         INSERT INTO orders_w VALUES (9999, 99, 'r0', 'paid', 50000, '2026-01-02 00:00:00');
         UPDATE orders_w SET amt = 0 WHERE acct = 1;
         DELETE FROM orders_w WHERE acct = 2;",
    )
    .unwrap();
    let tx_sql = "SELECT acct, sum(amt), rank() OVER (ORDER BY sum(amt) DESC) AS rnk
                  FROM orders_w GROUP BY acct ORDER BY rnk, acct NULLS LAST";
    STREAMING_AGG_HITS.set(0);
    let tx_st = run_snapshot(&mut s, tx_sql);
    assert!(STREAMING_AGG_HITS.get() > 0);
    DISABLE_STREAMING_AGG.set(true);
    let tx_gen = run_snapshot(&mut s, tx_sql);
    DISABLE_STREAMING_AGG.set(false);
    assert_eq!(tx_st, tx_gen);
    s.execute_sql("ROLLBACK").unwrap();

    // 5. Memory tracker: tracks real bytes, enforces work_mem = '64kB' (53200), and returns to 0
    //    on success, OOM, and window runtime errors.
    let global = Arc::new(crate::memory::GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut ms = Session::new(s.store().clone(), "main").with_memory_budget(Arc::clone(&global));
    let ok = run_snapshot(
        &mut ms,
        "SELECT id, sum(amt), rank() OVER (ORDER BY sum(amt) DESC)
         FROM orders_w GROUP BY id LIMIT 10",
    );
    assert!(ok.is_ok());
    assert!(
        global.stats().peak_used_bytes > 0,
        "expected memory tracker to record bytes"
    );
    assert_eq!(global.used_bytes(), 0);
    let err = run_snapshot(
        &mut ms,
        "SELECT acct, 1 / (acct - acct), rank() OVER (ORDER BY sum(amt) DESC)
         FROM orders_w WHERE acct IS NOT NULL GROUP BY acct",
    );
    assert_eq!(err, Err("22012"));
    assert_eq!(global.used_bytes(), 0);
    ms.execute_sql("SET work_mem = '64kB'").unwrap();
    let oom = run_snapshot(
        &mut ms,
        "SELECT id, sum(amt), rank() OVER (ORDER BY sum(amt) DESC)
         FROM orders_w GROUP BY id",
    );
    assert_eq!(oom, Err("53200"));
    assert_eq!(global.used_bytes(), 0);

    // 6. RLS + time-travel `kvist.as_of_commit` after RLS is enabled.
    s.execute_sql(
        "CREATE TABLE rls_w (id INT PRIMARY KEY, owner TEXT, grp INT, amt INT);
         INSERT INTO rls_w VALUES (1, 'alice', 1, 10), (2, 'alice', 2, 20), (3, 'bob', 1, 900), (4, 'bob', 3, 500);",
    )
    .unwrap();
    let before_rls = s
        .execute_sql("SELECT kvist_current_commit()")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .to_pg_text();
    s.execute_sql(
        "ALTER TABLE rls_w ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_alice_w ON rls_w FOR SELECT TO alice USING (owner = 'alice');",
    )
    .unwrap();
    s.execute_sql(&format!(
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL kvist.as_of_commit = '{before_rls}';"
    ))
    .unwrap();
    let rls_rows = run_snapshot(
        &mut s,
        "SELECT grp, sum(amt), rank() OVER (ORDER BY sum(amt) DESC) AS rnk
         FROM rls_w GROUP BY grp ORDER BY rnk",
    )
    .unwrap()
    .1;
    assert_eq!(rls_rows, vec![vec!["2", "20", "1"], vec!["1", "10", "2"]]);
    s.execute_sql("COMMIT;").unwrap();

    // 7. Inline NeedsOffload propagates unchanged.
    {
        let _guard = kvist_store::enter_inline_guard();
        let res = s.execute_sql(
            "SELECT acct, sum(amt), rank() OVER (ORDER BY sum(amt) DESC)
             FROM orders_w GROUP BY acct",
        );
        assert!(
            matches!(res, Err(ref e) if e.is_needs_offload()),
            "expected NeedsOffload under inline guard, got {res:?}"
        );
    }

    // 8. Cancellation aborts promptly (57P01).
    s.interrupt.terminate();
    let cancel_err = s
        .execute_sql(
            "SELECT acct, sum(amt), rank() OVER (ORDER BY sum(amt) DESC)
             FROM orders_w GROUP BY acct",
        )
        .unwrap_err();
    assert_eq!(cancel_err.sqlstate(), "57P01");
}

#[test]
fn streaming_rollup_percentile_and_distinct_string_agg() {
    let mut s = seed_session();
    s.execute_sql(
        "CREATE TYPE p_status AS ENUM ('draft', 'paid', 'archived');
         CREATE TABLE metrics (
             id INT PRIMARY KEY,
             curr TEXT,
             st p_status,
             amt INT,
             amt_f FLOAT8,
             amt_n NUMERIC,
             iv INTERVAL,
             tag TEXT
         );
         INSERT INTO metrics SELECT
             i,
             CASE WHEN i % 23 = 0 THEN NULL ELSE CASE i % 4 WHEN 0 THEN 'USD' WHEN 1 THEN 'EUR' WHEN 2 THEN 'GBP' ELSE 'SEK' END END,
             CASE i % 4
                 WHEN 0 THEN 'draft'::p_status
                 WHEN 1 THEN 'paid'::p_status
                 WHEN 2 THEN 'archived'::p_status
                 ELSE NULL
             END,
             CASE WHEN i % 11 = 0 THEN NULL ELSE (i * 37) % 5000 END,
             CASE WHEN i % 13 = 0 THEN NULL WHEN i % 97 = 0 THEN 'NaN'::float8 ELSE ((i * 19) % 400) * 0.25::float8 END,
             CASE WHEN i % 17 = 0 THEN NULL ELSE ((i * 13) % 300) * 0.5::numeric END,
             CASE WHEN i % 19 = 0 THEN NULL ELSE ((i % 30) * interval '10 minutes') END,
             CASE WHEN i % 7 = 0 THEN NULL ELSE 't' || (i % 5) END
         FROM generate_series(1, 2600) i;",
    )
    .unwrap();

    // 1. Queries that MUST stream (ROLLUP, CUBE, GROUPING SETS, percentile_cont/disc, string_agg DISTINCT ORDER BY).
    let must_stream = [
        // Strategy 1: finest-set rollup (ROLLUP, CUBE, GROUPING SETS with full set)
        "SELECT curr, st, GROUPING(curr, st) AS g, count(*), sum(amt), avg(amt), min(amt), max(amt)
         FROM metrics
         GROUP BY ROLLUP(curr, st)
         ORDER BY g, curr NULLS LAST, st NULLS LAST",
        "SELECT curr, st, GROUPING(curr, st) AS g, count(*), sum(amt_n), avg(amt_n)
         FROM metrics
         GROUP BY CUBE(curr, st)
         ORDER BY g, curr NULLS LAST, st NULLS LAST",
        "SELECT curr, st, GROUPING(curr, st) AS g, count(*), sum(amt)
         FROM metrics
         GROUP BY GROUPING SETS ((curr, st), (curr), (st), ())
         HAVING count(*) > 50
         ORDER BY g, curr NULLS LAST, st NULLS LAST",
        "SELECT curr, st, GROUPING(curr, st) AS g, count(*)
         FROM metrics
         GROUP BY DISTINCT ROLLUP(curr, st), ROLLUP(curr)
         ORDER BY g, curr NULLS LAST, st NULLS LAST",
        // Non-column grouping expressions + window over ROLLUP
        "SELECT amt % 5 AS b, GROUPING(amt % 5) AS g, count(*), sum(amt),
                rank() OVER (PARTITION BY GROUPING(amt % 5) ORDER BY sum(amt) DESC) AS rnk
         FROM metrics
         WHERE amt IS NOT NULL
         GROUP BY ROLLUP(amt % 5)
         ORDER BY g, b NULLS LAST",
        // Strategy 2: disjoint GROUPING SETS, GROUP BY (), float sum/DISTINCT in ROLLUP
        "SELECT curr, st, GROUPING(curr, st) AS g, count(*), sum(amt)
         FROM metrics
         GROUP BY GROUPING SETS ((curr), (st))
         ORDER BY g, curr NULLS LAST, st NULLS LAST",
        "SELECT count(*), sum(amt) FROM metrics GROUP BY ()",
        "SELECT curr, GROUPING(curr) AS g, count(DISTINCT tag), sum(amt_f)
         FROM metrics
         WHERE amt_f = amt_f
         GROUP BY ROLLUP(curr)
         ORDER BY g, curr NULLS LAST",
        // Empty table semantics for ROLLUP vs disjoint GROUPING SETS
        "SELECT k, GROUPING(k), count(*), sum(v) FROM empty_t GROUP BY ROLLUP(k)",
        "SELECT k, t, count(*) FROM empty_t GROUP BY GROUPING SETS ((k), (t))",
        // percentile_cont / percentile_disc (global + GROUP BY + ASC/DESC + array + interval + NaN + empty)
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY amt),
                percentile_cont(0.99) WITHIN GROUP (ORDER BY amt),
                percentile_cont(0.0) WITHIN GROUP (ORDER BY amt),
                percentile_cont(1.0) WITHIN GROUP (ORDER BY amt)
         FROM metrics",
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY amt DESC),
                percentile_cont(0.99) WITHIN GROUP (ORDER BY amt DESC)
         FROM metrics",
        "SELECT percentile_cont(ARRAY[0.25, 0.5, 0.75, 0.99]) WITHIN GROUP (ORDER BY amt)
         FROM metrics",
        "SELECT curr,
                percentile_cont(0.5) WITHIN GROUP (ORDER BY amt),
                percentile_cont(0.99) WITHIN GROUP (ORDER BY amt)
         FROM metrics
         GROUP BY curr
         ORDER BY curr NULLS LAST",
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY amt_f),
                percentile_cont(0.9) WITHIN GROUP (ORDER BY amt_f),
                percentile_cont(0.5) WITHIN GROUP (ORDER BY amt_n),
                percentile_cont(0.5) WITHIN GROUP (ORDER BY iv)
         FROM metrics",
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY amt),
                percentile_disc(0.99) WITHIN GROUP (ORDER BY amt DESC),
                percentile_disc(0.5) WITHIN GROUP (ORDER BY tag),
                percentile_disc(ARRAY[0.1, 0.5, 0.9]) WITHIN GROUP (ORDER BY amt)
         FROM metrics",
        "SELECT curr, percentile_disc(0.5) WITHIN GROUP (ORDER BY amt)
         FROM metrics
         GROUP BY curr
         HAVING count(*) > 50
         ORDER BY curr NULLS LAST",
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v),
                percentile_cont(ARRAY[0.5, 0.9]) WITHIN GROUP (ORDER BY v),
                percentile_disc(0.5) WITHIN GROUP (ORDER BY v),
                percentile_cont(NULL) WITHIN GROUP (ORDER BY v)
         FROM empty_t",
        // string_agg(DISTINCT ... ORDER BY ...) & array_agg(DISTINCT ... ORDER BY ...)
        "SELECT string_agg(DISTINCT curr, ',' ORDER BY curr),
                string_agg(DISTINCT curr, '|' ORDER BY curr DESC),
                array_agg(DISTINCT tag ORDER BY tag NULLS FIRST),
                array_agg(DISTINCT tag ORDER BY tag DESC NULLS LAST)
         FROM metrics",
        "SELECT curr,
                string_agg(DISTINCT tag, ',' ORDER BY tag),
                array_agg(DISTINCT tag ORDER BY tag DESC)
         FROM metrics
         GROUP BY curr
         ORDER BY curr NULLS LAST",
        "SELECT string_agg(DISTINCT t, ',' ORDER BY t) FROM empty_t",
    ];
    for sql in must_stream {
        STREAMING_AGG_HITS.set(0);
        let multi = run_snapshot(&mut s, sql);
        assert!(
            STREAMING_AGG_HITS.get() > 0,
            "expected streaming path to run for: {sql}"
        );
        let lone = kvist_store::with_single_scan_thread(|| run_snapshot(&mut s, sql));
        DISABLE_STREAMING_AGG.set(true);
        let general = run_snapshot(&mut s, sql);
        DISABLE_STREAMING_AGG.set(false);
        assert_eq!(lone, multi, "1-thread vs multi-thread mismatch: {sql}");
        assert_eq!(multi, general, "streaming vs general mismatch: {sql}");
    }

    // 2. Enum ordering in percentile_disc and string_agg(DISTINCT ... ORDER BY enum):
    // falls back cleanly and matches exact enum declaration order (draft < paid < archived).
    for sql in [
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY st) FROM metrics",
        "SELECT string_agg(DISTINCT st::text, ',' ORDER BY st::text) FROM metrics",
        "SELECT string_agg(DISTINCT st, ',' ORDER BY st) FROM metrics",
    ] {
        assert_matches_general(&mut s, sql);
    }
    let enum_str = run_snapshot(
        &mut s,
        "SELECT string_agg(DISTINCT st, ',' ORDER BY st) FROM metrics",
    )
    .unwrap()
    .1;
    assert_eq!(enum_str, vec![vec!["draft,paid,archived"]]);

    // 3. Out-of-range percentile fraction -> 22003 (on both non-empty and empty tables).
    for bad in [
        "SELECT percentile_cont(-0.1) WITHIN GROUP (ORDER BY amt) FROM metrics",
        "SELECT percentile_cont(1.1) WITHIN GROUP (ORDER BY amt) FROM metrics",
        "SELECT percentile_disc(1.5) WITHIN GROUP (ORDER BY v) FROM empty_t",
    ] {
        assert_eq!(run_snapshot(&mut s, bad), Err("22003"));
    }

    // 4. Parameterized percentile fraction & open transaction visibility.
    let p_stmt = crate::parser::parse_one(
        "SELECT curr, percentile_cont($1) WITHIN GROUP (ORDER BY amt)
         FROM metrics GROUP BY curr ORDER BY curr NULLS LAST",
    )
    .unwrap();
    let p_params = [Value::Float64(0.75)];
    STREAMING_AGG_HITS.set(0);
    let p_st = s.execute_stmt(&p_stmt, &p_params).unwrap().rows;
    assert!(STREAMING_AGG_HITS.get() > 0);
    DISABLE_STREAMING_AGG.set(true);
    let p_gen = s.execute_stmt(&p_stmt, &p_params).unwrap().rows;
    DISABLE_STREAMING_AGG.set(false);
    assert_eq!(p_st, p_gen);

    s.execute_sql(
        "BEGIN;
         INSERT INTO metrics VALUES (9999, 'JPY', 'paid', 99999, 99.5, 99.5, interval '1 day', 'tx');
         DELETE FROM metrics WHERE id <= 10;",
    )
    .unwrap();
    for sql in [
        "SELECT curr, GROUPING(curr), count(*), sum(amt) FROM metrics GROUP BY ROLLUP(curr) ORDER BY 2, 1 NULLS LAST",
        "SELECT percentile_cont(0.99) WITHIN GROUP (ORDER BY amt) FROM metrics",
        "SELECT string_agg(DISTINCT curr, ',' ORDER BY curr) FROM metrics",
    ] {
        assert_matches_general(&mut s, sql);
    }
    s.execute_sql("ROLLBACK").unwrap();

    // 5. Memory tracker accounting: tight work_mem = '64kB' trips 53200 cleanly with 0 leaked
    //    bytes across percentile_*, ROLLUP (including min/max heap bytes), and DISTINCT aggregates
    //    (ordered & unordered, global & grouped).
    s.execute_sql(
        "CREATE TABLE big_mem (id INT PRIMARY KEY, grp INT, big TEXT, jb JSONB);
         INSERT INTO big_mem SELECT
             i,
             i % 4,
             i::text || '_' || repeat('x', 2048),
             jsonb_build_object('id', i, 'pad', repeat('y', 1024))
         FROM generate_series(1, 500) i;",
    )
    .unwrap();
    let global = Arc::new(crate::memory::GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut ms = Session::new(s.store().clone(), "main").with_memory_budget(Arc::clone(&global));
    ms.execute_sql("SET work_mem = '64kB'").unwrap();
    for oom_sql in [
        "SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY amt),
                percentile_cont(0.50) WITHIN GROUP (ORDER BY amt),
                percentile_cont(0.75) WITHIN GROUP (ORDER BY amt),
                percentile_cont(0.99) WITHIN GROUP (ORDER BY amt)
         FROM metrics",
        "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY jb) FROM big_mem",
        "SELECT id, curr, count(*) FROM metrics GROUP BY ROLLUP(id, curr)",
        "SELECT id % 120, min(big), max(big) FROM big_mem GROUP BY ROLLUP(id % 120)",
        "SELECT string_agg(DISTINCT big, ',' ORDER BY big) FROM big_mem",
        "SELECT string_agg(DISTINCT big, ',') FROM big_mem",
        "SELECT array_agg(DISTINCT big ORDER BY big) FROM big_mem",
        "SELECT count(DISTINCT big) FROM big_mem",
        "SELECT grp, string_agg(DISTINCT big, ',' ORDER BY big) FROM big_mem GROUP BY grp",
        "SELECT grp, string_agg(DISTINCT big, ',') FROM big_mem GROUP BY grp",
        "SELECT grp, array_agg(DISTINCT big ORDER BY big) FROM big_mem GROUP BY grp",
        "SELECT grp, count(DISTINCT big) FROM big_mem GROUP BY grp",
    ] {
        let err = run_snapshot(&mut ms, oom_sql);
        assert_eq!(err, Err("53200"), "expected 53200 for: {oom_sql}");
        assert_eq!(
            global.used_bytes(),
            0,
            "memory leaked after 53200 for: {oom_sql}"
        );
    }

    // 6. RLS + time-travel `kvist.as_of_commit` after RLS is enabled.
    s.execute_sql(
        "CREATE TABLE rls_m (id INT PRIMARY KEY, owner TEXT, grp TEXT, v INT);
         INSERT INTO rls_m VALUES (1, 'alice', 'a', 10), (2, 'alice', 'b', 20), (3, 'bob', 'a', 900);",
    )
    .unwrap();
    let before_rls = s
        .execute_sql("SELECT kvist_current_commit()")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .to_pg_text();
    s.execute_sql(
        "ALTER TABLE rls_m ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_alice_m ON rls_m FOR SELECT TO alice USING (owner = 'alice');",
    )
    .unwrap();
    s.execute_sql(&format!(
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL kvist.as_of_commit = '{before_rls}';"
    ))
    .unwrap();
    assert_eq!(
        run_snapshot(
            &mut s,
            "SELECT grp, GROUPING(grp), sum(v) FROM rls_m GROUP BY ROLLUP(grp) ORDER BY 2, 1 NULLS LAST"
        )
        .unwrap()
        .1,
        vec![vec!["a", "0", "10"], vec!["b", "0", "20"], vec!["NULL", "1", "30"]]
    );
    assert_eq!(
        run_snapshot(
            &mut s,
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FROM rls_m"
        )
        .unwrap()
        .1,
        vec![vec!["15.0"]]
    );
    s.execute_sql("COMMIT;").unwrap();

    // 7. Inline NeedsOffload propagates unchanged.
    {
        let _guard = kvist_store::enter_inline_guard();
        let res = s.execute_sql(
            "SELECT curr, st, count(*), sum(amt) FROM metrics GROUP BY ROLLUP(curr, st)",
        );
        assert!(
            matches!(res, Err(ref e) if e.is_needs_offload()),
            "expected NeedsOffload under inline guard, got {res:?}"
        );
    }

    // 8. Cancellation aborts promptly (57P01).
    s.interrupt.terminate();
    let err = s
        .execute_sql("SELECT curr, st, count(*) FROM metrics GROUP BY ROLLUP(curr, st)")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");
}
