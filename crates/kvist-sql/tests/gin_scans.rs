//! Tests for cost-based GIN planning, streaming sorted posting-list cursors, LIMIT pushdown,
//! bounded ordered-scan fallback, and edge-case parity with unindexed sequential scans.

use std::cell::Cell;
use std::sync::Arc;

use kvist_sql::catalog::{KvView, load_table};
use kvist_sql::error::{SqlError, SqlResult};
use kvist_sql::multimodal::{
    GinCursor, gin_estimate_contains, gin_estimate_tsquery, gin_search_contains, gin_search_tsquery,
};
use kvist_sql::parser::parse_one;
use kvist_sql::tsearch::TsQuery;
use kvist_sql::{GlobalMemoryBudget, Interrupt, Session, SessionLimits, Value};
use kvist_store::{KvistStore, ReadSnapshot, SimClock, SimIo, StoreConfig};

fn test_store() -> KvistStore {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap()
}

fn run(s: &mut Session, sql: &str) {
    s.execute_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed:\n{sql}\nerror: {e}"));
}

fn query_rows(s: &mut Session, sql: &str) -> Vec<Vec<String>> {
    let res = s
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed:\n{sql}\nerror: {e}"));
    res.last()
        .unwrap()
        .rows
        .iter()
        .map(|r| r.iter().map(Value::to_pg_text).collect())
        .collect()
}

fn explain(s: &mut Session, sql: &str) -> String {
    let res = s
        .execute_sql(&format!("EXPLAIN {sql}"))
        .unwrap_or_else(|e| panic!("EXPLAIN failed:\n{sql}\nerror: {e}"));
    res[0]
        .rows
        .iter()
        .map(|r| r[0].to_pg_text())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn gin_common_vs_rare_planning_and_ordered_limit() {
    let store = test_store();
    let mut s = Session::new(store, "main");
    run(
        &mut s,
        "CREATE TABLE ev (
             id INT PRIMARY KEY,
             created_at INT NOT NULL,
             payload JSONB,
             tsv TSVECTOR,
             body TEXT
         );
         INSERT INTO ev
         SELECT
             i,
             i * 10,
             CASE
                 WHEN i = 42 THEN '{\"source\":\"api\",\"code\":500,\"rare\":\"needle_42\"}'::jsonb
                 WHEN i % 2 = 0 AND i % 4 = 0 THEN '{\"source\":\"api\",\"code\":500}'::jsonb
                 WHEN i % 2 = 0 THEN '{\"source\":\"api\",\"code\":200}'::jsonb
                 ELSE '{\"source\":\"web\",\"code\":500}'::jsonb
             END,
             CASE
                 WHEN i = 77 THEN to_tsvector('english', 'unicorn payment timeout')
                 WHEN i % 2 = 0 THEN to_tsvector('english', 'payment timeout gateway')
                 ELSE to_tsvector('english', 'billing invoice receipt')
             END,
             CASE
                 WHEN i % 2 = 0 THEN 'payment timeout gateway'
                 ELSE 'billing invoice receipt'
             END
         FROM generate_series(1, 4000) i;
         CREATE TABLE ev_plain AS SELECT * FROM ev;
         CREATE INDEX idx_ev_created ON ev (created_at, id);
         CREATE INDEX idx_ev_payload ON ev USING gin (payload);
         CREATE INDEX idx_ev_tsv ON ev USING gin (tsv);
         CREATE INDEX idx_ev_body_fts ON ev USING gin (to_tsvector('english', body));",
    );

    // 1. Common JSONB + ORDER BY created_at DESC LIMIT 20 -> ordered index walk, not full GIN!
    let common_ord = "SELECT id FROM ev WHERE payload @> '{\"source\":\"api\",\"code\":500}' ORDER BY created_at DESC, id DESC LIMIT 20";
    let plan = explain(&mut s, common_ord);
    assert!(
        plan.contains("idx_ev_created") && plan.contains("LIMIT pushdown=20"),
        "expected ordered index walk for common JSONB + ORDER BY LIMIT, got:\n{plan}"
    );
    assert_eq!(
        query_rows(&mut s, common_ord),
        query_rows(&mut s, &common_ord.replace("FROM ev ", "FROM ev_plain "))
    );

    // 2. Rare JSONB + ORDER BY created_at DESC LIMIT 20 -> stays on GinJsonbScan!
    let rare_ord = "SELECT id FROM ev WHERE payload @> '{\"rare\":\"needle_42\"}' ORDER BY created_at DESC, id DESC LIMIT 20";
    let plan = explain(&mut s, rare_ord);
    assert!(
        plan.contains("GinJsonbScan"),
        "expected GinJsonbScan for rare JSONB, got:\n{plan}"
    );
    assert_eq!(
        query_rows(&mut s, rare_ord),
        query_rows(&mut s, &rare_ord.replace("FROM ev ", "FROM ev_plain "))
    );

    // 3. Rare + common token in one needle -> stays on GinJsonbScan!
    let mixed_ord = "SELECT id FROM ev WHERE payload @> '{\"source\":\"api\",\"rare\":\"needle_42\"}' ORDER BY created_at DESC, id DESC LIMIT 20";
    assert!(explain(&mut s, mixed_ord).contains("GinJsonbScan"));
    assert_eq!(
        query_rows(&mut s, mixed_ord),
        query_rows(&mut s, &mixed_ord.replace("FROM ev ", "FROM ev_plain "))
    );

    // 4. Common JSONB + LIMIT 20 (no ORDER BY) -> exact 20 matching rows.
    let lim_rows = query_rows(
        &mut s,
        "SELECT id FROM ev WHERE payload @> '{\"source\":\"api\",\"code\":500}' LIMIT 20",
    );
    assert_eq!(lim_rows.len(), 20);
    assert_eq!(
        lim_rows,
        query_rows(
            &mut s,
            "SELECT id FROM ev_plain WHERE payload @> '{\"source\":\"api\",\"code\":500}' ORDER BY id LIMIT 20"
        )
    );

    // 5. Very common single token (~50% of table) without LIMIT -> SeqScan beats GIN for count(*).
    let common_count = "SELECT count(*) FROM ev WHERE payload @> '{\"source\":\"api\"}'";
    let plan = explain(&mut s, common_count);
    assert!(
        !plan.contains("GinJsonbScan"),
        "expected SeqScan for 50% count(*), got:\n{plan}"
    );
    assert_eq!(
        query_rows(&mut s, common_count),
        query_rows(&mut s, &common_count.replace("FROM ev ", "FROM ev_plain "))
    );

    // 6. Common FTS + ORDER BY created_at DESC LIMIT 20 -> ordered index walk.
    let fts_common_ord = "SELECT id FROM ev WHERE tsv @@ to_tsquery('english', 'payment & timeout') ORDER BY created_at DESC, id DESC LIMIT 20";
    let plan = explain(&mut s, fts_common_ord);
    assert!(
        plan.contains("idx_ev_created") && plan.contains("LIMIT pushdown=20"),
        "expected ordered index walk for common FTS + ORDER BY LIMIT, got:\n{plan}"
    );
    assert_eq!(
        query_rows(&mut s, fts_common_ord),
        query_rows(
            &mut s,
            &fts_common_ord.replace("FROM ev ", "FROM ev_plain ")
        )
    );

    // 7. Rare FTS + ORDER BY created_at DESC LIMIT 20 -> stays on GinTextScan.
    let fts_rare_ord = "SELECT id FROM ev WHERE tsv @@ to_tsquery('english', 'unicorn') ORDER BY created_at DESC, id DESC LIMIT 20";
    assert!(explain(&mut s, fts_rare_ord).contains("GinTextScan"));
    assert_eq!(
        query_rows(&mut s, fts_rare_ord),
        query_rows(&mut s, &fts_rare_ord.replace("FROM ev ", "FROM ev_plain "))
    );

    // 8. Expression FTS + LIMIT 20 (no ORDER BY).
    let expr_fts = "SELECT id FROM ev WHERE to_tsvector('english', body) @@ to_tsquery('english', 'payment & timeout') LIMIT 20";
    assert_eq!(
        query_rows(&mut s, expr_fts),
        query_rows(
            &mut s,
            "SELECT id FROM ev_plain WHERE to_tsvector('english', body) @@ to_tsquery('english', 'payment & timeout') ORDER BY id LIMIT 20"
        )
    );
}

#[test]
fn gin_worst_case_disjoint_and_tail_matches() {
    let store = test_store();
    let mut s = Session::new(store, "main");
    run(
        &mut s,
        "CREATE TABLE skew (
             id INT PRIMARY KEY,
             created_at INT NOT NULL,
             payload JSONB
         );
         INSERT INTO skew
         SELECT
             i,
             i,
             CASE
                 WHEN i <= 1500 THEN '{\"a\":1,\"tail\":true}'::jsonb
                 WHEN i <= 3000 THEN '{\"b\":1}'::jsonb
                 ELSE '{\"end_only\":true}'::jsonb
             END
         FROM generate_series(1, 3500) i;
         CREATE TABLE skew_plain AS SELECT * FROM skew;
         CREATE INDEX idx_skew_ts ON skew (created_at, id);
         CREATE INDEX idx_skew_gin ON skew USING gin (payload);",
    );

    // Both `a:1` (1500 rows) and `b:1` (1500 rows) are common, yet their intersection is EMPTY.
    for q in [
        "SELECT id FROM skew WHERE payload @> '{\"a\":1,\"b\":1}' ORDER BY created_at DESC, id DESC LIMIT 20",
        "SELECT id FROM skew WHERE payload @> '{\"a\":1,\"b\":1}' LIMIT 20",
        // `tail:true` is common (1500 rows) but ALL matches lie at the oldest end of created_at DESC.
        "SELECT id FROM skew WHERE payload @> '{\"tail\":true}' ORDER BY created_at DESC, id DESC LIMIT 20",
        // `end_only:true` lies only at the very end of the table.
        "SELECT id FROM skew WHERE payload @> '{\"end_only\":true}' LIMIT 20",
    ] {
        assert_eq!(
            query_rows(&mut s, q),
            query_rows(&mut s, &q.replace("FROM skew ", "FROM skew_plain ")),
            "mismatch for {q}"
        );
    }
}

#[test]
fn gin_jsonb_array_fts_edge_cases_parity() {
    let store = test_store();
    let mut s = Session::new(store, "main");
    let long_prefix = "a".repeat(510);
    let long_a = format!("{long_prefix}__alpha_suffix");
    let long_b = format!("{long_prefix}__beta_suffix");
    let very_long = "z".repeat(1200);
    // Multi-byte UTF-8 crossing the 512-byte truncation boundary.
    let utf8_prefix = "é".repeat(255); // 510 bytes
    let utf8_a = format!("{utf8_prefix}🦀one");
    let utf8_b = format!("{utf8_prefix}🦀two");

    run(
        &mut s,
        &format!(
            "CREATE TABLE edge (
                 id INT PRIMARY KEY,
                 active BOOLEAN NOT NULL,
                 payload JSONB,
                 p_ops JSONB,
                 tags TEXT[],
                 tsv TSVECTOR
             );
             INSERT INTO edge VALUES
               (1,  true,  '{{\"a\":[{{\"b\":1,\"c\":2}}],\"n\":1}}', '{{\"k\":\"v\"}}', ARRAY['x','y'], to_tsvector('english', 'quick brown fox jumps')),
               (2,  true,  '{{\"a\":[{{\"b\":1}},{{\"c\":2}}],\"n\":1.0}}', '{{\"k\":\"v\",\"m\":1}}', ARRAY['x','x'], to_tsvector('english', 'quick lazy dog')),
               (3,  false, '{{}}', '{{}}', ARRAY[]::text[], to_tsvector('english', 'brown fox sleeps')),
               (4,  false, '[]', '[]', NULL, to_tsvector('english', 'payment payable paying')),
               (5,  true,  '42', '42', ARRAY['x', NULL], to_tsvector('english', 'payment timeout')),
               (6,  true,  '[42, \"hi\", null, true]', '[42]', ARRAY['only_z'], setweight(to_tsvector('english', 'alpha'), 'A') || setweight(to_tsvector('english', 'beta'), 'B')),
               (7,  true,  '{{\"a\":{{}},\"b\":[],\"z\":null,\"zero\":-0.0}}', '{{\"n\":0.0}}', ARRAY['🦀', '日本語'], to_tsvector('english', 'beta alpha')),
               (8,  true,  '{{\"big\":1000000000000000,\"s\":\"{long_a}\"}}', '{{\"s\":\"{long_a}\"}}', ARRAY['{long_a}'], to_tsvector('english', 'rareword payment')),
               (9,  true,  '{{\"s\":\"{long_b}\",\"vl\":\"{very_long}\"}}', '{{\"s\":\"{long_b}\"}}', ARRAY['{long_b}'], to_tsvector('english', 'fox brown')),
               (10, false, '{{\"u\":\"{utf8_a}\",\"k\":1}}', '{{\"u\":\"{utf8_a}\"}}', ARRAY['{utf8_a}'], NULL),
               (11, true,  '{{\"u\":\"{utf8_b}\",\"k\":1}}', '{{\"u\":\"{utf8_b}\"}}', ARRAY['{utf8_b}'], to_tsvector('english', '')),
               (12, true,  NULL, NULL, ARRAY[NULL]::text[], to_tsvector('english', 'timeout only'));
             CREATE TABLE edge_plain AS SELECT * FROM edge;
             CREATE INDEX idx_edge_payload ON edge USING gin (payload);
             CREATE INDEX idx_edge_pops ON edge USING gin (p_ops jsonb_path_ops);
             CREATE INDEX idx_edge_partial ON edge USING gin (payload) WHERE active = true;
             CREATE INDEX idx_edge_tags ON edge USING gin (tags);
             CREATE INDEX idx_edge_tsv ON edge USING gin (tsv);"
        ),
    );

    let queries = [
        // Nested object/array containment (false-positive re-check between row 1 and row 2).
        "SELECT id FROM edge WHERE payload @> '{\"a\":[{\"b\":1,\"c\":2}]}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"a\":[{\"b\":1},{\"c\":2}]}' ORDER BY id",
        // Empty objects/arrays top-level and nested.
        "SELECT id FROM edge WHERE payload @> '{}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '[]' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"a\":{}}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"b\":[]}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"a\":{},\"z\":null}' ORDER BY id",
        // Top-level scalars (match both scalar rows and top-level array rows).
        "SELECT id FROM edge WHERE payload @> '42' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '\"hi\"' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> 'null' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> 'true' ORDER BY id",
        // Duplicate elements and NULL elements.
        "SELECT id FROM edge WHERE payload @> '[42, 42]' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '[null]' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"z\":null}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> NULL ORDER BY id",
        "SELECT id FROM edge WHERE tags @> ARRAY['x','x'] ORDER BY id",
        "SELECT id FROM edge WHERE tags @> ARRAY['x', NULL] ORDER BY id",
        "SELECT id FROM edge WHERE tags @> ARRAY[]::text[] ORDER BY id",
        // Numbers 1 vs 1.0, 0 vs -0.0, big integers.
        "SELECT id FROM edge WHERE payload @> '{\"n\":1}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"n\":1.0}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"zero\":0}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"zero\":0.0}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"big\":1000000000000000.0}' ORDER BY id",
        // Long strings (>512 bytes collision, >1024 bytes) & UTF-8 boundary.
        &format!("SELECT id FROM edge WHERE payload @> '{{\"s\":\"{long_a}\"}}' ORDER BY id"),
        &format!("SELECT id FROM edge WHERE payload @> '{{\"s\":\"{long_b}\"}}' ORDER BY id"),
        &format!("SELECT id FROM edge WHERE payload @> '{{\"vl\":\"{very_long}\"}}' ORDER BY id"),
        &format!("SELECT id FROM edge WHERE payload @> '{{\"u\":\"{utf8_a}\"}}' ORDER BY id"),
        &format!("SELECT id FROM edge WHERE payload @> '{{\"u\":\"{utf8_b}\"}}' ORDER BY id"),
        // jsonb_path_ops.
        "SELECT id FROM edge WHERE p_ops @> '{\"k\":\"v\"}' ORDER BY id",
        "SELECT id FROM edge WHERE p_ops @> '{\"n\":0}' ORDER BY id",
        // Partial GIN index must NOT hide inactive rows (row 10 has active=false, k=1).
        "SELECT id FROM edge WHERE payload @> '{\"k\":1}' ORDER BY id",
        "SELECT id FROM edge WHERE active = true AND payload @> '{\"k\":1}' ORDER BY id",
        // Several GIN predicates with AND / OR / NOT.
        "SELECT id FROM edge WHERE payload @> '{\"k\":1}' AND payload @> '{\"u\":\"x\"}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"n\":1}' AND p_ops @> '{\"m\":1}' ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"n\":1}' AND tsv @@ to_tsquery('english', 'dog') ORDER BY id",
        "SELECT id FROM edge WHERE payload @> '{\"n\":1}' OR payload @> '{\"k\":1}' ORDER BY id",
        "SELECT id FROM edge WHERE NOT (payload @> '{\"n\":1}') ORDER BY id",
        "SELECT id FROM edge WHERE NOT (tsv @@ to_tsquery('english', 'fox')) ORDER BY id",
        // FTS: &, |, !, phrase, weights, prefix, empty, NULL, ts_rank order.
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'quick & fox') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'fox | dog') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', '!fox') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'quick & !dog') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', '!fox | dog') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'brown <-> fox') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'alpha:A') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'pay:*') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'pay:*') LIMIT 1",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'pay:* & rareword') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'pay:* | dog') ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ ''::tsquery ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ NULL::tsquery ORDER BY id",
        "SELECT id FROM edge WHERE tsv @@ to_tsquery('english', 'alpha | beta | fox') ORDER BY ts_rank(tsv, to_tsquery('english', 'alpha | beta | fox')) DESC, id ASC LIMIT 3",
    ];

    for q in queries {
        let got = query_rows(&mut s, q);
        let want = query_rows(&mut s, &q.replace("FROM edge ", "FROM edge_plain "));
        if q.contains("LIMIT 1") && !q.contains("ORDER BY") {
            assert_eq!(got.len(), want.len(), "count mismatch for {q}");
        } else {
            assert_eq!(got, want, "mismatch for {q}");
        }
    }
}

#[test]
fn gin_transactions_stale_postings_copy_update_and_params() {
    let store = test_store();
    let mut s = Session::new(store, "main");
    run(
        &mut s,
        "CREATE TABLE tx_g (id INT PRIMARY KEY, ts INT NOT NULL, payload JSONB);
         INSERT INTO tx_g
         SELECT i, i, CASE WHEN i = 999 THEN '{\"rare\":1}'::jsonb ELSE '{\"k\":\"common\"}'::jsonb END
         FROM generate_series(1, 3000) i;
         CREATE TABLE tx_g_plain AS SELECT * FROM tx_g;
         CREATE INDEX idx_tx_g_ts ON tx_g (ts, id);
         CREATE INDEX idx_tx_g_gin ON tx_g USING gin (payload);",
    );

    // 1. Delete & update first 50 matching rows (stale/changed postings); LIMIT 10 must skip them.
    run(
        &mut s,
        "DELETE FROM tx_g WHERE id <= 25;
         UPDATE tx_g SET payload = '{\"k\":\"other\"}'::jsonb WHERE id BETWEEN 26 AND 50;
         DELETE FROM tx_g_plain WHERE id <= 25;
         UPDATE tx_g_plain SET payload = '{\"k\":\"other\"}'::jsonb WHERE id BETWEEN 26 AND 50;",
    );
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT id FROM tx_g WHERE payload @> '{\"k\":\"common\"}' LIMIT 10"
        ),
        query_rows(
            &mut s,
            "SELECT id FROM tx_g_plain WHERE payload @> '{\"k\":\"common\"}' ORDER BY id LIMIT 10"
        )
    );

    // 2. Uncommitted INSERT/UPDATE/DELETE + SAVEPOINT inside a transaction.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO tx_g VALUES (3001, 3001, '{\"k\":\"common\"}'), (3002, 3002, '{\"rare\":1}');
         INSERT INTO tx_g_plain VALUES (3001, 3001, '{\"k\":\"common\"}'), (3002, 3002, '{\"rare\":1}');
         DELETE FROM tx_g WHERE id = 999;
         DELETE FROM tx_g_plain WHERE id = 999;
         SAVEPOINT sp;
         INSERT INTO tx_g VALUES (3003, 3003, '{\"rare\":1}');
         INSERT INTO tx_g_plain VALUES (3003, 3003, '{\"rare\":1}');
         ROLLBACK TO SAVEPOINT sp;",
    );
    for q in [
        "SELECT id FROM tx_g WHERE payload @> '{\"rare\":1}' ORDER BY id",
        "SELECT id FROM tx_g WHERE payload @> '{\"k\":\"common\"}' ORDER BY ts DESC, id DESC LIMIT 10",
        "SELECT id FROM tx_g WHERE payload @> '{\"k\":\"common\"}' LIMIT 10",
    ] {
        assert_eq!(
            query_rows(&mut s, q),
            query_rows(&mut s, &q.replace("FROM tx_g ", "FROM tx_g_plain ")),
            "tx mismatch for {q}"
        );
    }
    run(&mut s, "COMMIT;");

    // 3. COPY FROM STDIN + UPDATE next to GIN reads.
    let copy_stmt = parse_one("COPY tx_g (id, ts, payload) FROM STDIN").unwrap();
    let mut copy_in = s.begin_copy_in(&copy_stmt).unwrap();
    copy_in.push(b"4001\t4001\t{\"copied\":true}\n4002\t4002\t{\"k\":\"common\"}\n");
    copy_in.finish();
    s.copy_rows(&mut copy_in).unwrap();
    run(
        &mut s,
        "INSERT INTO tx_g_plain VALUES (4001, 4001, '{\"copied\":true}'), (4002, 4002, '{\"k\":\"common\"}');
         UPDATE tx_g SET payload = '{\"copied\":false}' WHERE id = 4001;
         UPDATE tx_g_plain SET payload = '{\"copied\":false}' WHERE id = 4001;",
    );
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT id FROM tx_g WHERE payload @> '{\"copied\":true}' LIMIT 5"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT id FROM tx_g WHERE payload @> '{\"copied\":false}' LIMIT 5"
        ),
        vec![vec!["4001".to_string()]]
    );

    // 4. Parameterized execution: plan adapts to runtime value ($1 common vs rare vs NULL vs {}).
    let stmt =
        parse_one("SELECT id FROM tx_g WHERE payload @> $1 ORDER BY ts DESC, id DESC LIMIT 5")
            .unwrap();
    let plain_stmt = parse_one(
        "SELECT id FROM tx_g_plain WHERE payload @> $1 ORDER BY ts DESC, id DESC LIMIT 5",
    )
    .unwrap();
    for param in [
        Value::Jsonb(serde_json::json!({"k": "common"})),
        Value::Jsonb(serde_json::json!({"rare": 1})),
        Value::Jsonb(serde_json::json!({})),
        Value::Null,
    ] {
        let got = s
            .execute_stmt(&stmt, std::slice::from_ref(&param))
            .unwrap()
            .rows;
        let want = s
            .execute_stmt(&plain_stmt, std::slice::from_ref(&param))
            .unwrap()
            .rows;
        assert_eq!(got, want, "param mismatch for {param:?}");
    }
}

#[test]
fn gin_rls_as_of_commit_and_enum_order() {
    let store = test_store();
    let mut s = Session::new(store.clone(), "main");
    run(
        &mut s,
        "CREATE TYPE prio AS ENUM ('urgent', 'high', 'low');
         CREATE TABLE sec (
             id INT PRIMARY KEY,
             tenant INT NOT NULL,
             p prio NOT NULL,
             payload JSONB
         );
         INSERT INTO sec
         SELECT
             i,
             CASE WHEN i <= 60 THEN 2 ELSE 1 END,
             CASE i % 3 WHEN 0 THEN 'urgent'::prio WHEN 1 THEN 'high'::prio ELSE 'low'::prio END,
             '{\"tag\":\"common\"}'::jsonb
         FROM generate_series(1, 200) i;
         CREATE INDEX idx_sec_p ON sec (p, id);
         CREATE INDEX idx_sec_gin ON sec USING gin (payload);",
    );

    // Enum ORDER BY with common GIN + LIMIT must follow enum declaration order (urgent < high < low),
    // not text order (high < low < urgent).
    let enum_rows = query_rows(
        &mut s,
        "SELECT p FROM sec WHERE payload @> '{\"tag\":\"common\"}' ORDER BY p ASC, id ASC LIMIT 5",
    );
    assert_eq!(
        enum_rows,
        vec![
            vec!["urgent".to_string()],
            vec!["urgent".to_string()],
            vec!["urgent".to_string()],
            vec!["urgent".to_string()],
            vec!["urgent".to_string()],
        ]
    );

    // Record commit BEFORE RLS is enabled, then enable & force RLS.
    let before_rls = store.branch_head("main").unwrap();
    run(
        &mut s,
        "ALTER TABLE sec ENABLE ROW LEVEL SECURITY;
         ALTER TABLE sec FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_sec ON sec FOR SELECT TO rls_reader USING (tenant = 1);
         SET ROLE rls_reader;",
    );

    // First 60 rows belong to tenant=2 (hidden). Streaming GIN LIMIT 10 must skip them and return 61..70!
    let visible = query_rows(
        &mut s,
        "SELECT id FROM sec WHERE payload @> '{\"tag\":\"common\"}' LIMIT 10",
    );
    let expected: Vec<Vec<String>> = (61..=70).map(|i| vec![i.to_string()]).collect();
    assert_eq!(visible, expected);

    // Non-leakproof barrier predicate (`1 / (id - 1) > 0`) must NOT fail on hidden row id=1.
    let barrier_rows = query_rows(
        &mut s,
        "SELECT id FROM sec WHERE payload @> '{\"tag\":\"common\"}' AND 1 / (id - 1) >= 0 LIMIT 5",
    );
    let expected_barrier: Vec<Vec<String>> = (61..=65).map(|i| vec![i.to_string()]).collect();
    assert_eq!(barrier_rows, expected_barrier);

    // Historical `SET kvist.as_of_commit` MUST still enforce today's RLS policy!
    run(
        &mut s,
        &format!("SET kvist.as_of_commit = {};", before_rls.0),
    );
    let hist_visible = query_rows(
        &mut s,
        "SELECT id FROM sec WHERE payload @> '{\"tag\":\"common\"}' LIMIT 10",
    );
    assert_eq!(hist_visible, expected);
}

/// Counts KV entries read through `kv_range_limit` / `kv_scan_prefix` / `kv_range`.
struct CountingView<'a> {
    inner: &'a ReadSnapshot,
    entries_read: Cell<usize>,
}

impl KvView for CountingView<'_> {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        self.entries_read.set(self.entries_read.get() + 1);
        self.inner.kv_get(key)
    }
    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows = self.inner.kv_scan_prefix(prefix)?;
        self.entries_read.set(self.entries_read.get() + rows.len());
        Ok(rows)
    }
    fn kv_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows = self.inner.kv_range(start, end)?;
        self.entries_read.set(self.entries_read.get() + rows.len());
        Ok(rows)
    }
    fn kv_range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let rows = self.inner.kv_range_limit(start, end, limit)?;
        self.entries_read.set(self.entries_read.get() + rows.len());
        Ok(rows)
    }
    fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        self.inner.kv_rough_size(start, end)
    }
}

/// Injects `NeedsOffload` at a chosen KvView call to prove it propagates unchanged.
struct OffloadView<'a> {
    inner: &'a ReadSnapshot,
    fail_rough: bool,
    fail_range: bool,
}

impl KvView for OffloadView<'_> {
    fn kv_get(&self, key: &[u8]) -> SqlResult<Option<Vec<u8>>> {
        self.inner.kv_get(key)
    }
    fn kv_scan_prefix(&self, prefix: &[u8]) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if self.fail_range {
            return Err(SqlError::needs_offload());
        }
        self.inner.kv_scan_prefix(prefix)
    }
    fn kv_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if self.fail_range {
            return Err(SqlError::needs_offload());
        }
        self.inner.kv_range(start, end)
    }
    fn kv_range_limit(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if self.fail_range {
            return Err(SqlError::needs_offload());
        }
        self.inner.kv_range_limit(start, end, limit)
    }
    fn kv_rough_size(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> SqlResult<u64> {
        if self.fail_rough {
            return Err(SqlError::needs_offload());
        }
        self.inner.kv_rough_size(start, end)
    }
}

#[test]
fn gin_cursor_read_bounds_needs_offload_and_memory() {
    let store = test_store();
    let global = Arc::new(GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut s = Session::new(store.clone(), "main")
        .with_limits(SessionLimits::default())
        .with_memory_budget(global.clone());
    run(
        &mut s,
        "CREATE TABLE big (id INT PRIMARY KEY, payload JSONB, tsv TSVECTOR);
         INSERT INTO big
         SELECT
             i,
             CASE WHEN i <= 5 THEN '{\"common\":\"yes\",\"rare\":\"hit\"}'::jsonb
                  ELSE '{\"common\":\"yes\",\"other\":1}'::jsonb END,
             to_tsvector('english', CASE WHEN i <= 5 THEN 'payment rareword' ELSE 'payment timeout' END)
         FROM generate_series(1, 2000) i;
         CREATE INDEX idx_big_json ON big USING gin (payload);
         CREATE INDEX idx_big_tsv ON big USING gin (tsv);",
    );

    let snap = store.read_branch("main").unwrap();
    let tbl = load_table(&snap, "big").unwrap().unwrap();
    let json_idx = tbl
        .indexes
        .iter()
        .find(|i| i.name == "idx_big_json")
        .unwrap()
        .id;
    let tsv_idx = tbl
        .indexes
        .iter()
        .find(|i| i.name == "idx_big_tsv")
        .unwrap()
        .id;

    // 1. Rare (5 rows) x Common (2000 rows): leapfrog starts from rarest and probes common
    // without scanning all 2000 postings.
    let counting = CountingView {
        inner: &snap,
        entries_read: Cell::new(0),
    };
    let needle = serde_json::json!({"common": "yes", "rare": "hit"});
    let keys = gin_search_contains(&counting, tbl.id, json_idx, &needle)
        .unwrap()
        .unwrap();
    assert_eq!(keys.len(), 5);
    assert!(
        counting.entries_read.get() < 100,
        "expected rarest-first leapfrog to read <100 postings, read {}",
        counting.entries_read.get()
    );

    // 2. Common x Common with streaming next_batch(20): stops early instead of reading 2000!
    let counting2 = CountingView {
        inner: &snap,
        entries_read: Cell::new(0),
    };
    let common_needle = serde_json::json!({"common": "yes", "other": 1});
    let mut cur = GinCursor::for_contains(&counting2, tbl.id, json_idx, &common_needle, 20)
        .unwrap()
        .unwrap();
    let mut batch = Vec::new();
    let has_more = cur
        .next_batch(&counting2, 20, &Interrupt::default(), &mut batch)
        .unwrap();
    assert!(has_more);
    assert_eq!(batch.len(), 20);
    assert!(
        counting2.entries_read.get() < 300,
        "expected streaming batch of 20 to read <300 postings, read {}",
        counting2.entries_read.get()
    );

    // 3. NeedsOffload from kv_rough_size and kv_range_limit propagates unchanged everywhere.
    let offload_rough = OffloadView {
        inner: &snap,
        fail_rough: true,
        fail_range: false,
    };
    let offload_range = OffloadView {
        inner: &snap,
        fail_rough: false,
        fail_range: true,
    };
    let tsq = TsQuery::parse("payment & rareword").unwrap();

    assert!(
        gin_estimate_contains(&offload_rough, tbl.id, json_idx, &needle, 2000, 256)
            .unwrap_err()
            .is_needs_offload()
    );
    assert!(
        gin_estimate_tsquery(&offload_rough, tbl.id, tsv_idx, &tsq, 2000, 256)
            .unwrap_err()
            .is_needs_offload()
    );
    // Single-token rare pre-fetch also propagates NeedsOffload from kv_range_limit.
    let single_needle = serde_json::json!({"rare": "hit"});
    let single_tsq = TsQuery::parse("rareword").unwrap();
    assert!(
        gin_estimate_contains(&offload_range, tbl.id, json_idx, &single_needle, 2000, 256)
            .unwrap_err()
            .is_needs_offload()
    );
    assert!(
        gin_estimate_tsquery(&offload_range, tbl.id, tsv_idx, &single_tsq, 2000, 256)
            .unwrap_err()
            .is_needs_offload()
    );
    assert!(
        gin_search_contains(&offload_rough, tbl.id, json_idx, &needle)
            .unwrap_err()
            .is_needs_offload()
    );
    assert!(
        gin_search_contains(&offload_range, tbl.id, json_idx, &needle)
            .unwrap_err()
            .is_needs_offload()
    );
    assert!(
        gin_search_tsquery(&offload_rough, tbl.id, tsv_idx, &tsq)
            .unwrap_err()
            .is_needs_offload()
    );
    assert!(
        gin_search_tsquery(&offload_range, tbl.id, tsv_idx, &tsq)
            .unwrap_err()
            .is_needs_offload()
    );

    // 4. Memory tracker returns to 0 after streaming GIN, full GIN, prefix FTS, and mid-scan error.
    let _ = query_rows(
        &mut s,
        "SELECT id FROM big WHERE payload @> '{\"common\":\"yes\"}' LIMIT 20",
    );
    assert_eq!(global.stats().used_bytes, 0, "leaked after streaming GIN");
    let _ = query_rows(
        &mut s,
        "SELECT id FROM big WHERE tsv @@ to_tsquery('english', 'pay:*') LIMIT 10",
    );
    assert_eq!(global.stats().used_bytes, 0, "leaked after prefix FTS");
    let _ = query_rows(
        &mut s,
        "SELECT count(*) FROM big WHERE payload @> '{\"common\":\"yes\",\"rare\":\"hit\"}'",
    );
    assert_eq!(global.stats().used_bytes, 0, "leaked after full GIN");
    let err = s.execute_sql(
        "SELECT id FROM big WHERE payload @> '{\"common\":\"yes\"}' AND 1 / (id - 5) > 0 LIMIT 20",
    );
    assert!(err.is_err());
    assert_eq!(global.stats().used_bytes, 0, "leaked after mid-scan error");
}

#[test]
fn gin_review_regressions_array_type_invalid_conjunct_nested_prefix_and_batch_cap() {
    let store = test_store();
    let mut s = Session::new(store.clone(), "main");
    s.execute_sql(
        "CREATE TABLE tr (id INT PRIMARY KEY, tags TEXT[]);
         CREATE TABLE tr_noidx (id INT PRIMARY KEY, tags TEXT[]);
         INSERT INTO tr VALUES (1, ARRAY['x','y']), (2, ARRAY['y']), (3, ARRAY['x']), (4, NULL);
         INSERT INTO tr_noidx VALUES (1, ARRAY['x','y']), (2, ARRAY['y']), (3, ARRAY['x']), (4, NULL);
         CREATE INDEX idx_tr_tags ON tr USING gin (tags);",
    )
    .unwrap();

    // 1. GIN index on TEXT[] must not be picked by GinJsonbScan (which parses '{x}' as JSONB -> 22P02).
    for sql in [
        "SELECT id FROM {T} WHERE tags @> '{x}' ORDER BY id LIMIT 5",
        "SELECT id FROM {T} WHERE tags @> ARRAY['x'] ORDER BY id LIMIT 5",
    ] {
        let got = query_rows(&mut s, &sql.replace("{T}", "tr"));
        let want = query_rows(&mut s, &sql.replace("{T}", "tr_noidx"));
        assert_eq!(got, want, "TEXT[] @> parity mismatch on `{sql}`");
    }
    assert!(
        !explain(
            &mut s,
            "SELECT id FROM tr WHERE tags @> '{x}' ORDER BY id LIMIT 5"
        )
        .contains("GinJsonbScan")
    );

    // 2. Two ANDed GIN predicates where one constant is invalid: the other (Empty/rare) must NOT
    //    mask the parse error.
    s.execute_sql(
        "CREATE TABLE jt (id INT PRIMARY KEY, payload JSONB, tsv TSVECTOR);
         CREATE TABLE jt_noidx (id INT PRIMARY KEY, payload JSONB, tsv TSVECTOR);
         INSERT INTO jt VALUES (1, '{\"a\":1}', to_tsvector('english', 'hello world'));
         INSERT INTO jt_noidx VALUES (1, '{\"a\":1}', to_tsvector('english', 'hello world'));
         CREATE INDEX idx_jt_p ON jt USING gin (payload);
         CREATE INDEX idx_jt_t ON jt USING gin (tsv);",
    )
    .unwrap();
    for (sql, expect_err) in [
        (
            "SELECT id FROM {T} WHERE payload @> '{bad' AND tsv @@ to_tsquery('english', 'missing')",
            true,
        ),
        (
            "SELECT id FROM {T} WHERE payload @> '{bad' AND payload @> NULL",
            true,
        ),
        (
            "SELECT id FROM {T} WHERE payload @> NULL AND payload @> '{bad'",
            false,
        ),
        (
            "SELECT id FROM {T} WHERE tsv @@ to_tsquery('english', 'missing') AND payload @> '{bad'",
            false,
        ),
    ] {
        let res_idx = s.execute_sql(&sql.replace("{T}", "jt"));
        let res_seq = s.execute_sql(&sql.replace("{T}", "jt_noidx"));
        assert_eq!(
            res_idx.is_err(),
            expect_err,
            "unexpected indexed outcome for `{sql}`: {res_idx:?}"
        );
        assert_eq!(
            res_idx.is_err(),
            res_seq.is_err(),
            "indexed vs unindexed mismatch for `{sql}`: idx={res_idx:?} seq={res_seq:?}"
        );
    }

    // 3. Nested prefix term `(pay:* | timeout) & rareword`: must drop the entire OR subtree
    //    containing `pay:*` rather than materializing all `pay:*` postings.
    s.execute_sql(
        "CREATE TABLE fts_big (id INT PRIMARY KEY, tsv TSVECTOR);
         CREATE INDEX idx_fts_big ON fts_big USING gin (tsv);",
    )
    .unwrap();
    let mut vals = Vec::with_capacity(2000);
    for i in 1..=2000 {
        let text = if i % 400 == 0 {
            "payment gateway rareword"
        } else if i % 2 == 0 {
            "payment payroll paycheck"
        } else {
            "timeout retry"
        };
        vals.push(format!("({i}, to_tsvector('english', '{text}'))"));
    }
    s.execute_sql(&format!("INSERT INTO fts_big VALUES {}", vals.join(",")))
        .unwrap();

    let snap = store.read_branch("main").unwrap();
    let tbl = load_table(&snap, "fts_big").unwrap().unwrap();
    let tsv_idx = tbl
        .indexes
        .iter()
        .find(|i| i.name == "idx_fts_big")
        .unwrap()
        .id;
    let counting = CountingView {
        inner: &snap,
        entries_read: Cell::new(0),
    };
    let nested_q = TsQuery::parse("(pay:* | timeout) & rareword").unwrap();
    let keys = gin_search_tsquery(&counting, tbl.id, tsv_idx, &nested_q)
        .unwrap()
        .unwrap();
    assert_eq!(keys.len(), 5);
    assert!(
        counting.entries_read.get() < 50,
        "expected `(pay:* | timeout) & rareword` to skip `pay:*` postings, read {}",
        counting.entries_read.get()
    );
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT id FROM fts_big WHERE tsv @@ to_tsquery('english', '(pay:* | timeout) & rareword') ORDER BY id"
        ),
        vec![
            vec!["400".to_string()],
            vec!["800".to_string()],
            vec!["1200".to_string()],
            vec!["1600".to_string()],
            vec!["2000".to_string()],
        ]
    );

    // 4. `GinCursor::next_batch` on standalone prefix `pay:*` strictly returns at most `max_keys`
    //    per batch and visits every distinct matching row without dropping leftovers.
    let prefix_q = TsQuery::parse("pay:*").unwrap();
    let mut cur = GinCursor::for_tsquery(&snap, tbl.id, tsv_idx, &prefix_q, 5)
        .unwrap()
        .unwrap();
    let mut all_keys = Vec::new();
    loop {
        let mut batch = Vec::new();
        let has_more = cur
            .next_batch(&snap, 5, &Interrupt::default(), &mut batch)
            .unwrap();
        assert!(
            batch.len() <= 5,
            "next_batch returned {} > max_keys (5)",
            batch.len()
        );
        all_keys.extend(batch);
        if !has_more {
            break;
        }
    }
    all_keys.sort();
    let before_dedup = all_keys.len();
    all_keys.dedup();
    assert_eq!(
        before_dedup,
        all_keys.len(),
        "duplicate keys from prefix stream"
    );
    // Every even row (1000 rows) has payment/payroll/paycheck.
    assert_eq!(all_keys.len(), 1000);
}

#[test]
fn gin_plan_never_reused_across_params_correlated_lateral_and_plpgsql_loop() {
    let store = test_store();
    let mut s = Session::new(store, "main");
    s.execute_sql(
        "CREATE TABLE docs (id INT PRIMARY KEY, payload JSONB NOT NULL, tsv TSVECTOR NOT NULL);
         INSERT INTO docs VALUES
           (1, '{\"k\":\"alpha\",\"n\":1}', to_tsvector('english', 'apple banana')),
           (2, '{\"k\":\"beta\",\"n\":2}',  to_tsvector('english', 'cherry date')),
           (3, '{\"k\":\"gamma\",\"n\":3}', to_tsvector('english', 'elderberry fig')),
           (4, '{\"k\":\"alpha\",\"n\":4}', to_tsvector('english', 'apple cherry'));
         CREATE INDEX idx_docs_p ON docs USING gin (payload);
         CREATE INDEX idx_docs_t ON docs USING gin (tsv);
         CREATE TABLE needles (id INT PRIMARY KEY, j JSONB NOT NULL, q TEXT NOT NULL);
         INSERT INTO needles VALUES
           (1, '{\"k\":\"alpha\"}', 'apple'),
           (2, '{\"k\":\"beta\"}',  'date'),
           (3, '{\"k\":\"gamma\"}', 'fig'),
           (4, '{\"k\":\"missing\"}', 'nope');",
    )
    .unwrap();

    // 1. Prepared statements (`Statement` parsed once, executed repeatedly via `execute_stmt`
    //    with different `$1` values for JSONB, JSONB+LIMIT, and FTS).
    let p_json =
        kvist_sql::parser::parse_one("SELECT id FROM docs WHERE payload @> $1 ORDER BY id")
            .unwrap();
    let p_json_lim =
        kvist_sql::parser::parse_one("SELECT id FROM docs WHERE payload @> $1 LIMIT 10").unwrap();
    let p_fts = kvist_sql::parser::parse_one(
        "SELECT id FROM docs WHERE tsv @@ to_tsquery('english', $1) ORDER BY id",
    )
    .unwrap();
    let run_prep =
        |s: &mut Session, stmt: &kvist_sql::ast::Statement, p: Value| -> Vec<Vec<String>> {
            s.execute_stmt(stmt, &[p])
                .unwrap()
                .rows
                .into_iter()
                .map(|r| r.into_iter().map(|v| v.to_pg_text()).collect())
                .collect()
        };
    assert_eq!(
        run_prep(&mut s, &p_json, Value::Text("{\"k\":\"alpha\"}".into())),
        vec![vec!["1"], vec!["4"]]
    );
    assert_eq!(
        run_prep(&mut s, &p_json, Value::Text("{\"k\":\"beta\"}".into())),
        vec![vec!["2"]]
    );
    assert_eq!(
        run_prep(&mut s, &p_json, Value::Text("{\"k\":\"missing\"}".into())),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        run_prep(&mut s, &p_json_lim, Value::Text("{\"k\":\"gamma\"}".into())),
        vec![vec!["3"]]
    );
    assert_eq!(
        run_prep(&mut s, &p_json_lim, Value::Text("{\"k\":\"beta\"}".into())),
        vec![vec!["2"]]
    );
    assert_eq!(
        run_prep(&mut s, &p_fts, Value::Text("apple".into())),
        vec![vec!["1"], vec!["4"]]
    );
    assert_eq!(
        run_prep(&mut s, &p_fts, Value::Text("date".into())),
        vec![vec!["2"]]
    );
    assert_eq!(
        run_prep(&mut s, &p_fts, Value::Text("fig".into())),
        vec![vec!["3"]]
    );

    // 2. Correlated subquery where the needle comes from the outer row.
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT n.id, (SELECT count(*) FROM docs d WHERE d.payload @> n.j),
                    (SELECT count(*) FROM docs d WHERE d.tsv @@ to_tsquery('english', n.q))
             FROM needles n ORDER BY n.id"
        ),
        vec![
            vec!["1", "2", "2"],
            vec!["2", "1", "1"],
            vec!["3", "1", "1"],
            vec!["4", "0", "0"],
        ]
    );

    // 3. LATERAL join where the needle comes from the outer row.
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT n.id, l.did FROM needles n
             LEFT JOIN LATERAL (
               SELECT d.id AS did FROM docs d WHERE d.payload @> n.j ORDER BY d.id LIMIT 5
             ) l ON true
             ORDER BY n.id, l.did"
        ),
        vec![
            vec!["1", "1"],
            vec!["1", "4"],
            vec!["2", "2"],
            vec!["3", "3"],
            vec!["4", ""],
        ]
    );

    // 4. Query inside a PL/pgSQL FOR loop with changing loop variable.
    s.execute_sql(
        "CREATE FUNCTION count_in_loop() RETURNS TABLE(nid INT, jcnt BIGINT, fcnt BIGINT) AS $$
         DECLARE
           rec RECORD;
           jc BIGINT;
           fc BIGINT;
         BEGIN
           FOR rec IN SELECT id, j, q FROM needles ORDER BY id LOOP
             SELECT count(*) INTO jc FROM docs WHERE payload @> rec.j;
             SELECT count(*) INTO fc FROM docs WHERE tsv @@ to_tsquery('english', rec.q);
             nid := rec.id;
             jcnt := jc;
             fcnt := fc;
             RETURN NEXT;
           END LOOP;
         END;
         $$ LANGUAGE plpgsql;",
    )
    .unwrap();
    assert_eq!(
        query_rows(&mut s, "SELECT * FROM count_in_loop() ORDER BY nid"),
        vec![
            vec!["1", "2", "2"],
            vec!["2", "1", "1"],
            vec!["3", "1", "1"],
            vec!["4", "0", "0"],
        ]
    );
}

#[test]
fn gin_ignores_stale_stats_after_truncate_reload_growth_and_branch_growth() {
    let store = test_store();
    let mut s = Session::new(store.clone(), "main");

    // 1. ANALYZE -> TRUNCATE (persists stale row_count = 0) -> committed bulk INSERT (3,000 rows).
    s.execute_sql(
        "CREATE TABLE st (id INT PRIMARY KEY, created_at INT NOT NULL, user_id INT NOT NULL, payload JSONB NOT NULL);
         INSERT INTO st VALUES (1, 1, 1, '{\"common\":\"yes\"}');
         CREATE INDEX idx_st_created ON st (created_at, id);
         CREATE INDEX idx_st_uid ON st (user_id);
         CREATE INDEX idx_st_payload ON st USING gin (payload);
         ANALYZE st;
         TRUNCATE st;",
    )
    .unwrap();

    // Confirm TRUNCATE persisted stale row_count = 0.
    let snap0 = store.read_branch("main").unwrap();
    let tbl0 = load_table(&snap0, "st").unwrap().unwrap();
    assert_eq!(
        kvist_sql::stats::load_table_stats(&snap0, tbl0.id)
            .unwrap()
            .map(|st| st.row_count),
        Some(0)
    );

    // Reload 3,000 rows without ANALYZE: ~1,500 have common="yes", only 2 also have rare="hit".
    s.execute_sql(
        "INSERT INTO st
         SELECT i, i, i,
                CASE WHEN i IN (1500, 2900) THEN '{\"common\":\"yes\",\"rare\":\"hit\"}'::jsonb
                     WHEN i % 2 = 0 THEN '{\"common\":\"yes\"}'::jsonb
                     ELSE '{\"common\":\"no\"}'::jsonb
                END
         FROM generate_series(1, 3000) AS i;",
    )
    .unwrap();

    // Non-narrowing `{}` and common token must NOT take the <2000 shortcut or AggSource::Lookup,
    // and must NOT use cost = 0 to beat a selective B-tree range or ORDER BY index.
    let exp_empty = explain(&mut s, "SELECT count(*) FROM st WHERE payload @> '{}'");
    assert!(
        exp_empty.contains("SeqScan"),
        "TRUNCATE+reload count(*) @> '{{}}' should SeqScan, got: {exp_empty}"
    );
    let exp_common = explain(
        &mut s,
        "SELECT count(*) FROM st WHERE payload @> '{\"common\":\"yes\"}'",
    );
    assert!(
        exp_common.contains("SeqScan"),
        "TRUNCATE+reload count(*) common should SeqScan, got: {exp_common}"
    );
    let exp_btree = explain(
        &mut s,
        "SELECT id FROM st WHERE payload @> '{}' AND user_id BETWEEN 10 AND 15",
    );
    assert!(
        exp_btree.contains("idx_st_uid"),
        "TRUNCATE+reload B-tree range must beat GIN FullScan, got: {exp_btree}"
    );
    let exp_ord = explain(
        &mut s,
        "SELECT id FROM st WHERE payload @> '{\"common\":\"yes\"}' ORDER BY created_at DESC, id DESC LIMIT 10",
    );
    assert!(
        exp_ord.contains("idx_st_created"),
        "TRUNCATE+reload ORDER BY index must beat common GIN, got: {exp_ord}"
    );

    // Two-token needle with LIMIT must rank rarest-first (2 postings vs 1,500), not unranked.
    let snap1 = store.read_branch("main").unwrap();
    let tbl1 = load_table(&snap1, "st").unwrap().unwrap();
    let idx1 = tbl1
        .indexes
        .iter()
        .find(|i| i.name == "idx_st_payload")
        .unwrap()
        .id;
    let counting = CountingView {
        inner: &snap1,
        entries_read: Cell::new(0),
    };
    let needle = serde_json::json!({"common": "yes", "rare": "hit"});
    let keys = gin_search_contains(&counting, tbl1.id, idx1, &needle)
        .unwrap()
        .unwrap();
    assert_eq!(keys.len(), 2);
    assert!(
        counting.entries_read.get() < 50,
        "TRUNCATE+reload 2-token needle must start with rare token, read {}",
        counting.entries_read.get()
    );
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT id FROM st WHERE payload @> '{\"common\":\"yes\",\"rare\":\"hit\"}' ORDER BY id LIMIT 10"
        ),
        vec![vec!["1500"], vec!["2900"]]
    );
    assert_eq!(
        query_rows(&mut s, "SELECT count(*) FROM st WHERE payload @> '{}'"),
        vec![vec!["3000"]]
    );
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT count(*) FROM st WHERE payload @> '{\"common\":\"yes\"}'"
        ),
        vec![vec!["1500"]]
    );

    // 2. Table analyzed at 100 rows, then grows to 100,000 rows without ANALYZE.
    s.execute_sql(
        "CREATE TABLE grown (id INT PRIMARY KEY, created_at INT NOT NULL, payload JSONB NOT NULL);
         INSERT INTO grown
         SELECT i, i, CASE WHEN i % 2 = 0 THEN '{\"common\":\"yes\"}'::jsonb ELSE '{\"common\":\"no\"}'::jsonb END
         FROM generate_series(1, 100) AS i;
         CREATE INDEX idx_grown_created ON grown (created_at, id);
         CREATE INDEX idx_grown_payload ON grown USING gin (payload);
         ANALYZE grown;",
    )
    .unwrap();
    for start in (101..=100_000).step_by(20_000) {
        let end = (start + 19_999).min(100_000);
        s.execute_sql(&format!(
            "INSERT INTO grown
             SELECT i, i,
                    CASE WHEN i IN (50000, 99998) THEN '{{\"common\":\"yes\",\"rare\":\"hit\"}}'::jsonb
                         WHEN i % 2 = 0 THEN '{{\"common\":\"yes\"}}'::jsonb
                         ELSE '{{\"common\":\"no\"}}'::jsonb
                    END
             FROM generate_series({start}, {end}) AS i;"
        ))
        .unwrap();
    }
    let exp_grown_empty = explain(&mut s, "SELECT count(*) FROM grown WHERE payload @> '{}'");
    assert!(
        exp_grown_empty.contains("SeqScan"),
        "100->100k grown table count(*) @> '{{}}' should SeqScan, got: {exp_grown_empty}"
    );
    let exp_grown_common = explain(
        &mut s,
        "SELECT count(*) FROM grown WHERE payload @> '{\"common\":\"yes\"}'",
    );
    assert!(
        exp_grown_common.contains("SeqScan"),
        "100->100k grown table count(*) common should SeqScan, got: {exp_grown_common}"
    );
    let exp_grown_ord = explain(
        &mut s,
        "SELECT id FROM grown WHERE payload @> '{\"common\":\"yes\"}' ORDER BY created_at DESC, id DESC LIMIT 10",
    );
    assert!(
        exp_grown_ord.contains("idx_grown_created"),
        "100->100k grown table ORDER BY must use order index, got: {exp_grown_ord}"
    );
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT id FROM grown WHERE payload @> '{\"common\":\"yes\",\"rare\":\"hit\"}' LIMIT 10"
        ),
        vec![vec!["50000"], vec!["99998"]]
    );
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT count(*) FROM grown WHERE payload @> '{\"common\":\"yes\"}'"
        ),
        vec![vec!["50000"]]
    );

    // 3. Branch forked at 100 rows (with ANALYZE) that grows past 2,000 rows without ANALYZE.
    s.execute_sql(
        "CREATE TABLE br (id INT PRIMARY KEY, created_at INT NOT NULL, payload JSONB NOT NULL);
         INSERT INTO br
         SELECT i, i, CASE WHEN i % 2 = 0 THEN '{\"common\":\"yes\"}'::jsonb ELSE '{\"common\":\"no\"}'::jsonb END
         FROM generate_series(1, 100) AS i;
         CREATE INDEX idx_br_created ON br (created_at, id);
         CREATE INDEX idx_br_payload ON br USING gin (payload);
         ANALYZE br;",
    )
    .unwrap();
    store.create_branch("gin_grown_branch", "main").unwrap();
    let mut sb = Session::new(store.clone(), "gin_grown_branch");
    sb.execute_sql(
        "INSERT INTO br
         SELECT i, i,
                CASE WHEN i IN (1500, 3000) THEN '{\"common\":\"yes\",\"rare\":\"hit\"}'::jsonb
                     WHEN i % 2 = 0 THEN '{\"common\":\"yes\"}'::jsonb
                     ELSE '{\"common\":\"no\"}'::jsonb
                END
         FROM generate_series(101, 3100) AS i;",
    )
    .unwrap();
    let exp_br_empty = explain(&mut sb, "SELECT count(*) FROM br WHERE payload @> '{}'");
    assert!(
        exp_br_empty.contains("SeqScan"),
        "grown branch count(*) @> '{{}}' should SeqScan, got: {exp_br_empty}"
    );
    let exp_br_common = explain(
        &mut sb,
        "SELECT count(*) FROM br WHERE payload @> '{\"common\":\"yes\"}'",
    );
    assert!(
        exp_br_common.contains("SeqScan"),
        "grown branch count(*) common should SeqScan, got: {exp_br_common}"
    );
    let exp_br_ord = explain(
        &mut sb,
        "SELECT id FROM br WHERE payload @> '{\"common\":\"yes\"}' ORDER BY created_at DESC, id DESC LIMIT 10",
    );
    assert!(
        exp_br_ord.contains("idx_br_created"),
        "grown branch ORDER BY must use order index, got: {exp_br_ord}"
    );
    assert_eq!(
        query_rows(
            &mut sb,
            "SELECT id FROM br WHERE payload @> '{\"common\":\"yes\",\"rare\":\"hit\"}' LIMIT 10"
        ),
        vec![vec!["1500"], vec!["3000"]]
    );
    assert_eq!(
        query_rows(
            &mut sb,
            "SELECT count(*) FROM br WHERE payload @> '{\"common\":\"yes\"}'"
        ),
        vec![vec!["1550"]]
    );
    // Parent branch still has 100 rows and exact results.
    assert_eq!(
        query_rows(
            &mut s,
            "SELECT count(*) FROM br WHERE payload @> '{\"common\":\"yes\"}'"
        ),
        vec![vec!["50"]]
    );
}
