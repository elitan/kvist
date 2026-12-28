//! Integration tests for Cost-Based Optimization (Phase 2):
//! - O(1) session-cached `\x01cat/stat/` lookup and invalidation
//! - Selectivity-aware multi-index choice
//! - Skewed value IndexScan vs SeqScan cutoff (with ORDER BY ... LIMIT & PK preservation)
//! - Selectivity-aware multi-table inner-join ordering (respecting outer-join boundaries)
//! - Branch-isolated stats planning and result equivalence vs unanalyzed execution

mod common;

use common::*;
use kvist_sql::Session;

fn explain(s: &mut Session, sql: &str) -> String {
    q(s, &format!("EXPLAIN {sql}"))
}

fn sorted_rows(s: &mut Session, sql: &str) -> Vec<String> {
    let res = s
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed:\n{sql}\nerror: {e}"));
    let mut rows: Vec<String> = res
        .last()
        .unwrap()
        .rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| v.to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    rows.sort();
    rows
}

#[test]
fn skewed_multi_index_selection_picks_most_selective_index() {
    let st = store();
    let mut s = sess(&st);

    // Create idx_status and idx_category BEFORE idx_tenant so rule-order would pick them first!
    run(
        &mut s,
        "CREATE TABLE events (
            id INT PRIMARY KEY,
            status TEXT,
            category TEXT,
            tenant_id INT,
            score INT
        );
        INSERT INTO events
        SELECT
            i,
            CASE
                WHEN i <= 9000 THEN 'common'
                WHEN i <= 9020 THEN 'rare'
                ELSE 'other_' || (i % 50)
            END,
            CASE
                WHEN i % 2 = 0 THEN 'broad'
                ELSE 'narrow_' || (i % 100)
            END,
            i % 1000,
            i
        FROM generate_series(1, 10000) i;
        CREATE INDEX idx_status ON events (status);
        CREATE INDEX idx_category ON events (category);
        CREATE INDEX idx_tenant ON events (tenant_id);
        CREATE INDEX idx_score ON events (score);",
    );

    let q1 = "SELECT id, status, tenant_id FROM events WHERE status = 'common' AND tenant_id = 7";
    let q2 = "SELECT id, status, category FROM events WHERE status = 'rare' AND category = 'broad'";
    let q3 = "SELECT id, status, score FROM events WHERE status = 'common' AND score >= 9991";

    // Capture ground-truth results BEFORE ANALYZE.
    let expected_q1 = sorted_rows(&mut s, q1);
    let expected_q2 = sorted_rows(&mut s, q2);
    let expected_q3 = sorted_rows(&mut s, q3);
    assert!(!expected_q1.is_empty());
    assert!(!expected_q2.is_empty());
    assert_eq!(expected_q3.len(), 0); // score >= 9991 all have status = 'other_*'

    // Analyze the table so MCVs + histograms + n_distinct are populated.
    run(&mut s, "ANALYZE events;");

    // 1. status='common' (90%) AND tenant_id=7 (0.1%) -> picks idx_tenant (not idx_status)!
    let plan1 = explain(&mut s, q1);
    assert!(
        plan1.contains("using idx_tenant"),
        "expected idx_tenant for skewed status='common' AND tenant_id=7, got:\n{plan1}"
    );
    assert!(
        plan1.contains("est_rows="),
        "expected est_rows in:\n{plan1}"
    );
    assert_eq!(sorted_rows(&mut s, q1), expected_q1);

    // 2. status='rare' (0.2%) AND category='broad' (50%) -> picks idx_status (not idx_category)!
    let plan2 = explain(&mut s, q2);
    assert!(
        plan2.contains("using idx_status"),
        "expected idx_status for status='rare' AND category='broad', got:\n{plan2}"
    );
    assert_eq!(sorted_rows(&mut s, q2), expected_q2);

    // 3. status='common' (90% eq) AND score >= 9991 (0.1% range) -> picks idx_score!
    let plan3 = explain(&mut s, q3);
    assert!(
        plan3.contains("using idx_score"),
        "expected idx_score for status='common' AND score >= 9991, got:\n{plan3}"
    );
    assert_eq!(sorted_rows(&mut s, q3), expected_q3);
}

#[test]
fn skewed_value_index_scan_vs_seq_scan_and_order_limit_preservation() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE logs (
            id INT PRIMARY KEY,
            status TEXT,
            score INT,
            mostly_null TEXT,
            mostly_present TEXT
        );
        INSERT INTO logs
        SELECT
            i,
            CASE
                WHEN i <= 9000 THEN 'common'
                WHEN i <= 9010 THEN 'rare'
                ELSE 'mid_' || (i % 50)
            END,
            i,
            CASE WHEN i <= 9950 THEN NULL ELSE 'hit_' || i END,
            CASE WHEN i <= 50 THEN NULL ELSE 'val_' || i END
        FROM generate_series(1, 10000) i;
        CREATE INDEX idx_logs_status ON logs (status);
        CREATE INDEX idx_logs_score ON logs (score);
        CREATE INDEX idx_logs_mostly_null ON logs (mostly_null);
        CREATE INDEX idx_logs_mostly_present ON logs (mostly_present);",
    );

    let q_rare = "SELECT id FROM logs WHERE status = 'rare'";
    let q_common = "SELECT id FROM logs WHERE status = 'common'";
    let q_common_limit = "SELECT id, status FROM logs WHERE status = 'common' ORDER BY id LIMIT 10";
    let q_wide_range = "SELECT id FROM logs WHERE score BETWEEN 1 AND 9000";
    let q_narrow_range = "SELECT id FROM logs WHERE score BETWEEN 9991 AND 10000";
    let q_rare_null = "SELECT id FROM logs WHERE mostly_present IS NULL";
    let q_common_null = "SELECT id FROM logs WHERE mostly_null IS NULL";
    let q_common_in = "SELECT id FROM logs WHERE status IN ('common', 'mid_1')";
    let q_rare_in = "SELECT id FROM logs WHERE status IN ('rare', 'mid_1')";
    let q_pk = "SELECT id, status FROM logs WHERE id = 42";

    // Baseline results before ANALYZE.
    let exp_rare = sorted_rows(&mut s, q_rare);
    let exp_common = sorted_rows(&mut s, q_common);
    let exp_common_limit = q(&mut s, q_common_limit);
    let exp_wide_range = sorted_rows(&mut s, q_wide_range);
    let exp_narrow_range = sorted_rows(&mut s, q_narrow_range);
    let exp_rare_null = sorted_rows(&mut s, q_rare_null);
    let exp_common_null = sorted_rows(&mut s, q_common_null);
    let exp_common_in = sorted_rows(&mut s, q_common_in);
    let exp_rare_in = sorted_rows(&mut s, q_rare_in);
    let exp_pk = q(&mut s, q_pk);

    run(&mut s, "ANALYZE logs;");

    // Rare equality (0.1%) -> IndexScan!
    let p_rare = explain(&mut s, q_rare);
    assert!(
        p_rare.contains("IndexScan") && p_rare.contains("idx_logs_status"),
        "expected IndexScan on idx_logs_status for rare value, got:\n{p_rare}"
    );
    assert_eq!(sorted_rows(&mut s, q_rare), exp_rare);

    // Common equality (90%, no LIMIT) -> SeqScan!
    let p_common = explain(&mut s, q_common);
    assert!(
        p_common.contains("SeqScan"),
        "expected SeqScan for 90% MCV equality without LIMIT, got:\n{p_common}"
    );
    assert_eq!(sorted_rows(&mut s, q_common), exp_common);

    // Common equality WITH ORDER BY id LIMIT 10 -> preserves index LIMIT pushdown & exact rows!
    let p_limit = explain(&mut s, q_common_limit);
    assert!(
        p_limit.contains("LIMIT pushdown=10")
            && (p_limit.contains("IndexScan") || p_limit.contains("IndexRangeScan")),
        "expected index LIMIT pushdown for ORDER BY id LIMIT 10, got:\n{p_limit}"
    );
    assert_eq!(q(&mut s, q_common_limit), exp_common_limit);

    // Wide range (90%) -> SeqScan; narrow range (0.1%) -> IndexRangeScan!
    let p_wide = explain(&mut s, q_wide_range);
    assert!(
        p_wide.contains("SeqScan"),
        "expected SeqScan for 90% range, got:\n{p_wide}"
    );
    assert_eq!(sorted_rows(&mut s, q_wide_range), exp_wide_range);

    let p_narrow = explain(&mut s, q_narrow_range);
    assert!(
        p_narrow.contains("IndexRangeScan") && p_narrow.contains("idx_logs_score"),
        "expected IndexRangeScan for 0.1% range, got:\n{p_narrow}"
    );
    assert_eq!(sorted_rows(&mut s, q_narrow_range), exp_narrow_range);

    // Rare IS NULL (0.5%) -> KeyLookup; common IS NULL (99.5%) -> SeqScan!
    let p_rare_null = explain(&mut s, q_rare_null);
    assert!(
        p_rare_null.contains("KeyLookup") && p_rare_null.contains("idx_logs_mostly_present"),
        "expected KeyLookup for 0.5% IS NULL, got:\n{p_rare_null}"
    );
    assert_eq!(sorted_rows(&mut s, q_rare_null), exp_rare_null);

    let p_common_null = explain(&mut s, q_common_null);
    assert!(
        p_common_null.contains("SeqScan"),
        "expected SeqScan for 99.5% IS NULL, got:\n{p_common_null}"
    );
    assert_eq!(sorted_rows(&mut s, q_common_null), exp_common_null);

    // Skewed IN list (>90%) -> SeqScan; selective IN list (~0.3%) -> KeyLookup!
    let p_common_in = explain(&mut s, q_common_in);
    assert!(
        p_common_in.contains("SeqScan"),
        "expected SeqScan for >90% IN list, got:\n{p_common_in}"
    );
    assert_eq!(sorted_rows(&mut s, q_common_in), exp_common_in);

    let p_rare_in = explain(&mut s, q_rare_in);
    assert!(
        p_rare_in.contains("KeyLookup") && p_rare_in.contains("idx_logs_status"),
        "expected KeyLookup for selective IN list, got:\n{p_rare_in}"
    );
    assert_eq!(sorted_rows(&mut s, q_rare_in), exp_rare_in);

    // PK point lookup always stays PkLookup!
    let p_pk = explain(&mut s, q_pk);
    assert!(
        p_pk.contains("PkLookup"),
        "expected PkLookup for PK point query, got:\n{p_pk}"
    );
    assert_eq!(q(&mut s, q_pk), exp_pk);

    // Index-only count(*) continues to work cleanly!
    let p_cnt = explain(&mut s, "SELECT count(*) FROM logs WHERE status = 'rare'");
    assert!(
        p_cnt.contains("IndexOnlyCount") || p_cnt.contains("IndexScan"),
        "expected fast count plan, got:\n{p_cnt}"
    );
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM logs WHERE status = 'rare'"),
        "10"
    );
}

#[test]
fn three_table_join_ordering_starts_from_most_selective_table() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE orgs (id INT PRIMARY KEY, tier TEXT, name TEXT);
         CREATE TABLE users (id INT PRIMARY KEY, org_id INT, name TEXT);
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, amount INT);
         CREATE TABLE notes (id INT PRIMARY KEY, order_id INT, body TEXT);

         INSERT INTO orgs
         SELECT i, CASE WHEN i <= 2 THEN 'enterprise' ELSE 'free' END, 'org_' || i
         FROM generate_series(1, 50) i;

         INSERT INTO users
         SELECT i, 1 + ((i - 1) % 50), 'user_' || i
         FROM generate_series(1, 5000) i;

         INSERT INTO orders
         SELECT i, 1 + ((i - 1) % 5000), i * 10
         FROM generate_series(1, 10000) i;

         INSERT INTO notes
         SELECT i, i, 'note_' || i
         FROM generate_series(1, 100) i;

         CREATE INDEX idx_users_org ON users (org_id);
         CREATE INDEX idx_orders_user ON orders (user_id);",
    );

    let q_chain = "SELECT o.id, u.name, g.name
                   FROM orders o
                   JOIN users u ON u.id = o.user_id
                   JOIN orgs g ON g.id = u.org_id
                   WHERE g.tier = 'enterprise'";
    let q_star = "SELECT *
                  FROM orders o
                  JOIN users u ON u.id = o.user_id
                  JOIN orgs g ON g.id = u.org_id
                  WHERE g.tier = 'enterprise' AND o.id <= 100";
    let q_inner_then_left = "SELECT o.id, g.name, n.body
                             FROM orders o
                             JOIN users u ON u.id = o.user_id
                             JOIN orgs g ON g.id = u.org_id
                             LEFT JOIN notes n ON n.order_id = o.id
                             WHERE g.tier = 'enterprise' AND o.id <= 200";
    let q_left_boundary = "SELECT g.id, u.id
                           FROM orgs g
                           LEFT JOIN users u ON u.org_id = g.id AND u.id <= 5
                           WHERE g.id <= 10";
    let q_right_boundary = "SELECT o.id, g.id
                            FROM orders o
                            JOIN users u ON u.id = o.user_id AND o.id <= 5
                            RIGHT JOIN orgs g ON g.id = u.org_id
                            WHERE g.id <= 5";
    let q_full_boundary = "SELECT o.id, g.id
                           FROM orders o
                           FULL JOIN orgs g ON g.id = o.id
                           WHERE coalesce(o.id, g.id) <= 5";

    // Capture exact ground-truth results BEFORE ANALYZE.
    let exp_chain = sorted_rows(&mut s, q_chain);
    let exp_star = sorted_rows(&mut s, q_star);
    let exp_inner_then_left = sorted_rows(&mut s, q_inner_then_left);
    let exp_left_boundary = sorted_rows(&mut s, q_left_boundary);
    let exp_right_boundary = sorted_rows(&mut s, q_right_boundary);
    let exp_full_boundary = sorted_rows(&mut s, q_full_boundary);
    assert_eq!(exp_chain.len(), 400); // 2 orgs -> 200 users -> 400 orders

    // Before ANALYZE, orders is still the driving table in EXPLAIN.
    let plan_before = explain(&mut s, q_chain);
    assert!(
        plan_before.contains("on orders"),
        "expected unanalyzed join to keep written driving table orders, got:\n{plan_before}"
    );

    run(&mut s, "ANALYZE orgs, users, orders, notes;");

    // After ANALYZE, 3-table inner join starts from orgs (est_rows=2), NOT orders (10,000)!
    let plan_after = explain(&mut s, q_chain);
    assert!(
        plan_after.contains("on orgs") && plan_after.contains("est_rows=2"),
        "expected reordered 3-table join to start from orgs with est_rows=2, got:\n{plan_after}"
    );
    assert_eq!(sorted_rows(&mut s, q_chain), exp_chain);

    // SELECT * preserves exact original column order (orders.*, users.*, orgs.*)!
    let star_res = s.execute_sql(q_star).unwrap();
    let col_names: Vec<&str> = star_res[0]
        .columns
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(
        col_names,
        vec![
            "id", "user_id", "amount", "id", "org_id", "name", "id", "tier", "name"
        ]
    );
    assert_eq!(sorted_rows(&mut s, q_star), exp_star);

    // Leading inner block before LEFT JOIN reorders cleanly AND preserves NULL-padded LEFT rows!
    let plan_left = explain(&mut s, q_inner_then_left);
    assert!(
        plan_left.contains("on orgs"),
        "expected leading inner block before LEFT JOIN to start from orgs, got:\n{plan_left}"
    );
    assert_eq!(sorted_rows(&mut s, q_inner_then_left), exp_inner_then_left);

    // Outer-join boundaries (LEFT / RIGHT / FULL) must never change semantics!
    assert_eq!(sorted_rows(&mut s, q_left_boundary), exp_left_boundary);
    assert_eq!(sorted_rows(&mut s, q_right_boundary), exp_right_boundary);
    assert_eq!(sorted_rows(&mut s, q_full_boundary), exp_full_boundary);
}

#[test]
fn branch_isolated_stats_planning_chooses_independent_plans() {
    let st = store();
    let mut main_s = sess(&st);

    run(
        &mut main_s,
        "CREATE TABLE jobs (id INT PRIMARY KEY, status TEXT, payload TEXT);
         INSERT INTO jobs
         SELECT i, CASE WHEN i <= 10 THEN 'x' ELSE 'other_' || (i % 50) END, 'p_' || i
         FROM generate_series(1, 5000) i;
         CREATE INDEX idx_jobs_status ON jobs (status);
         ANALYZE jobs;",
    );

    // Create branch_a and branch_b from main (O(1) CoW zero-copy of data + stats).
    st.create_branch("branch_a", "main").unwrap();
    st.create_branch("branch_b", "main").unwrap();

    let mut sa = Session::new(st.clone(), "branch_a");
    let mut sb = Session::new(st.clone(), "branch_b");

    let sql = "SELECT id FROM jobs WHERE status = 'x'";

    // On branch_a, status='x' is 0.2% (10/5000) -> IndexScan!
    let plan_a_before = explain(&mut sa, sql);
    assert!(
        plan_a_before.contains("IndexScan") && plan_a_before.contains("idx_jobs_status"),
        "expected IndexScan on branch_a, got:\n{plan_a_before}"
    );
    assert_eq!(sorted_rows(&mut sa, sql).len(), 10);

    // Mutate branch_b so status='x' is 90% (4500/5000) and ANALYZE on branch_b only!
    run(
        &mut sb,
        "UPDATE jobs SET status = 'x' WHERE id <= 4500;
         ANALYZE jobs;",
    );

    // branch_b now picks SeqScan!
    let plan_b = explain(&mut sb, sql);
    assert!(
        plan_b.contains("SeqScan"),
        "expected SeqScan on branch_b after skewed writes + ANALYZE, got:\n{plan_b}"
    );
    assert_eq!(sorted_rows(&mut sb, sql).len(), 4500);

    // branch_a is completely unaffected and STILL picks IndexScan!
    let plan_a_after = explain(&mut sa, sql);
    assert!(
        plan_a_after.contains("IndexScan") && plan_a_after.contains("idx_jobs_status"),
        "expected branch_a to remain IndexScan independently of branch_b, got:\n{plan_a_after}"
    );
    assert_eq!(sorted_rows(&mut sa, sql).len(), 10);
}

#[test]
fn stats_cache_invalidates_across_sessions_transactions_savepoints_and_ddl() {
    let st = store();
    let mut s1 = sess(&st);
    let mut s2 = sess(&st);

    run(
        &mut s1,
        "CREATE TABLE t (id INT PRIMARY KEY, status TEXT);
         INSERT INTO t
         SELECT i, CASE WHEN i <= 900 THEN 'common' ELSE 'rare' END
         FROM generate_series(1, 1000) i;
         CREATE INDEX idx_t_status ON t (status);",
    );

    let tid = s1.load_table_cached("t").unwrap().unwrap().id;
    // Unanalyzed table caches `None`.
    assert!(s1.load_table_stats_cached(tid).unwrap().is_none());
    assert!(s2.load_table_stats_cached(tid).unwrap().is_none());

    // Session 1 runs ANALYZE -> Session 2 immediately sees fresh stats via catalog_version bump!
    run(&mut s1, "ANALYZE t;");
    let st2 = s2
        .load_table_stats_cached(tid)
        .unwrap()
        .expect("s2 sees committed ANALYZE");
    assert_eq!(st2.row_count, 1000);
    assert!(explain(&mut s2, "SELECT id FROM t WHERE status = 'common'").contains("SeqScan"));

    // Uncommitted ANALYZE inside a transaction + SAVEPOINT rollback!
    run(&mut s1, "BEGIN;");
    run(&mut s1, "SAVEPOINT sp1;");
    run(
        &mut s1,
        "UPDATE t SET status = 'rare' WHERE id <= 895;
         ANALYZE t;",
    );
    // Inside the transaction, status='common' is now only 5 rows -> IndexScan!
    let plan_in_tx = explain(&mut s1, "SELECT id FROM t WHERE status = 'common'");
    assert!(
        plan_in_tx.contains("IndexScan") && plan_in_tx.contains("idx_t_status"),
        "expected uncommitted ANALYZE inside tx to switch to IndexScan, got:\n{plan_in_tx}"
    );
    // Meanwhile s2 still sees committed stats (SeqScan).
    assert!(explain(&mut s2, "SELECT id FROM t WHERE status = 'common'").contains("SeqScan"));

    // ROLLBACK TO SAVEPOINT reverts staged stats immediately!
    run(&mut s1, "ROLLBACK TO sp1;");
    let plan_after_sp = explain(&mut s1, "SELECT id FROM t WHERE status = 'common'");
    assert!(
        plan_after_sp.contains("SeqScan"),
        "expected ROLLBACK TO SAVEPOINT to revert staged stats, got:\n{plan_after_sp}"
    );
    run(&mut s1, "ROLLBACK;");

    // TRUNCATE resets stats cleanly (row_count=0) across sessions.
    run(&mut s1, "TRUNCATE t;");
    let after_trunc = s2
        .load_table_stats_cached(tid)
        .unwrap()
        .expect("truncate writes empty stats");
    assert_eq!(after_trunc.row_count, 0);

    // DROP TABLE clears stats cleanly across sessions.
    run(&mut s1, "DROP TABLE t;");
    assert!(s2.load_table_stats_cached(tid).unwrap().is_none());
}

#[test]
fn review_regressions_using_gin_unique_range_scoping_stale_stats_and_explain() {
    let st = store();
    let mut s = sess(&st);

    // 1. Trailing USING join after inner join preserves column order & join key!
    run(
        &mut s,
        "CREATE TABLE big (id INT PRIMARY KEY, bid INT, x INT);
         CREATE TABLE small (id INT PRIMARY KEY, bid INT, z TEXT);
         CREATE TABLE extra (id INT PRIMARY KEY, w TEXT);
         INSERT INTO big SELECT i, i, i * 10 FROM generate_series(1, 500) i;
         INSERT INTO small VALUES (100, 1, 's1'), (200, 2, 's2');
         INSERT INTO extra VALUES (1, 'match_big_1'), (100, 'match_small_100');",
    );
    let q_using = "SELECT * FROM big JOIN small ON small.bid = big.bid LEFT JOIN extra USING (id)";
    let exp_using = sorted_rows(&mut s, q_using);
    let exp_using_cols: Vec<String> = s.execute_sql(q_using).unwrap()[0]
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect();
    run(&mut s, "ANALYZE big, small, extra;");
    assert_eq!(sorted_rows(&mut s, q_using), exp_using);
    let got_using_cols: Vec<String> = s.execute_sql(q_using).unwrap()[0]
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect();
    assert_eq!(got_using_cols, exp_using_cols);

    // 2. Expression index & GIN JSONB index are NOT preempted by broad PK range after ANALYZE!
    run(
        &mut s,
        "CREATE TABLE docs (id INT PRIMARY KEY, email TEXT, body JSONB);
         INSERT INTO docs
         SELECT i, 'User' || i || '@Example.com',
                CASE WHEN i = 42 THEN '{\"rare\": 1}'::jsonb ELSE '{\"common\": 1}'::jsonb END
         FROM generate_series(1, 1000) i;
         CREATE UNIQUE INDEX idx_docs_email ON docs (lower(email));
         CREATE INDEX idx_docs_body ON docs USING gin (body);
         ANALYZE docs;",
    );
    let p_expr = explain(
        &mut s,
        "SELECT id FROM docs WHERE id > 0 AND lower(email) = 'user42@example.com'",
    );
    assert!(
        p_expr.contains("idx_docs_email"),
        "expected expression index not to be preempted by PK range, got:\n{p_expr}"
    );
    let p_gin = explain(
        &mut s,
        "SELECT id FROM docs WHERE id > 0 AND body @> '{\"rare\": 1}'::jsonb",
    );
    assert!(
        p_gin.contains("GinJsonbScan") && p_gin.contains("idx_docs_body"),
        "expected GIN index not to be preempted by PK range, got:\n{p_gin}"
    );

    // 3. Composite UNIQUE(status, id) with trailing range `id > 0` must NOT beat selective idx_tenant!
    run(
        &mut s,
        "CREATE TABLE u_comp (id INT PRIMARY KEY, status TEXT, tenant_id INT);
         INSERT INTO u_comp
         SELECT i, CASE WHEN i <= 900 THEN 'common' ELSE 'rare' END, i % 200
         FROM generate_series(1, 1000) i;
         CREATE UNIQUE INDEX idx_u_status_id ON u_comp (status, id);
         CREATE INDEX idx_u_tenant ON u_comp (tenant_id);
         ANALYZE u_comp;",
    );
    let p_u = explain(
        &mut s,
        "SELECT * FROM u_comp WHERE status = 'common' AND id > 0 AND tenant_id = 7",
    );
    assert!(
        p_u.contains("idx_u_tenant"),
        "expected idx_u_tenant to beat UNIQUE(status,id) with broad id>0, got:\n{p_u}"
    );

    // 4a. Forward-reference in ON still errors after ANALYZE (not silently masked by reordering)!
    run(
        &mut s,
        "CREATE TABLE ja (id INT PRIMARY KEY, b_id INT);
         CREATE TABLE jb (id INT PRIMARY KEY, c_id INT, x INT);
         CREATE TABLE jc (id INT PRIMARY KEY);
         INSERT INTO ja SELECT i, i FROM generate_series(1, 500) i;
         INSERT INTO jb SELECT i, i, CASE WHEN i = 2 THEN 0 ELSE 5 END FROM generate_series(1, 500) i;
         INSERT INTO jc VALUES (1), (2);
         ANALYZE ja, jb, jc;",
    );
    assert!(
        s.execute_sql(
            "SELECT ja.id FROM ja JOIN jb ON jb.id = ja.b_id AND jc.id = 1 JOIN jc ON jc.id = jb.c_id"
        )
        .is_err(),
        "invalid forward reference in ON must still fail after ANALYZE"
    );

    // 4b. Fallible ON expression (`10 / jb.x > 0`) preserves original join error isolation!
    run(&mut s, "DELETE FROM ja WHERE id > 1; ANALYZE ja;");
    // As written: `ja(1) JOIN jb(1, x=5)` never touches `jb(2, x=0)`.
    // Even if `jc` had fewer rows or `ja`/`jb` changed order, fallible ON stays as written!
    run(
        &mut s,
        "DELETE FROM jc WHERE id > 1; INSERT INTO ja VALUES (10, 10), (11, 11), (12, 12); ANALYZE ja, jc;",
    );
    let q_div =
        "SELECT ja.id FROM ja JOIN jb ON ja.id = jb.id AND 10 / jb.x > 0 JOIN jc ON jc.id = jb.id";
    assert_eq!(q(&mut s, q_div), "1");

    // 5a. EXPLAIN on ORDER BY first-table-key LIMIT preserves ordered-join plan (matches execution)!
    let p_ord_join = explain(
        &mut s,
        "SELECT big.id, small.z FROM big JOIN small ON small.bid = big.bid ORDER BY big.id LIMIT 5",
    );
    assert!(
        p_ord_join.contains("LIMIT pushdown=5"),
        "expected EXPLAIN to match ordered-join execution, got:\n{p_ord_join}"
    );

    // 5b. NoRows does not print a misleading non-zero est_rows!
    let p_norows = explain(&mut s, "SELECT * FROM docs WHERE 1 = 0");
    assert!(
        p_norows.contains("NoRows") && !p_norows.contains("est_rows="),
        "expected NoRows without misleading est_rows, got:\n{p_norows}"
    );

    // 6. Stale stats after large committed inserts still fall back to SeqScan via live kv_rough_size!
    run(
        &mut s,
        "CREATE TABLE stale (id INT PRIMARY KEY, tag TEXT);
         INSERT INTO stale
         SELECT i, CASE WHEN i <= 2 THEN 'hot' ELSE 'cold_' || i END
         FROM generate_series(1, 200) i;
         CREATE INDEX idx_stale_tag ON stale (tag);
         ANALYZE stale;",
    );
    assert!(explain(&mut s, "SELECT id FROM stale WHERE tag = 'hot'").contains("IndexScan"));
    // Commit 1,000 more 'hot' rows WITHOUT re-analyzing -> live kv_rough_size switches to SeqScan!
    run(
        &mut s,
        "INSERT INTO stale SELECT 1000 + i, 'hot' FROM generate_series(1, 1000) i;",
    );
    let p_stale = explain(&mut s, "SELECT id FROM stale WHERE tag = 'hot'");
    assert!(
        p_stale.contains("SeqScan"),
        "expected live kv_rough_size safety net to switch stale stats to SeqScan, got:\n{p_stale}"
    );

    // 7. Volatile = ANY(...) is NOT executed during EXPLAIN, and NULL upper bound stays 0!
    run(&mut s, "CREATE SEQUENCE plan_seq;");
    let _ = explain(
        &mut s,
        "SELECT id FROM docs WHERE id = ANY(ARRAY[nextval('plan_seq')::int])",
    );
    assert_eq!(
        q(&mut s, "SELECT nextval('plan_seq')"),
        "1",
        "EXPLAIN must not evaluate volatile = ANY(...) expressions"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM docs WHERE id < NULL AND id < 10"
        ),
        "0"
    );
}
