//! Integration tests for `ANALYZE`, `VACUUM ANALYZE`, CoW-native `\x01cat/stat/<table_id>`,
//! `pg_catalog.pg_stats`, `pg_catalog.pg_class.reltuples`, selectivity estimation, and branch
//! isolation / persistence.

mod common;

use std::ops::Bound;
use std::sync::Arc;

use common::*;
use kvist_sql::catalog::{load_table, table_stats_key};
use kvist_sql::diff::{DiffOptions, branch_diff, schema_differs};
use kvist_sql::stats::{
    DEFAULT_SAMPLE_SIZE, MAX_HISTOGRAM_BOUNDS, SampledValue, TableStats,
    estimate_eq_selectivity_with_rows, estimate_is_null_selectivity,
    estimate_range_selectivity_with_rows, load_table_stats,
};
use kvist_sql::{Session, Value};
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};

fn stats_of(store: &KvistStore, branch: &str, table: &str) -> Option<TableStats> {
    let snap = store.read_branch(branch).unwrap();
    let tbl = load_table(&snap, table).unwrap()?;
    load_table_stats(&snap, tbl.id).unwrap()
}

#[test]
fn analyze_empty_and_small_tables_exact_stats() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, tag TEXT, score INT);",
    );

    // Before ANALYZE, no stats key exists and pg_stats has no rows.
    assert!(stats_of(&st, "main", "items").is_none());
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'items'"
        ),
        "0"
    );

    // ANALYZE on empty table stores 0-row stats; reltuples = 0; pg_stats stays empty.
    let res = s.execute_sql("ANALYZE items").unwrap();
    assert_eq!(res[0].command_tag, "ANALYZE");
    let empty = stats_of(&st, "main", "items").expect("empty stats persisted");
    assert_eq!(empty.row_count, 0);
    assert_eq!(empty.sample_size, 0);
    assert!(empty.columns.is_empty());
    assert_eq!(
        q(
            &mut s,
            "SELECT reltuples FROM pg_class WHERE relname = 'items'"
        ),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'items'"
        ),
        "0"
    );

    // Insert 100 rows and ANALYZE.
    run(
        &mut s,
        "INSERT INTO items SELECT i, CASE WHEN i <= 60 THEN 'hot' ELSE 'cold' END, i * 10
         FROM generate_series(1, 100) i;
         ANALYZE items;",
    );
    let stats = stats_of(&st, "main", "items").unwrap();
    assert_eq!(stats.row_count, 100);
    assert_eq!(stats.sample_size, 100);
    assert_eq!(stats.columns.len(), 3);
    assert_eq!(
        q(
            &mut s,
            "SELECT reltuples FROM pg_class WHERE relname = 'items'"
        ),
        "100"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT reltuples FROM pg_class WHERE relname = 'items_pkey'"
        ),
        "100"
    );

    let id_col = stats.column("id").unwrap();
    assert_eq!(id_col.null_frac, 0.0);
    assert!((id_col.n_distinct - (-1.0)).abs() < 1e-5);
    assert!((id_col.correlation - 1.0).abs() < 1e-5);
    assert!(id_col.most_common_vals.is_empty());
    assert_eq!(id_col.histogram_bounds.len(), MAX_HISTOGRAM_BOUNDS);

    let tag_col = stats.column("tag").unwrap();
    assert_eq!(tag_col.null_frac, 0.0);
    assert!((tag_col.n_distinct - 2.0).abs() < 1e-5);
    assert_eq!(
        tag_col.most_common_vals,
        vec![Value::Text("hot".into()), Value::Text("cold".into())]
    );
    assert!((tag_col.most_common_freqs[0] - 0.6).abs() < 1e-5);
    assert!((tag_col.most_common_freqs[1] - 0.4).abs() < 1e-5);
    assert!(tag_col.histogram_bounds.is_empty());
}

#[test]
fn analyze_skewed_uniform_reverse_and_high_null_columns() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE metrics (
            id INT PRIMARY KEY,
            rev INT,
            bucket TEXT,
            note TEXT,
            all_null TEXT
         );
         INSERT INTO metrics
         SELECT
            i,
            1001 - i,
            CASE
                WHEN i <= 500 THEN 'alpha'
                WHEN i <= 700 THEN 'beta'
                ELSE 'tail_' || i
            END,
            CASE WHEN i <= 750 THEN NULL ELSE 'msg_' || i END,
            NULL
         FROM generate_series(1, 1000) i;
         ANALYZE VERBOSE metrics;",
    );

    let stats = stats_of(&st, "main", "metrics").unwrap();
    assert_eq!(stats.row_count, 1000);
    assert_eq!(stats.sample_size, 1000);

    // Uniform ascending `id`: 64-bound histogram, correlation ≈ 1.0, accurate range selectivity.
    let id = stats.column("id").unwrap();
    assert_eq!(id.histogram_bounds.len(), MAX_HISTOGRAM_BOUNDS);
    assert!((id.correlation - 1.0).abs() < 1e-5);
    let range_sel = estimate_range_selectivity_with_rows(
        id,
        Bound::Included(&Value::Int64(250)),
        Bound::Included(&Value::Int64(750)),
        stats.row_count,
    );
    assert!((range_sel - 0.5).abs() < 0.02, "range_sel={range_sel}");

    // Reverse-ordered `rev`: correlation ≈ -1.0.
    let rev = stats.column("rev").unwrap();
    assert!((rev.correlation - (-1.0)).abs() < 1e-5);

    // Skewed `bucket`: top MCVs are 'alpha' (0.5) and 'beta' (0.2), tail is estimated accurately.
    let bucket = stats.column("bucket").unwrap();
    assert_eq!(
        bucket.most_common_vals,
        vec![Value::Text("alpha".into()), Value::Text("beta".into())]
    );
    let eq_alpha = estimate_eq_selectivity_with_rows(bucket, &Value::Text("alpha".into()), 1000);
    let eq_beta = estimate_eq_selectivity_with_rows(bucket, &Value::Text("beta".into()), 1000);
    let eq_tail = estimate_eq_selectivity_with_rows(bucket, &Value::Text("tail_800".into()), 1000);
    assert!((eq_alpha - 0.5).abs() < 1e-5, "{eq_alpha}");
    assert!((eq_beta - 0.2).abs() < 1e-5, "{eq_beta}");
    assert!((eq_tail - 0.001).abs() < 1e-4, "{eq_tail}");

    // High-NULL `note`: null_frac == 0.75.
    let note = stats.column("note").unwrap();
    assert!((note.null_frac - 0.75).abs() < 1e-5);
    assert!((estimate_is_null_selectivity(note, false) - 0.75).abs() < 1e-5);
    assert!((estimate_is_null_selectivity(note, true) - 0.25).abs() < 1e-5);

    // All-NULL `all_null`: null_frac == 1.0, correlation is NULL in pg_stats.
    let all_null = stats.column("all_null").unwrap();
    assert_eq!(all_null.null_frac, 1.0);
    assert_eq!(all_null.avg_width, 0);
    assert_eq!(
        q(
            &mut s,
            "SELECT null_frac, avg_width, n_distinct, most_common_vals, histogram_bounds, correlation
             FROM pg_catalog.pg_stats
             WHERE schemaname = 'public' AND tablename = 'metrics' AND attname = 'all_null'"
        ),
        "1|0|0|NULL|NULL|NULL"
    );

    // Verify pg_stats exposes all 14 standard PostgreSQL columns.
    let res = s
        .execute_sql(
            "SELECT * FROM pg_catalog.pg_stats WHERE tablename = 'metrics' ORDER BY attname",
        )
        .unwrap();
    let col_names: Vec<&str> = res[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        col_names,
        vec![
            "schemaname",
            "tablename",
            "attname",
            "inherited",
            "null_frac",
            "avg_width",
            "n_distinct",
            "most_common_vals",
            "most_common_freqs",
            "histogram_bounds",
            "correlation",
            "most_common_elems",
            "most_common_elem_freqs",
            "elem_count_histogram",
        ]
    );
    assert_eq!(res[0].rows.len(), 5);
}

#[test]
fn analyze_25k_rows_reservoir_sampling_is_fast_and_accurate() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE big (id INT PRIMARY KEY, grp INT, payload TEXT);
         INSERT INTO big
         SELECT i, i % 50, 'val_' || (i % 5000)
         FROM generate_series(1, 25000) i;",
    );
    run(&mut s, "ANALYZE big");

    let stats = stats_of(&st, "main", "big").unwrap();
    assert_eq!(stats.row_count, 25_000);
    assert_eq!(stats.sample_size, DEFAULT_SAMPLE_SIZE as u64);

    // Unique ordered primary key: n_distinct == -1.0, correlation == 1.0, accurate quantiles.
    let id = stats.column("id").unwrap();
    assert!((id.n_distinct - (-1.0)).abs() < 1e-4, "{}", id.n_distinct);
    assert!((id.correlation - 1.0).abs() < 1e-4, "{}", id.correlation);
    assert_eq!(id.histogram_bounds.len(), MAX_HISTOGRAM_BOUNDS);
    let q50 = stats
        .estimate_range_selectivity(
            "id",
            Bound::Included(&Value::Int64(6250)),
            Bound::Included(&Value::Int64(18750)),
        )
        .unwrap();
    assert!((q50 - 0.5).abs() < 0.04, "q50={q50}");

    // Low-cardinality `grp` (50 distinct values): exact distinct count = 50.
    let grp = stats.column("grp").unwrap();
    assert!((grp.n_distinct - 50.0).abs() < 1.0, "{}", grp.n_distinct);

    // Medium-cardinality `payload` (5000 distinct values out of 25,000 rows -> -0.20):
    // Haas-Stokes estimator should be within ~15% of 5000.
    let payload = stats.column("payload").unwrap();
    let est_distinct = payload.effective_n_distinct(stats.row_count);
    assert!(
        (est_distinct - 5000.0).abs() < 750.0,
        "payload est_distinct={est_distinct} (n_distinct={})",
        payload.n_distinct
    );
}

#[test]
fn partial_column_analyze_multi_table_vacuum_drop_truncate_and_ddl() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA app;
         CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT);
         CREATE TABLE app.other (k INT PRIMARY KEY, v TEXT);
         CREATE VIEW v_t AS SELECT id, a FROM t;
         CREATE MATERIALIZED VIEW mv_pop AS SELECT id, a FROM t;
         CREATE MATERIALIZED VIEW mv_unpop AS SELECT id FROM t WITH NO DATA;
         INSERT INTO t SELECT i, i % 4, i % 10 FROM generate_series(1, 200) i;
         INSERT INTO app.other SELECT i, 'x' || i FROM generate_series(1, 50) i;
         REFRESH MATERIALIZED VIEW mv_pop;",
    );

    // Partial column ANALYZE only analyzes `a`.
    run(&mut s, "ANALYZE t (a)");
    assert_eq!(
        q(
            &mut s,
            "SELECT attname FROM pg_stats WHERE tablename = 't' ORDER BY attname"
        ),
        "a"
    );

    // Update data in `a` and `b`, then run `ANALYZE t (b)`: `a`'s old stats are preserved!
    let old_a = stats_of(&st, "main", "t")
        .unwrap()
        .column("a")
        .unwrap()
        .clone();
    run(&mut s, "UPDATE t SET a = 999, b = 1 WHERE id <= 100");
    run(&mut s, "ANALYZE t (b)");
    let after_b = stats_of(&st, "main", "t").unwrap();
    assert_eq!(after_b.column("a").unwrap(), &old_a);
    assert!(after_b.column("b").is_some());
    assert!(after_b.column("id").is_none());

    // `ANALYZE` (no args) analyzes all user tables and populated matviews across all schemas.
    run(&mut s, "ANALYZE");
    assert_eq!(
        q(
            &mut s,
            "SELECT schemaname, tablename, count(*) FROM pg_stats
             GROUP BY schemaname, tablename ORDER BY schemaname, tablename"
        ),
        "app|other|2;public|mv_pop|2;public|t|3"
    );

    // Regular view and unpopulated matview are skipped cleanly when named directly.
    run(&mut s, "ANALYZE v_t");
    run(&mut s, "ANALYZE mv_unpop");

    // VACUUM ANALYZE works outside a transaction and updates stats.
    run(&mut s, "INSERT INTO t VALUES (201, 1, 1)");
    let vac = s.execute_sql("VACUUM ANALYZE t").unwrap();
    assert_eq!(vac[0].command_tag, "VACUUM");
    assert_eq!(stats_of(&st, "main", "t").unwrap().row_count, 201);

    // OLTP DML NEVER mutates `\x01cat/stat/<table_id>`.
    let before_dml = stats_of(&st, "main", "t").unwrap();
    run(
        &mut s,
        "INSERT INTO t VALUES (202, 2, 2);
         UPDATE t SET a = 7 WHERE id = 202;
         DELETE FROM t WHERE id = 201;",
    );
    assert_eq!(stats_of(&st, "main", "t").unwrap(), before_dml);

    // ALTER TABLE RENAME COLUMN and DROP COLUMN keep stats consistent.
    run(&mut s, "ALTER TABLE t RENAME COLUMN a TO a_renamed");
    assert_eq!(
        q(
            &mut s,
            "SELECT attname FROM pg_stats WHERE tablename = 't' ORDER BY attname"
        ),
        "a_renamed;b;id"
    );
    run(&mut s, "ALTER TABLE t DROP COLUMN b");
    assert_eq!(
        q(
            &mut s,
            "SELECT attname FROM pg_stats WHERE tablename = 't' ORDER BY attname"
        ),
        "a_renamed;id"
    );

    // TRUNCATE resets stats to 0-row stats.
    run(&mut s, "TRUNCATE t");
    let after_trunc = stats_of(&st, "main", "t").unwrap();
    assert_eq!(after_trunc.row_count, 0);
    assert_eq!(after_trunc.sample_size, 0);
    assert!(after_trunc.columns.is_empty());
    assert_eq!(
        q(&mut s, "SELECT reltuples FROM pg_class WHERE relname = 't'"),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 't'"
        ),
        "0"
    );

    // DROP TABLE deletes the raw `\x01cat/stat/<table_id>` key from storage.
    let tid = load_table(&st.read_branch("main").unwrap(), "t")
        .unwrap()
        .unwrap()
        .id;
    assert!(
        st.read_branch("main")
            .unwrap()
            .get(&table_stats_key(tid))
            .unwrap()
            .is_some()
    );
    run(
        &mut s,
        "DROP MATERIALIZED VIEW mv_pop, mv_unpop; DROP VIEW v_t; DROP TABLE t",
    );
    assert!(
        st.read_branch("main")
            .unwrap()
            .get(&table_stats_key(tid))
            .unwrap()
            .is_none()
    );
}

#[test]
fn analyze_errors_transactions_and_schema_diff_invariance() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT);
         INSERT INTO t SELECT i, i FROM generate_series(1, 50) i;",
    );

    // Nonexistent table => 42P01; nonexistent column => 42703.
    let e_tbl = s.execute_sql("ANALYZE no_such_table").unwrap_err();
    assert_eq!(e_tbl.sqlstate(), "42P01");
    let e_col = s.execute_sql("ANALYZE t (no_such_col)").unwrap_err();
    assert_eq!(e_col.sqlstate(), "42703");

    // Read-only transaction rejects ANALYZE; transaction block rejects VACUUM ANALYZE.
    run(&mut s, "BEGIN READ ONLY");
    assert_eq!(s.execute_sql("ANALYZE t").unwrap_err().sqlstate(), "25006");
    run(&mut s, "ROLLBACK");

    run(&mut s, "BEGIN");
    assert_eq!(
        s.execute_sql("VACUUM ANALYZE t").unwrap_err().sqlstate(),
        "25001"
    );
    run(&mut s, "ROLLBACK");

    // ANALYZE inside a transaction is staged and reverts on ROLLBACK.
    run(&mut s, "BEGIN; ANALYZE t");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 't'"
        ),
        "2"
    );
    assert_eq!(
        q(
            &mut sess(&st),
            "SELECT count(*) FROM pg_stats WHERE tablename = 't'"
        ),
        "0"
    );
    run(&mut s, "ROLLBACK");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 't'"
        ),
        "0"
    );

    // ANALYZE does NOT show up as a schema change in `schema_differs`.
    let before_cid = st.read_branch("main").unwrap().commit_id();
    run(&mut s, "ANALYZE (VERBOSE TRUE) t");
    let after_cid = st.read_branch("main").unwrap().commit_id();
    assert!(!schema_differs(&st, before_cid, after_cid).unwrap());
}

#[test]
fn cow_branch_zero_copy_inheritance_isolation_and_restart_persistence() {
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let open = || {
        let clock = Arc::new(SimClock::new(1_700_000_000_000));
        KvistStore::open_with_io(data.clone(), wal.clone(), clock, StoreConfig::default()).unwrap()
    };

    let st = open();
    let mut main_s = Session::new(st.clone(), "main");
    run(
        &mut main_s,
        "CREATE TABLE orders (id INT PRIMARY KEY, status TEXT);
         INSERT INTO orders
         SELECT i, CASE WHEN i <= 80 THEN 'paid' ELSE 'pending' END
         FROM generate_series(1, 100) i;
         ANALYZE orders;",
    );

    let main_before = stats_of(&st, "main", "orders").unwrap();
    assert_eq!(main_before.row_count, 100);
    assert_eq!(
        main_before.column("status").unwrap().most_common_vals[0],
        Value::Text("paid".into())
    );

    // Create branch: immediately inherits main's stats in O(1) without running ANALYZE!
    st.create_branch("feature", "main").unwrap();
    let mut feat_s = Session::new(st.clone(), "feature");
    assert_eq!(stats_of(&st, "feature", "orders").unwrap(), main_before);
    assert_eq!(
        q(
            &mut feat_s,
            "SELECT reltuples FROM pg_class WHERE relname = 'orders'"
        ),
        "100"
    );
    assert_eq!(
        q(
            &mut feat_s,
            "SELECT most_common_vals[1] FROM pg_stats
             WHERE tablename = 'orders' AND attname = 'status'"
        ),
        "paid"
    );

    // Insert heavily skewed rows on `feature` and run ANALYZE on `feature`.
    run(
        &mut feat_s,
        "INSERT INTO orders SELECT i, 'refunded' FROM generate_series(101, 600) i;
         ANALYZE orders;",
    );

    // Feature branch reflects the new skewed distribution (600 rows, 'refunded' is top MCV).
    let feat_after = stats_of(&st, "feature", "orders").unwrap();
    assert_eq!(feat_after.row_count, 600);
    assert_eq!(
        feat_after.column("status").unwrap().most_common_vals[0],
        Value::Text("refunded".into())
    );
    assert_eq!(
        q(
            &mut feat_s,
            "SELECT reltuples FROM pg_class WHERE relname = 'orders'"
        ),
        "600"
    );

    // `main` is completely untouched!
    assert_eq!(stats_of(&st, "main", "orders").unwrap(), main_before);
    assert_eq!(
        q(
            &mut main_s,
            "SELECT reltuples FROM pg_class WHERE relname = 'orders'"
        ),
        "100"
    );
    assert_eq!(
        q(
            &mut main_s,
            "SELECT most_common_vals[1] FROM pg_stats
             WHERE tablename = 'orders' AND attname = 'status'"
        ),
        "paid"
    );

    // Checkpoint, close, and reopen from storage: both branches' stats persist cleanly.
    st.checkpoint().unwrap();
    drop(main_s);
    drop(feat_s);
    drop(st);

    let st2 = open();
    assert_eq!(stats_of(&st2, "main", "orders").unwrap(), main_before);
    assert_eq!(stats_of(&st2, "feature", "orders").unwrap(), feat_after);
    let mut main_s2 = Session::new(st2.clone(), "main");
    let mut feat_s2 = Session::new(st2.clone(), "feature");
    assert_eq!(
        q(
            &mut main_s2,
            "SELECT most_common_vals[1] FROM pg_stats
             WHERE tablename = 'orders' AND attname = 'status'"
        ),
        "paid"
    );
    assert_eq!(
        q(
            &mut feat_s2,
            "SELECT most_common_vals[1] FROM pg_stats
             WHERE tablename = 'orders' AND attname = 'status'"
        ),
        "refunded"
    );
}

#[test]
fn planner_in_subquery_selectivity_with_stats_returns_exact_results() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE outer_t (id INT PRIMARY KEY, grp INT, k INT);
         CREATE TABLE inner_t (k INT PRIMARY KEY);
         INSERT INTO outer_t SELECT i, i % 10, i FROM generate_series(1, 2000) i;
         INSERT INTO inner_t SELECT i * 50 FROM generate_series(1, 40) i;",
    );
    let sql = "SELECT count(*) FROM outer_t
               WHERE id BETWEEN 500 AND 1500 AND grp = 0 AND k IN (SELECT k FROM inner_t)";
    let before = q(&mut s, sql);
    run(&mut s, "ANALYZE outer_t, inner_t");
    let after = q(&mut s, sql);
    assert_eq!(before, after);
    assert_eq!(after, "21");
}

#[test]
fn review_regressions_duplicate_targets_alter_type_concurrent_ddl_and_options() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE dup (id INT PRIMARY KEY, a INT, b TEXT, g INT GENERATED ALWAYS AS (a * 2) STORED);
         CREATE SEQUENCE seq_skip START 1;
         INSERT INTO dup (id, a, b) SELECT i, i % 5, i::text FROM generate_series(1, 100) i;",
    );

    // 1. Duplicate table targets in one ANALYZE coalesce columns instead of clobbering.
    run(&mut s, "ANALYZE dup (a), dup (b)");
    assert_eq!(
        q(
            &mut s,
            "SELECT attname FROM pg_stats WHERE tablename = 'dup' ORDER BY attname"
        ),
        "a;b"
    );
    // `ANALYZE dup, dup (b)` analyzes all columns (does not clobber to just `b`).
    run(&mut s, "ANALYZE dup, dup (b)");
    assert_eq!(
        q(
            &mut s,
            "SELECT attname FROM pg_stats WHERE tablename = 'dup' ORDER BY attname"
        ),
        "a;b;g;id"
    );

    // 2. ALTER COLUMN TYPE and ALTER COLUMN SET EXPRESSION drop stale column stats.
    run(
        &mut s,
        "ALTER TABLE dup ALTER COLUMN b TYPE INT USING b::INT",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT attname FROM pg_stats WHERE tablename = 'dup' ORDER BY attname"
        ),
        "a;g;id"
    );
    run(
        &mut s,
        "ALTER TABLE dup ALTER COLUMN g SET EXPRESSION AS (a * 3)",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT attname FROM pg_stats WHERE tablename = 'dup' ORDER BY attname"
        ),
        "a;id"
    );

    // 3. Explicit transaction staging ANALYZE conflicts cleanly if another session drops the table.
    let mut s2 = sess(&st);
    run(
        &mut s,
        "CREATE TABLE temp_race (id INT PRIMARY KEY); INSERT INTO temp_race VALUES (1);",
    );
    let race_tid = load_table(&st.read_branch("main").unwrap(), "temp_race")
        .unwrap()
        .unwrap()
        .id;
    run(&mut s, "BEGIN; ANALYZE temp_race");
    run(&mut s2, "DROP TABLE temp_race");
    let commit_err = s.execute_sql("COMMIT").unwrap_err();
    assert_eq!(commit_err.sqlstate(), "40001");
    assert!(
        st.read_branch("main")
            .unwrap()
            .get(&table_stats_key(race_tid))
            .unwrap()
            .is_none(),
        "dropped table must not receive orphaned stats from concurrent ANALYZE tx"
    );

    // 4. Sequences are skipped cleanly by ANALYZE, and string 'false' in VACUUM (ANALYZE 'false')
    // does not run ANALYZE.
    run(&mut s, "ANALYZE seq_skip");
    run(
        &mut s,
        "CREATE TABLE vac_opt (id INT PRIMARY KEY); INSERT INTO vac_opt VALUES (1);",
    );
    run(&mut s, "VACUUM (ANALYZE 'false') vac_opt");
    assert!(stats_of(&st, "main", "vac_opt").is_none());
    run(&mut s, "VACUUM (ANALYZE 'true') vac_opt");
    assert_eq!(stats_of(&st, "main", "vac_opt").unwrap().row_count, 1);
}

#[test]
fn pg_stats_enforces_rls_across_roles_force_guc_and_resets() {
    // Note: Kvist does not implement SQL `GRANT`/`REVOKE` table ACLs (`GRANT`/`REVOKE` are no-ops
    // and `has_table_privilege` returns true for all roles), so non-RLS tables remain visible in
    // `pg_stats` to all roles while RLS-enforced tables are hidden per PostgreSQL's
    // `NOT c.relrowsecurity OR NOT row_security_active(c.oid)` rule.
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE secrets (id INT PRIMARY KEY, tenant TEXT, token TEXT);
         CREATE TABLE public_items (id INT PRIMARY KEY, tag TEXT);
         INSERT INTO secrets
         SELECT i, CASE WHEN i <= 80 THEN 'acme' ELSE 'globex' END, 'secret_tok_' || (i % 3)
         FROM generate_series(1, 100) i;
         INSERT INTO public_items
         SELECT i, CASE WHEN i <= 60 THEN 'open' ELSE 'other' END
         FROM generate_series(1, 100) i;
         ALTER TABLE secrets ENABLE ROW LEVEL SECURITY;
         CREATE POLICY acme_only ON secrets FOR SELECT TO restricted_role
             USING (tenant = 'acme');
         ANALYZE secrets, public_items;",
    );

    // 1. Table owner / superuser (`postgres`, without FORCE) sees pg_stats for both tables.
    assert_eq!(
        q(
            &mut s,
            "SELECT tablename, count(*) FROM pg_stats
             WHERE tablename IN ('secrets', 'public_items')
             GROUP BY tablename ORDER BY tablename"
        ),
        "public_items|2;secrets|3"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT most_common_vals[1] FROM pg_stats
             WHERE tablename = 'secrets' AND attname = 'tenant'"
        ),
        "acme"
    );

    // 2. Restricted role (`SET ROLE`) gets 0 rows for RLS-enabled `secrets` (even though a SELECT
    //    policy grants it some rows!), while non-RLS `public_items` and `pg_class.reltuples`
    //    remain visible.
    run(&mut s, "SET ROLE restricted_role");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'public_items'"
        ),
        "2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT relname, reltuples FROM pg_class
             WHERE relname IN ('secrets', 'public_items')
             ORDER BY relname"
        ),
        "public_items|100;secrets|100"
    );

    // Restricted role with `row_security = off` still gets 0 rows in pg_stats (NO 42501 error,
    // matching PostgreSQL's `row_security_active(oid)` using `noError = true`).
    run(&mut s, "SET row_security = off");
    assert_eq!(
        q(
            &mut s,
            "SELECT tablename, count(*) FROM pg_stats
             WHERE tablename IN ('secrets', 'public_items')
             GROUP BY tablename ORDER BY tablename"
        ),
        "public_items|2"
    );
    run(&mut s, "RESET row_security");

    // 3. `RESET ROLE` restores visibility for `postgres` (owner/superuser without FORCE).
    run(&mut s, "RESET ROLE");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "3"
    );

    // `SET LOCAL ROLE` hides `secrets` inside the transaction and `ROLLBACK` restores visibility.
    run(&mut s, "BEGIN; SET LOCAL ROLE restricted_role;");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "0"
    );
    run(&mut s, "ROLLBACK");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "3"
    );

    // 4. `FORCE ROW LEVEL SECURITY` hides `secrets` even from table owner (`postgres`) under
    //    `row_security = on`, while superuser `SET row_security = off` bypasses FORCE.
    run(&mut s, "ALTER TABLE secrets FORCE ROW LEVEL SECURITY");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'public_items'"
        ),
        "2"
    );
    run(&mut s, "SET row_security = off");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "3"
    );
    run(&mut s, "RESET row_security");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "0"
    );

    // 5. `NO FORCE ROW LEVEL SECURITY` restores owner visibility; `SET row_security = force` hides
    //    `secrets` even from `postgres`.
    run(&mut s, "ALTER TABLE secrets NO FORCE ROW LEVEL SECURITY");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "3"
    );
    run(&mut s, "SET row_security = force");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "0"
    );
    run(&mut s, "RESET row_security");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "3"
    );

    // 6. `DISABLE ROW LEVEL SECURITY` (even if FORCE is set) restores visibility for all roles.
    run(
        &mut s,
        "ALTER TABLE secrets FORCE ROW LEVEL SECURITY;
         ALTER TABLE secrets DISABLE ROW LEVEL SECURITY;",
    );
    run(&mut s, "SET ROLE restricted_role");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'secrets'"
        ),
        "3"
    );
    run(&mut s, "RESET ROLE");
}

#[test]
fn pg_stats_rls_bypass_resistance_joins_views_set_config_as_of_and_read_set() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE vault (id INT PRIMARY KEY, secret TEXT);
         CREATE TABLE open_tbl (id INT PRIMARY KEY, tag TEXT);
         INSERT INTO vault
         SELECT i, CASE WHEN i <= 90 THEN 'top_secret' ELSE 'other' END
         FROM generate_series(1, 100) i;
         INSERT INTO open_tbl
         SELECT i, 'ok' FROM generate_series(1, 50) i;
         ANALYZE vault, open_tbl;",
    );
    let before_rls = q(&mut s, "SELECT kvist_current_commit()");

    run(
        &mut s,
        "ALTER TABLE vault ENABLE ROW LEVEL SECURITY;
         CREATE VIEW v_pg_stats AS SELECT schemaname, tablename, attname, most_common_vals FROM pg_stats;",
    );

    // 1. Catalog JOIN (`read_catalog_tables` path), VIEW, CTE, subquery, security-barrier probe,
    //    and PL/pgSQL DO block all enforce RLS on `pg_stats`.
    run(&mut s, "BEGIN; SET LOCAL ROLE restricted_role;");
    assert_eq!(
        q(
            &mut s,
            "SELECT s.tablename, count(*)
             FROM pg_stats s JOIN pg_class c ON c.relname = s.tablename
             WHERE s.tablename IN ('vault', 'open_tbl')
             GROUP BY s.tablename ORDER BY s.tablename"
        ),
        "open_tbl|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM v_pg_stats WHERE tablename = 'vault'"
        ),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "WITH st AS (SELECT * FROM pg_stats) SELECT count(*) FROM st WHERE tablename = 'vault'"
        ),
        "0"
    );
    // Security barrier: division by zero on hidden MCV must NOT fire.
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats
             WHERE tablename = 'vault'
               AND 1 / CASE WHEN most_common_vals[1] = 'top_secret' THEN 0 ELSE 1 END = 1"
        ),
        "0"
    );
    run(&mut s, "COMMIT");

    // PL/pgSQL DO block with SET LOCAL row_security = 'force' (fork settings) hides `vault` even
    // for `postgres` without FORCE.
    run(
        &mut s,
        "CREATE TABLE do_out (n BIGINT);
         BEGIN;
         DO $$ DECLARE cnt BIGINT; BEGIN
             SET LOCAL row_security = 'force';
             SELECT count(*) INTO cnt FROM pg_stats WHERE tablename = 'vault';
             INSERT INTO do_out VALUES (cnt);
         END $$;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT n FROM do_out"), "0");

    // 2. In-statement `set_config('role', ...)` and `set_config('row_security', ...)` apply
    //    immediately to `pg_stats` in the same statement.
    assert_eq!(
        q(
            &mut s,
            "SELECT set_config('role', 'restricted_role', false),
                    (SELECT count(*) FROM pg_stats WHERE tablename = 'vault')"
        ),
        "restricted_role|0"
    );
    run(&mut s, "RESET ROLE");
    assert_eq!(
        q(
            &mut s,
            "SELECT set_config('row_security', 'force', false),
                    (SELECT count(*) FROM pg_stats WHERE tablename = 'vault')"
        ),
        "force|0"
    );
    run(&mut s, "RESET row_security");

    // 3. Time-travel (`kvist.as_of_commit`) CANNOT bypass RLS enabled after an earlier analyzed
    //    commit (both direct query and catalog JOIN).
    run(
        &mut s,
        &format!(
            "BEGIN;
             SET LOCAL ROLE restricted_role;
             SET LOCAL kvist.as_of_commit = '{before_rls}';"
        ),
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'vault'"
        ),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*)
             FROM pg_stats s JOIN pg_class c ON c.relname = s.tablename
             WHERE s.tablename = 'vault'"
        ),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'open_tbl'"
        ),
        "2"
    );
    run(&mut s, "COMMIT");

    // Time-travel still hides stats even if the table was renamed before enabling RLS!
    run(
        &mut s,
        "CREATE TABLE renamed_secret (id INT PRIMARY KEY, secret TEXT);
         INSERT INTO renamed_secret VALUES (1, 'classified'), (2, 'classified');
         ANALYZE renamed_secret;",
    );
    let before_rename = q(&mut s, "SELECT kvist_current_commit()");
    run(
        &mut s,
        "ALTER TABLE renamed_secret RENAME TO vault_v2;
         ALTER TABLE vault_v2 ENABLE ROW LEVEL SECURITY;",
    );
    run(
        &mut s,
        &format!(
            "BEGIN;
             SET LOCAL ROLE restricted_role;
             SET LOCAL kvist.as_of_commit = '{before_rename}';"
        ),
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_stats WHERE tablename = 'renamed_secret'"
        ),
        "0"
    );
    run(&mut s, "COMMIT");

    // Table-level `FROM pg_stats AS OF '<ts>'` (`is_old = true`, unpinned) ALSO enforces HEAD's
    // RLS — even inside a `REPEATABLE READ` transaction opened before another session enabled RLS,
    // and even for uncommitted `ENABLE ROW LEVEL SECURITY` staged in the same transaction.
    let mut s_rr = sess(&st);
    run(
        &mut s,
        "CREATE TABLE rr_secret (id INT PRIMARY KEY, secret TEXT);
         INSERT INTO rr_secret VALUES (1, 'rr_top_secret'), (2, 'rr_top_secret');
         ANALYZE rr_secret;",
    );
    std::thread::sleep(std::time::Duration::from_millis(5));
    let ts_before_rr_rls = q(&mut s, "SELECT now()::text");
    std::thread::sleep(std::time::Duration::from_millis(5));
    // Confirm the historical snapshot really has stats and `relrowsecurity = false`.
    assert_eq!(
        q(
            &mut s,
            &format!(
                "SELECT count(*) FROM pg_stats AS OF '{ts_before_rr_rls}' WHERE tablename = 'rr_secret'"
            )
        ),
        "2"
    );
    // Open REPEATABLE READ tx on `s_rr` BEFORE `s` enables RLS on `rr_secret`.
    run(
        &mut s_rr,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SET LOCAL ROLE restricted_role; SELECT 1;",
    );
    run(&mut s, "ALTER TABLE rr_secret ENABLE ROW LEVEL SECURITY;");
    assert_eq!(
        q(
            &mut s_rr,
            &format!(
                "SELECT count(*) FROM pg_stats AS OF '{ts_before_rr_rls}' WHERE tablename = 'rr_secret'"
            )
        ),
        "0"
    );
    assert_eq!(
        q(
            &mut s_rr,
            &format!(
                "SELECT count(*) FROM pg_stats AS OF '{ts_before_rr_rls}' WHERE tablename = 'open_tbl'"
            )
        ),
        "2"
    );
    run(&mut s_rr, "COMMIT");

    // Uncommitted staged `ENABLE ROW LEVEL SECURITY` also blocks `FROM pg_stats AS OF '<ts>'`.
    run(
        &mut s,
        "CREATE TABLE staged_secret (id INT PRIMARY KEY, secret TEXT);
         INSERT INTO staged_secret VALUES (1, 'staged'), (2, 'staged');
         ANALYZE staged_secret;",
    );
    std::thread::sleep(std::time::Duration::from_millis(5));
    let ts_before_staged = q(&mut s, "SELECT now()::text");
    std::thread::sleep(std::time::Duration::from_millis(5));
    assert_eq!(
        q(
            &mut s,
            &format!(
                "SELECT count(*) FROM pg_stats AS OF '{ts_before_staged}' WHERE tablename = 'staged_secret'"
            )
        ),
        "2"
    );
    run(
        &mut s,
        "BEGIN;
         ALTER TABLE staged_secret ENABLE ROW LEVEL SECURITY;
         SET LOCAL ROLE restricted_role;",
    );
    assert_eq!(
        q(
            &mut s,
            &format!(
                "SELECT count(*) FROM pg_stats AS OF '{ts_before_staged}' WHERE tablename = 'staged_secret'"
            )
        ),
        "0"
    );
    run(&mut s, "ROLLBACK");

    // 4. Live-query `ReadSet` isolation + `branch_diff` isolation for `\x01cat/stat/` keys:
    //    A restricted role querying `pg_stats` with `kvist.track_reads = on` does not read
    //    `\x01cat/stat/<vault_id>`, so re-running `ANALYZE vault` does not invalidate its live
    //    query, and `branch_diff` ignores `\x01cat/stat/` completely.
    run(
        &mut s,
        "BEGIN;
         SET LOCAL ROLE restricted_role;
         SET LOCAL kvist.track_reads = on;
         SELECT count(*) FROM pg_stats WHERE tablename = 'vault';
         SELECT kvist_register_read_set('sub_rls_pg_stats');
         COMMIT;",
    );
    let invalidated = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let inv_clone = Arc::clone(&invalidated);
    st.on_commit_event_with_store(move |st, ev| {
        let hits = st.reactive().match_commit(ev);
        inv_clone.lock().unwrap().extend(hits);
    });
    run(&mut s, "ANALYZE vault");
    assert!(
        !invalidated
            .lock()
            .unwrap()
            .iter()
            .any(|id| id == "sub_rls_pg_stats"),
        "ANALYZE on hidden RLS table must not invalidate restricted role's pg_stats ReadSet"
    );
    run(
        &mut s,
        "SELECT kvist_unregister_read_set('sub_rls_pg_stats')",
    );

    st.create_branch("stats_diff_check", "main").unwrap();
    let mut feat = Session::new(st.clone(), "stats_diff_check");
    run(&mut feat, "ANALYZE vault, open_tbl");
    let diff = branch_diff(&st, "main", "stats_diff_check", DiffOptions::default()).unwrap();
    assert!(
        diff.identical && diff.schema.is_empty() && diff.tables.is_empty(),
        "branch_diff must ignore \\x01cat/stat/ keys: {diff:?}"
    );
}

#[test]
fn analyze_wide_columns_computes_accurate_stats_with_bounded_sample_memory() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE blobs (
            id INT PRIMARY KEY,
            big_txt TEXT,
            big_bin BYTEA,
            big_json JSONB
         );
         INSERT INTO blobs
         SELECT
            i,
            CASE WHEN i <= 25 THEN NULL ELSE repeat('x', 4200) || '_' || (i % 15) END,
            CASE WHEN i <= 50 THEN NULL ELSE decode(repeat('ab', 2100), 'hex') || decode(lpad(to_hex(i % 10), 2, '0'), 'hex') END,
            CASE WHEN i <= 10 THEN NULL ELSE ('{\"pad\":\"' || repeat('z', 4100) || '\",\"k\":' || (i % 20) || '}')::jsonb END
         FROM generate_series(1, 100) i;
         ANALYZE blobs;",
    );

    let stats = stats_of(&st, "main", "blobs").unwrap();
    assert_eq!(stats.row_count, 100);
    assert_eq!(stats.sample_size, 100);

    // TEXT (> 4 KB): 25% NULL, 15 distinct values, avg_width > 4200, empty MCV/histogram.
    let txt = stats.column("big_txt").unwrap();
    assert!((txt.null_frac - 0.25).abs() < 1e-5, "{}", txt.null_frac);
    assert!(txt.avg_width > 4200, "avg_width={}", txt.avg_width);
    assert!(
        (txt.effective_n_distinct(stats.row_count) - 15.0).abs() < 1.0,
        "txt n_distinct={}",
        txt.n_distinct
    );
    assert!(txt.most_common_vals.is_empty());
    assert!(txt.histogram_bounds.is_empty());

    // BYTEA (> 4 KB): 50% NULL, 10 distinct values, avg_width > 2100, empty MCV/histogram.
    let bin = stats.column("big_bin").unwrap();
    assert!((bin.null_frac - 0.50).abs() < 1e-5, "{}", bin.null_frac);
    assert!(bin.avg_width > 2100, "avg_width={}", bin.avg_width);
    assert!(
        (bin.effective_n_distinct(stats.row_count) - 10.0).abs() < 1.0,
        "bin n_distinct={}",
        bin.n_distinct
    );
    assert!(bin.most_common_vals.is_empty());
    assert!(bin.histogram_bounds.is_empty());

    // JSONB (> 4 KB): 10% NULL, 20 distinct values, avg_width > 4100, empty MCV/histogram.
    let js = stats.column("big_json").unwrap();
    assert!((js.null_frac - 0.10).abs() < 1e-5, "{}", js.null_frac);
    assert!(js.avg_width > 4100, "avg_width={}", js.avg_width);
    assert!(
        (js.effective_n_distinct(stats.row_count) - 20.0).abs() < 1.0,
        "json n_distinct={}",
        js.n_distinct
    );
    assert!(js.most_common_vals.is_empty());
    assert!(js.histogram_bounds.is_empty());

    // Directly verify `SampledValue` collapses >1 KB values into compact `Wide` (no heap blob).
    let mut scratch = Vec::new();
    let sv = SampledValue::from_value(Value::Text("a".repeat(8192)), &mut scratch);
    assert!(
        matches!(sv, SampledValue::Wide { byte_width, .. } if byte_width >= 8192),
        "expected wide TEXT to collapse to SampledValue::Wide, got {sv:?}"
    );
}

#[test]
fn leaf_sampled_analyze_matches_full_scan_on_clustered_and_skewed_columns() {
    let st = store();
    let mut s = sess(&st);

    // 5,000 rows × ~700-byte inline padding => ~1,300+ leaf pages (> SAMPLE_EXACT_LEAF_LIMIT=1024),
    // exercising the large-table B+Tree leaf-sampling path on:
    // - `id`: unique ascending PK (correlation = 1.0, n_distinct = -1.0, 64-bound histogram)
    // - `clustered_grp`: 200 contiguous clusters of 25 consecutive rows (strictly sorted/clustered!)
    // - `skewed_status`: 50% 'hot', 20% 'warm', 30% unique tail ('tail_' || i)
    run(
        &mut s,
        "CREATE TABLE wide_large (
            id INT PRIMARY KEY,
            clustered_grp INT,
            skewed_status TEXT,
            pad TEXT
         );
         INSERT INTO wide_large
         SELECT
            i,
            (i - 1) / 25,
            CASE
                WHEN i % 10 < 5 THEN 'hot'
                WHEN i % 10 < 7 THEN 'warm'
                ELSE 'tail_' || i
            END,
            repeat('p', 650)
         FROM generate_series(1, 5000) i;",
    );

    // 1. Run exact overlay-path ANALYZE inside a transaction (full scan reference baseline).
    run(&mut s, "BEGIN; ANALYZE wide_large; COMMIT;");
    let full_stats = stats_of(&st, "main", "wide_large").unwrap();
    assert_eq!(full_stats.row_count, 5_000);

    // 2. Run autocommit ANALYZE (hits large-table B+Tree leaf-sampled path via `kv_sample_range`).
    run(&mut s, "ANALYZE wide_large;");
    let sampled_stats = stats_of(&st, "main", "wide_large").unwrap();

    // Row count estimate within ±10% of true 5,000.
    assert!(
        (4_500..=5_500).contains(&sampled_stats.row_count),
        "leaf-sampled row_count={} far from 5000",
        sampled_stats.row_count
    );

    // Unique ordered PK: n_distinct ≈ -1.0, correlation == 1.0, accurate range selectivity.
    let id_col = sampled_stats.column("id").unwrap();
    assert!(
        (id_col.n_distinct - (-1.0)).abs() < 0.05,
        "id n_distinct={}",
        id_col.n_distinct
    );
    assert!(
        (id_col.correlation - 1.0).abs() < 1e-4,
        "id correlation={}",
        id_col.correlation
    );
    assert_eq!(id_col.histogram_bounds.len(), MAX_HISTOGRAM_BOUNDS);
    let q50_sampled = sampled_stats
        .estimate_range_selectivity(
            "id",
            Bound::Included(&Value::Int64(1250)),
            Bound::Included(&Value::Int64(3750)),
        )
        .unwrap();
    let q50_full = full_stats
        .estimate_range_selectivity(
            "id",
            Bound::Included(&Value::Int64(1250)),
            Bound::Included(&Value::Int64(3750)),
        )
        .unwrap();
    assert!(
        (q50_sampled - q50_full).abs() < 0.05,
        "q50_sampled={q50_sampled} vs q50_full={q50_full}"
    );

    // Clustered column (200 contiguous clusters of 25 rows): n_distinct stays close to 200 and
    // correlation stays 1.0 (no intra-leaf clustering collapse!).
    let grp_sampled = sampled_stats.column("clustered_grp").unwrap();
    let grp_full = full_stats.column("clustered_grp").unwrap();
    let grp_nd_sampled = grp_sampled.effective_n_distinct(sampled_stats.row_count);
    let grp_nd_full = grp_full.effective_n_distinct(full_stats.row_count);
    assert!(
        (grp_nd_sampled - grp_nd_full).abs() / grp_nd_full < 0.15,
        "clustered n_distinct={grp_nd_sampled} vs full={grp_nd_full}"
    );
    assert!(
        (grp_sampled.correlation - 1.0).abs() < 1e-4,
        "clustered correlation={}",
        grp_sampled.correlation
    );

    // Skewed column: MCVs capture 'hot' (~0.50) and 'warm' (~0.20) accurately, and tail eq
    // selectivity matches full scan closely.
    let sk_sampled = sampled_stats.column("skewed_status").unwrap();
    assert_eq!(
        sk_sampled.most_common_vals,
        vec![Value::Text("hot".into()), Value::Text("warm".into())]
    );
    assert!(
        (sk_sampled.most_common_freqs[0] - 0.50).abs() < 0.04,
        "hot freq={}",
        sk_sampled.most_common_freqs[0]
    );
    assert!(
        (sk_sampled.most_common_freqs[1] - 0.20).abs() < 0.04,
        "warm freq={}",
        sk_sampled.most_common_freqs[1]
    );
    let tail_sampled = estimate_eq_selectivity_with_rows(
        sk_sampled,
        &Value::Text("tail_999".into()),
        sampled_stats.row_count,
    );
    let tail_full = estimate_eq_selectivity_with_rows(
        full_stats.column("skewed_status").unwrap(),
        &Value::Text("tail_999".into()),
        full_stats.row_count,
    );
    assert!(
        (tail_sampled - tail_full).abs() < 0.001,
        "tail_sampled={tail_sampled} vs tail_full={tail_full}"
    );
}
