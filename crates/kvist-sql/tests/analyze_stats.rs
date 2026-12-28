//! Integration tests for `ANALYZE`, `VACUUM ANALYZE`, CoW-native `\x01cat/stat/<table_id>`,
//! `pg_catalog.pg_stats`, `pg_catalog.pg_class.reltuples`, selectivity estimation, and branch
//! isolation / persistence.

mod common;

use std::ops::Bound;
use std::sync::Arc;

use common::*;
use kvist_sql::catalog::{load_table, table_stats_key};
use kvist_sql::diff::schema_differs;
use kvist_sql::stats::{
    DEFAULT_SAMPLE_SIZE, MAX_HISTOGRAM_BOUNDS, TableStats, estimate_eq_selectivity_with_rows,
    estimate_is_null_selectivity, estimate_range_selectivity_with_rows, load_table_stats,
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
