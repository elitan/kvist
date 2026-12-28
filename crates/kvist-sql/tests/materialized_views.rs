//! PostgreSQL Materialized Views:
//! `CREATE MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW [CONCURRENTLY]`,
//! `ALTER MATERIALIZED VIEW`, `DROP MATERIALIZED VIEW`, secondary indexes,
//! catalog introspection (`pg_class`, `pg_matviews`, `pg_get_viewdef`),
//! session cache invalidation, persistence across restart, branch isolation,
//! schema diffing, and backward-compatible catalog serde.

mod common;

use common::{code, rows, run, sess, store};
use kvist_sql::{DiffBaseMode, DiffOptions, Session, TableSchema, branch_diff, branch_diff_sql};
use kvist_store::{KvistStore, StoreConfig};

fn exec_one(s: &mut Session, sql: &str) -> kvist_sql::QueryResult {
    let mut res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(res.len(), 1, "expected 1 result for `{sql}`");
    res.remove(0)
}

fn err_msg(s: &mut Session, sql: &str) -> (String, String) {
    let err = s
        .execute_sql(sql)
        .expect_err(&format!("expected error for `{sql}`"));
    (err.sqlstate().to_string(), err.to_string())
}

// ============================================================================
// 1. CREATE MATERIALIZED VIEW (WITH DATA, WITH NO DATA, IF NOT EXISTS,
//    explicit column list, joins, aggregates, CTEs, validation)
// ============================================================================

#[test]
fn create_matview_variants_and_queries() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TYPE status_t AS ENUM ('open', 'closed');
         CREATE TABLE dept (id INT PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE emp (
             id INT PRIMARY KEY,
             dept_id INT NOT NULL,
             name TEXT NOT NULL,
             salary INT NOT NULL,
             status status_t NOT NULL
         );
         INSERT INTO dept VALUES (1, 'Eng'), (2, 'Sales');
         INSERT INTO emp VALUES
             (1, 1, 'Ada', 200, 'open'),
             (2, 1, 'Grace', 250, 'open'),
             (3, 2, 'Linus', 180, 'closed');",
    );

    // Default WITH DATA + join + aggregate + CTE
    let res = exec_one(
        &mut s,
        "CREATE MATERIALIZED VIEW dept_totals AS
         WITH active AS (SELECT dept_id, salary FROM emp WHERE status = 'open')
         SELECT d.id, d.name, count(a.salary) AS cnt, COALESCE(sum(a.salary), 0) AS total
         FROM dept d
         LEFT JOIN active a ON a.dept_id = d.id
         GROUP BY d.id, d.name
         ORDER BY d.id",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(res.rows_affected, 2);
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, name, cnt, total FROM dept_totals ORDER BY id"
        ),
        "1|Eng|2|450\n2|Sales|0|0"
    );

    // Explicit column list + explicit WITH DATA
    let res = exec_one(
        &mut s,
        "CREATE MATERIALIZED VIEW emp_brief (eid, ename, st) AS
         SELECT id, name, status FROM emp ORDER BY id WITH DATA",
    );
    assert_eq!(res.command_tag, "SELECT 3");
    assert_eq!(
        rows(&mut s, "SELECT eid, ename, st FROM emp_brief ORDER BY eid"),
        "1|Ada|open\n2|Grace|open\n3|Linus|closed"
    );

    // WITH NO DATA
    let res = exec_one(
        &mut s,
        "CREATE MATERIALIZED VIEW emp_lazy AS SELECT id, name FROM emp WITH NO DATA",
    );
    assert_eq!(res.command_tag, "SELECT 0");
    assert_eq!(res.rows_affected, 0);

    // IF NOT EXISTS skips when relation already exists (matview or regular table)
    let res = exec_one(
        &mut s,
        "CREATE MATERIALIZED VIEW IF NOT EXISTS dept_totals AS SELECT 1",
    );
    assert_eq!(res.command_tag, "SELECT 0");
    let res = exec_one(
        &mut s,
        "CREATE MATERIALIZED VIEW IF NOT EXISTS dept AS SELECT 1",
    );
    assert_eq!(res.command_tag, "SELECT 0");

    // Duplicate without IF NOT EXISTS -> 42P07
    assert_eq!(
        code(&mut s, "CREATE MATERIALIZED VIEW dept_totals AS SELECT 1"),
        "42P07"
    );
    assert_eq!(
        code(&mut s, "CREATE MATERIALIZED VIEW dept AS SELECT 1"),
        "42P07"
    );

    // More explicit column names than query columns -> 42601
    assert_eq!(
        code(
            &mut s,
            "CREATE MATERIALIZED VIEW bad_cols (a, b, c) AS SELECT 1, 2"
        ),
        "42601"
    );

    // CREATE OR REPLACE MATERIALIZED VIEW is not valid in Postgres -> 42601
    assert_eq!(
        code(
            &mut s,
            "CREATE OR REPLACE MATERIALIZED VIEW dept_totals AS SELECT 1"
        ),
        "42601"
    );

    // Data-modifying CTE in matview -> 0A000
    assert_eq!(
        code(
            &mut s,
            "CREATE MATERIALIZED VIEW bad_wcte AS
             WITH ins AS (INSERT INTO dept VALUES (9, 'X') RETURNING id)
             SELECT * FROM ins"
        ),
        "0A000"
    );

    // Bound parameter in matview -> 0A000
    let stmt =
        kvist_sql::parse_one("CREATE MATERIALIZED VIEW bad_param AS SELECT $1::int").unwrap();
    let err = s
        .execute_stmt(&stmt, &[kvist_sql::Value::Int64(1)])
        .unwrap_err();
    assert_eq!(err.sqlstate(), "0A000");

    // Invalid defining query is rejected even with WITH NO DATA
    assert_eq!(
        code(
            &mut s,
            "CREATE MATERIALIZED VIEW bad_ref AS SELECT * FROM nonexistent_table WITH NO DATA"
        ),
        "42P01"
    );
}

// ============================================================================
// 2. Unpopulated SELECT -> 55000, REFRESH MATERIALIZED VIEW, WITH NO DATA,
//    and transactional atomicity on refresh failure
// ============================================================================

#[test]
fn unpopulated_select_refresh_and_atomicity() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, qty INT NOT NULL, divisor INT NOT NULL);
         INSERT INTO items VALUES (1, 10, 2), (2, 20, 5);
         CREATE MATERIALIZED VIEW mv_items AS
         SELECT id, qty, qty / divisor AS ratio FROM items WITH NO DATA;",
    );

    // Every query path against an unpopulated matview must fail with 55000
    for sql in [
        "SELECT * FROM mv_items",
        "SELECT count(*) FROM mv_items",
        "SELECT id FROM mv_items WHERE id = 1",
        "SELECT id FROM mv_items ORDER BY id LIMIT 1",
        "SELECT * FROM items i JOIN mv_items m ON m.id = i.id",
        "SELECT 1 WHERE EXISTS (SELECT 1 FROM mv_items)",
        "SELECT * FROM items WHERE id IN (SELECT id FROM mv_items)",
        "EXPLAIN ANALYZE SELECT * FROM mv_items",
    ] {
        let (state, msg) = err_msg(&mut s, sql);
        assert_eq!(state, "55000", "sql: {sql}, msg: {msg}");
        assert!(msg.contains("has not been populated"), "msg: {msg}");
    }

    // EXPLAIN without ANALYZE still plans cleanly on unpopulated matview
    run(&mut s, "EXPLAIN SELECT * FROM mv_items");

    // REFRESH populates the matview
    let res = exec_one(&mut s, "REFRESH MATERIALIZED VIEW mv_items");
    assert_eq!(res.command_tag, "REFRESH MATERIALIZED VIEW");
    assert_eq!(
        rows(&mut s, "SELECT id, qty, ratio FROM mv_items ORDER BY id"),
        "1|10|5\n2|20|4"
    );

    // Base-table DML is not visible until REFRESH
    run(
        &mut s,
        "INSERT INTO items VALUES (3, 30, 3);
         UPDATE items SET qty = 40 WHERE id = 1;
         DELETE FROM items WHERE id = 2;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, qty, ratio FROM mv_items ORDER BY id"),
        "1|10|5\n2|20|4"
    );

    run(&mut s, "REFRESH MATERIALIZED VIEW mv_items");
    assert_eq!(
        rows(&mut s, "SELECT id, qty, ratio FROM mv_items ORDER BY id"),
        "1|40|20\n3|30|10"
    );

    // Transactional atomicity on query failure during REFRESH (division by zero)
    run(
        &mut s,
        "CREATE UNIQUE INDEX mv_items_id_idx ON mv_items (id);",
    );
    run(&mut s, "INSERT INTO items VALUES (4, 10, 0);");
    assert_eq!(code(&mut s, "REFRESH MATERIALIZED VIEW mv_items"), "22012");
    // Old rows, indexes, and populated flag must be completely intact!
    assert_eq!(
        rows(&mut s, "SELECT id, qty, ratio FROM mv_items ORDER BY id"),
        "1|40|20\n3|30|10"
    );
    assert_eq!(rows(&mut s, "SELECT qty FROM mv_items WHERE id = 3"), "30");
    assert_eq!(
        rows(
            &mut s,
            "SELECT ispopulated FROM pg_matviews WHERE matviewname = 'mv_items'"
        ),
        "t"
    );

    // Remove the bad row, then test ROLLBACK of REFRESH inside a transaction
    run(&mut s, "DELETE FROM items WHERE id = 4;");
    run(&mut s, "INSERT INTO items VALUES (5, 50, 5);");
    run(
        &mut s,
        "BEGIN;
         REFRESH MATERIALIZED VIEW mv_items;
         ROLLBACK;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, qty, ratio FROM mv_items ORDER BY id"),
        "1|40|20\n3|30|10"
    );

    // REFRESH ... WITH NO DATA clears rows and sets ispopulated = false
    run(&mut s, "REFRESH MATERIALIZED VIEW mv_items WITH NO DATA");
    assert_eq!(code(&mut s, "SELECT * FROM mv_items"), "55000");
    assert_eq!(
        rows(
            &mut s,
            "SELECT ispopulated FROM pg_matviews WHERE matviewname = 'mv_items'"
        ),
        "f"
    );

    // REFRESH inside BEGIN ... COMMIT transitions unpopulated -> populated visibly within tx
    run(
        &mut s,
        "BEGIN;
         REFRESH MATERIALIZED VIEW mv_items WITH DATA;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, qty FROM mv_items ORDER BY id"),
        "1|40\n3|30\n5|50"
    );
    run(&mut s, "COMMIT;");
    assert_eq!(
        rows(&mut s, "SELECT id, qty FROM mv_items ORDER BY id"),
        "1|40\n3|30\n5|50"
    );
}

// ============================================================================
// 3. Indexes & REFRESH MATERIALIZED VIEW CONCURRENTLY
// ============================================================================

#[test]
fn indexes_and_refresh_concurrently() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE products (id INT PRIMARY KEY, sku TEXT NOT NULL, price INT NOT NULL);
         INSERT INTO products VALUES (1, 'A', 100), (2, 'B', 200), (3, 'C', 300);
         CREATE MATERIALIZED VIEW mv_prod AS
         SELECT id, sku, price FROM products WITH NO DATA;",
    );

    // CONCURRENTLY WITH NO DATA -> 0A000
    assert_eq!(
        code(
            &mut s,
            "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_prod WITH NO DATA"
        ),
        "0A000"
    );

    // CONCURRENTLY on unpopulated matview -> 55000
    assert_eq!(
        code(&mut s, "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_prod"),
        "55000"
    );

    // Creating indexes on an unpopulated matview succeeds
    run(&mut s, "CREATE INDEX mv_prod_price_idx ON mv_prod (price);");
    run(
        &mut s,
        "CREATE UNIQUE INDEX mv_prod_partial_uidx ON mv_prod (id) WHERE price > 0;",
    );
    run(
        &mut s,
        "CREATE UNIQUE INDEX mv_prod_expr_uidx ON mv_prod (lower(sku));",
    );

    // Populate normally first
    run(&mut s, "REFRESH MATERIALIZED VIEW mv_prod");

    // Partial unique index and expression unique index do NOT qualify for CONCURRENTLY -> 55000
    assert_eq!(
        code(&mut s, "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_prod"),
        "55000"
    );

    // Add a qualifying non-partial, non-expression UNIQUE index
    run(
        &mut s,
        "CREATE UNIQUE INDEX mv_prod_id_uidx ON mv_prod (id);",
    );

    // Indexed lookup works
    assert_eq!(
        rows(&mut s, "SELECT sku, price FROM mv_prod WHERE id = 2"),
        "B|200"
    );
    assert_eq!(
        rows(&mut s, "SELECT id FROM mv_prod WHERE price = 300"),
        "3"
    );

    // Mutate base table and run REFRESH MATERIALIZED VIEW CONCURRENTLY
    run(
        &mut s,
        "UPDATE products SET price = 250, sku = 'B2' WHERE id = 2;
         DELETE FROM products WHERE id = 3;
         INSERT INTO products VALUES (4, 'D', 400);",
    );
    let res = exec_one(&mut s, "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_prod");
    assert_eq!(res.command_tag, "REFRESH MATERIALIZED VIEW");

    // Verify all secondary indexes (unique, non-unique, partial, expression) reflect new data
    // and have no stale entries!
    assert_eq!(
        rows(&mut s, "SELECT id, sku, price FROM mv_prod ORDER BY id"),
        "1|A|100\n2|B2|250\n4|D|400"
    );
    assert_eq!(
        rows(&mut s, "SELECT sku, price FROM mv_prod WHERE id = 2"),
        "B2|250"
    );
    assert_eq!(rows(&mut s, "SELECT id FROM mv_prod WHERE id = 3"), "");
    assert_eq!(rows(&mut s, "SELECT id FROM mv_prod WHERE price = 300"), "");
    assert_eq!(
        rows(&mut s, "SELECT id FROM mv_prod WHERE price = 250"),
        "2"
    );
    assert_eq!(
        rows(&mut s, "SELECT id FROM mv_prod WHERE price = 400"),
        "4"
    );
    assert_eq!(
        rows(&mut s, "SELECT id FROM mv_prod WHERE lower(sku) = 'b2'"),
        "2"
    );
    assert_eq!(
        rows(&mut s, "SELECT id FROM mv_prod WHERE lower(sku) = 'c'"),
        ""
    );

    // Unique index violation during refresh fails atomically without corrupting old data/indexes!
    run(
        &mut s,
        "CREATE TABLE dup_src (k INT NOT NULL, v TEXT NOT NULL);
         INSERT INTO dup_src VALUES (1, 'one'), (2, 'two');
         CREATE MATERIALIZED VIEW mv_dup AS SELECT k, v FROM dup_src;
         CREATE UNIQUE INDEX mv_dup_k_uidx ON mv_dup (k);
         INSERT INTO dup_src VALUES (1, 'one-again');",
    );
    assert_eq!(
        code(&mut s, "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_dup"),
        "23505"
    );
    assert_eq!(code(&mut s, "REFRESH MATERIALIZED VIEW mv_dup"), "23505");
    assert_eq!(
        rows(&mut s, "SELECT k, v FROM mv_dup ORDER BY k"),
        "1|one\n2|two"
    );
    assert_eq!(rows(&mut s, "SELECT v FROM mv_dup WHERE k = 1"), "one");
}

// ============================================================================
// 4. Immutability & wrong-object-type guards (42809)
// ============================================================================

#[test]
fn dml_and_wrong_object_type_errors() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE base_t (id INT PRIMARY KEY, val TEXT);
         INSERT INTO base_t VALUES (1, 'a');
         CREATE VIEW regular_v AS SELECT id, val FROM base_t;
         CREATE MATERIALIZED VIEW mv AS SELECT id, val FROM base_t;",
    );

    // DML + TRUNCATE + MERGE on matview -> 42809
    for sql in [
        "INSERT INTO mv VALUES (2, 'b')",
        "UPDATE mv SET val = 'z' WHERE id = 1",
        "DELETE FROM mv WHERE id = 1",
        "TRUNCATE mv",
        "MERGE INTO mv USING base_t b ON mv.id = b.id WHEN MATCHED THEN UPDATE SET val = b.val",
    ] {
        let (state, msg) = err_msg(&mut s, sql);
        assert_eq!(state, "42809", "sql: {sql}, msg: {msg}");
        assert!(
            msg.contains("cannot change materialized view"),
            "msg: {msg}"
        );
    }

    // COPY FROM / COPY TO on matview -> 42809
    let err = s
        .exec_copy_from_text("mv", None, '\t', "2\tb\n")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "42809");

    // CREATE TRIGGER on matview -> 42809
    run(
        &mut s,
        "CREATE FUNCTION noop_trig() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;",
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TRIGGER t_mv BEFORE INSERT ON mv FOR EACH ROW EXECUTE FUNCTION noop_trig()"
        ),
        "42809"
    );

    // ALTER TABLE structural changes on matview -> 42809
    assert_eq!(code(&mut s, "ALTER TABLE mv ADD COLUMN extra INT"), "42809");

    // DROP TABLE / DROP VIEW on matview -> 42809 (even with IF EXISTS!)
    for sql in [
        "DROP TABLE mv",
        "DROP TABLE IF EXISTS mv",
        "DROP VIEW mv",
        "DROP VIEW IF EXISTS mv",
    ] {
        let (state, msg) = err_msg(&mut s, sql);
        assert_eq!(state, "42809", "sql: {sql}, msg: {msg}");
    }

    // DROP MATERIALIZED VIEW / REFRESH / ALTER MATERIALIZED VIEW on regular table or view -> 42809
    for sql in [
        "DROP MATERIALIZED VIEW base_t",
        "DROP MATERIALIZED VIEW IF EXISTS base_t",
        "DROP MATERIALIZED VIEW regular_v",
        "DROP MATERIALIZED VIEW IF EXISTS regular_v",
        "REFRESH MATERIALIZED VIEW base_t",
        "REFRESH MATERIALIZED VIEW regular_v",
        "ALTER MATERIALIZED VIEW base_t RENAME TO base_t2",
        "ALTER MATERIALIZED VIEW IF EXISTS base_t RENAME TO base_t2",
        "ALTER MATERIALIZED VIEW regular_v RENAME TO regular_v2",
    ] {
        let (state, msg) = err_msg(&mut s, sql);
        assert_eq!(state, "42809", "sql: {sql}, msg: {msg}");
    }
}

// ============================================================================
// 5. ALTER MATERIALIZED VIEW & DROP MATERIALIZED VIEW (incl. CASCADE)
// ============================================================================

#[test]
fn alter_and_drop_materialized_view() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE SCHEMA analytics;
         CREATE TABLE sales (id INT PRIMARY KEY, amount INT NOT NULL);
         INSERT INTO sales VALUES (1, 10), (2, 25);
         CREATE MATERIALIZED VIEW mv_sales AS SELECT id, amount FROM sales;
         CREATE UNIQUE INDEX mv_sales_id_uidx ON mv_sales (id);
         CREATE VIEW v_over_mv AS SELECT id, amount FROM mv_sales WHERE amount > 15;",
    );

    // RENAME TO
    let res = exec_one(&mut s, "ALTER MATERIALIZED VIEW mv_sales RENAME TO mv_rev");
    assert_eq!(res.command_tag, "ALTER MATERIALIZED VIEW");
    assert_eq!(code(&mut s, "SELECT * FROM mv_sales"), "42P01");
    assert_eq!(
        rows(&mut s, "SELECT id, amount FROM mv_rev ORDER BY id"),
        "1|10\n2|25"
    );
    // Dependent view followed rename
    assert_eq!(rows(&mut s, "SELECT id, amount FROM v_over_mv"), "2|25");

    // RENAME COLUMN (with and without COLUMN keyword)
    run(
        &mut s,
        "ALTER MATERIALIZED VIEW mv_rev RENAME COLUMN amount TO total_amount;
         ALTER MATERIALIZED VIEW mv_rev RENAME id TO sale_id;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT sale_id, total_amount FROM mv_rev ORDER BY sale_id"
        ),
        "1|10\n2|25"
    );
    // Refresh still works after column renames (matches columns by position!)
    run(&mut s, "INSERT INTO sales VALUES (3, 50);");
    run(&mut s, "REFRESH MATERIALIZED VIEW CONCURRENTLY mv_rev");
    assert_eq!(
        rows(
            &mut s,
            "SELECT sale_id, total_amount FROM mv_rev ORDER BY sale_id"
        ),
        "1|10\n2|25\n3|50"
    );
    assert_eq!(
        rows(&mut s, "SELECT id, amount FROM v_over_mv ORDER BY id"),
        "2|25\n3|50"
    );

    // SET SCHEMA + REFRESH when search_path does not include public
    run(
        &mut s,
        "ALTER MATERIALIZED VIEW mv_rev SET SCHEMA analytics;",
    );
    assert_eq!(code(&mut s, "SELECT * FROM public.mv_rev"), "42P01");
    assert_eq!(
        rows(
            &mut s,
            "SELECT sale_id, total_amount FROM analytics.mv_rev ORDER BY sale_id"
        ),
        "1|10\n2|25\n3|50"
    );
    run(
        &mut s,
        "SET search_path = analytics;
         INSERT INTO public.sales VALUES (4, 100);
         REFRESH MATERIALIZED VIEW CONCURRENTLY mv_rev;
         SET search_path = public;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT sale_id, total_amount FROM analytics.mv_rev ORDER BY sale_id"
        ),
        "1|10\n2|25\n3|50\n4|100"
    );

    // IF EXISTS on missing matview is a no-op; OWNER TO / SET TABLESPACE accepted
    run(
        &mut s,
        "ALTER MATERIALIZED VIEW IF EXISTS no_such_mv RENAME TO other;
         ALTER MATERIALIZED VIEW analytics.mv_rev OWNER TO postgres;
         ALTER MATERIALIZED VIEW analytics.mv_rev SET TABLESPACE pg_default;",
    );

    // DROP MATERIALIZED VIEW without CASCADE fails when a view depends on it (2BP01)
    assert_eq!(
        code(&mut s, "DROP MATERIALIZED VIEW analytics.mv_rev"),
        "2BP01"
    );

    // DROP MATERIALIZED VIEW CASCADE drops both matview and dependent view
    let res = exec_one(&mut s, "DROP MATERIALIZED VIEW analytics.mv_rev CASCADE");
    assert_eq!(res.command_tag, "DROP MATERIALIZED VIEW");
    assert_eq!(code(&mut s, "SELECT * FROM analytics.mv_rev"), "42P01");
    assert_eq!(code(&mut s, "SELECT * FROM v_over_mv"), "42P01");

    // Multiple matviews + IF EXISTS
    run(
        &mut s,
        "CREATE MATERIALIZED VIEW mv1 AS SELECT 1 AS a;
         CREATE MATERIALIZED VIEW mv2 AS SELECT 2 AS b;
         DROP MATERIALIZED VIEW mv1, mv2;
         DROP MATERIALIZED VIEW IF EXISTS mv1, mv2;",
    );
    assert_eq!(code(&mut s, "DROP MATERIALIZED VIEW mv1"), "42P01");

    // DROP SCHEMA ... CASCADE cleanly drops materialized views inside the schema
    run(
        &mut s,
        "CREATE MATERIALIZED VIEW analytics.mv_in_schema AS SELECT 1 AS x;
         DROP SCHEMA analytics CASCADE;",
    );
    assert_eq!(
        code(&mut s, "SELECT * FROM analytics.mv_in_schema"),
        "42P01"
    );
}

// ============================================================================
// 6. pg_class, pg_matviews, pg_get_viewdef, cache invalidation, persistence,
//    branch isolation, schema diff, and backward-compatible serde
// ============================================================================

#[test]
fn catalog_introspection_and_cache_invalidation() {
    let st = store();
    let mut s1 = sess(&st);
    let mut s2 = sess(&st);

    run(
        &mut s1,
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT);
         INSERT INTO t VALUES (1, 'alpha'), (2, 'beta');
         CREATE MATERIALIZED VIEW mv_meta AS SELECT id, name FROM t WITH NO DATA;",
    );

    // pg_class reports relkind = 'm', relispopulated = false, relhasindex = false
    assert_eq!(
        rows(
            &mut s1,
            "SELECT relkind, relispopulated, relhasindex FROM pg_class WHERE relname = 'mv_meta'"
        ),
        "m|f|f"
    );
    // pg_matviews reports all 7 PostgreSQL columns
    assert_eq!(
        rows(
            &mut s1,
            "SELECT schemaname, matviewname, matviewowner, tablespace, hasindexes, ispopulated
             FROM pg_matviews WHERE matviewname = 'mv_meta'"
        ),
        "public|mv_meta|postgres|~|f|f"
    );
    let def = rows(
        &mut s1,
        "SELECT definition FROM pg_matviews WHERE matviewname = 'mv_meta'",
    );
    assert!(def.contains("SELECT") && def.contains("FROM"), "def: {def}");

    // pg_get_viewdef works by OID and by name
    let by_oid = rows(
        &mut s1,
        "SELECT pg_get_viewdef(oid) FROM pg_class WHERE relname = 'mv_meta'",
    );
    let by_name = rows(&mut s1, "SELECT pg_get_viewdef('mv_meta')");
    assert_eq!(by_oid, def);
    assert_eq!(by_name, def);

    // Materialized views are NOT listed in pg_tables or information_schema.tables
    assert_eq!(
        rows(
            &mut s1,
            "SELECT tablename FROM pg_tables WHERE tablename = 'mv_meta'"
        ),
        ""
    );
    assert_eq!(
        rows(
            &mut s1,
            "SELECT table_name FROM information_schema.tables WHERE table_name = 'mv_meta'"
        ),
        ""
    );
    // But columns ARE in pg_attribute
    assert_eq!(
        rows(
            &mut s1,
            "SELECT a.attname FROM pg_attribute a
             JOIN pg_class c ON c.oid = a.attrelid
             WHERE c.relname = 'mv_meta' ORDER BY a.attnum"
        ),
        "id\nname"
    );

    // Add index and populate -> pg_class & pg_matviews reflect both immediately
    run(
        &mut s1,
        "CREATE UNIQUE INDEX mv_meta_id_idx ON mv_meta (id);
         REFRESH MATERIALIZED VIEW mv_meta;",
    );
    assert_eq!(
        rows(
            &mut s1,
            "SELECT relkind, relispopulated, relhasindex FROM pg_class WHERE relname = 'mv_meta'"
        ),
        "m|t|t"
    );
    assert_eq!(
        rows(
            &mut s1,
            "SELECT hasindexes, ispopulated FROM pg_matviews WHERE matviewname = 'mv_meta'"
        ),
        "t|t"
    );

    // Cross-session cache invalidation (#347):
    // s2 warms its schema_cache by selecting from mv_meta
    assert_eq!(
        rows(&mut s2, "SELECT id, name FROM mv_meta ORDER BY id"),
        "1|alpha\n2|beta"
    );

    // s1 refreshes WITH NO DATA -> s2 MUST NOT serve stale cached matview_populated=true!
    run(&mut s1, "REFRESH MATERIALIZED VIEW mv_meta WITH NO DATA");
    assert_eq!(code(&mut s2, "SELECT * FROM mv_meta"), "55000");

    // s1 inserts & refreshes WITH DATA -> s2 immediately sees new data!
    run(
        &mut s1,
        "INSERT INTO t VALUES (3, 'gamma');
         REFRESH MATERIALIZED VIEW mv_meta;",
    );
    assert_eq!(
        rows(&mut s2, "SELECT id, name FROM mv_meta ORDER BY id"),
        "1|alpha\n2|beta\n3|gamma"
    );

    // s1 renames column -> s2 immediately sees new schema!
    run(
        &mut s1,
        "ALTER MATERIALIZED VIEW mv_meta RENAME COLUMN name TO label;",
    );
    assert_eq!(
        rows(&mut s2, "SELECT id, label FROM mv_meta ORDER BY id"),
        "1|alpha\n2|beta\n3|gamma"
    );
}

#[test]
fn persistence_across_restart_and_branch_isolation() {
    let unique = format!(
        "kvist-matview-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&dir).unwrap();
    {
        let st = KvistStore::open(&dir, StoreConfig::default()).unwrap();
        let mut s = Session::new(st, "main");
        run(
            &mut s,
            "CREATE TABLE ledger (id INT PRIMARY KEY, val INT NOT NULL);
             INSERT INTO ledger VALUES (1, 100), (2, 200);
             CREATE MATERIALIZED VIEW mv_ledger AS
             SELECT id, val * 2 AS doubled FROM ledger;
             CREATE UNIQUE INDEX mv_ledger_id_idx ON mv_ledger (id);",
        );
    }

    // Reopen from disk and verify persistence, indexed reads, pg_matviews, and REFRESH!
    let st = KvistStore::open(&dir, StoreConfig::default()).unwrap();
    let mut main = Session::new(st.clone(), "main");
    assert_eq!(
        rows(&mut main, "SELECT id, doubled FROM mv_ledger ORDER BY id"),
        "1|200\n2|400"
    );
    assert_eq!(
        rows(&mut main, "SELECT doubled FROM mv_ledger WHERE id = 2"),
        "400"
    );
    assert_eq!(
        rows(
            &mut main,
            "SELECT matviewname, hasindexes, ispopulated FROM pg_matviews"
        ),
        "mv_ledger|t|t"
    );

    // Branch isolation: branch `dev` from `main`
    st.create_branch("dev", "main").unwrap();
    let mut dev = Session::new(st.clone(), "dev");

    // Mutate and refresh ONLY on `dev`
    run(
        &mut dev,
        "INSERT INTO ledger VALUES (3, 300);
         REFRESH MATERIALIZED VIEW CONCURRENTLY mv_ledger;",
    );
    assert_eq!(
        rows(&mut dev, "SELECT id, doubled FROM mv_ledger ORDER BY id"),
        "1|200\n2|400\n3|600"
    );
    // `main` is completely unaffected!
    assert_eq!(
        rows(&mut main, "SELECT id, doubled FROM mv_ledger ORDER BY id"),
        "1|200\n2|400"
    );

    // Unpopulate on `dev` -> `dev` gets 55000, `main` remains populated!
    run(
        &mut dev,
        "REFRESH MATERIALIZED VIEW mv_ledger WITH NO DATA;",
    );
    assert_eq!(code(&mut dev, "SELECT * FROM mv_ledger"), "55000");
    assert_eq!(
        rows(&mut main, "SELECT id, doubled FROM mv_ledger ORDER BY id"),
        "1|200\n2|400"
    );

    // Schema diff between `main` and `dev` handles materialized views cleanly without emitting CREATE TABLE
    run(
        &mut dev,
        "CREATE MATERIALIZED VIEW mv_dev_only AS SELECT id FROM ledger;",
    );
    let text_diff = branch_diff(&st, "main", "dev", DiffOptions::default()).unwrap();
    let diff_str = format!("{text_diff:?}");
    assert!(!diff_str.contains("CREATE TABLE mv_dev_only"));
    let sql_diff = branch_diff_sql(&st, "main", "dev", DiffBaseMode::TwoWay).unwrap();
    assert!(
        !sql_diff.sql.contains("CREATE TABLE mv_dev_only")
            && !sql_diff.sql.contains("CREATE TABLE \"mv_dev_only\""),
        "branch_diff_sql must not emit CREATE TABLE for matview: {}",
        sql_diff.sql
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn backward_compatible_catalog_serde() {
    // Legacy TableSchema JSON from before materialized views existed (no matview_query/matview_populated)
    let legacy_json = r#"{
        "id": 42,
        "schema": "public",
        "name": "legacy_tbl",
        "columns": [],
        "primary_key": [],
        "unique_constraints": [],
        "foreign_keys": [],
        "check_constraints": [],
        "indexes": []
    }"#;
    let tbl: TableSchema = serde_json::from_str(legacy_json).unwrap();
    assert!(!tbl.is_matview());
    assert!(!tbl.is_unpopulated_matview());
    assert_eq!(tbl.matview_query, None);
    assert!(!tbl.matview_populated);

    // Newly serialized ordinary table omits matview fields
    let serialized = serde_json::to_string(&tbl).unwrap();
    assert!(!serialized.contains("matview_query"));
    assert!(!serialized.contains("matview_populated"));
    assert!(!serialized.contains("matview_reads"));
}

// ============================================================================
// 7. Review regression tests: search_path shadowing, FK rejection, dependency
//    tracking/rewrites, information_schema.columns, sequence ownership, and
//    mixed table <-> matview schema diffs
// ============================================================================

#[test]
fn refresh_ignores_shadowing_schema_in_search_path() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE SCHEMA s1;
         CREATE TABLE public.items (id INT, val TEXT);
         INSERT INTO public.items VALUES (1, 'from_public');
         CREATE TABLE s1.items (id INT, val TEXT);
         INSERT INTO s1.items VALUES (99, 'from_s1');
         CREATE MATERIALIZED VIEW public.mv AS SELECT id, val FROM public.items;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM public.mv"),
        "1|from_public"
    );

    // Shadow `public.items` with `s1.items` in search_path and refresh!
    run(
        &mut s,
        "INSERT INTO public.items VALUES (2, 'public_two');
         SET search_path = s1, public;
         REFRESH MATERIALIZED VIEW public.mv;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM public.mv ORDER BY id"),
        "1|from_public\n2|public_two"
    );

    // Even when `public` is completely absent from search_path
    run(
        &mut s,
        "INSERT INTO public.items VALUES (3, 'public_three');
         SET search_path = s1;
         REFRESH MATERIALIZED VIEW public.mv;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM public.mv ORDER BY id"),
        "1|from_public\n2|public_two\n3|public_three"
    );
}

#[test]
fn foreign_key_and_sequence_ownership_reject_matview() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE src (id INT PRIMARY KEY);
         INSERT INTO src VALUES (1);
         CREATE MATERIALIZED VIEW mv AS SELECT id FROM src;
         CREATE UNIQUE INDEX mv_id_uidx ON mv (id);
         CREATE SEQUENCE seq_mv;",
    );

    // Foreign key referencing materialized view (unqualified and qualified) -> 42809
    assert_eq!(
        code(&mut s, "CREATE TABLE child1 (id INT REFERENCES mv (id))"),
        "42809"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE child2 (id INT REFERENCES public.mv (id))"
        ),
        "42809"
    );

    // Sequence OWNED BY materialized view -> 42809
    assert_eq!(
        code(&mut s, "ALTER SEQUENCE seq_mv OWNED BY mv.id"),
        "42809"
    );

    // information_schema.columns must exclude materialized views
    assert_eq!(
        rows(
            &mut s,
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'mv'"
        ),
        ""
    );
}

#[test]
fn matview_dependency_tracking_and_rename_rewrites() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE base_t (id INT PRIMARY KEY, val TEXT NOT NULL);
         INSERT INTO base_t VALUES (1, 'a');
         CREATE MATERIALIZED VIEW mv1 AS SELECT id, val FROM base_t;
         CREATE MATERIALIZED VIEW mv2 AS SELECT id, val FROM mv1;",
    );

    // DROP TABLE / DROP COLUMN / ALTER COLUMN TYPE blocked while matview depends on it
    assert_eq!(code(&mut s, "DROP TABLE base_t"), "2BP01");
    assert_eq!(code(&mut s, "ALTER TABLE base_t DROP COLUMN val"), "2BP01");
    assert_eq!(
        code(&mut s, "ALTER TABLE base_t ALTER COLUMN id TYPE BIGINT"),
        "0A000"
    );
    assert_eq!(code(&mut s, "DROP MATERIALIZED VIEW mv1"), "2BP01");

    // Base table & column renames rewrite dependent matview's stored query
    run(
        &mut s,
        "ALTER TABLE base_t RENAME TO base_t2;
         ALTER TABLE base_t2 RENAME COLUMN val TO label;
         INSERT INTO base_t2 VALUES (2, 'b');
         REFRESH MATERIALIZED VIEW mv1;
         REFRESH MATERIALIZED VIEW mv2;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM mv2 ORDER BY id"),
        "1|a\n2|b"
    );

    // DROP TABLE ... CASCADE drops both mv1 and transitive mv2 cleanly!
    run(&mut s, "DROP TABLE base_t2 CASCADE;");
    assert_eq!(code(&mut s, "SELECT * FROM mv1"), "42P01");
    assert_eq!(code(&mut s, "SELECT * FROM mv2"), "42P01");
}

#[test]
fn branch_diff_sql_handles_table_matview_replacement() {
    let st = store();
    let mut main = sess(&st);
    run(
        &mut main,
        "CREATE TABLE src (id INT PRIMARY KEY);
         CREATE TABLE swap_t (id INT PRIMARY KEY);
         CREATE MATERIALIZED VIEW swap_mv AS SELECT id FROM src;",
    );
    st.create_branch("feat", "main").unwrap();
    let mut feat = Session::new(st.clone(), "feat");
    run(
        &mut feat,
        "DROP TABLE swap_t;
         CREATE MATERIALIZED VIEW swap_t AS SELECT id FROM src;
         DROP MATERIALIZED VIEW swap_mv;
         CREATE TABLE swap_mv (id INT PRIMARY KEY);",
    );

    let diff = branch_diff_sql(&st, "main", "feat", DiffBaseMode::TwoWay).unwrap();
    assert!(
        diff.sql.contains("DROP TABLE") && diff.sql.contains("swap_t"),
        "expected DROP TABLE for swap_t replaced by matview, got:\n{}",
        diff.sql
    );
    assert!(
        diff.sql.contains("CREATE TABLE") && diff.sql.contains("swap_mv"),
        "expected CREATE TABLE for swap_mv replaced by table, got:\n{}",
        diff.sql
    );
}
