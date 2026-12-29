//! Integration tests for PostgreSQL-compatible `REINDEX`.

mod common;

use common::{code, q, run, sess, store};
use kvist_sql::ast::{ReindexTarget, Statement};
use kvist_sql::plpgsql::Severity;
use kvist_sql::{parse_one, parse_sql};

#[test]
fn parse_reindex_syntax_and_reject_invalid_options() {
    let cases: &[(&str, ReindexTarget, bool, bool, Option<&str>)] = &[
        (
            "REINDEX INDEX idx_a",
            ReindexTarget::Index {
                schema: None,
                name: "idx_a".into(),
            },
            false,
            false,
            None,
        ),
        (
            "REINDEX INDEX CONCURRENTLY s1.idx_a",
            ReindexTarget::Index {
                schema: Some("s1".into()),
                name: "idx_a".into(),
            },
            true,
            false,
            None,
        ),
        (
            "REINDEX (VERBOSE) TABLE public.t",
            ReindexTarget::Table {
                schema: Some("public".into()),
                name: "t".into(),
            },
            false,
            true,
            None,
        ),
        (
            "REINDEX (VERBOSE false, CONCURRENTLY on, TABLESPACE pg_default) TABLE t",
            ReindexTarget::Table {
                schema: None,
                name: "t".into(),
            },
            true,
            false,
            Some("pg_default"),
        ),
        (
            "REINDEX (VERBOSE 1, CONCURRENTLY 0, TABLESPACE \"MyTs\") SCHEMA app",
            ReindexTarget::Schema("app".into()),
            false,
            true,
            Some("MyTs"),
        ),
        (
            "REINDEX (CONCURRENTLY 'yes', VERBOSE 'no') DATABASE postgres",
            ReindexTarget::Database("postgres".into()),
            true,
            false,
            None,
        ),
        (
            "REINDEX SCHEMA CONCURRENTLY s1",
            ReindexTarget::Schema("s1".into()),
            true,
            false,
            None,
        ),
        (
            "REINDEX (\"verbose\") TABLE public.t",
            ReindexTarget::Table {
                schema: Some("public".into()),
                name: "t".into(),
            },
            false,
            true,
            None,
        ),
        (
            "REINDEX DATABASE CONCURRENTLY postgres",
            ReindexTarget::Database("postgres".into()),
            true,
            false,
            None,
        ),
    ];

    for (sql, want_target, want_conc, want_verb, want_ts) in cases {
        let stmt = parse_one(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        match stmt {
            Statement::Reindex {
                target,
                concurrently,
                verbose,
                tablespace,
            } => {
                assert_eq!(&target, want_target, "{sql}");
                assert_eq!(concurrently, *want_conc, "{sql}");
                assert_eq!(verbose, *want_verb, "{sql}");
                assert_eq!(tablespace.as_deref(), *want_ts, "{sql}");
            }
            other => panic!("{sql}: expected Reindex, got {other:?}"),
        }
    }

    for bad in [
        "REINDEX (UNKNOWN_OPT) TABLE t",
        "REINDEX (VERBOSE, BADOPT true) TABLE t",
        "REINDEX () TABLE t",
        "REINDEX (VERBOSE,) TABLE t",
        "REINDEX (VERBOSE 2) TABLE t",
        "REINDEX (CONCURRENTLY maybe) TABLE t",
        "REINDEX (TABLESPACE) TABLE t",
        "REINDEX (TABLESPACE '') TABLE t",
        "REINDEX (TABLESPACE a, TABLESPACE b) TABLE t",
        "REINDEX (\"VERBOSE\") TABLE t",
        "REINDEX (VERBOSE, VERBOSE) TABLE t",
        "REINDEX (CONCURRENTLY) TABLE CONCURRENTLY t",
        "REINDEX (CONCURRENTLY false) TABLE CONCURRENTLY t",
        "REINDEX VIEW v",
        "REINDEX SCHEMA a.b",
        "REINDEX DATABASE a.b",
        "REINDEX TABLE",
    ] {
        let err = parse_sql(bad).expect_err(&format!("expected syntax error for: {bad}"));
        assert_eq!(err.sqlstate(), "42601", "{bad}: {err}");
    }
}

#[test]
fn reindex_index_and_table_all_index_types() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE docs (
            id INT PRIMARY KEY,
            code INT NOT NULL,
            cat TEXT NOT NULL,
            name TEXT NOT NULL,
            email TEXT,
            active BOOLEAN NOT NULL,
            doc JSONB NOT NULL,
            tsv TSVECTOR NOT NULL,
            body TEXT NOT NULL,
            emb VECTOR(3) NOT NULL
        );
        CREATE UNIQUE INDEX idx_code_uniq ON docs (code);
        CREATE UNIQUE INDEX idx_email_nnd ON docs (email) NULLS NOT DISTINCT;
        CREATE INDEX idx_comp ON docs (cat, code);
        CREATE INDEX idx_partial ON docs (code) WHERE active = true;
        CREATE INDEX idx_expr ON docs (lower(name));
        CREATE INDEX idx_inc ON docs (cat) INCLUDE (name);
        CREATE INDEX idx_gin_jsonb ON docs USING gin (doc);
        CREATE INDEX idx_gin_tsv ON docs USING gin (tsv);
        CREATE INDEX idx_gin_expr ON docs USING gin (to_tsvector('english', body));
        CREATE INDEX idx_gin_trgm ON docs USING gin (body gin_trgm_ops);
        CREATE INDEX idx_hnsw ON docs USING hnsw (emb vector_l2_ops);
        CREATE INDEX idx_bm25 ON docs USING bm25 (body);

        INSERT INTO docs VALUES
            (1, 10, 'a', 'Alice', 'a@x.test', true,
             '{\"tag\":\"rust\",\"level\":1}'::jsonb,
             to_tsvector('english', 'rust database engine'),
             'rust storage btree transactions', '[1,0,0]'),
            (2, 20, 'a', 'Bob', NULL, false,
             '{\"tag\":\"sql\",\"level\":2}'::jsonb,
             to_tsvector('english', 'postgres sql planner'),
             'postgres query planner indexes', '[0,1,0]'),
            (3, 30, 'b', 'CAROL', 'c@x.test', true,
             '{\"tag\":\"rust\",\"level\":3}'::jsonb,
             to_tsvector('english', 'vector search hnsw'),
             'rust vector hnsw search fast', '[0,0,1]'),
            (4, 40, 'b', 'Dave', 'd@x.test', true,
             '{\"tag\":\"kv\",\"level\":4}'::jsonb,
             to_tsvector('english', 'copy on write snapshots'),
             'kvist branching snapshot isolation', '[0.9,0.1,0]');",
    );

    // Add enough rows so the planner chooses index scans on B-tree indexes.
    run(
        &mut s,
        "INSERT INTO docs
         SELECT i, i * 10, 'bulk', 'User' || i, 'u' || i || '@x.test', (i % 2 = 0),
                '{\"tag\":\"bulk\"}'::jsonb,
                to_tsvector('english', 'filler document'),
                'filler text number ' || i,
                '[0.5,0.5,0.5]'::vector(3)
         FROM generate_series(100, 350) i",
    );

    let checks: &[(&str, &str)] = &[
        ("SELECT id FROM docs WHERE id = 3", "3"),
        ("SELECT id FROM docs WHERE code = 30", "3"),
        ("SELECT id FROM docs WHERE email = 'c@x.test'", "3"),
        (
            "SELECT id FROM docs WHERE cat = 'a' AND code = 20 ORDER BY id",
            "2",
        ),
        (
            "SELECT id FROM docs WHERE active = true AND code IN (10, 20, 30) ORDER BY id",
            "1;3",
        ),
        ("SELECT id FROM docs WHERE lower(name) = 'carol'", "3"),
        (
            "SELECT id, name FROM docs WHERE cat = 'a' ORDER BY id",
            "1|Alice;2|Bob",
        ),
        (
            "SELECT id FROM docs WHERE doc @> '{\"tag\":\"rust\"}'::jsonb ORDER BY id",
            "1;3",
        ),
        (
            "SELECT id FROM docs WHERE tsv @@ to_tsquery('english', 'postgres') ORDER BY id",
            "2",
        ),
        (
            "SELECT id FROM docs WHERE to_tsvector('english', body) @@ to_tsquery('english', 'hnsw') ORDER BY id",
            "3",
        ),
        (
            "SELECT id FROM docs WHERE body ILIKE '%branching%' ORDER BY id",
            "4",
        ),
        (
            "SELECT id FROM docs ORDER BY emb <-> '[1,0,0]'::vector(3) LIMIT 2",
            "1;4",
        ),
        (
            "SELECT id FROM docs ORDER BY bm25_score(body, 'hnsw') DESC, id LIMIT 1",
            "3",
        ),
    ];

    for (sql, expected) in checks {
        assert_eq!(q(&mut s, sql), *expected, "before REINDEX: {sql}");
    }

    // Confirm EXPLAIN uses an index scan on selective B-tree queries.
    let plan_before = q(&mut s, "EXPLAIN SELECT id FROM docs WHERE code = 30");
    assert!(
        plan_before.contains("Index"),
        "expected Index scan before REINDEX, got: {plan_before}"
    );

    // REINDEX each index individually (including the primary key index).
    for idx_name in [
        "docs_pkey",
        "idx_code_uniq",
        "idx_email_nnd",
        "idx_comp",
        "idx_partial",
        "idx_expr",
        "idx_inc",
        "idx_gin_jsonb",
        "idx_gin_tsv",
        "idx_gin_expr",
        "idx_gin_trgm",
        "idx_hnsw",
        "idx_bm25",
    ] {
        let res = s
            .execute_sql(&format!("REINDEX INDEX {idx_name}"))
            .unwrap_or_else(|e| panic!("REINDEX INDEX {idx_name}: {e}"));
        assert_eq!(res[0].command_tag, "REINDEX");
    }

    for (sql, expected) in checks {
        assert_eq!(q(&mut s, sql), *expected, "after REINDEX INDEX: {sql}");
    }

    // REINDEX the entire table in one go.
    let res = s.execute_sql("REINDEX TABLE docs").unwrap();
    assert_eq!(res[0].command_tag, "REINDEX");

    let plan_after = q(&mut s, "EXPLAIN SELECT id FROM docs WHERE code = 30");
    assert!(
        plan_after.contains("Index"),
        "expected Index scan after REINDEX, got: {plan_after}"
    );
    for (sql, expected) in checks {
        assert_eq!(q(&mut s, sql), *expected, "after REINDEX TABLE: {sql}");
    }

    // Uniqueness enforcement (including NULLS NOT DISTINCT) still works after REINDEX.
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO docs VALUES (999, 10, 'z', 'Z', 'z@x.test', true, '{}'::jsonb, ''::tsvector, '', '[0,0,0]')"
        ),
        "23505"
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO docs VALUES (998, 9999, 'z', 'Z', NULL, true, '{}'::jsonb, ''::tsvector, '', '[0,0,0]')"
        ),
        "23505"
    );
}

#[test]
fn reindex_rebuilds_stale_expression_index_after_function_change() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE FUNCTION bucket(n INT) RETURNS INT LANGUAGE sql IMMUTABLE AS $$ SELECT n + 100 $$;
         CREATE TABLE items (id INT PRIMARY KEY, v INT NOT NULL);
         INSERT INTO items SELECT i, i FROM generate_series(1, 300) i;
         CREATE INDEX idx_bucket ON items (bucket(v));",
    );

    assert_eq!(q(&mut s, "SELECT id FROM items WHERE bucket(v) = 105"), "5");

    // Replace the function so stored index keys are now stale.
    run(
        &mut s,
        "CREATE OR REPLACE FUNCTION bucket(n INT) RETURNS INT LANGUAGE sql IMMUTABLE AS $$ SELECT n + 200 $$;",
    );

    // REINDEX clears stale entries and rebuilds from the authoritative rows.
    run(&mut s, "REINDEX INDEX idx_bucket");

    let plan = q(&mut s, "EXPLAIN SELECT id FROM items WHERE bucket(v) = 205");
    assert!(plan.contains("Index"), "expected index scan, got: {plan}");
    assert_eq!(q(&mut s, "SELECT id FROM items WHERE bucket(v) = 205"), "5");
    assert_eq!(q(&mut s, "SELECT id FROM items WHERE bucket(v) = 105"), "");
}

#[test]
fn reindex_schema_database_matview_verbose_and_concurrently() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE SCHEMA s1;
         CREATE SCHEMA s2;
         CREATE TABLE s1.t (id INT PRIMARY KEY, v INT);
         CREATE INDEX idx ON s1.t (v);
         INSERT INTO s1.t VALUES (1, 10), (2, 20);

         CREATE TABLE s2.t (id INT PRIMARY KEY, v INT);
         CREATE INDEX idx ON s2.t (v);
         INSERT INTO s2.t VALUES (1, 100), (2, 200);

         CREATE MATERIALIZED VIEW mv AS SELECT id, v FROM s1.t;
         CREATE INDEX mv_v_idx ON mv (v);
         CREATE MATERIALIZED VIEW mv_empty AS SELECT id FROM s1.t WITH NO DATA;
         CREATE INDEX mv_empty_idx ON mv_empty (id);",
    );

    // Schema-qualified REINDEX INDEX targets the right schema.
    run(&mut s, "REINDEX INDEX s1.idx");
    run(&mut s, "REINDEX INDEX s2.idx");

    // REINDEX TABLE works on both populated and unpopulated materialized views.
    run(&mut s, "REINDEX TABLE mv");
    run(&mut s, "REINDEX INDEX mv_v_idx");
    run(&mut s, "REINDEX TABLE mv_empty");
    run(&mut s, "REINDEX INDEX mv_empty_idx");

    assert_eq!(q(&mut s, "SELECT id FROM mv WHERE v = 20"), "2");

    // REINDEX (VERBOSE) emits INFO notices; (VERBOSE false) emits none.
    s.take_notices();
    run(&mut s, "REINDEX (VERBOSE) TABLE s1.t");
    let notices = s.take_notices();
    assert!(
        notices
            .iter()
            .any(|n| n.severity == Severity::Info && n.message.contains("s1.idx")),
        "expected verbose notice for s1.idx, got: {notices:?}"
    );
    assert!(
        notices
            .iter()
            .any(|n| n.severity == Severity::Info && n.message.contains("s1.t_pkey")),
        "expected verbose notice for s1.t_pkey, got: {notices:?}"
    );

    run(&mut s, "REINDEX (VERBOSE false) TABLE s1.t");
    assert!(s.take_notices().is_empty());

    // REINDEX SCHEMA and REINDEX DATABASE with TABLESPACE and CONCURRENTLY options.
    let res = s.execute_sql("REINDEX SCHEMA s1").unwrap();
    assert_eq!(res[0].command_tag, "REINDEX");
    let res = s
        .execute_sql("REINDEX (TABLESPACE pg_default) DATABASE postgres")
        .unwrap();
    assert_eq!(res[0].command_tag, "REINDEX");

    // CONCURRENTLY succeeds outside a transaction block.
    run(&mut s, "REINDEX INDEX CONCURRENTLY s1.idx");
    run(&mut s, "REINDEX TABLE CONCURRENTLY s1.t");
    run(&mut s, "REINDEX (CONCURRENTLY) SCHEMA s2");
    run(&mut s, "REINDEX DATABASE CONCURRENTLY postgres");

    // CONCURRENTLY inside an explicit transaction block returns 25001.
    for stmt in [
        "REINDEX TABLE CONCURRENTLY s1.t",
        "REINDEX (CONCURRENTLY) INDEX s1.idx",
        "REINDEX (CONCURRENTLY true) SCHEMA s1",
        "REINDEX DATABASE CONCURRENTLY postgres",
    ] {
        run(&mut s, "BEGIN");
        let err = s.execute_sql(stmt).expect_err(stmt);
        assert_eq!(err.sqlstate(), "25001", "{stmt}: {err}");
        assert!(
            err.to_string()
                .contains("REINDEX CONCURRENTLY cannot run inside a transaction block"),
            "{stmt}: {err}"
        );
        run(&mut s, "ROLLBACK");
    }

    assert_eq!(q(&mut s, "SELECT id FROM s1.t WHERE v = 10"), "1");
    assert_eq!(q(&mut s, "SELECT id FROM s2.t WHERE v = 200"), "2");
    assert_eq!(q(&mut s, "SELECT id FROM mv WHERE v = 10"), "1");
}

#[test]
fn reindex_transaction_rollback_savepoint_and_deferred_duplicate_atomicity() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE t (
            id INT PRIMARY KEY DEFERRABLE INITIALLY DEFERRED,
            k INT UNIQUE DEFERRABLE INITIALLY DEFERRED,
            body TEXT NOT NULL
        );
        CREATE INDEX t_body_bm25 ON t USING bm25 (body);
        INSERT INTO t VALUES (1, 10, 'alpha beta'), (2, 20, 'gamma delta');",
    );

    // 1. BEGIN; REINDEX TABLE t; ROLLBACK; leaves indexes completely intact.
    run(&mut s, "BEGIN; REINDEX TABLE t; ROLLBACK;");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE k = 10"), "1");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE id = 2"), "2");
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t ORDER BY bm25_score(body, 'gamma') DESC, id LIMIT 1"
        ),
        "2"
    );

    // 2. Uncommitted rows inserted in the same transaction are indexed by REINDEX and survive COMMIT.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO t VALUES (3, 30, 'epsilon zeta');
         REINDEX TABLE t;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE k = 30"), "3");
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t ORDER BY bm25_score(body, 'epsilon') DESC, id LIMIT 1"
        ),
        "3"
    );

    // 3. Savepoint rollback undoes REINDEX + DML cleanly.
    run(
        &mut s,
        "BEGIN;
         SAVEPOINT sp;
         INSERT INTO t VALUES (4, 40, 'theta iota');
         REINDEX INDEX t_k_key;
         ROLLBACK TO SAVEPOINT sp;
         COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE k = 40"), "");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE k = 30"), "3");

    // 4. Duplicate key on deferred unique index causes REINDEX to fail with 23505 and roll back cleanly.
    run(&mut s, "BEGIN;");
    run(&mut s, "INSERT INTO t VALUES (5, 10, 'duplicate key row');");
    assert_eq!(code(&mut s, "REINDEX INDEX t_k_key"), "23505");
    run(&mut s, "ROLLBACK;");

    // Existing rows & indexes must be completely intact after rollback.
    assert_eq!(q(&mut s, "SELECT id FROM t ORDER BY id"), "1;2;3");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE k = 10"), "1");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE k = 20"), "2");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE k = 30"), "3");
}

#[test]
fn reindex_error_cases_and_rls_bypass() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT, tenant TEXT);
         CREATE INDEX idx_v ON t (v);
         CREATE VIEW v_t AS SELECT * FROM t;
         CREATE SEQUENCE seq_t;
         CREATE DATABASE other_db;
         INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b');",
    );

    // Nonexistent targets.
    assert_eq!(code(&mut s, "REINDEX INDEX no_such_idx"), "42704");
    assert_eq!(code(&mut s, "REINDEX TABLE no_such_tbl"), "42P01");
    assert_eq!(code(&mut s, "REINDEX SCHEMA no_such_schema"), "3F000");
    assert_eq!(code(&mut s, "REINDEX DATABASE no_such_db"), "3D000");
    assert_eq!(code(&mut s, "REINDEX DATABASE other_db"), "0A000");

    // Wrong object type (42809).
    assert_eq!(code(&mut s, "REINDEX TABLE v_t"), "42809");
    assert_eq!(code(&mut s, "REINDEX TABLE seq_t"), "42809");
    assert_eq!(code(&mut s, "REINDEX TABLE idx_v"), "42809");
    assert_eq!(code(&mut s, "REINDEX TABLE t_pkey"), "42809");
    assert_eq!(code(&mut s, "REINDEX INDEX t"), "42809");
    assert_eq!(code(&mut s, "REINDEX INDEX v_t"), "42809");
    assert_eq!(code(&mut s, "REINDEX INDEX seq_t"), "42809");

    // Read-only transaction (25006).
    run(&mut s, "BEGIN TRANSACTION READ ONLY");
    assert_eq!(code(&mut s, "REINDEX TABLE t"), "25006");
    run(&mut s, "ROLLBACK");

    run(&mut s, "SET default_transaction_read_only = on");
    assert_eq!(code(&mut s, "REINDEX INDEX idx_v"), "25006");
    run(&mut s, "SET default_transaction_read_only = off");

    // Non-owner / non-superuser permission check (42501).
    run(&mut s, "SET ROLE app_user");
    assert_eq!(code(&mut s, "REINDEX INDEX idx_v"), "42501");
    assert_eq!(code(&mut s, "REINDEX TABLE t"), "42501");
    assert_eq!(code(&mut s, "REINDEX SCHEMA public"), "42501");
    assert_eq!(code(&mut s, "REINDEX DATABASE postgres"), "42501");
    run(&mut s, "RESET ROLE");

    // RLS + FORCE ROW LEVEL SECURITY: owner REINDEX must still index ALL rows.
    run(
        &mut s,
        "ALTER TABLE t ENABLE ROW LEVEL SECURITY;
         ALTER TABLE t FORCE ROW LEVEL SECURITY;
         CREATE POLICY p_only_a ON t USING (tenant = 'a');
         REINDEX TABLE t;",
    );
    // Drop policy and verify both rows are indexed and findable via idx_v.
    run(
        &mut s,
        "DROP POLICY p_only_a ON t; ALTER TABLE t DISABLE ROW LEVEL SECURITY;",
    );
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE v = 10"), "1");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE v = 20"), "2");

    // Pinned kvist.as_of_commit rejects REINDEX with 25006.
    run(&mut s, "SET kvist.as_of_commit = '1'");
    assert_eq!(code(&mut s, "REINDEX TABLE t"), "25006");
    run(&mut s, "RESET kvist.as_of_commit");

    // Built-in schemas succeed for owner and fail with 42501 for non-owner.
    run(&mut s, "REINDEX SCHEMA pg_catalog");
    run(&mut s, "REINDEX SCHEMA information_schema");
    run(&mut s, "SET ROLE app_user");
    assert_eq!(code(&mut s, "REINDEX SCHEMA pg_catalog"), "42501");
    run(&mut s, "RESET ROLE");
}

#[test]
fn reindex_search_path_shadowing_and_implicit_tx_and_bm25_dml() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE SCHEMA s1;
         CREATE SCHEMA s2;
         CREATE TABLE s1.shadow_tbl (id INT PRIMARY KEY, v INT);
         CREATE TABLE s2.other (id INT PRIMARY KEY, v INT);
         CREATE INDEX shadow_tbl ON s2.other (v);
         CREATE VIEW s1.shadow_idx AS SELECT 1 AS x;
         CREATE TABLE s2.shadow_idx (id INT PRIMARY KEY, v INT);
         CREATE INDEX s2_idx ON s2.shadow_idx (v);
         SET search_path = s1, s2;",
    );

    // s1.shadow_tbl (a table) shadows s2.shadow_tbl (an index) -> 42809, must NOT silently reindex s2.
    assert_eq!(code(&mut s, "REINDEX INDEX shadow_tbl"), "42809");
    // Explicit qualification still reaches s2.shadow_tbl.
    run(&mut s, "REINDEX INDEX s2.shadow_tbl");

    // s1.shadow_idx (a view) shadows s2.shadow_idx (a table) -> 42809, must NOT silently reindex s2.
    assert_eq!(code(&mut s, "REINDEX TABLE shadow_idx"), "42809");
    // Explicit qualification still reaches s2.shadow_idx.
    run(&mut s, "REINDEX TABLE s2.shadow_idx");

    run(&mut s, "SET search_path = public");

    // CONCURRENTLY false is allowed inside a transaction block.
    run(
        &mut s,
        "BEGIN; REINDEX (CONCURRENTLY false) TABLE s1.shadow_tbl; COMMIT;",
    );

    // CONCURRENTLY inside an implicit transaction fails with 25001.
    s.begin_implicit().unwrap();
    assert_eq!(
        code(&mut s, "REINDEX TABLE CONCURRENTLY s1.shadow_tbl"),
        "25001"
    );
    run(&mut s, "ROLLBACK");

    // Deferrable PK REINDEX + BM25 DML in same transaction + multi-table REINDEX SCHEMA atomicity.
    run(
        &mut s,
        "CREATE SCHEMA atomic_s;
         CREATE TABLE atomic_s.a (id INT PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, body TEXT);
         CREATE INDEX a_bm25 ON atomic_s.a USING bm25 (body);
         CREATE TABLE atomic_s.b (id INT PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, v INT);
         INSERT INTO atomic_s.a VALUES (1, 'rust storage'), (2, 'postgres planner'), (3, 'drop me');
         INSERT INTO atomic_s.b VALUES (1, 10), (2, 20);",
    );

    // Rebuild deferrable PK index directly and verify BM25 totals across DML + REINDEX in one tx.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO atomic_s.a VALUES (4, 'quantum index');
         UPDATE atomic_s.a SET body = NULL WHERE id = 2;
         DELETE FROM atomic_s.a WHERE id = 3;
         REINDEX INDEX atomic_s.a_pkey;
         REINDEX INDEX atomic_s.a_bm25;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM atomic_s.a ORDER BY bm25_score(body, 'quantum') DESC, id LIMIT 1"
        ),
        "4"
    );
    assert_eq!(q(&mut s, "SELECT id FROM atomic_s.a WHERE id = 4"), "4");
    run(&mut s, "COMMIT");
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM atomic_s.a ORDER BY bm25_score(body, 'quantum') DESC, id LIMIT 1"
        ),
        "4"
    );

    // Duplicate on deferrable PK in table b makes REINDEX SCHEMA atomic_s fail with 23505 cleanly.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO atomic_s.b VALUES (1, 999);",
    );
    assert_eq!(code(&mut s, "REINDEX SCHEMA atomic_s"), "23505");
    run(&mut s, "ROLLBACK");
    assert_eq!(q(&mut s, "SELECT id FROM atomic_s.b ORDER BY id"), "1;2");
    assert_eq!(q(&mut s, "SELECT id FROM atomic_s.a WHERE id = 1"), "1");
}
