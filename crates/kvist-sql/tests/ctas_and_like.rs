//! PostgreSQL `CREATE TABLE ... AS <query>` (CTAS), `SELECT ... INTO [TABLE] <new_table>`,
//! and `CREATE TABLE <name> (LIKE <source> [INCLUDING|EXCLUDING ...], ...)`.

mod common;

use common::{code, rows, run, sess, store};
use kvist_sql::{DataType, Session, TableSchema};

fn table(s: &Session, name: &str) -> std::sync::Arc<TableSchema> {
    s.resolve_table_cached(None, name)
        .unwrap()
        .unwrap_or_else(|| panic!("table `{name}` not found"))
}

fn exec_one(s: &mut Session, sql: &str) -> kvist_sql::QueryResult {
    let mut res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(res.len(), 1, "expected 1 result for `{sql}`");
    res.remove(0)
}

// ============================================================================
// 1. CREATE TABLE ... AS <query> (CTAS)
// ============================================================================

#[test]
fn ctas_basic_queries_and_command_tags() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('happy', 'calm');
         CREATE TABLE src (
             id INT PRIMARY KEY,
             name VARCHAR(20) NOT NULL,
             amount NUMERIC(10, 2) NOT NULL,
             status mood NOT NULL,
             active BOOL NOT NULL
         );
         INSERT INTO src VALUES
             (1, 'Ada', 12.50, 'happy', true),
             (2, 'Grace', 99.95, 'calm', false),
             (3, 'Linus', 0.00, 'happy', true);",
    );

    // Basic SELECT *
    let res = exec_one(
        &mut s,
        "CREATE TABLE copy1 AS SELECT * FROM src ORDER BY id",
    );
    assert_eq!(res.command_tag, "SELECT 3");
    assert_eq!(res.rows_affected, 3);
    assert!(res.columns.is_empty());
    assert!(res.rows.is_empty());
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, name, amount, status, active FROM copy1 ORDER BY id"
        ),
        "1|Ada|12.50|happy|t\n2|Grace|99.95|calm|f\n3|Linus|0.00|happy|t"
    );

    // Verify inferred column types and nullability (CTAS columns are always nullable & unconstrained)
    let copy1_tbl = table(&s, "copy1");
    assert!(copy1_tbl.primary_key.is_empty());
    assert!(copy1_tbl.columns.iter().all(|c| c.nullable));
    assert_eq!(copy1_tbl.columns[0].data_type, DataType::Int4);
    assert_eq!(copy1_tbl.columns[1].data_type, DataType::Text);
    assert_eq!(copy1_tbl.columns[1].char_max_length, Some(20));
    assert_eq!(copy1_tbl.columns[2].data_type, DataType::Numeric);
    assert_eq!(copy1_tbl.columns[2].numeric_precision, Some(10));
    assert_eq!(copy1_tbl.columns[2].numeric_scale, Some(2));
    assert_eq!(copy1_tbl.columns[3].data_type, DataType::Text);
    assert_eq!(copy1_tbl.columns[3].type_display.as_deref(), Some("mood"));
    assert_eq!(copy1_tbl.columns[4].data_type, DataType::Bool);
    // Enum validation is preserved on copy1.status
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO copy1 VALUES (9, 'X', 1.00, 'invalid_mood', true)"
        ),
        "22P02"
    );

    // NULLs can be inserted into CTAS table even though src columns were NOT NULL
    run(
        &mut s,
        "INSERT INTO copy1 VALUES (NULL, NULL, NULL, NULL, NULL)",
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM copy1"), "4");

    // WITH CTE (including recursive)
    let res = exec_one(
        &mut s,
        "CREATE TABLE fib AS
         WITH RECURSIVE t(n, val) AS (
             SELECT 1, 1
             UNION ALL
             SELECT n + 1, val * 2 FROM t WHERE n < 4
         )
         SELECT n, val FROM t",
    );
    assert_eq!(res.command_tag, "SELECT 4");
    assert_eq!(
        rows(&mut s, "SELECT n, val FROM fib ORDER BY n"),
        "1|1\n2|2\n3|4\n4|8"
    );

    // VALUES query
    let res = exec_one(
        &mut s,
        "CREATE TABLE vals AS VALUES (10, 'ten'), (20, 'twenty')",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(
        rows(&mut s, "SELECT column1, column2 FROM vals ORDER BY column1"),
        "10|ten\n20|twenty"
    );
    let vals_tbl = table(&s, "vals");
    assert_eq!(vals_tbl.columns[0].name, "column1");
    assert_eq!(vals_tbl.columns[0].data_type, DataType::Int4);
    assert_eq!(vals_tbl.columns[1].name, "column2");
    assert_eq!(vals_tbl.columns[1].data_type, DataType::Text);

    // UNION / INTERSECT / EXCEPT
    let res = exec_one(
        &mut s,
        "CREATE TABLE set_union AS
         SELECT id, name FROM src WHERE id <= 2
         UNION ALL
         SELECT id, name FROM src WHERE id >= 2",
    );
    assert_eq!(res.command_tag, "SELECT 4");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM set_union"), "4");

    let res = exec_one(
        &mut s,
        "CREATE TABLE set_except AS
         SELECT id FROM src
         EXCEPT
         SELECT id FROM src WHERE id = 2",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(
        rows(&mut s, "SELECT id FROM set_except ORDER BY id"),
        "1\n3"
    );

    let res = exec_one(
        &mut s,
        "CREATE TABLE set_intersect AS
         SELECT id FROM src WHERE id <= 2
         INTERSECT
         SELECT id FROM src WHERE id >= 2",
    );
    assert_eq!(res.command_tag, "SELECT 1");
    assert_eq!(rows(&mut s, "SELECT id FROM set_intersect"), "2");

    // Parenthesized query
    let res = exec_one(
        &mut s,
        "CREATE TABLE paren_copy AS (SELECT id, name FROM src ORDER BY id DESC LIMIT 2)",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(
        rows(&mut s, "SELECT id, name FROM paren_copy ORDER BY id"),
        "2|Grace\n3|Linus"
    );
}

#[test]
fn ctas_column_names_null_literal_and_empty_schema() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE src (a INT NOT NULL, b TEXT NOT NULL, c BIGINT);
         INSERT INTO src VALUES (1, 'hello', 100);",
    );

    // Explicit full column list
    let res = exec_one(
        &mut s,
        "CREATE TABLE renamed (x, y, z) AS SELECT a, b, c FROM src",
    );
    assert_eq!(res.command_tag, "SELECT 1");
    assert_eq!(rows(&mut s, "SELECT x, y, z FROM renamed"), "1|hello|100");

    // Fewer explicit column names than query columns -> remaining keep query names
    run(
        &mut s,
        "CREATE TABLE partial_names (first_col) AS SELECT a, b, c FROM src",
    );
    assert_eq!(
        rows(&mut s, "SELECT first_col, b, c FROM partial_names"),
        "1|hello|100"
    );

    // More explicit column names than query columns -> 42601 syntax error
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE too_many (x, y, z, w) AS SELECT a, b, c FROM src"
        ),
        "42601"
    );

    // Duplicate column names from explicit list -> 42701
    assert_eq!(
        code(&mut s, "CREATE TABLE dup_explicit (x, x) AS SELECT 1, 2"),
        "42701"
    );

    // Duplicate column names from query -> 42701
    assert_eq!(
        code(&mut s, "CREATE TABLE dup_query AS SELECT a, a FROM src"),
        "42701"
    );
    assert_eq!(
        code(&mut s, "CREATE TABLE dup_unnamed AS SELECT 1, 2"),
        "42701"
    );

    // Single unnamed expression gets ?column?
    run(&mut s, "CREATE TABLE single_unnamed AS SELECT 40 + 2");
    let t = table(&s, "single_unnamed");
    assert_eq!(t.columns[0].name, "?column?");
    assert_eq!(t.columns[0].data_type, DataType::Int4);
    assert_eq!(
        rows(&mut s, r#"SELECT "?column?" FROM single_unnamed"#),
        "42"
    );

    // NULL literal defaults to TEXT
    run(&mut s, "CREATE TABLE null_lit AS SELECT NULL AS n, 1 AS k");
    let t = table(&s, "null_lit");
    assert_eq!(t.columns[0].name, "n");
    assert_eq!(t.columns[0].data_type, DataType::Text);
    assert_eq!(t.columns[1].data_type, DataType::Int4);
    run(&mut s, "INSERT INTO null_lit VALUES ('some text', 2)");
    assert_eq!(
        rows(&mut s, "SELECT n, k FROM null_lit ORDER BY k"),
        "~|1\nsome text|2"
    );

    // Zero-row query still infers exact schema!
    let res = exec_one(
        &mut s,
        "CREATE TABLE empty_copy AS SELECT a, b, c FROM src WHERE false",
    );
    assert_eq!(res.command_tag, "SELECT 0");
    assert_eq!(res.rows_affected, 0);
    let t = table(&s, "empty_copy");
    assert_eq!(t.columns.len(), 3);
    assert_eq!(t.columns[0].name, "a");
    assert_eq!(t.columns[0].data_type, DataType::Int4);
    assert_eq!(t.columns[1].name, "b");
    assert_eq!(t.columns[1].data_type, DataType::Text);
    assert_eq!(t.columns[2].name, "c");
    assert_eq!(t.columns[2].data_type, DataType::Int8);
    run(
        &mut s,
        "INSERT INTO empty_copy VALUES (7, 'ok', 9999999999)",
    );
    assert_eq!(
        rows(&mut s, "SELECT a, b, c FROM empty_copy"),
        "7|ok|9999999999"
    );
}

#[test]
fn ctas_with_no_data_and_if_not_exists() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE SEQUENCE side_seq START 1;
         CREATE TABLE src (id INT NOT NULL, label TEXT);
         INSERT INTO src VALUES (1, 'one'), (2, 'two');",
    );

    // WITH NO DATA creates empty table with inferred schema and does NOT execute query
    let res = exec_one(
        &mut s,
        "CREATE TABLE nodata_t AS SELECT id, label, nextval('side_seq') AS seq_v FROM src WITH NO DATA",
    );
    assert_eq!(res.command_tag, "SELECT 0");
    assert_eq!(res.rows_affected, 0);
    assert_eq!(rows(&mut s, "SELECT count(*) FROM nodata_t"), "0");
    let t = table(&s, "nodata_t");
    assert_eq!(t.columns.len(), 3);
    assert_eq!(t.columns[0].data_type, DataType::Int4);
    assert_eq!(t.columns[1].data_type, DataType::Text);
    assert_eq!(t.columns[2].data_type, DataType::Int8);
    // Sequence must NOT have been called!
    assert_eq!(rows(&mut s, "SELECT nextval('side_seq')"), "1");

    // WITH NO DATA after SELECT without FROM, VALUES, parenthesized query, and unnest
    let res = exec_one(&mut s, "CREATE TABLE nd_lit AS SELECT 42 AS n WITH NO DATA");
    assert_eq!(res.command_tag, "SELECT 0");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM nd_lit"), "0");

    let res = exec_one(
        &mut s,
        "CREATE TABLE nd_vals (a, b) AS VALUES (1, 'x') WITH NO DATA",
    );
    assert_eq!(res.command_tag, "SELECT 0");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM nd_vals"), "0");

    let res = exec_one(
        &mut s,
        "CREATE TABLE nd_unnest AS SELECT * FROM unnest(ARRAY[1, 2, 3]) WITH NO DATA",
    );
    assert_eq!(res.command_tag, "SELECT 0");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM nd_unnest"), "0");

    // Explicit WITH DATA works
    let res = exec_one(
        &mut s,
        "CREATE TABLE withdata_t AS SELECT id, label FROM src WITH DATA",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM withdata_t"), "2");

    // Duplicate table without IF NOT EXISTS -> 42P07
    assert_eq!(
        code(&mut s, "CREATE TABLE withdata_t AS SELECT id FROM src"),
        "42P07"
    );

    // IF NOT EXISTS on existing table -> no-op WITHOUT executing query or modifying table!
    let res = exec_one(
        &mut s,
        "CREATE TABLE IF NOT EXISTS withdata_t AS SELECT nextval('side_seq') AS v, 1 / 0 AS boom",
    );
    assert_eq!(res.command_tag, "SELECT 0");
    // Sequence must STILL be at 1 (next call returns 2, not 3)!
    assert_eq!(rows(&mut s, "SELECT nextval('side_seq')"), "2");
    // Existing table contents and schema are untouched
    assert_eq!(
        rows(&mut s, "SELECT id, label FROM withdata_t ORDER BY id"),
        "1|one\n2|two"
    );

    // IF NOT EXISTS on non-existing table creates it normally
    let res = exec_one(
        &mut s,
        "CREATE TABLE IF NOT EXISTS fresh_t AS SELECT id FROM src",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(rows(&mut s, "SELECT id FROM fresh_t ORDER BY id"), "1\n2");
}

#[test]
fn ctas_schemas_search_path_and_transactions() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE SCHEMA analytics;
         CREATE TABLE src (id INT PRIMARY KEY, val TEXT);
         INSERT INTO src VALUES (1, 'a'), (2, 'b');",
    );

    // Explicit schema qualification
    let res = exec_one(
        &mut s,
        "CREATE TABLE analytics.summary AS SELECT id, val FROM src",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM analytics.summary ORDER BY id"),
        "1|a\n2|b"
    );

    // Respects search_path
    run(&mut s, "SET search_path = analytics, public");
    run(
        &mut s,
        "CREATE TABLE from_path AS SELECT id FROM public.src WHERE id = 2",
    );
    assert_eq!(rows(&mut s, "SELECT id FROM analytics.from_path"), "2");
    run(&mut s, "SET search_path = public");

    // Nonexistent schema -> 3F000
    assert_eq!(
        code(&mut s, "CREATE TABLE nope.t AS SELECT 1 AS a"),
        "3F000"
    );

    // Transaction rollback cleanly rolls back both table and rows
    run(
        &mut s,
        "BEGIN;
         CREATE TABLE tx_rolled_back AS SELECT id, val FROM src;
         INSERT INTO tx_rolled_back VALUES (3, 'c');",
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM tx_rolled_back"), "3");
    run(&mut s, "ROLLBACK");
    assert_eq!(code(&mut s, "SELECT * FROM tx_rolled_back"), "42P01");

    // Transaction commit persists both table and rows
    run(
        &mut s,
        "BEGIN;
         CREATE TABLE tx_committed AS SELECT id, val FROM src;
         COMMIT;",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, val FROM tx_committed ORDER BY id"),
        "1|a\n2|b"
    );

    // Savepoint rollback inside transaction
    run(
        &mut s,
        "BEGIN;
         SAVEPOINT sp1;
         CREATE TABLE sp_table AS SELECT id FROM src;
         ROLLBACK TO SAVEPOINT sp1;
         COMMIT;",
    );
    assert_eq!(code(&mut s, "SELECT * FROM sp_table"), "42P01");

    // Failed query inside CTAS leaves no partial table behind
    assert_eq!(
        code(&mut s, "CREATE TABLE broken_ctas AS SELECT 1 / 0 AS x"),
        "22012"
    );
    assert_eq!(code(&mut s, "SELECT * FROM broken_ctas"), "42P01");

    // Data-modifying CTE in CTAS is atomic on rollback and commit
    run(
        &mut s,
        "BEGIN;
         CREATE TABLE moved AS
         WITH del AS (DELETE FROM src WHERE id = 1 RETURNING *)
         SELECT * FROM del;
         ROLLBACK;",
    );
    assert_eq!(code(&mut s, "SELECT * FROM moved"), "42P01");
    assert_eq!(rows(&mut s, "SELECT count(*) FROM src"), "2");

    // Unaliased ctid in CTAS conflicts with the target table's system column; aliased works.
    assert_eq!(
        code(&mut s, "CREATE TABLE with_ctid AS SELECT ctid, id FROM src"),
        "42701"
    );
    run(
        &mut s,
        "CREATE TABLE with_ctid AS SELECT ctid AS src_ctid, id FROM src",
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM with_ctid"), "2");
}

// ============================================================================
// 2. SELECT ... INTO [TABLE] <new_table>
// ============================================================================

#[test]
fn select_into_basic_clauses_and_errors() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE SCHEMA reporting;
         CREATE TABLE users (id INT PRIMARY KEY, grp TEXT NOT NULL, score INT NOT NULL);
         INSERT INTO users VALUES
             (1, 'a', 10),
             (2, 'a', 30),
             (3, 'b', 20),
             (4, 'b', 40);",
    );

    // Basic SELECT * INTO
    let res = exec_one(&mut s, "SELECT * INTO users_copy FROM users");
    assert_eq!(res.command_tag, "SELECT 4");
    assert_eq!(res.rows_affected, 4);
    assert_eq!(
        rows(&mut s, "SELECT id, grp, score FROM users_copy ORDER BY id"),
        "1|a|10\n2|a|30\n3|b|20\n4|b|40"
    );

    // SELECT ... INTO TABLE <schema.name> with WHERE, ORDER BY, LIMIT
    let res = exec_one(
        &mut s,
        "SELECT id, score INTO TABLE reporting.top_users
         FROM users
         WHERE score >= 20
         ORDER BY score DESC
         LIMIT 2",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, score FROM reporting.top_users ORDER BY id"
        ),
        "2|30\n4|40"
    );

    // SELECT DISTINCT + GROUP BY
    let res = exec_one(
        &mut s,
        "SELECT DISTINCT grp, sum(score) AS total
         INTO grp_totals
         FROM users
         GROUP BY grp
         ORDER BY grp",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(
        rows(&mut s, "SELECT grp, total FROM grp_totals ORDER BY grp"),
        "a|40\nb|60"
    );

    // WITH CTE + SELECT INTO
    let res = exec_one(
        &mut s,
        "WITH high AS (SELECT id, score FROM users WHERE score > 25)
         SELECT * INTO high_users FROM high",
    );
    assert_eq!(res.command_tag, "SELECT 2");
    assert_eq!(
        rows(&mut s, "SELECT id, score FROM high_users ORDER BY id"),
        "2|30\n4|40"
    );

    // Target table already exists -> 42P07
    assert_eq!(code(&mut s, "SELECT * INTO users_copy FROM users"), "42P07");

    // Duplicate INTO -> 42601
    assert_eq!(
        code(&mut s, "SELECT id INTO t1 FROM users INTO t2"),
        "42601"
    );

    // INTO forbidden inside subquery, CTE, view, CTAS, right side of UNION
    assert_eq!(
        code(&mut s, "SELECT * FROM (SELECT id INTO bad FROM users) sub"),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "WITH c AS (SELECT id INTO bad FROM users) SELECT * FROM c"
        ),
        "42601"
    );
    assert_eq!(
        code(&mut s, "CREATE VIEW v_bad AS SELECT id INTO bad FROM users"),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE t_bad AS SELECT id INTO bad FROM users"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT id FROM users UNION SELECT id INTO bad FROM users"
        ),
        "42601"
    );

    // TEMP table unsupported -> 0A000
    assert_eq!(code(&mut s, "SELECT * INTO TEMP tmp_u FROM users"), "0A000");

    // Rollback undoes SELECT INTO
    run(&mut s, "BEGIN; SELECT * INTO tx_into FROM users; ROLLBACK;");
    assert_eq!(code(&mut s, "SELECT * FROM tx_into"), "42P01");
}

#[test]
fn plpgsql_select_into_unaffected() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL);
         INSERT INTO items VALUES (1, 'alpha'), (2, 'beta');
         CREATE TABLE audit (msg TEXT);",
    );

    // DO block with SELECT ... INTO var and SELECT ... INTO STRICT var
    run(
        &mut s,
        "DO $$
         DECLARE
             v_id INT;
             v_label TEXT;
             v_tail TEXT;
         BEGIN
             SELECT id, label INTO v_id, v_label FROM items WHERE id = 1;
             INSERT INTO audit VALUES (v_id::text || ':' || v_label);

             SELECT label INTO STRICT v_label FROM items WHERE id = 2;
             INSERT INTO audit VALUES ('strict:' || v_label);

             SELECT label FROM items WHERE id = 1 INTO v_tail;
             INSERT INTO audit VALUES ('tail:' || v_tail);
         END $$;",
    );

    // PL/pgSQL function using SELECT ... INTO variable
    run(
        &mut s,
        "CREATE FUNCTION lookup_label(target INT) RETURNS TEXT LANGUAGE plpgsql AS $$
         DECLARE
             found_label TEXT;
         BEGIN
             SELECT label INTO found_label FROM items WHERE id = target;
             RETURN found_label;
         END $$;",
    );

    assert_eq!(
        rows(&mut s, "SELECT msg FROM audit"),
        "1:alpha\nstrict:beta\ntail:alpha"
    );
    assert_eq!(rows(&mut s, "SELECT lookup_label(2)"), "beta");
    // Ensure PL/pgSQL INTO variables did NOT create tables!
    assert_eq!(code(&mut s, "SELECT * FROM v_id"), "42P01");
    assert_eq!(code(&mut s, "SELECT * FROM found_label"), "42P01");
}

// ============================================================================
// 3. CREATE TABLE <name> (LIKE <source> [INCLUDING|EXCLUDING ...], ...)
// ============================================================================

#[test]
fn like_default_and_individual_including_options() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE parent (
             id INT GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 5) PRIMARY KEY,
             code VARCHAR(10) NOT NULL DEFAULT 'def',
             email TEXT UNIQUE,
             price NUMERIC(10, 2) NOT NULL DEFAULT 1.00 CHECK (price >= 0),
             qty INT NOT NULL DEFAULT 2,
             total NUMERIC(10, 2) GENERATED ALWAYS AS (price * qty) STORED
         );
         CREATE INDEX parent_code_idx ON parent (code);
         CREATE UNIQUE INDEX parent_lower_email_idx ON parent (lower(email)) WHERE email IS NOT NULL;
         INSERT INTO parent (code, email, price, qty) VALUES ('p1', 'A@EX.COM', 5.00, 3);
         INSERT INTO parent (code, email, price, qty) VALUES ('p2', 'B@EX.COM', 10.00, 4);",
    );

    // 3a. Default LIKE (no options): ONLY column names, types, and NOT NULL!
    run(&mut s, "CREATE TABLE like_default (LIKE parent)");
    let t = table(&s, "like_default");
    assert_eq!(t.columns.len(), 6);
    assert!(t.primary_key.is_empty());
    assert!(t.unique_constraints.is_empty());
    assert!(t.indexes.is_empty());
    assert!(t.check_constraints.is_empty());
    assert!(t.columns.iter().all(|c| c.default_expr.is_none()));
    assert!(t.columns.iter().all(|c| c.identity.is_none()));
    assert!(t.columns.iter().all(|c| c.generated_expr.is_none()));
    // NOT NULL IS copied!
    assert!(!t.columns[0].nullable); // id (PK -> NOT NULL)
    assert!(!t.columns[1].nullable); // code
    assert!(t.columns[2].nullable); // email
    assert!(!t.columns[3].nullable); // price
    assert!(!t.columns[4].nullable); // qty
    assert!(t.columns[5].nullable); // total
    // NOT NULL violation fails (23502)
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO like_default (id, code, price, qty) VALUES (1, NULL, 1.00, 1)"
        ),
        "23502"
    );
    // Negative price is allowed (CHECK was NOT copied), duplicates allowed (no PK/UNIQUE),
    // total is a normal nullable column (GENERATED was NOT copied)
    run(
        &mut s,
        "INSERT INTO like_default (id, code, email, price, qty, total) VALUES
             (1, 'x', 'dup@x', -5.00, 1, 99.00),
             (1, 'x', 'dup@x', -5.00, 1, NULL);",
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM like_default"), "2");

    // 3b. INCLUDING DEFAULTS: copies regular defaults, does NOT copy identity or generated
    run(
        &mut s,
        "CREATE TABLE like_defaults (LIKE parent INCLUDING DEFAULTS)",
    );
    let t = table(&s, "like_defaults");
    assert!(t.columns[0].identity.is_none());
    assert!(t.columns[0].default_expr.is_none()); // identity MUST NOT leak as default!
    assert!(t.columns[1].default_expr.is_some()); // code DEFAULT 'def'
    assert!(t.columns[3].default_expr.is_some()); // price DEFAULT 1.00
    assert!(t.columns[4].default_expr.is_some()); // qty DEFAULT 2
    assert!(t.columns[5].generated_expr.is_none());
    // Must supply id explicitly since identity wasn't copied
    assert_eq!(
        code(&mut s, "INSERT INTO like_defaults (email) VALUES ('a')"),
        "23502"
    );
    run(&mut s, "INSERT INTO like_defaults (id) VALUES (42)");
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, code, price, qty, total FROM like_defaults"
        ),
        "42|def|1.00|2|~"
    );

    // 3c. INCLUDING CONSTRAINTS: copies CHECK constraints (and NOT NULL)
    run(
        &mut s,
        "CREATE TABLE like_checks (LIKE parent INCLUDING CONSTRAINTS)",
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO like_checks (id, code, price, qty) VALUES (1, 'ok', -1.00, 1)"
        ),
        "23514"
    );
    run(
        &mut s,
        "INSERT INTO like_checks (id, code, price, qty) VALUES (1, 'ok', 0.00, 1)",
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM like_checks"), "1");

    // 3d. INCLUDING INDEXES: copies PK, UNIQUE, and secondary indexes with fresh non-colliding names
    run(
        &mut s,
        "CREATE TABLE like_indexes (LIKE parent INCLUDING INDEXES)",
    );
    let parent_tbl = table(&s, "parent");
    let idx_tbl = table(&s, "like_indexes");
    assert_eq!(idx_tbl.primary_key, vec![0]);
    assert_eq!(idx_tbl.unique_constraints.len(), 1);
    assert_eq!(idx_tbl.indexes.len(), parent_tbl.indexes.len());
    // Every index name on like_indexes must be distinct from parent's index names!
    for idx in &idx_tbl.indexes {
        assert!(
            !parent_tbl
                .indexes
                .iter()
                .any(|p| p.name.eq_ignore_ascii_case(&idx.name)),
            "index name collided with parent: {}",
            idx.name
        );
    }
    assert_ne!(
        idx_tbl.primary_key_constraint_name(),
        parent_tbl.primary_key_constraint_name()
    );
    // PK, UNIQUE, and unique expression index are all enforced on like_indexes!
    run(
        &mut s,
        "INSERT INTO like_indexes (id, code, email, price, qty) VALUES (1, 'c1', 'User@Ex.Com', 5, 1)",
    );
    // Duplicate PK -> 23505
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO like_indexes (id, code, email, price, qty) VALUES (1, 'c2', 'other@ex.com', 5, 1)"
        ),
        "23505"
    );
    // Duplicate case-insensitive email (expression unique index!) -> 23505
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO like_indexes (id, code, email, price, qty) VALUES (2, 'c2', 'user@ex.com', 5, 1)"
        ),
        "23505"
    );
    // Inserting into like_indexes did not affect parent (parent already has A@EX.COM)
    run(
        &mut s,
        "INSERT INTO like_indexes (id, code, email, price, qty) VALUES (2, 'c2', 'A@EX.COM', 5, 1)",
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM like_indexes"), "2");

    // 3e. INCLUDING IDENTITY: fresh independent sequence with copied options!
    run(
        &mut s,
        "CREATE TABLE like_identity (LIKE parent INCLUDING IDENTITY)",
    );
    // Parent already consumed 10 and 15, so parent's next id is 20.
    // like_identity MUST start fresh at 10, incrementing by 5!
    run(
        &mut s,
        "INSERT INTO like_identity (code, price, qty) VALUES ('i1', 1, 1), ('i2', 2, 2)",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, code FROM like_identity ORDER BY id"),
        "10|i1\n15|i2"
    );
    // Verify GENERATED ALWAYS is enforced (cannot insert explicit id without OVERRIDING SYSTEM VALUE)
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO like_identity (id, code, price, qty) VALUES (99, 'i3', 1, 1)"
        ),
        "428C9"
    );
    // Parent's own sequence was unaffected and continues at 20!
    run(
        &mut s,
        "INSERT INTO parent (code, email, price, qty) VALUES ('p3', 'C@EX.COM', 1, 1)",
    );
    assert_eq!(
        rows(&mut s, "SELECT id FROM parent WHERE code = 'p3'"),
        "20"
    );

    // 3f. INCLUDING GENERATED: copies stored generated column expression!
    run(
        &mut s,
        "CREATE TABLE like_generated (LIKE parent INCLUDING GENERATED)",
    );
    run(
        &mut s,
        "INSERT INTO like_generated (id, code, price, qty) VALUES (1, 'g1', 7.50, 4)",
    );
    assert_eq!(
        rows(&mut s, "SELECT total FROM like_generated WHERE id = 1"),
        "30.00"
    );
}

#[test]
fn like_including_all_left_to_right_and_combined_elements() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE ref_tbl (rid INT PRIMARY KEY);
         CREATE TABLE src_a (
             a_id INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
             a_val INT NOT NULL DEFAULT 10 CHECK (a_val > 0),
             a_double INT GENERATED ALWAYS AS (a_val * 2) STORED,
             ref_id INT REFERENCES ref_tbl(rid)
         );
         CREATE INDEX src_a_val_idx ON src_a (a_val);
         CREATE TABLE src_b (
             b_code TEXT NOT NULL DEFAULT 'b',
             b_tag TEXT UNIQUE
         );",
    );

    // INCLUDING ALL EXCLUDING INDEXES (left-to-right override) + no-op PG options
    run(
        &mut s,
        "CREATE TABLE all_no_idx (
             LIKE src_a
                 INCLUDING ALL
                 EXCLUDING INDEXES
                 INCLUDING COMMENTS
                 INCLUDING COMPRESSION
                 INCLUDING STORAGE
                 INCLUDING STATISTICS
         )",
    );
    let t = table(&s, "all_no_idx");
    assert!(t.primary_key.is_empty());
    assert!(t.indexes.is_empty());
    assert!(t.foreign_keys.is_empty()); // FKs are never copied by LIKE
    assert_eq!(t.check_constraints.len(), 1);
    assert!(t.columns[0].identity.is_some());
    assert!(t.columns[1].default_expr.is_some());
    assert!(t.columns[2].generated_expr.is_some());

    // Works with identity + default + generated + check, and allows duplicate a_id (no PK)
    run(&mut s, "INSERT INTO all_no_idx (a_id) VALUES (1), (1)");
    assert_eq!(
        rows(&mut s, "SELECT a_id, a_val, a_double FROM all_no_idx"),
        "1|10|20\n1|10|20"
    );
    assert_eq!(
        code(&mut s, "INSERT INTO all_no_idx (a_val) VALUES (0)"),
        "23514"
    );

    // Combining multiple LIKEs with regular columns & constraints preserves exact column order
    // AND remaps secondary index column indices!
    run(
        &mut s,
        "CREATE TABLE combined (
             prefix TEXT NOT NULL DEFAULT 'pre',
             LIKE src_a INCLUDING DEFAULTS INCLUDING INDEXES INCLUDING GENERATED,
             mid INT DEFAULT 5,
             LIKE src_b INCLUDING DEFAULTS INCLUDING INDEXES,
             suffix INT NOT NULL DEFAULT 99,
             CONSTRAINT pos_suffix CHECK (suffix > 0)
         )",
    );
    let comb = table(&s, "combined");
    let col_names: Vec<&str> = comb.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        col_names,
        vec![
            "prefix", "a_id", "a_val", "a_double", "ref_id", "mid", "b_code", "b_tag", "suffix"
        ]
    );
    // Primary key remapped to index 1 (a_id), unique constraint remapped to index 7 (b_tag)
    assert_eq!(comb.primary_key, vec![1]);
    assert_eq!(comb.unique_constraints, vec![vec![7]]);
    // Secondary index on a_val remapped to column index 2!
    let val_idx = comb
        .indexes
        .iter()
        .find(|i| i.columns == vec![2])
        .expect("remapped secondary index on a_val");
    assert!(!val_idx.unique);

    run(
        &mut s,
        "INSERT INTO combined (a_id, b_tag) VALUES (1, 'tag1')",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT prefix, a_id, a_val, a_double, mid, b_code, b_tag, suffix FROM combined"
        ),
        "pre|1|10|20|5|b|tag1|99"
    );
    // Unique constraint from src_b enforced
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO combined (a_id, b_tag) VALUES (2, 'tag1')"
        ),
        "23505"
    );
    // Own check constraint enforced
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO combined (a_id, b_tag, suffix) VALUES (2, 'tag2', -1)"
        ),
        "23514"
    );
}

#[test]
fn like_errors_schemas_and_transactions() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE SCHEMA other;
         CREATE TABLE other.base (id INT PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE local_t (id INT PRIMARY KEY, extra INT);",
    );

    // Missing source table -> 42P01
    assert_eq!(
        code(&mut s, "CREATE TABLE bad (LIKE does_not_exist)"),
        "42P01"
    );

    // Duplicate column between regular column and LIKE -> 42701
    assert_eq!(
        code(&mut s, "CREATE TABLE dup1 (id INT, LIKE local_t)"),
        "42701"
    );

    // Duplicate column between two LIKEs -> 42701
    assert_eq!(
        code(&mut s, "CREATE TABLE dup2 (LIKE other.base, LIKE local_t)"),
        "42701"
    );

    // Multiple primary keys -> 42P16
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE multi_pk (my_id INT PRIMARY KEY, LIKE local_t INCLUDING INDEXES)"
        ),
        "42P16"
    );

    // Cross-schema LIKE
    run(
        &mut s,
        "CREATE TABLE from_other (LIKE other.base INCLUDING ALL)",
    );
    assert_eq!(
        exec_one(
            &mut s,
            "INSERT INTO from_other VALUES (1, 'ok') RETURNING id, name"
        )
        .rows
        .len(),
        1
    );

    // IF NOT EXISTS no-op on existing table
    run(
        &mut s,
        "CREATE TABLE IF NOT EXISTS from_other (LIKE local_t)",
    );
    let t = table(&s, "from_other");
    assert_eq!(t.columns[1].name, "name");

    // Rollback cleans up LIKE table and its sequences/indexes
    run(
        &mut s,
        "CREATE TABLE id_src (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY);
         BEGIN;
         CREATE TABLE tx_like (LIKE id_src INCLUDING ALL);
         INSERT INTO tx_like DEFAULT VALUES;
         ROLLBACK;",
    );
    assert_eq!(code(&mut s, "SELECT * FROM tx_like"), "42P01");
}

#[test]
fn review_regression_cases() {
    let st = store();
    let mut s = sess(&st);

    // 1. Cross-schema LIKE and CTAS preserve `public` enum types even when `search_path`
    // excludes `public` or shadows the enum name!
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('happy', 'calm');
         CREATE TABLE public.src_mood (id INT PRIMARY KEY, status mood NOT NULL);
         INSERT INTO public.src_mood VALUES (1, 'happy');
         CREATE SCHEMA other;
         CREATE TYPE other.mood AS ENUM ('x', 'y');
         SET search_path = other;",
    );
    run(&mut s, "CREATE TABLE dst_like (LIKE public.src_mood)");
    run(
        &mut s,
        "CREATE TABLE dst_ctas AS SELECT id, status FROM public.src_mood",
    );
    run(
        &mut s,
        "CREATE TABLE dst_ctas_nd AS SELECT id, status FROM public.src_mood WITH NO DATA",
    );
    // Both LIKE and CTAS tables keep public.mood (accepts 'calm', rejects 'x' from other.mood!)
    run(&mut s, "INSERT INTO other.dst_like VALUES (2, 'calm')");
    assert_eq!(
        code(&mut s, "INSERT INTO other.dst_like VALUES (3, 'x')"),
        "22P02"
    );
    run(&mut s, "INSERT INTO other.dst_ctas VALUES (2, 'calm')");
    assert_eq!(
        code(&mut s, "INSERT INTO other.dst_ctas VALUES (3, 'x')"),
        "22P02"
    );
    run(&mut s, "INSERT INTO other.dst_ctas_nd VALUES (1, 'happy')");
    assert_eq!(
        code(&mut s, "INSERT INTO other.dst_ctas_nd VALUES (2, 'x')"),
        "22P02"
    );
    run(&mut s, "SET search_path = public");

    // 2. Anonymous `record` pseudo-type rejected with 42P16 in CTAS
    assert_eq!(
        code(&mut s, "CREATE TABLE bad_rec AS SELECT ROW(1, 'a') AS r"),
        "42P16"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad_rec_arr AS SELECT ARRAY[ROW(1, 'a')] AS r"
        ),
        "42P16"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad_rec_nd AS SELECT ROW(1, 'a') AS r WITH NO DATA"
        ),
        "42P16"
    );

    // 3. Named CHECK constraint colliding with a UNIQUE constraint name on child auto-disambiguates
    run(
        &mut s,
        "CREATE TABLE chk_parent (x INT, CONSTRAINT shared_name CHECK (x > 0));
         CREATE TABLE chk_child (
             y INT,
             CONSTRAINT shared_name UNIQUE (y),
             LIKE chk_parent INCLUDING CONSTRAINTS
         );",
    );
    assert_eq!(
        code(&mut s, "INSERT INTO chk_child (y, x) VALUES (1, -5)"),
        "23514"
    );
    run(&mut s, "INSERT INTO chk_child (y, x) VALUES (1, 5)");
    assert_eq!(
        code(&mut s, "INSERT INTO chk_child (y, x) VALUES (1, 6)"),
        "23505"
    );

    // 4. Explicit cast modifiers preserved even when mixed with `*` in CTAS (WITH DATA & WITH NO DATA)
    run(
        &mut s,
        "CREATE TABLE base_mix (id INT);
         INSERT INTO base_mix VALUES (1);",
    );
    run(
        &mut s,
        "CREATE TABLE mix_cast AS
         SELECT *, 'happy'::mood AS m, 'abc'::VARCHAR(5) AS v, 1.25::NUMERIC(6, 2) AS n
         FROM base_mix",
    );
    let mix = table(&s, "mix_cast");
    assert_eq!(mix.columns[1].type_display.as_deref(), Some("mood"));
    assert_eq!(mix.columns[2].char_max_length, Some(5));
    assert_eq!(mix.columns[3].numeric_precision, Some(6));
    assert_eq!(mix.columns[3].numeric_scale, Some(2));
    assert_eq!(
        code(&mut s, "INSERT INTO mix_cast VALUES (2, 'bad', 'ok', 1.00)"),
        "22P02"
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO mix_cast VALUES (2, 'calm', 'toolong', 1.00)"
        ),
        "22001"
    );

    // 5. Parameterized CTAS, SELECT INTO UNLOGGED, WINDOW, and PL/pgSQL EXECUTE
    let stmt =
        kvist_sql::parse_one("CREATE TABLE param_ctas AS SELECT id FROM base_mix WHERE id = $1")
            .unwrap();
    let res = s
        .execute_typed(
            &stmt,
            &[kvist_sql::Value::Int64(1)],
            vec![Some(DataType::Int4)],
        )
        .unwrap();
    assert_eq!(res.command_tag, "SELECT 1");
    assert_eq!(rows(&mut s, "SELECT id FROM param_ctas"), "1");

    assert_eq!(
        code(&mut s, "SELECT * INTO UNLOGGED unl_t FROM base_mix"),
        "0A000"
    );

    run(
        &mut s,
        "SELECT id, count(*) OVER w AS cnt
         INTO win_into
         FROM base_mix
         WINDOW w AS ()",
    );
    assert_eq!(rows(&mut s, "SELECT id, cnt FROM win_into"), "1|1");

    run(
        &mut s,
        "DO $$
         DECLARE n INT;
         BEGIN
             EXECUTE 'SELECT * INTO exec_tbl FROM base_mix';
             EXECUTE 'SELECT count(*) FROM exec_tbl' INTO n;
             IF n <> 1 THEN
                 RAISE EXCEPTION 'expected 1, got %', n;
             END IF;
         END $$;",
    );
    assert_eq!(rows(&mut s, "SELECT id FROM exec_tbl"), "1");

    // 6. LIKE INCLUDING INDEXES with deferrable PK, UNIQUE NULLS NOT DISTINCT, and INCLUDE
    run(
        &mut s,
        "CREATE TABLE fancy_idx (
             id INT PRIMARY KEY DEFERRABLE INITIALLY DEFERRED,
             k TEXT UNIQUE NULLS NOT DISTINCT,
             payload TEXT
         );
         CREATE INDEX fancy_inc ON fancy_idx (id) INCLUDE (payload);",
    );
    run(
        &mut s,
        "CREATE TABLE fancy_copy (LIKE fancy_idx INCLUDING INDEXES)",
    );
    // NULLS NOT DISTINCT unique constraint copied: second NULL fails with 23505
    run(&mut s, "INSERT INTO fancy_copy VALUES (1, NULL, 'a')");
    assert_eq!(
        code(&mut s, "INSERT INTO fancy_copy VALUES (2, NULL, 'b')"),
        "23505"
    );
    // Deferrable PK copied: temporary duplicate within tx allowed until COMMIT
    run(
        &mut s,
        "BEGIN;
         INSERT INTO fancy_copy VALUES (1, 'u1', 'b');
         UPDATE fancy_copy SET id = 10 WHERE k = 'u1';
         COMMIT;",
    );
    assert_eq!(rows(&mut s, "SELECT count(*) FROM fancy_copy"), "2");
}
