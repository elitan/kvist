//! Integration tests for:
//! 1. `regexp_match(text, text [, text]) -> text[]` and regex flags
//! 2. `[NOT] DEFERRABLE [INITIALLY DEFERRED | INITIALLY IMMEDIATE]` on `UNIQUE` and `PRIMARY KEY`
//!    constraints, plus `SET CONSTRAINTS`
//! 3. Built-in set-returning / table functions (`jsonb_array_elements`, `jsonb_each`, etc.)
//!    inside `CREATE VIEW`, `WITH ... AS MATERIALIZED`, `CROSS JOIN LATERAL`, and `SELECT`

mod common;

use common::*;
use kvist_sql::{DataType, TableSchema, parse_sql};

// ---- 1. regexp_match ----

#[test]
fn regexp_match_semantics_and_flags() {
    let st = store();
    let mut s = sess(&st);

    // Capturing groups vs whole match vs optional non-participating group
    assert_eq!(
        q(
            &mut s,
            "SELECT regexp_match('foobarbequebaz', '(bar)(beque)')"
        ),
        "{bar,beque}"
    );
    assert_eq!(
        q(&mut s, "SELECT regexp_match('foobarbequebaz', 'barbeque')"),
        "{barbeque}"
    );
    assert_eq!(
        q(&mut s, "SELECT regexp_match('foo', '(f)(z)?')"),
        "{f,NULL}"
    );
    // No match and NULL arguments
    assert_eq!(q(&mut s, "SELECT regexp_match('hello', 'xyz')"), "NULL");
    assert_eq!(q(&mut s, "SELECT regexp_match(NULL, 'a')"), "NULL");
    assert_eq!(q(&mut s, "SELECT regexp_match('a', NULL)"), "NULL");
    assert_eq!(q(&mut s, "SELECT regexp_match('a', 'a', NULL)"), "NULL");

    // Flags: i, c, n/m, s, x, q
    assert_eq!(
        q(&mut s, "SELECT regexp_match('Hello', 'h(e)l', 'i')"),
        "{e}"
    );
    assert_eq!(
        q(&mut s, "SELECT regexp_match('Hello', 'h(e)l', 'c')"),
        "NULL"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT regexp_match(E'first\\nsecond', '^sec(ond)$', 'n')"
        ),
        "{ond}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT regexp_match(E'first\\nsecond', '^sec(ond)$', 'm')"
        ),
        "{ond}"
    );
    assert_eq!(
        q(&mut s, "SELECT regexp_match(E'a\\nb', 'a.b', 'n')"),
        "NULL"
    );
    assert_eq!(
        q(&mut s, "SELECT regexp_match(E'a\\nb', 'a.b', 's')"),
        "{\"a\nb\"}"
    );
    assert_eq!(
        q(&mut s, "SELECT regexp_match('abc123', 'a b c (\\d+)', 'x')"),
        "{123}"
    );
    assert_eq!(q(&mut s, "SELECT regexp_match('a.b', 'a.b', 'q')"), "{a.b}");
    // 'q' + 'x' must preserve literal spaces, and '#' comments in 'x' must not confuse translate()
    assert_eq!(
        q(&mut s, "SELECT regexp_match('a b', 'a b', 'qx')"),
        "{\"a b\"}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT regexp_match('abc123', E'abc # comment with [ and \\\\1\\n(\\\\d+)', 'x')"
        ),
        "{123}"
    );

    // Reject 'g' flag with SQLSTATE 22023
    let err = s
        .execute_sql("SELECT regexp_match('abc', 'a', 'g')")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "22023");
    assert!(
        err.to_string()
            .contains("regexp_match() does not support the \"global\" option"),
        "unexpected error: {err}"
    );

    // Invalid flag -> 22023, wrong arg count -> 42883
    assert_eq!(code(&mut s, "SELECT regexp_match('a', 'a', 'z')"), "22023");
    assert_eq!(code(&mut s, "SELECT regexp_match('a')"), "42883");
    assert_eq!(
        code(&mut s, "SELECT regexp_match('a', 'a', 'i', 'x')"),
        "42883"
    );
}

#[test]
fn regexp_match_in_generated_columns_check_where_and_expression_index() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        r"CREATE TABLE links (
            id INT PRIMARY KEY,
            url TEXT NOT NULL,
            slug TEXT GENERATED ALWAYS AS ((regexp_match(url, '/in/([^/?]+)/?'))[1]::text) STORED,
            item_id BIGINT GENERATED ALWAYS AS ((regexp_match(url, '/0-1/(\d+)/?'))[1]::bigint) STORED,
            CHECK (url ~ '^https?://' AND (regexp_match(url, '://([^/]+)'))[1] IS NOT NULL)
        );
        CREATE INDEX idx_links_slug ON links (((regexp_match(url, '/in/([^/?]+)/?'))[1]));
        INSERT INTO links (id, url) VALUES
            (1, 'https://example.com/in/alice-smith/?ref=1'),
            (2, 'https://example.com/0-1/9876543210/detail'),
            (3, 'https://example.com/other');",
    );

    assert_eq!(
        q(&mut s, "SELECT id, slug, item_id FROM links ORDER BY id"),
        "1|alice-smith|NULL;2|NULL|9876543210;3|NULL|NULL"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM links WHERE (regexp_match(url, '/in/([^/?]+)/?'))[1] = 'alice-smith'"
        ),
        "1"
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM links WHERE item_id = 9876543210"),
        "2"
    );
    // CHECK rejects invalid URL
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO links (id, url) VALUES (4, 'not-a-url')"
        ),
        "23514"
    );
}

// ---- 2. Deferrable UNIQUE and PRIMARY KEY constraints ----

#[test]
fn deferrable_unique_swap_commit_failure_rollback_and_catalog() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (
            id INT PRIMARY KEY,
            pos INT NOT NULL,
            code TEXT UNIQUE DEFERRABLE INITIALLY IMMEDIATE,
            CONSTRAINT items_pos_uq UNIQUE (pos) DEFERRABLE INITIALLY DEFERRED
        );
        INSERT INTO items VALUES (1, 10, 'a'), (2, 20, 'b');",
    );

    // Catalog exposure: pg_constraint, pg_get_constraintdef, information_schema.table_constraints
    assert_eq!(
        q(
            &mut s,
            "SELECT conname, condeferrable, condeferred, pg_get_constraintdef(oid)
             FROM pg_constraint
             WHERE conrelid = 'items'::regclass
             ORDER BY conname"
        ),
        "items_code_key|t|f|UNIQUE (code) DEFERRABLE;\
         items_pkey|f|f|PRIMARY KEY (id);\
         items_pos_uq|t|t|UNIQUE (pos) DEFERRABLE INITIALLY DEFERRED"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT constraint_name, is_deferrable, initially_deferred
             FROM information_schema.table_constraints
             WHERE table_name = 'items'
             ORDER BY constraint_name"
        ),
        "items_code_key|YES|NO;items_pkey|NO|NO;items_pos_uq|YES|YES"
    );

    // Autocommit rejects duplicates immediately even on INITIALLY DEFERRED
    assert_eq!(
        code(&mut s, "INSERT INTO items VALUES (3, 10, 'c')"),
        "23505"
    );
    assert_eq!(
        code(&mut s, "UPDATE items SET pos = 20 WHERE id = 1"),
        "23505"
    );

    // Single-statement swap succeeds on BOTH INITIALLY DEFERRED and INITIALLY IMMEDIATE (autocommit)
    run(&mut s, "UPDATE items SET pos = 30 - pos");
    assert_eq!(
        q(&mut s, "SELECT id, pos FROM items ORDER BY id"),
        "1|20;2|10"
    );
    run(
        &mut s,
        "UPDATE items SET code = CASE WHEN id = 1 THEN 'b' ELSE 'a' END",
    );
    assert_eq!(
        q(&mut s, "SELECT id, code FROM items ORDER BY id"),
        "1|b;2|a"
    );

    // Multi-statement swap inside explicit transaction on INITIALLY DEFERRED succeeds at COMMIT
    run(
        &mut s,
        "BEGIN;
         UPDATE items SET pos = 10 WHERE id = 1;
         UPDATE items SET pos = 20 WHERE id = 2;
         COMMIT;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, pos FROM items ORDER BY id"),
        "1|10;2|20"
    );

    // Unresolved duplicate fails at COMMIT with 23505 and rolls back all changes
    run(
        &mut s,
        "BEGIN;
         UPDATE items SET pos = 20 WHERE id = 1;",
    );
    assert_eq!(code(&mut s, "COMMIT"), "23505");
    assert_eq!(
        q(&mut s, "SELECT id, pos FROM items ORDER BY id"),
        "1|10;2|20"
    );

    // INITIALLY IMMEDIATE rejects multi-statement duplicate immediately unless deferred via SET CONSTRAINTS
    run(&mut s, "BEGIN");
    assert_eq!(
        code(&mut s, "UPDATE items SET code = 'a' WHERE id = 1"),
        "23505"
    );
    run(&mut s, "ROLLBACK");

    // SET CONSTRAINTS ... DEFERRED allows swapping an INITIALLY IMMEDIATE constraint
    run(
        &mut s,
        "BEGIN;
         SET CONSTRAINTS items_code_key DEFERRED;
         UPDATE items SET code = 'a' WHERE id = 1;
         UPDATE items SET code = 'b' WHERE id = 2;
         SET CONSTRAINTS items_code_key IMMEDIATE;
         COMMIT;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, code FROM items ORDER BY id"),
        "1|a;2|b"
    );

    // SET CONSTRAINTS ... IMMEDIATE while duplicate exists fails immediately and aborts tx
    run(
        &mut s,
        "BEGIN;
         UPDATE items SET pos = 20 WHERE id = 1;",
    );
    assert_eq!(
        code(&mut s, "SET CONSTRAINTS items_pos_uq IMMEDIATE"),
        "23505"
    );
    assert_eq!(code(&mut s, "SELECT 1"), "25P02");
    run(&mut s, "ROLLBACK");
    assert_eq!(
        q(&mut s, "SELECT id, pos FROM items ORDER BY id"),
        "1|10;2|20"
    );

    // SET CONSTRAINTS errors: non-deferrable -> 42809, nonexistent -> 42704
    run(&mut s, "BEGIN");
    assert_eq!(code(&mut s, "SET CONSTRAINTS items_pkey DEFERRED"), "42809");
    run(&mut s, "ROLLBACK");
    run(&mut s, "BEGIN");
    assert_eq!(
        code(&mut s, "SET CONSTRAINTS no_such_con DEFERRED"),
        "42704"
    );
    run(&mut s, "ROLLBACK");

    // SAVEPOINT rollback clears deferred unique violation recorded after the savepoint
    run(
        &mut s,
        "BEGIN;
         SAVEPOINT sp1;
         INSERT INTO items VALUES (3, 10, 'c');
         ROLLBACK TO SAVEPOINT sp1;
         INSERT INTO items VALUES (3, 30, 'c');
         COMMIT;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, pos, code FROM items ORDER BY id"),
        "1|10|a;2|20|b;3|30|c"
    );

    // ON CONFLICT rejects deferrable constraints as arbiters
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO items VALUES (4, 10, 'd') ON CONFLICT ON CONSTRAINT items_pos_uq DO NOTHING"
        ),
        "55000"
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO items VALUES (4, 10, 'd') ON CONFLICT (pos) DO NOTHING"
        ),
        "55000"
    );
}

#[test]
fn deferrable_primary_key_and_alter_table_add_constraint() {
    let st = store();
    let mut s = sess(&st);

    // Invalid deferrability combinations -> 42601
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad1 (id INT PRIMARY KEY NOT DEFERRABLE INITIALLY DEFERRED)"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad2 (id INT UNIQUE INITIALLY DEFERRED)"
        ),
        "42601"
    );

    // Column-level deferrable PRIMARY KEY
    run(
        &mut s,
        "CREATE TABLE nodes (
            id INT PRIMARY KEY DEFERRABLE INITIALLY DEFERRED,
            label TEXT NOT NULL
        );
        INSERT INTO nodes VALUES (1, 'first'), (2, 'second');",
    );

    // Verify pg_index does NOT list the backing index twice
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_index WHERE indrelid = 'nodes'::regclass"
        ),
        "1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT conname, condeferrable, condeferred, pg_get_constraintdef(oid)
             FROM pg_constraint WHERE conrelid = 'nodes'::regclass"
        ),
        "nodes_pkey|t|t|PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED"
    );

    // Multi-statement PK swap inside explicit transaction!
    run(
        &mut s,
        "BEGIN;
         UPDATE nodes SET id = 2 WHERE label = 'first';
         UPDATE nodes SET id = 1 WHERE label = 'second';
         COMMIT;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, label FROM nodes ORDER BY id"),
        "1|second;2|first"
    );
    // Point lookup & range scan still work via backing B-Tree index
    assert_eq!(q(&mut s, "SELECT label FROM nodes WHERE id = 2"), "first");

    // Unresolved duplicate PK fails at COMMIT and rolls back
    run(
        &mut s,
        "BEGIN;
         INSERT INTO nodes VALUES (1, 'dup');",
    );
    assert_eq!(code(&mut s, "COMMIT"), "23505");
    assert_eq!(
        q(&mut s, "SELECT id, label FROM nodes ORDER BY id"),
        "1|second;2|first"
    );

    // Cannot DROP INDEX directly on PK constraint; ALTER TABLE DROP CONSTRAINT works
    assert_eq!(code(&mut s, "DROP INDEX nodes_pkey"), "2BP01");
    run(&mut s, "ALTER TABLE nodes DROP CONSTRAINT nodes_pkey");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_constraint WHERE conrelid = 'nodes'::regclass"
        ),
        "0"
    );

    // ALTER TABLE ADD CONSTRAINT ... PRIMARY KEY / UNIQUE DEFERRABLE INITIALLY DEFERRED
    run(
        &mut s,
        "ALTER TABLE nodes ADD CONSTRAINT nodes_id_pk PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED;
         ALTER TABLE nodes ADD CONSTRAINT nodes_label_uq UNIQUE (label) DEFERRABLE INITIALLY DEFERRED;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT conname, condeferrable, condeferred, pg_get_constraintdef(oid)
             FROM pg_constraint WHERE conrelid = 'nodes'::regclass ORDER BY conname"
        ),
        "nodes_id_pk|t|t|PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED;\
         nodes_label_uq|t|t|UNIQUE (label) DEFERRABLE INITIALLY DEFERRED"
    );

    // Swap both PK and UNIQUE inside one transaction using SET CONSTRAINTS ALL
    run(
        &mut s,
        "BEGIN;
         SET CONSTRAINTS ALL DEFERRED;
         UPDATE nodes SET id = 10, label = 'first' WHERE id = 1;
         UPDATE nodes SET id = 1, label = 'second' WHERE id = 2;
         UPDATE nodes SET id = 2 WHERE id = 10;
         SET CONSTRAINTS ALL IMMEDIATE;
         COMMIT;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, label FROM nodes ORDER BY id"),
        "1|second;2|first"
    );

    // Adding a deferrable PK/UNIQUE to a table with existing duplicates still fails immediately
    run(
        &mut s,
        "CREATE TABLE dups (a INT, b INT);
         INSERT INTO dups VALUES (1, 10), (1, 20);",
    );
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE dups ADD CONSTRAINT dups_pk PRIMARY KEY (a) DEFERRABLE INITIALLY DEFERRED"
        ),
        "23505"
    );
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE dups ADD CONSTRAINT dups_uq UNIQUE (a) DEFERRABLE INITIALLY DEFERRED"
        ),
        "23505"
    );
}

#[test]
fn table_schema_json_backward_compat_without_deferrable_fields() {
    // Old stored catalog JSON without pk_deferrable, pk_initially_deferred, pk_index_id,
    // or IndexSchema::deferrable / initially_deferred must decode cleanly.
    let legacy_json = r#"{
        "id": 1,
        "schema": "public",
        "name": "legacy",
        "columns": [
            {"name": "id", "data_type": "Int4", "nullable": false, "primary_key": true, "unique": false, "auto_increment": false},
            {"name": "u", "data_type": "Int4", "nullable": true, "primary_key": false, "unique": true, "auto_increment": false}
        ],
        "primary_key": [0],
        "unique_constraints": [[1]],
        "unique_names": ["legacy_u_key"],
        "foreign_keys": [],
        "check_constraints": [],
        "check_names": [],
        "indexes": [
            {"id": 1, "name": "legacy_u_key", "columns": [1], "unique": true, "method": "BTree"}
        ]
    }"#;
    let schema: TableSchema = serde_json::from_str(legacy_json).expect("decode legacy schema");
    assert!(!schema.pk_deferrable);
    assert!(!schema.pk_initially_deferred);
    assert_eq!(schema.pk_index_id, None);
    assert!(schema.has_pk_row_key());
    assert!(!schema.indexes[0].deferrable);
    assert!(!schema.indexes[0].initially_deferred);
}

// ---- 3. Set-returning / table functions in CREATE VIEW, WITH MATERIALIZED, LATERAL ----

#[test]
fn create_view_with_materialized_cte_and_cross_join_lateral_jsonb_array_elements() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        r#"CREATE TABLE docs (id INT PRIMARY KEY, a JSONB);
           INSERT INTO docs VALUES
               (1, '[{"k": "alpha"}, {"k": "beta"}]'::jsonb),
               (2, NULL),
               (3, '[]'::jsonb),
               (4, '[{"k": "gamma"}]'::jsonb);
           CREATE OR REPLACE VIEW v AS
           WITH c AS MATERIALIZED (SELECT a FROM docs)
           SELECT item ->> 'k' AS k
           FROM c
           CROSS JOIN LATERAL jsonb_array_elements(coalesce(c.a, '[]'::jsonb)) item;"#,
    );

    assert_eq!(q(&mut s, "SELECT k FROM v ORDER BY k"), "alpha;beta;gamma");
    // View metadata describes the output column accurately
    assert_eq!(
        q(
            &mut s,
            "SELECT column_name, data_type FROM information_schema.columns
             WHERE table_name = 'v'"
        ),
        "k|text"
    );
    // LEFT JOIN LATERAL preserves NULL/empty rows
    run(
        &mut s,
        r#"CREATE OR REPLACE VIEW v_left AS
           WITH c AS MATERIALIZED (SELECT id, a FROM docs)
           SELECT c.id, item ->> 'k' AS k
           FROM c
           LEFT JOIN LATERAL jsonb_array_elements(coalesce(c.a, '[]'::jsonb)) item ON true;"#,
    );
    assert_eq!(
        q(&mut s, "SELECT id, k FROM v_left ORDER BY id, k"),
        "1|alpha;1|beta;2|NULL;3|NULL;4|gamma"
    );
}

#[test]
fn builtin_srfs_in_views_lateral_and_select() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        r#"CREATE TABLE payloads (id INT PRIMARY KEY, arr JSONB, obj JSONB, txt TEXT);
           INSERT INTO payloads VALUES
               (1, '["x", 42, null]'::jsonb, '{"a": 1, "b": "two"}'::jsonb, 'one,two,,four'),
               (2, '[]'::jsonb, '{}'::jsonb, 'solo');"#,
    );

    // jsonb_array_elements_text + json_array_elements + json_array_elements_text with ORDINALITY
    run(
        &mut s,
        "CREATE VIEW v_arr_text AS
         SELECT p.id, e.val, e.ord
         FROM payloads p
         CROSS JOIN LATERAL jsonb_array_elements_text(p.arr) WITH ORDINALITY AS e(val, ord);

         CREATE VIEW v_json_arr AS
         SELECT value FROM json_array_elements('[10, 20]'::jsonb);

         CREATE VIEW v_json_arr_text AS
         SELECT value FROM json_array_elements_text('[\"hi\", 99]'::jsonb);",
    );
    assert_eq!(
        q(&mut s, "SELECT id, val, ord FROM v_arr_text ORDER BY ord"),
        "1|x|1;1|42|2;1|NULL|3"
    );
    assert_eq!(q(&mut s, "SELECT value FROM v_json_arr"), "10;20");
    assert_eq!(q(&mut s, "SELECT value FROM v_json_arr_text"), "hi;99");

    // jsonb_each, jsonb_each_text, json_each, json_each_text, jsonb_object_keys, json_object_keys
    run(
        &mut s,
        "CREATE VIEW v_each AS
         SELECT p.id, e.key, e.value
         FROM payloads p
         CROSS JOIN LATERAL jsonb_each(p.obj) e;

         CREATE VIEW v_each_text AS
         SELECT p.id, k, v
         FROM payloads p
         CROSS JOIN LATERAL jsonb_each_text(p.obj) AS e(k, v);

         CREATE VIEW v_keys AS
         SELECT p.id, k
         FROM payloads p
         CROSS JOIN LATERAL jsonb_object_keys(p.obj) k;",
    );
    assert_eq!(
        q(&mut s, "SELECT id, key, value FROM v_each ORDER BY key"),
        "1|a|1;1|b|\"two\""
    );
    assert_eq!(
        q(&mut s, "SELECT id, k, v FROM v_each_text ORDER BY k"),
        "1|a|1;1|b|two"
    );
    assert_eq!(q(&mut s, "SELECT id, k FROM v_keys ORDER BY k"), "1|a;1|b");
    assert_eq!(
        q(
            &mut s,
            "SELECT key, value FROM json_each_text('{\"x\": true, \"y\": null}'::jsonb) ORDER BY key"
        ),
        "x|true;y|NULL"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT json_object_keys FROM json_object_keys('{\"m\": 1, \"n\": 2}'::jsonb) ORDER BY 1"
        ),
        "m;n"
    );

    // regexp_matches (must return text[] per row, NOT flatten!) and string_to_table in views
    run(
        &mut s,
        r"CREATE VIEW v_re AS
          SELECT m[1] AS k, m[2] AS v
          FROM regexp_matches('a=1;b=2;c=3', '([a-z])=(\d+)', 'g') AS m;

          CREATE VIEW v_split AS
          SELECT p.id, tok
          FROM payloads p
          CROSS JOIN LATERAL string_to_table(p.txt, ',', '') AS tok;",
    );
    assert_eq!(q(&mut s, "SELECT k, v FROM v_re ORDER BY k"), "a|1;b|2;c|3");
    assert_eq!(
        q(&mut s, "SELECT id, tok FROM v_split ORDER BY id, tok"),
        "1|four;1|one;1|two;1|NULL;2|solo"
    );
    // string_to_table with NULL delimiter splits into chars; empty string always yields 0 rows
    assert_eq!(
        q(&mut s, "SELECT * FROM string_to_table('ab', NULL)"),
        "a;b"
    );
    assert_eq!(q(&mut s, "SELECT * FROM string_to_table('', '')"), "");
    assert_eq!(q(&mut s, "SELECT * FROM string_to_table('', NULL)"), "");
    // Implicit LATERAL (comma join without explicit LATERAL keyword)
    assert_eq!(
        q(
            &mut s,
            "SELECT p.id, v FROM payloads p, jsonb_array_elements_text(p.arr) v WHERE p.id = 1"
        ),
        "1|x;1|42;1|NULL"
    );

    // unnest and generate_series inside CREATE VIEW with WITH MATERIALIZED + LATERAL
    run(
        &mut s,
        "CREATE VIEW v_unnest_series AS
         WITH c AS MATERIALIZED (SELECT id FROM payloads)
         SELECT c.id, g, u
         FROM c
         CROSS JOIN LATERAL generate_series(1, c.id) g
         CROSS JOIN LATERAL unnest(ARRAY['a', 'b']) u;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id, g, u FROM v_unnest_series ORDER BY id, g, u"
        ),
        "1|1|a;1|1|b;2|1|a;2|1|b;2|2|a;2|2|b"
    );

    // SRFs in SELECT target list
    assert_eq!(
        q(
            &mut s,
            "SELECT id, jsonb_array_elements_text(arr) FROM payloads WHERE id = 1"
        ),
        "1|x;1|42;1|NULL"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT regexp_matches('a1 b2', '([a-z])(\\d)', 'g')"
        ),
        "{a,1};{b,2}"
    );

    // Error cases
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_array_elements('{\"a\":1}'::jsonb)"
        ),
        "22023"
    );
    assert_eq!(
        code(&mut s, "SELECT * FROM jsonb_each('[1,2]'::jsonb)"),
        "22023"
    );
    assert_eq!(
        code(&mut s, "SELECT * FROM jsonb_object_keys('42'::jsonb)"),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE VIEW bad_srf AS SELECT * FROM jsonb_array_elements()"
        ),
        "42883"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad_chk (a JSONB CHECK (jsonb_array_elements(a) IS NOT NULL))"
        ),
        "0A000"
    );
}

#[test]
fn deferrable_savepoint_set_constraints_and_edge_cases() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE sp_t (
            id INT PRIMARY KEY DEFERRABLE INITIALLY DEFERRED,
            v INT
        );",
    );

    // pg_index.indimmediate must be false for deferrable PK/UNIQUE
    assert_eq!(
        q(
            &mut s,
            "SELECT indimmediate FROM pg_index WHERE indrelid = 'sp_t'::regclass"
        ),
        "f"
    );

    // ROLLBACK TO SAVEPOINT after SET CONSTRAINTS ALL IMMEDIATE must restore deferred checks!
    run(
        &mut s,
        "BEGIN;
         INSERT INTO sp_t VALUES (1, 10), (1, 20);
         SAVEPOINT sp;
         DELETE FROM sp_t WHERE v = 20;
         SET CONSTRAINTS ALL IMMEDIATE;
         ROLLBACK TO SAVEPOINT sp;",
    );
    assert_eq!(code(&mut s, "COMMIT"), "23505");
    assert_eq!(q(&mut s, "SELECT count(*) FROM sp_t"), "0");

    // UNIQUE NULLS NOT DISTINCT + DEFERRABLE INITIALLY DEFERRED
    run(
        &mut s,
        "CREATE TABLE nnd (
            id INT PRIMARY KEY,
            u INT UNIQUE NULLS NOT DISTINCT DEFERRABLE INITIALLY DEFERRED
        );
        BEGIN;
        INSERT INTO nnd VALUES (1, NULL), (2, NULL);
        UPDATE nnd SET u = 2 WHERE id = 2;
        COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT id, u FROM nnd ORDER BY id"), "1|NULL;2|2");
    run(
        &mut s,
        "BEGIN;
         INSERT INTO nnd VALUES (3, NULL);",
    );
    assert_eq!(code(&mut s, "COMMIT"), "23505");

    // Foreign keys cannot reference a DEFERRABLE PK/UNIQUE constraint (matches PostgreSQL)
    assert_eq!(
        code(&mut s, "CREATE TABLE fk_child (p INT REFERENCES sp_t(id))"),
        "42830"
    );

    // Schema scoping of unqualified SET CONSTRAINTS respects search_path
    run(
        &mut s,
        "CREATE SCHEMA other_s;
         CREATE TABLE other_s.sc (id INT PRIMARY KEY, u INT, CONSTRAINT shared_uq UNIQUE (u) DEFERRABLE INITIALLY IMMEDIATE);
         CREATE TABLE public.sc (id INT PRIMARY KEY, u INT, CONSTRAINT shared_uq UNIQUE (u) DEFERRABLE INITIALLY IMMEDIATE);
         INSERT INTO other_s.sc VALUES (1, 10);
         INSERT INTO public.sc VALUES (1, 10);
         BEGIN;
         SET CONSTRAINTS shared_uq DEFERRED;
         INSERT INTO public.sc VALUES (2, 10);",
    );
    // other_s.sc is NOT in search_path, so its shared_uq remains IMMEDIATE!
    assert_eq!(
        code(&mut s, "INSERT INTO other_s.sc VALUES (2, 10)"),
        "23505"
    );
    run(&mut s, "ROLLBACK");

    // Concurrent transactions inserting the same deferred PK value conflict at COMMIT
    let mut s1 = sess(&st);
    let mut s2 = sess(&st);
    run(
        &mut s1,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; INSERT INTO sp_t VALUES (99, 1);",
    );
    run(
        &mut s2,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; INSERT INTO sp_t VALUES (99, 2); COMMIT;",
    );
    assert_eq!(code(&mut s1, "COMMIT"), "23505");

    // Built-in multi-column SRF in PL/pgSQL binds its own output columns, not PL/pgSQL variables
    run(
        &mut s,
        r"CREATE FUNCTION read_each(j JSONB) RETURNS TEXT LANGUAGE plpgsql AS $$
          DECLARE
              key TEXT := 'shadowed';
              res TEXT := '';
          BEGIN
              SELECT string_agg(e.key || '=' || e.value, ',' ORDER BY e.key)
              INTO res
              FROM jsonb_each_text(j) e;
              RETURN res;
          END;
          $$;",
    );
    assert_eq!(
        q(&mut s, r#"SELECT read_each('{"a": 1, "b": 2}'::jsonb)"#),
        "a=1,b=2"
    );
}

fn col_names(s: &mut kvist_sql::Session, sql: &str) -> Vec<String> {
    let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    res.last()
        .unwrap()
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect()
}

fn describe_col_names(s: &kvist_sql::Session, sql: &str) -> Vec<String> {
    let stmt = kvist_sql::parse_one(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    s.describe(&stmt, &[]).into_iter().map(|c| c.name).collect()
}

#[test]
fn srf_out_parameter_column_names_and_scalar_aliases() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        r#"CREATE TABLE items (id INT PRIMARY KEY, tags JSONB NOT NULL);
           INSERT INTO items VALUES (1, '["a", "b"]'::jsonb);"#,
    );

    // Issue #518: all four json[b]_array_elements[_text] functions preserve OUT `value` when aliased without a column list
    for (sql, expected) in [
        (
            "SELECT t.value FROM items i CROSS JOIN LATERAL jsonb_array_elements_text(i.tags) AS t",
            "a;b",
        ),
        (
            "SELECT t.value FROM items i CROSS JOIN LATERAL jsonb_array_elements(i.tags) AS t",
            "\"a\";\"b\"",
        ),
        (
            "SELECT t.value FROM items i CROSS JOIN LATERAL json_array_elements_text(i.tags::json) AS t",
            "a;b",
        ),
        (
            "SELECT t.value FROM items i CROSS JOIN LATERAL json_array_elements(i.tags::json) AS t",
            "\"a\";\"b\"",
        ),
    ] {
        assert_eq!(q(&mut s, sql), expected, "{sql}");
        assert_eq!(col_names(&mut s, sql), vec!["value"], "{sql}");
        assert_eq!(describe_col_names(&s, sql), vec!["value"], "{sql}");
    }

    // SELECT * exposes `value` (NOT the table alias `t`) in both execution and Describe (RowDescription)
    for func in [
        "jsonb_array_elements_text(i.tags)",
        "jsonb_array_elements(i.tags)",
        "json_array_elements_text(i.tags::json)",
        "json_array_elements(i.tags::json)",
    ] {
        let sql = format!("SELECT * FROM items i CROSS JOIN LATERAL {func} AS t");
        assert_eq!(
            col_names(&mut s, &sql),
            vec!["id", "tags", "value"],
            "{sql}"
        );
        assert_eq!(
            describe_col_names(&s, &sql),
            vec!["id", "tags", "value"],
            "{sql}"
        );
    }

    // Qualified wildcard `t.*`, unqualified `value`, and bare scalar alias `t`
    assert_eq!(
        q(
            &mut s,
            "SELECT t.value, value, t.*, t, t || '!' FROM items i CROSS JOIN LATERAL jsonb_array_elements_text(i.tags) AS t"
        ),
        "a|a|a|a|a!;b|b|b|b|b!"
    );
    assert_eq!(
        col_names(
            &mut s,
            "SELECT t.value, value, t.*, t FROM items i CROSS JOIN LATERAL jsonb_array_elements_text(i.tags) AS t"
        ),
        vec!["value", "value", "value", "t"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT pg_typeof(t), to_jsonb(t), to_jsonb(t.*) FROM jsonb_array_elements_text('[\"a\"]'::jsonb) AS t"
        ),
        "text|\"a\"|\"a\""
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(t), count(t.*) FROM jsonb_array_elements_text('[\"a\", null]'::jsonb) AS t"
        ),
        "1|1"
    );
    // `t.t` does not exist when the column is `value`; `(t).value` fails because `t` is scalar text
    assert_eq!(
        code(
            &mut s,
            "SELECT t.t FROM items i CROSS JOIN LATERAL jsonb_array_elements_text(i.tags) AS t"
        ),
        "42703"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT (t).value FROM items i CROSS JOIN LATERAL jsonb_array_elements_text(i.tags) AS t"
        ),
        "42809"
    );

    // Bare (unaliased) call exposes `value`, qualifier is function name, bare function name resolves to scalar
    assert_eq!(
        col_names(
            &mut s,
            "SELECT * FROM jsonb_array_elements_text('[\"a\"]'::jsonb)"
        ),
        vec!["value"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT value, jsonb_array_elements_text.value, jsonb_array_elements_text FROM jsonb_array_elements_text('[\"a\"]'::jsonb)"
        ),
        "a|a|a"
    );
    assert_eq!(
        col_names(
            &mut s,
            "SELECT jsonb_array_elements_text FROM jsonb_array_elements_text('[\"a\"]'::jsonb)"
        ),
        vec!["jsonb_array_elements_text"]
    );

    // Explicit column alias overrides OUT parameter name; bare `t` still resolves to scalar
    assert_eq!(
        col_names(
            &mut s,
            "SELECT * FROM jsonb_array_elements_text('[\"a\"]'::jsonb) AS t(v)"
        ),
        vec!["v"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t, t.v, v, pg_typeof(t) FROM jsonb_array_elements_text('[\"a\"]'::jsonb) AS t(v) WHERE t = 'a'"
        ),
        "a|a|a|text"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT t.value FROM jsonb_array_elements_text('[\"a\"]'::jsonb) AS t(v)"
        ),
        "42703"
    );

    // WITH ORDINALITY: preserves `value` + `ordinality`, and bare `t` becomes a 2-column composite record
    assert_eq!(
        col_names(
            &mut s,
            "SELECT * FROM jsonb_array_elements_text('[\"a\", \"b\"]'::jsonb) WITH ORDINALITY AS t"
        ),
        vec!["value", "ordinality"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t.value, t.ordinality, t, pg_typeof(t) FROM jsonb_array_elements_text('[\"a\", \"b\"]'::jsonb) WITH ORDINALITY AS t"
        ),
        "a|1|(a,1)|record;b|2|(b,2)|record"
    );
    assert_eq!(
        col_names(
            &mut s,
            "SELECT * FROM jsonb_array_elements_text('[\"a\"]'::jsonb) WITH ORDINALITY AS t(v)"
        ),
        vec!["v", "ordinality"]
    );
    assert_eq!(
        col_names(
            &mut s,
            "SELECT * FROM jsonb_array_elements_text('[\"a\"]'::jsonb) WITH ORDINALITY AS t(v, ord)"
        ),
        vec!["v", "ord"]
    );

    // Built-in SRFs WITHOUT OUT parameters still name their column after the table alias (or function name if bare)
    for (sql, expected_cols) in [
        (
            "SELECT * FROM jsonb_object_keys('{\"a\":1}'::jsonb) AS t",
            vec!["t"],
        ),
        (
            "SELECT * FROM jsonb_object_keys('{\"a\":1}'::jsonb)",
            vec!["jsonb_object_keys"],
        ),
        (
            "SELECT * FROM jsonb_object_keys('{\"a\":1}'::jsonb) WITH ORDINALITY AS t",
            vec!["t", "ordinality"],
        ),
        (
            "SELECT * FROM json_object_keys('{\"a\":1}'::json) AS t",
            vec!["t"],
        ),
        (
            "SELECT * FROM jsonb_path_query('{\"a\":1}'::jsonb, '$.a') AS t",
            vec!["t"],
        ),
        ("SELECT * FROM regexp_matches('abc', '(a)') AS t", vec!["t"]),
        (
            "SELECT * FROM regexp_split_to_table('a,b', ',') AS t",
            vec!["t"],
        ),
        ("SELECT * FROM string_to_table('a,b', ',') AS t", vec!["t"]),
        ("SELECT * FROM unnest(ARRAY[1, 2]) AS t", vec!["t"]),
        (
            "SELECT * FROM unnest(ARRAY[1, 2]) WITH ORDINALITY AS t",
            vec!["t", "ordinality"],
        ),
        (
            "SELECT * FROM unnest(ARRAY[1, 2], ARRAY['a', 'b']) AS t",
            vec!["unnest", "unnest"],
        ),
        ("SELECT * FROM generate_series(1, 2) AS t", vec!["t"]),
        (
            "SELECT * FROM generate_subscripts(ARRAY[1, 2], 1) AS t",
            vec!["t"],
        ),
        // pg_partition_ancestors has OUT `relid` in pg_proc
        (
            "SELECT * FROM pg_partition_ancestors('items'::regclass) AS a",
            vec!["relid"],
        ),
        (
            "SELECT * FROM pg_partition_ancestors('items'::regclass)",
            vec!["relid"],
        ),
    ] {
        assert_eq!(col_names(&mut s, sql), expected_cols, "{sql}");
        assert_eq!(describe_col_names(&s, sql), expected_cols, "{sql}");
    }

    // Scalar alias also works on unnest/generate_series with explicit column alias
    assert_eq!(
        q(
            &mut s,
            "SELECT t, t.v, pg_typeof(t) FROM unnest(ARRAY['a']) AS t(v)"
        ),
        "a|a|text"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t, t.v, pg_typeof(t) FROM generate_series(1, 2) AS t(v)"
        ),
        "1|1|integer;2|2|integer"
    );

    // pg_proc exposes accurate proargmodes and proargnames for built-in SRFs with OUT params
    assert_eq!(
        q(
            &mut s,
            "SELECT proname, proargmodes, proargnames
             FROM pg_proc
             WHERE proname IN (
                 'jsonb_array_elements', 'jsonb_array_elements_text',
                 'json_array_elements', 'json_array_elements_text',
                 'jsonb_each', 'jsonb_each_text', 'jsonb_object_keys',
                 'pg_partition_ancestors'
             )
             ORDER BY proname"
        ),
        "json_array_elements|{i,o}|{from_json,value};\
         json_array_elements_text|{i,o}|{from_json,value};\
         jsonb_array_elements|{i,o}|{from_json,value};\
         jsonb_array_elements_text|{i,o}|{from_json,value};\
         jsonb_each|{i,o,o}|{from_json,key,value};\
         jsonb_each_text|{i,o,o}|{from_json,key,value};\
         jsonb_object_keys|NULL|NULL;\
         pg_partition_ancestors|{i,o}|{partitionid,relid}"
    );
}

#[test]
fn srf_out_columns_udf_lateral_views_ctes_prepare_and_shadowing() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        r#"CREATE TYPE single_c AS (x INT);
           CREATE TABLE jtest (id INT PRIMARY KEY, arr JSONB);
           INSERT INTO jtest VALUES
               (1, '[null]'::jsonb),
               (2, '[]'::jsonb),
               (3, '["x", "y"]'::jsonb);
           CREATE TABLE shadow_t (id INT PRIMARY KEY, t TEXT, tags JSONB);
           INSERT INTO shadow_t VALUES (1, 'from_col', '["from_srf"]'::jsonb);

           CREATE FUNCTION f_out_named(OUT x INT) RETURNS SETOF INT LANGUAGE sql AS 'SELECT 1 UNION ALL SELECT 2';
           CREATE FUNCTION f_out_unnamed(OUT INT) RETURNS SETOF INT LANGUAGE sql AS 'SELECT 1 UNION ALL SELECT 2';
           CREATE FUNCTION f_table_one() RETURNS TABLE(x INT) LANGUAGE sql AS 'SELECT 1 UNION ALL SELECT 2';
           CREATE FUNCTION f_ret_comp() RETURNS SETOF single_c LANGUAGE sql AS 'SELECT 1';
           CREATE FUNCTION f_plpgsql_read(j JSONB) RETURNS TEXT LANGUAGE plpgsql AS $$
           DECLARE
               res TEXT;
           BEGIN
               SELECT string_agg(t.value, ',' ORDER BY t.value)
               INTO res
               FROM jsonb_array_elements_text(j) AS t;
               RETURN res;
           END;
           $$;"#,
    );

    // UDF with named OUT / RETURNS TABLE preserves OUT name when aliased, and bare `t` is scalar
    assert_eq!(
        col_names(&mut s, "SELECT * FROM f_out_named() AS t"),
        vec!["x"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t, t.x, pg_typeof(t) FROM f_out_named() AS t"
        ),
        "1|1|integer;2|2|integer"
    );
    assert_eq!(
        col_names(&mut s, "SELECT * FROM f_table_one() AS t"),
        vec!["x"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t, t + 1, t.x FROM f_table_one() AS t WHERE t = 1"
        ),
        "1|2|1"
    );
    // Single unnamed OUT parameter takes table alias (or function name when unaliased), NOT `column1`
    assert_eq!(
        col_names(&mut s, "SELECT * FROM f_out_unnamed() AS t"),
        vec!["t"]
    );
    assert_eq!(
        col_names(&mut s, "SELECT * FROM f_out_unnamed()"),
        vec!["f_out_unnamed"]
    );
    // Composite-returning UDF and json[b]_populate_recordset / json[b]_to_recordset keep composite bare `t`
    assert_eq!(
        q(&mut s, "SELECT t, pg_typeof(t) FROM f_ret_comp() AS t"),
        "(1)|record"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t FROM jsonb_populate_recordset(NULL::single_c, '[{\"x\": 7}]'::jsonb) AS t"
        ),
        "(7)"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t FROM jsonb_to_recordset('[{\"a\": 9}]'::jsonb) AS t(a INT)"
        ),
        "(9)"
    );

    // LEFT JOIN LATERAL with [null], [], and non-empty array
    assert_eq!(
        q(
            &mut s,
            "SELECT j.id, t, t.value, t IS NULL, t.value IS NULL
             FROM jtest j
             LEFT JOIN LATERAL jsonb_array_elements_text(j.arr) AS t ON true
             ORDER BY j.id, t.value"
        ),
        "1|NULL|NULL|t|t;2|NULL|NULL|t|t;3|x|x|f|f;3|y|y|f|f"
    );

    // Column named `t` takes precedence over table alias `t`, while `t.value` resolves to the SRF
    assert_eq!(
        q(
            &mut s,
            "SELECT t, t.value FROM shadow_t i CROSS JOIN LATERAL jsonb_array_elements_text(i.tags) AS t"
        ),
        "from_col|from_srf"
    );
    // Outer column `t` also wins over inner scalar SRF alias `t` (matches PostgreSQL)
    assert_eq!(
        q(
            &mut s,
            "SELECT (SELECT t FROM jsonb_array_elements_text('[\"inner\"]'::jsonb) AS t) FROM shadow_t"
        ),
        "from_col"
    );
    // Correlated subquery referencing outer scalar SRF alias `t`
    assert_eq!(
        q(
            &mut s,
            "SELECT (SELECT t), (SELECT t.value) FROM jsonb_array_elements_text('[\"a\", \"b\"]'::jsonb) AS t"
        ),
        "a|a;b|b"
    );

    // Chained LATERAL + JOIN ON + GROUP BY + ORDER BY
    assert_eq!(
        q(
            &mut s,
            "SELECT t.value, t2.value
             FROM (VALUES ('[[\"a\",\"b\"],[\"c\"]]'::jsonb)) AS v(j)
             CROSS JOIN LATERAL jsonb_array_elements(v.j) AS t
             CROSS JOIN LATERAL jsonb_array_elements_text(t) AS t2"
        ),
        "[\"a\", \"b\"]|a;[\"a\", \"b\"]|b;[\"c\"]|c"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT j.id, t.value
             FROM jtest j
             JOIN LATERAL jsonb_array_elements_text(j.arr) AS t ON t = 'x'"
        ),
        "3|x"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t.value, count(*)
             FROM jtest j CROSS JOIN LATERAL jsonb_array_elements_text(j.arr) AS t
             WHERE t IS NOT NULL
             GROUP BY t
             ORDER BY t.value"
        ),
        "x|1;y|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT upper(t.value) AS t, count(*)
             FROM jtest j CROSS JOIN LATERAL jsonb_array_elements_text(j.arr) AS t
             WHERE t IS NOT NULL
             GROUP BY t
             ORDER BY t"
        ),
        "X|1;Y|1"
    );

    // CTEs, Views (including pg_get_viewdef round-trip), PREPARE/EXECUTE, and PL/pgSQL
    assert_eq!(
        q(
            &mut s,
            "WITH tags AS (
                 SELECT * FROM jtest j CROSS JOIN LATERAL jsonb_array_elements_text(j.arr) AS t
             )
             SELECT id, value FROM tags WHERE value IS NOT NULL ORDER BY value"
        ),
        "3|x;3|y"
    );
    run(
        &mut s,
        "CREATE VIEW v_srf_star AS
         SELECT * FROM jtest j CROSS JOIN LATERAL jsonb_array_elements_text(j.arr) AS t;
         CREATE VIEW v_srf_alias AS
         SELECT j.id, t, t.value AS val
         FROM jtest j LEFT JOIN LATERAL jsonb_array_elements_text(j.arr) AS t ON true;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT column_name, data_type FROM information_schema.columns
             WHERE table_name = 'v_srf_star' ORDER BY ordinal_position"
        ),
        "id|integer;arr|jsonb;value|text"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id, value FROM v_srf_star WHERE value IS NOT NULL ORDER BY value"
        ),
        "3|x;3|y"
    );
    let viewdef = q(&mut s, "SELECT pg_get_viewdef('v_srf_alias'::regclass)");
    run(
        &mut s,
        &format!("DROP VIEW v_srf_alias; CREATE VIEW v_srf_alias AS {viewdef}"),
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id, t, val FROM v_srf_alias ORDER BY id, val"
        ),
        "1|NULL|NULL;2|NULL|NULL;3|x|x;3|y|y"
    );

    run(
        &mut s,
        "PREPARE p_srf(jsonb) AS SELECT t.value FROM jsonb_array_elements_text($1) AS t ORDER BY t.value",
    );
    assert_eq!(q(&mut s, "EXECUTE p_srf('[\"b\", \"a\"]'::jsonb)"), "a;b");
    assert_eq!(
        col_names(&mut s, "EXECUTE p_srf('[\"b\", \"a\"]'::jsonb)"),
        vec!["value"]
    );
    assert_eq!(
        q(&mut s, "SELECT f_plpgsql_read('[\"b\", \"a\"]'::jsonb)"),
        "a,b"
    );
}

#[test]
fn srf_review_regressions_aliases_procedures_and_merge() {
    let st = store();
    let mut s = sess(&st);

    // 1. Per-item rewrite tracking preserves aliases on EVERY rewritten SELECT/RETURNING item
    for (sql, expected_cols, expected_rows) in [
        (
            "SELECT t1, t2
             FROM jsonb_array_elements_text('[\"a\"]'::jsonb) AS t1
             CROSS JOIN jsonb_array_elements_text('[\"b\"]'::jsonb) AS t2",
            vec!["t1", "t2"],
            "a|b",
        ),
        (
            "SELECT t, t FROM jsonb_array_elements_text('[\"a\"]'::jsonb) AS t",
            vec!["t", "t"],
            "a|a",
        ),
        (
            "SELECT t
             FROM (VALUES ('[\"x\", \"y\"]'::jsonb)) AS j(arr)
             JOIN LATERAL jsonb_array_elements_text(j.arr) AS t ON t = 'x'",
            vec!["t"],
            "x",
        ),
    ] {
        assert_eq!(col_names(&mut s, sql), expected_cols, "{sql}");
        assert_eq!(describe_col_names(&s, sql), expected_cols, "{sql}");
        assert_eq!(q(&mut s, sql), expected_rows, "{sql}");
    }

    run(
        &mut s,
        "CREATE TABLE upd_t (id INT PRIMARY KEY, label TEXT);
         INSERT INTO upd_t VALUES (1, 'old');",
    );
    let upd_sql = "UPDATE upd_t SET label = s
                   FROM jsonb_array_elements_text('[\"new\"]'::jsonb) AS s
                   WHERE upd_t.id = 1
                   RETURNING s";
    assert_eq!(describe_col_names(&s, upd_sql), vec!["s"]);
    assert_eq!(col_names(&mut s, upd_sql), vec!["s"]);
    assert_eq!(q(&mut s, "SELECT label FROM upd_t WHERE id = 1"), "new");

    // 2. PROCEDURE OUT parameters: single composite OUT stays 1 composite column; unnamed OUT is `column1`
    run(
        &mut s,
        r#"CREATE TYPE pair_c AS (a INT, b TEXT);
           CREATE PROCEDURE make_pair_p(n INT, OUT p pair_c) LANGUAGE plpgsql AS $$
           BEGIN
               p := ROW(n, 'ok')::pair_c;
           END;
           $$;
           CREATE PROCEDURE p_out_unnamed(OUT INT) LANGUAGE plpgsql AS $$
           BEGIN
               $1 := 42;
           END;
           $$;"#,
    );
    assert_eq!(
        describe_col_names(&s, "CALL make_pair_p(3, NULL)"),
        vec!["p"]
    );
    assert_eq!(col_names(&mut s, "CALL make_pair_p(3, NULL)"), vec!["p"]);
    assert_eq!(q(&mut s, "CALL make_pair_p(3, NULL)"), "(3,ok)");

    assert_eq!(
        describe_col_names(&s, "CALL p_out_unnamed(NULL)"),
        vec!["column1"]
    );
    assert_eq!(
        col_names(&mut s, "CALL p_out_unnamed(NULL)"),
        vec!["column1"]
    );
    assert_eq!(q(&mut s, "CALL p_out_unnamed(NULL)"), "42");

    // 3. MERGE WHEN NOT MATCHED: target column `s` must NOT shadow source scalar SRF alias `s`
    run(
        &mut s,
        "CREATE TABLE merge_t (id INT PRIMARY KEY, s TEXT);
         INSERT INTO merge_t VALUES (1, 'existing');
         MERGE INTO merge_t AS tgt
         USING jsonb_array_elements_text('[\"existing\", \"m1\", \"m2\"]'::jsonb) AS s
         ON tgt.s = s.value
         WHEN NOT MATCHED THEN
             INSERT (id, s) VALUES (CASE WHEN s = 'm1' THEN 2 ELSE 3 END, s);",
    );
    assert_eq!(
        q(&mut s, "SELECT id, s FROM merge_t ORDER BY id"),
        "1|existing;2|m1;3|m2"
    );

    // 4. Linear subquery output propagation: USING/NATURAL join merging, VALUES typing,
    //    LATERAL parent correlation, and UNION/INTERSECT/EXCEPT type unification
    run(
        &mut s,
        "CREATE TABLE join_a (id INT, x INT);
         CREATE TABLE join_b (id INT, t INT);
         INSERT INTO join_a VALUES (1, 10);
         INSERT INTO join_b VALUES (1, 20);
         CREATE FUNCTION f_ov(x INT) RETURNS TABLE(v INT) LANGUAGE sql AS 'SELECT $1';
         CREATE FUNCTION f_ov(x TEXT) RETURNS TABLE(p TEXT, q TEXT) LANGUAGE sql AS 'SELECT $1, $1';",
    );
    // JOIN ... USING merges duplicate join columns so col_aliases align and `t` is renamed away
    assert_eq!(
        q(
            &mut s,
            "SELECT t
             FROM (SELECT * FROM join_a JOIN join_b USING (id)) AS sub(c1, c2, c3),
                  jsonb_array_elements('[42]'::jsonb) AS t"
        ),
        "42"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT t
             FROM (SELECT * FROM join_a NATURAL JOIN join_b) AS sub(c1, c2, c3),
                  jsonb_array_elements('[42]'::jsonb) AS t"
        ),
        "42"
    );
    // VALUES subquery preserves integer type when feeding an overloaded LATERAL UDF
    assert_eq!(
        q(
            &mut s,
            "SELECT fn FROM (VALUES (7)) AS s(x), LATERAL f_ov(s.x) AS fn"
        ),
        "7"
    );
    // LATERAL subquery preserves correlated outer column type via `parent`
    assert_eq!(
        q(
            &mut s,
            "SELECT fn
             FROM (SELECT 7 AS a) AS o,
                  LATERAL (SELECT o.a) AS s(x),
                  LATERAL f_ov(s.x) AS fn"
        ),
        "7"
    );
    // UNION ALL unifies NULL (unknown) on left branch with INT on right branch
    assert_eq!(
        q(
            &mut s,
            "SELECT fn
             FROM (SELECT NULL AS x UNION ALL SELECT 7) AS s,
                  LATERAL f_ov(s.x) AS fn
             ORDER BY 1 NULLS LAST"
        ),
        "7;NULL"
    );
}

#[test]
fn srf_in_select_with_group_by_issue_515() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT, member_ids INT[], tags TEXT[]);
         INSERT INTO items VALUES
             (1, ARRAY[10, 20], ARRAY['a', 'b']),
             (2, ARRAY[20, 30], ARRAY['b']);",
    );

    // Issue #515 repro 1: GROUP BY output alias
    let res = s
        .execute_sql(
            "SELECT unnest(member_ids) AS member_id, MAX(id)
             FROM items
             GROUP BY member_id
             ORDER BY member_id",
        )
        .unwrap();
    let qr = &res[0];
    assert_eq!(
        qr.columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["member_id", "max"]
    );
    assert_eq!(qr.columns[0].data_type, DataType::Int4);
    assert_eq!(qr.columns[1].data_type, DataType::Int4);
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS member_id, MAX(id)
             FROM items
             GROUP BY member_id
             ORDER BY member_id"
        ),
        "10|1;20|2;30|2"
    );

    // Issue #515 repro 2: GROUP BY ordinal
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS member_id, MAX(id)
             FROM items
             GROUP BY 1
             ORDER BY 1"
        ),
        "10|1;20|2;30|2"
    );

    // Issue #515 repro 3: FROM-less SELECT with SRF + GROUP BY
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(ARRAY[1, 2, 1]) AS x, COUNT(*)
             GROUP BY x
             ORDER BY x"
        ),
        "1|2;2|1"
    );

    // Issue #515 repro 4: generate_series in SELECT + GROUP BY
    assert_eq!(
        q(
            &mut s,
            "SELECT generate_series(1, 2) AS x, MAX(id)
             FROM items
             GROUP BY x
             ORDER BY x"
        ),
        "1|2;2|2"
    );

    // No explicit alias: default column name preserved, implicit `GROUP BY unnest`,
    // and direct SRF expression in GROUP BY (including SRF only in GROUP BY).
    assert_eq!(
        col_names(
            &mut s,
            "SELECT unnest(member_ids), MAX(id) FROM items GROUP BY 1 ORDER BY 1"
        ),
        vec!["unnest", "max"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids), MAX(id) FROM items GROUP BY unnest ORDER BY 1"
        ),
        "10|1;20|2;30|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS member_id, MAX(id)
             FROM items
             GROUP BY unnest(member_ids)
             ORDER BY member_id"
        ),
        "10|1;20|2;30|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT COUNT(*) FROM items GROUP BY unnest(member_ids) ORDER BY unnest(member_ids)"
        ),
        "1;2;1"
    );

    // Empty arrays and NULL arrays emit 0 rows (not a NULL group); NULL element emits a NULL group.
    run(
        &mut s,
        "CREATE TABLE items_null (id INT, member_ids INT[]);
         INSERT INTO items_null VALUES
             (1, ARRAY[10, 20]),
             (2, ARRAY[]::int[]),
             (3, NULL::int[]),
             (4, ARRAY[20, NULL]);
         CREATE TABLE empty_t (id INT, member_ids INT[]);
         CREATE TABLE only_empty (id INT, member_ids INT[]);
         INSERT INTO only_empty VALUES (1, ARRAY[]::int[]), (2, NULL);",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS member_id, COUNT(*), MAX(id)
             FROM items_null
             GROUP BY member_id
             ORDER BY member_id NULLS LAST"
        ),
        "10|1|1;20|2|4;NULL|1|4"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*) FROM empty_t GROUP BY m"
        ),
        ""
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT generate_series(1, 2) AS g, COUNT(*) FROM empty_t GROUP BY g"
        ),
        ""
    );
    // Without GROUP BY, aggregate emits 1 row on empty table, then post-agg ProjectSet expands it.
    assert_eq!(
        q(
            &mut s,
            "SELECT generate_series(1, 2) AS g, COUNT(*) FROM empty_t ORDER BY g"
        ),
        "1|0;2|0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*) FROM only_empty GROUP BY m"
        ),
        ""
    );

    // Expressions wrapping an SRF in SELECT + GROUP BY
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) + 1 AS x, COUNT(*), MAX(id)
             FROM items
             GROUP BY x
             ORDER BY x"
        ),
        "11|1|1;21|2|2;31|1|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) + 1 AS x, COUNT(*)
             FROM items
             GROUP BY 1
             ORDER BY 1"
        ),
        "11|1;21|2;31|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, unnest(member_ids) + 1 AS m2, COUNT(*)
             FROM items
             GROUP BY m
             ORDER BY m"
        ),
        "10|11|1;20|21|2;30|31|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) * 10 + 1 AS m, COUNT(*)
             FROM items
             GROUP BY unnest(member_ids)
             ORDER BY m"
        ),
        "101|1;201|2;301|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) + unnest(member_ids) AS x, COUNT(*)
             FROM items
             GROUP BY x
             ORDER BY x"
        ),
        "20|1;40|2;60|1"
    );

    // Multiple SRFs in SELECT + GROUP BY: lockstep zipping (PG 10+ ProjectSet)
    run(
        &mut s,
        "CREATE TABLE pairs (id INT, a INT[], b INT[]);
         INSERT INTO pairs VALUES
             (1, ARRAY[10, 20], ARRAY[100, 200, 300]),
             (2, ARRAY[10, 30], ARRAY[100, 400]);",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(a) AS xa, unnest(b) AS xb, COUNT(*), MAX(id)
             FROM pairs
             GROUP BY xa, xb
             ORDER BY xa NULLS LAST, xb NULLS LAST"
        ),
        "10|100|2|2;20|200|1|1;30|400|1|2;NULL|300|1|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(ARRAY[1, 2]) + generate_series(1, 3) AS s, COUNT(*)
             GROUP BY s
             ORDER BY s NULLS LAST"
        ),
        "2|1;4|1;NULL|1"
    );

    // Pre-agg SRF in GROUP BY combined with post-agg SRF in SELECT (constant & aggregate-dependent)
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, generate_series(1, 2) AS g, COUNT(*)
             FROM items
             GROUP BY m
             ORDER BY m, g"
        ),
        "10|1|1;10|2|1;20|1|2;20|2|2;30|1|1;30|2|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, generate_series(1, COUNT(*)::int) AS seq
             FROM items
             GROUP BY m
             ORDER BY m, seq"
        ),
        "10|1;20|1;20|2;30|1"
    );
    // Grouped SRF + grouped column whose own SRF runs post-aggregation
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, unnest(tags) AS t, COUNT(*)
             FROM items
             GROUP BY m, tags
             ORDER BY m, t"
        ),
        "10|a|1;10|b|1;20|a|1;20|b|1;20|b|1;30|b|1"
    );

    // Table column shadowing output alias: `GROUP BY x` binds to table column `shadow.x` (42803),
    // while `GROUP BY 1` binds to the SELECT-list SRF.
    run(
        &mut s,
        "CREATE TABLE shadow (x INT, arr INT[]);
         INSERT INTO shadow VALUES (1, ARRAY[10, 20]), (2, ARRAY[20, 30]);",
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(arr) AS x, MAX(shadow.x) FROM shadow GROUP BY x"
        ),
        "42803"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(arr) AS x, MAX(shadow.x) FROM shadow GROUP BY 1 ORDER BY 1"
        ),
        "10|1;20|2;30|2"
    );
    // Conflicting duplicate output aliases in GROUP BY -> 42702
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS x, unnest(member_ids) + 1 AS x, COUNT(*)
             FROM items GROUP BY x"
        ),
        "42702"
    );
}

#[test]
fn srf_in_select_group_by_builtin_and_user_functions() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE docs (id INT, j JSONB, s TEXT, a INT[]);
         INSERT INTO docs VALUES
             (1, '{\"a\": 1, \"b\": 2, \"arr\": [\"x\", \"y\"]}'::jsonb, 'foo,bar,foo', ARRAY[10, 20]),
             (2, '{\"b\": 3, \"c\": 4, \"arr\": [\"y\", \"z\"]}'::jsonb, 'bar,baz', ARRAY[30]);",
    );

    // jsonb_array_elements_text / jsonb_array_elements / jsonb_object_keys / jsonb_each
    assert_eq!(
        q(
            &mut s,
            "SELECT jsonb_array_elements_text(j->'arr') AS elem, COUNT(*), MAX(id)
             FROM docs GROUP BY elem ORDER BY elem"
        ),
        "x|1|1;y|2|2;z|1|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT jsonb_array_elements(j->'arr') AS elem, COUNT(*)
             FROM docs GROUP BY 1 ORDER BY 1"
        ),
        "\"x\"|1;\"y\"|2;\"z\"|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT jsonb_object_keys(j) AS k, COUNT(*)
             FROM docs GROUP BY k ORDER BY k"
        ),
        "a|1;arr|2;b|2;c|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT jsonb_each(j) AS kv, COUNT(*)
             FROM docs GROUP BY kv ORDER BY kv"
        ),
        "(a,1)|1;(arr,\"[\"\"x\"\", \"\"y\"\"]\")|1;(arr,\"[\"\"y\"\", \"\"z\"\"]\")|1;(b,2)|1;(b,3)|1;(c,4)|1"
    );

    // string_to_table / regexp_matches / regexp_split_to_table / generate_subscripts
    assert_eq!(
        q(
            &mut s,
            "SELECT string_to_table(s, ',') AS part, COUNT(*)
             FROM docs GROUP BY part ORDER BY part"
        ),
        "bar|2;baz|1;foo|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT regexp_split_to_table(s, ',') AS part, COUNT(*)
             FROM docs GROUP BY part ORDER BY part"
        ),
        "bar|2;baz|1;foo|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT regexp_matches(s, '[a-z]+', 'g') AS m, COUNT(*)
             FROM docs GROUP BY m ORDER BY m"
        ),
        "{bar}|2;{baz}|1;{foo}|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT generate_subscripts(a, 1) AS sub, COUNT(*)
             FROM docs GROUP BY sub ORDER BY sub"
        ),
        "1|2;2|1"
    );

    // Nested SRFs in both plain SELECT and SELECT + GROUP BY
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(regexp_matches('foo,bar,foo', '[a-z]+', 'g'))"
        ),
        "foo;bar;foo"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(regexp_matches(s, '[a-z]+', 'g')) AS w, COUNT(*)
             FROM docs GROUP BY w ORDER BY w"
        ),
        "bar|2;baz|1;foo|2"
    );

    // User-defined RETURNS SETOF / RETURNS TABLE functions in SELECT and SELECT + GROUP BY
    run(
        &mut s,
        "CREATE FUNCTION my_setof(n INT) RETURNS SETOF INT LANGUAGE SQL AS $$
             SELECT generate_series(1, n)
         $$;
         CREATE FUNCTION my_one_col(n INT) RETURNS TABLE(v INT) LANGUAGE SQL AS $$
             SELECT generate_series(1, n)
         $$;
         CREATE FUNCTION my_tbl(n INT) RETURNS TABLE(a INT, b INT) LANGUAGE SQL AS $$
             SELECT i, i * 10 FROM generate_series(1, n) AS i
         $$;
         CREATE FUNCTION my_strict_setof(n INT) RETURNS SETOF INT LANGUAGE SQL STRICT AS $$
             SELECT generate_series(1, n)
         $$;",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT my_setof(id) AS x, COUNT(*) FROM docs GROUP BY x ORDER BY x"
        ),
        "1|2;2|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT my_one_col(id) AS x, COUNT(*) FROM docs GROUP BY x ORDER BY x"
        ),
        "1|2;2|1"
    );
    assert_eq!(
        q(&mut s, "SELECT my_one_col(2), pg_typeof(my_one_col(2))"),
        "1|integer;2|integer"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT my_tbl(id) AS x, COUNT(*) FROM docs GROUP BY x ORDER BY x"
        ),
        "(1,10)|2;(2,20)|1"
    );
    assert_eq!(q(&mut s, "SELECT my_strict_setof(NULL)"), "");
}

#[test]
fn srf_in_select_group_by_clauses_and_errors() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, member_ids INT[], grp TEXT);
         INSERT INTO items VALUES
             (1, ARRAY[10, 20], 'g1'),
             (2, ARRAY[20, 30], 'g1'),
             (3, ARRAY[30, 40], 'g2');
         CREATE TABLE tags (item_id INT, label TEXT);
         INSERT INTO tags VALUES (1, 't1'), (2, 't2'), (3, 't3');
         CREATE TABLE only_empty (id INT, member_ids INT[]);
         INSERT INTO only_empty VALUES (1, ARRAY[]::int[]), (2, NULL);",
    );

    // WHERE + GROUP BY SRF + HAVING + ORDER BY + LIMIT
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*) AS cnt, MAX(id) AS mx
             FROM items
             WHERE id <= 2
             GROUP BY m
             HAVING COUNT(*) >= 1 AND MAX(id) = 2
             ORDER BY cnt DESC, m ASC
             LIMIT 2"
        ),
        "20|2|2;30|1|2"
    );

    // ORDER BY aggregate / ordinal / SRF expression / hidden aggregate
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, MAX(id)
             FROM items
             WHERE id <= 2
             GROUP BY m
             ORDER BY MAX(id) DESC, m ASC"
        ),
        "20|2;30|2;10|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, MAX(id)
             FROM items
             WHERE id <= 2
             GROUP BY 1
             ORDER BY 2 DESC, 1 ASC"
        ),
        "20|2;30|2;10|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*)
             FROM items
             WHERE id <= 2
             GROUP BY m
             ORDER BY unnest(member_ids) DESC"
        ),
        "30|1;20|2;10|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m
             FROM items
             WHERE id <= 2
             GROUP BY m
             ORDER BY MAX(id) DESC, m ASC"
        ),
        "20;30;10"
    );

    // DISTINCT & DISTINCT ON with SRF + GROUP BY
    assert_eq!(
        q(
            &mut s,
            "SELECT DISTINCT unnest(member_ids) AS member_id, MAX(id)
             FROM items
             WHERE id <= 2
             GROUP BY member_id
             ORDER BY member_id"
        ),
        "10|1;20|2;30|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT DISTINCT ON (MAX(id)) unnest(member_ids) AS member_id, MAX(id)
             FROM items
             WHERE id <= 2
             GROUP BY member_id
             ORDER BY MAX(id), member_id DESC"
        ),
        "10|1;30|2"
    );

    // GROUPING SETS / ROLLUP / CUBE with SRF alias, ordinal, expression, and empty expansion
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*)
             FROM items
             WHERE id <= 2
             GROUP BY ROLLUP(m)
             ORDER BY m NULLS LAST"
        ),
        "10|1;20|2;30|1;NULL|4"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*)
             FROM items
             WHERE id <= 2
             GROUP BY GROUPING SETS ((m), ())
             ORDER BY m NULLS LAST"
        ),
        "10|1;20|2;30|1;NULL|4"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) + 1 AS m, COUNT(*)
             FROM items
             WHERE id <= 2
             GROUP BY ROLLUP(m)
             ORDER BY m NULLS LAST"
        ),
        "11|1;21|2;31|1;NULL|4"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, grp, GROUPING(grp), COUNT(*)
             FROM items
             WHERE id <= 2
             GROUP BY ROLLUP(m, grp)
             ORDER BY m NULLS LAST, grp NULLS LAST"
        ),
        "10|g1|0|1;10|NULL|1|1;20|g1|0|2;20|NULL|1|2;30|g1|0|1;30|NULL|1|1;NULL|NULL|1|4"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*)
             FROM only_empty
             GROUP BY ROLLUP(m)"
        ),
        "NULL|0"
    );

    // Window function over grouped SRF
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*) AS cnt,
                    SUM(COUNT(*)) OVER (ORDER BY unnest(member_ids)) AS running
             FROM items
             WHERE id <= 2
             GROUP BY m
             ORDER BY m"
        ),
        "10|1|1;20|2|3;30|1|4"
    );

    // JOIN + SRF in GROUP BY (including SRF only in GROUP BY to test join_groups bailout)
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(items.member_ids) AS m, MAX(tags.label)
             FROM items JOIN tags ON items.id = tags.item_id
             WHERE items.id <= 2
             GROUP BY m
             ORDER BY m"
        ),
        "10|t1;20|t2;30|t2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT COUNT(*)
             FROM items JOIN tags ON items.id = tags.item_id
             WHERE items.id <= 2
             GROUP BY unnest(items.member_ids)
             ORDER BY unnest(items.member_ids)"
        ),
        "1;2;1"
    );

    // CTE, View, Subquery, PREPARE/EXECUTE, DESCRIBE, EXPLAIN
    assert_eq!(
        q(
            &mut s,
            "WITH cte AS (
                 SELECT unnest(member_ids) AS m, MAX(id) AS mx
                 FROM items WHERE id <= 2 GROUP BY m
             )
             SELECT m, mx FROM cte ORDER BY m"
        ),
        "10|1;20|2;30|2"
    );
    run(
        &mut s,
        "CREATE VIEW v_srf_gb AS
         SELECT unnest(member_ids) AS m, MAX(id) AS mx
         FROM items WHERE id <= 2 GROUP BY m;",
    );
    assert_eq!(
        q(&mut s, "SELECT * FROM v_srf_gb ORDER BY m"),
        "10|1;20|2;30|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT sub.m, sub.mx
             FROM (SELECT unnest(member_ids) AS m, MAX(id) AS mx
                   FROM items WHERE id <= 2 GROUP BY m) AS sub
             ORDER BY sub.m"
        ),
        "10|1;20|2;30|2"
    );
    run(
        &mut s,
        "PREPARE p_srf_gb (INT[]) AS SELECT unnest($1) AS x, COUNT(*) GROUP BY x ORDER BY x;",
    );
    assert_eq!(q(&mut s, "EXECUTE p_srf_gb(ARRAY[5, 6, 5])"), "5|2;6|1");
    run(
        &mut s,
        "PREPARE p_srf_gs (INT) AS
         SELECT generate_series(1, $1) AS x, MAX(id) FROM items WHERE id <= 2 GROUP BY x ORDER BY x;",
    );
    assert_eq!(q(&mut s, "EXECUTE p_srf_gs(3)"), "1|2;2|2;3|2");
    let parsed =
        parse_sql("SELECT unnest(member_ids) AS member_id, MAX(id) FROM items GROUP BY member_id")
            .unwrap();
    let described = s.describe(&parsed[0], &[]);
    assert_eq!(
        described
            .iter()
            .map(|c| (c.name.as_str(), &c.data_type))
            .collect::<Vec<_>>(),
        vec![("member_id", &DataType::Int4), ("max", &DataType::Int4)]
    );
    assert!(
        !s.execute_sql(
            "EXPLAIN SELECT unnest(member_ids) AS member_id, MAX(id) FROM items GROUP BY member_id"
        )
        .unwrap()[0]
            .rows
            .is_empty()
    );
    assert!(
        !s.execute_sql(
            "EXPLAIN ANALYZE SELECT unnest(member_ids) AS member_id, MAX(id) FROM items GROUP BY member_id"
        )
        .unwrap()[0]
            .rows
            .is_empty()
    );

    // Exact PostgreSQL 18 error SQLSTATEs
    assert_eq!(
        code(&mut s, "SELECT * FROM items WHERE unnest(member_ids) = 10"),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, MAX(id) FROM items GROUP BY m HAVING unnest(member_ids) > 10"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, MAX(id) FROM items GROUP BY m HAVING m > 10"
        ),
        "42703"
    );
    assert_eq!(
        code(&mut s, "SELECT SUM(unnest(member_ids)) FROM items"),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, SUM(unnest(member_ids)) FROM items GROUP BY m"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, GROUPING(unnest(member_ids)), COUNT(*)
             FROM items GROUP BY ROLLUP(m)"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT COUNT(*) FILTER (WHERE unnest(member_ids) > 10) FROM items"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, SUM(id) FROM items GROUP BY unnest(member_ids) + 1"
        ),
        "42803"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(array_agg(id)) AS u, COUNT(*) FROM items GROUP BY u"
        ),
        "42803"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*) FROM items"
        ),
        "42803"
    );
}

#[test]
fn srf_review_regressions_single_col_composite_window_and_setof_record() {
    let st = store();
    let mut s = sess(&st);

    // 1. Single-column composite RETURNS TABLE(r comp) / OUT r comp RETURNS SETOF comp
    run(
        &mut s,
        "CREATE TYPE pair_t AS (a INT, b TEXT);
         CREATE FUNCTION f_tbl_comp() RETURNS TABLE(r pair_t) LANGUAGE SQL AS $$
             SELECT (1, 'a')::pair_t UNION ALL SELECT (2, 'b')::pair_t
         $$;
         CREATE FUNCTION f_out_comp(OUT r pair_t) RETURNS SETOF pair_t LANGUAGE SQL AS $$
             SELECT (1, 'a')::pair_t
         $$;
         CREATE FUNCTION f_out_comp_null(OUT r pair_t) RETURNS SETOF pair_t LANGUAGE SQL AS $$
             SELECT NULL::pair_t
         $$;",
    );
    assert_eq!(q(&mut s, "SELECT f_tbl_comp()"), "(1,a);(2,b)");
    assert_eq!(
        q(&mut s, "SELECT pg_typeof(f_tbl_comp()) LIMIT 1"),
        "pair_t"
    );
    assert_eq!(q(&mut s, "SELECT (f_tbl_comp()).a"), "1;2");
    assert_eq!(q(&mut s, "SELECT (f_tbl_comp()).b"), "a;b");
    assert_eq!(
        q(
            &mut s,
            "SELECT f_tbl_comp() AS p, COUNT(*) GROUP BY p ORDER BY p"
        ),
        "(1,a)|1;(2,b)|1"
    );
    assert_eq!(q(&mut s, "SELECT f_out_comp()"), "(1,a)");
    assert_eq!(q(&mut s, "SELECT pg_typeof(f_out_comp())"), "pair_t");
    assert_eq!(q(&mut s, "SELECT (f_out_comp()).a"), "1");
    assert_eq!(q(&mut s, "SELECT f_out_comp_null()"), "NULL");

    // 2. Window function calls cannot contain SRFs in arguments, FILTER, or frame bounds,
    //    while PARTITION BY / ORDER BY with grouped SRFs remain allowed (PG 18).
    run(
        &mut s,
        "CREATE TABLE items (id INT, member_ids INT[]);
         INSERT INTO items VALUES (1, ARRAY[10, 20]), (2, ARRAY[20, 30]);",
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*),
                    SUM(unnest(member_ids)) OVER (ORDER BY unnest(member_ids))
             FROM items GROUP BY m"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*),
                    LAG(unnest(member_ids)) OVER (ORDER BY unnest(member_ids))
             FROM items GROUP BY m"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*),
                    SUM(COUNT(*)) FILTER (WHERE unnest(member_ids) > 10) OVER ()
             FROM items GROUP BY m"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*),
                    ROW_NUMBER() OVER (ORDER BY unnest(member_ids)
                                       ROWS BETWEEN unnest(ARRAY[1]) PRECEDING AND CURRENT ROW)
             FROM items GROUP BY m"
        ),
        "0A000"
    );
    // Non-grouped window call with SRF in args/frame also rejected with 0A000
    assert_eq!(
        code(&mut s, "SELECT SUM(unnest(member_ids)) OVER () FROM items"),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT ROW_NUMBER() OVER (ROWS BETWEEN unnest(ARRAY[1]) PRECEDING AND CURRENT ROW)
             FROM items"
        ),
        "0A000"
    );
    // PARTITION BY and ORDER BY inside OVER (...) remain allowed
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(member_ids) AS m, COUNT(*) AS cnt,
                    SUM(COUNT(*)) OVER (PARTITION BY unnest(member_ids) ORDER BY unnest(member_ids))
             FROM items GROUP BY m ORDER BY m"
        ),
        "10|1|1;20|2|2;30|1|1"
    );

    // 3. RETURNS SETOF RECORD without OUT params works in SELECT and SELECT + GROUP BY
    run(
        &mut s,
        "CREATE FUNCTION f_setof_rec() RETURNS SETOF RECORD LANGUAGE SQL AS $$
             SELECT 1, 'a'
         $$;
         CREATE FUNCTION f_setof_rec_multi() RETURNS SETOF RECORD LANGUAGE SQL AS $$
             SELECT 1, 'a' UNION ALL SELECT 2, 'b' UNION ALL SELECT 1, 'a'
         $$;",
    );
    assert_eq!(q(&mut s, "SELECT f_setof_rec()"), "(1,a)");
    assert_eq!(
        q(&mut s, "SELECT f_setof_rec() AS r, COUNT(*) GROUP BY r"),
        "(1,a)|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT f_setof_rec_multi() AS r, COUNT(*) GROUP BY r ORDER BY r"
        ),
        "(1,a)|2;(2,b)|1"
    );
}

fn describe_col_oids(s: &kvist_sql::Session, sql: &str) -> Vec<(String, i32)> {
    let stmt = kvist_sql::parse_one(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    s.describe(&stmt, &[])
        .into_iter()
        .map(|c| (c.name, c.data_type.pg_oid()))
        .collect()
}

fn result_col_oids(s: &mut kvist_sql::Session, sql: &str) -> Vec<(String, i32)> {
    let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    res[0]
        .columns
        .iter()
        .map(|c| (c.name.clone(), c.data_type.pg_oid()))
        .collect()
}

#[test]
fn unnest_tsvector_out_columns_aliasing_and_edge_cases() {
    let st = store();
    let mut s = sess(&st);

    // Issue #511 exact repros
    let expected_cols = vec![
        ("lexeme".to_string(), 25),
        ("positions".to_string(), 1005),
        ("weights".to_string(), 1009),
    ];
    for sql in [
        "SELECT word.lexeme, word.positions, word.weights
         FROM unnest(to_tsvector('simple', 'hello world')) AS word(lexeme, positions, weights)",
        "SELECT * FROM unnest(to_tsvector('simple', 'hello world'))",
        "SELECT lexeme, positions, weights
         FROM unnest(to_tsvector('simple', 'hello world'))",
        "SELECT word.lexeme, word.positions, word.weights
         FROM unnest(to_tsvector('simple', 'hello world')) AS word",
        "SELECT unnest.lexeme, unnest.positions, unnest.weights
         FROM unnest(to_tsvector('simple', 'hello world'))",
        "SELECT unnest.* FROM unnest(to_tsvector('simple', 'hello world'))",
        "SELECT * FROM pg_catalog.unnest(to_tsvector('simple', 'hello world'))",
    ] {
        assert_eq!(q(&mut s, sql), "hello|{1}|{D};world|{2}|{D}", "{sql}");
        assert_eq!(result_col_oids(&mut s, sql), expected_cols, "{sql}");
        assert_eq!(describe_col_oids(&s, sql), expected_cols, "{sql}");
    }

    // pg_typeof of the three OUT columns
    assert_eq!(
        q(
            &mut s,
            "SELECT pg_typeof(lexeme), pg_typeof(positions), pg_typeof(weights)
             FROM unnest(to_tsvector('simple', 'hello world')) LIMIT 1"
        ),
        "text|smallint[]|text[]"
    );

    // Partial and full column alias lists, WITH ORDINALITY, and whole-row record references
    for (sql, want_cols) in [
        (
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) AS word",
            vec!["lexeme", "positions", "weights"],
        ),
        (
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) AS word(a)",
            vec!["a", "positions", "weights"],
        ),
        (
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) AS word(a, b)",
            vec!["a", "b", "weights"],
        ),
        (
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) AS word(a, b, c)",
            vec!["a", "b", "c"],
        ),
        (
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) WITH ORDINALITY",
            vec!["lexeme", "positions", "weights", "ordinality"],
        ),
        (
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) WITH ORDINALITY AS word",
            vec!["lexeme", "positions", "weights", "ordinality"],
        ),
        (
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) WITH ORDINALITY AS word(a, b)",
            vec!["a", "b", "weights", "ordinality"],
        ),
        (
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) WITH ORDINALITY AS word(l, p, w, ord)",
            vec!["l", "p", "w", "ord"],
        ),
    ] {
        assert_eq!(col_names(&mut s, sql), want_cols, "{sql}");
        assert_eq!(describe_col_names(&s, sql), want_cols, "{sql}");
    }
    assert_eq!(
        q(
            &mut s,
            "SELECT l, p, w, ord
             FROM unnest(to_tsvector('simple', 'hello world')) WITH ORDINALITY AS word(l, p, w, ord)"
        ),
        "hello|{1}|{D}|1;world|{2}|{D}|2"
    );
    assert_eq!(
        describe_col_oids(
            &s,
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) WITH ORDINALITY"
        ),
        vec![
            ("lexeme".to_string(), 25),
            ("positions".to_string(), 1005),
            ("weights".to_string(), 1009),
            ("ordinality".to_string(), 20),
        ]
    );
    // Whole-row references return record (not collapsed to scalar)
    assert_eq!(
        q(
            &mut s,
            "SELECT word, pg_typeof(word) FROM unnest(to_tsvector('simple', 'hello world')) AS word"
        ),
        "(hello,{1},{D})|record;(world,{2},{D})|record"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest, pg_typeof(unnest) FROM unnest(to_tsvector('simple', 'hello world'))"
        ),
        "(hello,{1},{D})|record;(world,{2},{D})|record"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT w FROM unnest(to_tsvector('simple', 'hello world')) WITH ORDINALITY AS w"
        ),
        "(hello,{1},{D},1);(world,{2},{D},2)"
    );

    // Too many column aliases -> 42P10
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) AS word(a, b, c, d)"
        ),
        "42P10"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM unnest(to_tsvector('simple', 'hello world')) WITH ORDINALITY AS word(a, b, c, d, e)"
        ),
        "42P10"
    );

    // Empty and NULL tsvectors -> 0 rows with accurate column schema
    for sql in [
        "SELECT * FROM unnest(''::tsvector)",
        "SELECT * FROM unnest(NULL::tsvector)",
        "SELECT * FROM unnest(COALESCE(NULL::tsvector, ''::tsvector))",
    ] {
        assert_eq!(q(&mut s, sql), "", "{sql}");
        assert_eq!(result_col_oids(&mut s, sql), expected_cols, "{sql}");
        assert_eq!(describe_col_oids(&s, sql), expected_cols, "{sql}");
    }
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM unnest(COALESCE(NULL::tsvector, to_tsvector('simple', 'x')))"
        ),
        "x|{1}|{D}"
    );

    // Stripped / positionless lexemes yield NULL positions & NULL weights (PG 18 behavior)
    assert_eq!(
        q(
            &mut s,
            "SELECT lexeme, positions, positions IS NULL, weights, weights IS NULL
             FROM unnest('a b'::tsvector)"
        ),
        "a|NULL|t|NULL|t;b|NULL|t|NULL|t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT lexeme, positions IS NULL, weights IS NULL
             FROM unnest(strip(to_tsvector('simple', 'hello world')))"
        ),
        "hello|t|t;world|t|t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM unnest(to_tsvector('simple', 'hello') || strip(to_tsvector('simple', 'world')))"
        ),
        "hello|{1}|{D};world|NULL|NULL"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM unnest(to_tsvector('simple', 'hello') || strip(to_tsvector('simple', 'hello')))"
        ),
        "hello|{1}|{D}"
    );

    // Explicit weights, setweight, concat, and canonical lexeme ordering
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM unnest('cat:1A,3B dog:2C fox:4'::tsvector)"
        ),
        "cat|{1,3}|{A,B};dog|{2}|{C};fox|{4}|{D}"
    );
    assert_eq!(
        q(&mut s, "SELECT * FROM unnest('a:1,2A,3B,4C,5D'::tsvector)"),
        "a|{1,2,3,4,5}|{D,A,B,C,D}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM unnest(setweight(to_tsvector('simple', 'hello world'), 'A'))"
        ),
        "hello|{1}|{A};world|{2}|{A}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM unnest(to_tsvector('simple', 'a b') || to_tsvector('simple', 'c a'))"
        ),
        "a|{1,4}|{D,D};b|{2}|{D};c|{3}|{D}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT lexeme, positions, weights
             FROM unnest('''b'':1 ''aa'':2 ''a'':3 ''ab'':4 ''B'':5 ''10'':6 ''2'':7'::tsvector)"
        ),
        "10|{6}|{D};2|{7}|{D};B|{5}|{D};a|{3}|{D};aa|{2}|{D};ab|{4}|{D};b|{1}|{D}"
    );
}

#[test]
fn unnest_tsvector_polymorphic_lateral_target_list_views_prepare_plpgsql_and_catalog() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('happy', 'sad');
         CREATE TABLE docs (id INT PRIMARY KEY, tsv TSVECTOR);
         INSERT INTO docs VALUES
             (1, to_tsvector('simple', 'hi there')),
             (2, ''::tsvector),
             (3, NULL);
         CREATE TABLE empty_docs (id INT PRIMARY KEY, tsv TSVECTOR);",
    );

    // LATERAL joins (explicit CROSS/LEFT and implicit comma lateral)
    assert_eq!(
        q(
            &mut s,
            "SELECT d.id, u.lexeme, u.positions, u.weights
             FROM docs d
             CROSS JOIN LATERAL unnest(d.tsv) AS u
             ORDER BY d.id, u.lexeme"
        ),
        "1|hi|{1}|{D};1|there|{2}|{D}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT d.id, u.lexeme, u.positions, u.weights
             FROM docs d, unnest(d.tsv) AS u
             ORDER BY d.id, u.lexeme"
        ),
        "1|hi|{1}|{D};1|there|{2}|{D}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT d.id, u.*
             FROM docs d
             LEFT JOIN LATERAL unnest(d.tsv) AS u ON true
             ORDER BY d.id, u.lexeme"
        ),
        "1|hi|{1}|{D};1|there|{2}|{D};2|NULL|NULL|NULL;3|NULL|NULL|NULL"
    );
    // Empty outer table still yields exact column OIDs
    let empty_lat_sql =
        "SELECT d.id, u.* FROM empty_docs d LEFT JOIN LATERAL unnest(d.tsv) AS u ON true";
    assert_eq!(q(&mut s, empty_lat_sql), "");
    assert_eq!(
        result_col_oids(&mut s, empty_lat_sql),
        vec![
            ("id".to_string(), 23),
            ("lexeme".to_string(), 25),
            ("positions".to_string(), 1005),
            ("weights".to_string(), 1009),
        ]
    );

    // Polymorphic coexistence: tsvector[] is unnested as an array (1 tsvector column), NOT 3 columns
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest, pg_typeof(unnest) FROM unnest(ARRAY['a'::tsvector, 'b'::tsvector])"
        ),
        "'a'|tsvector;'b'|tsvector"
    );
    // Direct FROM to_tsvector(...) (without_unnest: true) is NOT expanded into 3 columns
    assert_eq!(
        q(&mut s, "SELECT * FROM to_tsvector('simple', 'hello world')"),
        "'hello':1 'world':2"
    );
    assert_eq!(
        col_names(&mut s, "SELECT * FROM to_tsvector('simple', 'hello world')"),
        vec!["to_tsvector"]
    );

    // Multi-arg polymorphic unnest mixing tsvector and array (and two tsvectors, and enums)
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM unnest(to_tsvector('simple', 'a'), ARRAY[1, 2])"
        ),
        "a|{1}|{D}|1;NULL|NULL|NULL|2"
    );
    assert_eq!(
        col_names(
            &mut s,
            "SELECT * FROM unnest(to_tsvector('simple', 'a'), ARRAY[1, 2]) AS t"
        ),
        vec!["lexeme", "positions", "weights", "unnest"]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM unnest(to_tsvector('simple', 'a'), ARRAY[1, 2]) WITH ORDINALITY AS t(a, b, c, d, o)"
        ),
        "a|{1}|{D}|1|1;NULL|NULL|NULL|2|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM unnest(to_tsvector('simple', 'a'), to_tsvector('simple', 'b c'))"
        ),
        "a|{1}|{D}|b|{1}|{D};NULL|NULL|NULL|c|{2}|{D}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT l, m FROM unnest(to_tsvector('simple', 'a'), ARRAY['happy'::mood, 'sad'::mood]) AS u(l, p, w, m) ORDER BY m"
        ),
        "a|happy;NULL|sad"
    );

    // Target-list SELECT unnest(tsvector), field access, (unnest(...)).*, and lockstep SRFs
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(to_tsvector('simple', 'hello world'))"
        ),
        "(hello,{1},{D});(world,{2},{D})"
    );
    assert_eq!(
        result_col_oids(
            &mut s,
            "SELECT unnest(to_tsvector('simple', 'hello world'))"
        ),
        vec![("unnest".to_string(), 2249)]
    );
    assert_eq!(
        describe_col_oids(&s, "SELECT unnest(to_tsvector('simple', 'hello world'))"),
        vec![("unnest".to_string(), 2249)]
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT pg_typeof(unnest(to_tsvector('simple', 'hello world')))"
        ),
        "record;record"
    );
    assert_eq!(q(&mut s, "SELECT pg_typeof(unnest(''::tsvector))"), "");
    assert_eq!(
        q(&mut s, "SELECT pg_typeof(unnest(ARRAY[NULL::int]))"),
        "integer"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (unnest(to_tsvector('simple', 'hello world'))).lexeme"
        ),
        "hello;world"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (unnest(to_tsvector('simple', 'hello world'))).positions,
                    (unnest(to_tsvector('simple', 'hello world'))).weights"
        ),
        "{1}|{D};{2}|{D}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (unnest(to_tsvector('simple', 'hello world'))).*"
        ),
        "hello|{1}|{D};world|{2}|{D}"
    );
    assert_eq!(q(&mut s, "SELECT unnest(''::tsvector)"), "");
    assert_eq!(q(&mut s, "SELECT unnest(NULL::tsvector)"), "");
    assert_eq!(
        q(
            &mut s,
            "SELECT 'a'::tsvector, unnest(to_tsvector('simple', 'hello world')), unnest(ARRAY[1, 2, 3])"
        ),
        "'a'|(hello,{1},{D})|1;'a'|(world,{2},{D})|2;'a'|NULL|3"
    );

    // Views
    run(
        &mut s,
        "CREATE VIEW v_tsv_simple AS SELECT * FROM unnest(to_tsvector('simple', 'hello world'));
         CREATE VIEW v_tsv_lat AS
             SELECT d.id, u.lexeme, u.positions, u.weights
             FROM docs d
             LEFT JOIN LATERAL unnest(d.tsv) AS u ON true;",
    );
    assert_eq!(
        q(&mut s, "SELECT * FROM v_tsv_simple"),
        "hello|{1}|{D};world|{2}|{D}"
    );
    assert_eq!(
        result_col_oids(&mut s, "SELECT * FROM v_tsv_simple"),
        vec![
            ("lexeme".to_string(), 25),
            ("positions".to_string(), 1005),
            ("weights".to_string(), 1009),
        ]
    );
    assert_eq!(
        q(&mut s, "SELECT * FROM v_tsv_lat ORDER BY id, lexeme"),
        "1|hi|{1}|{D};1|there|{2}|{D};2|NULL|NULL|NULL;3|NULL|NULL|NULL"
    );

    // PREPARE / EXECUTE / parameter_types
    let param_sql = "SELECT * FROM unnest($1::tsvector)";
    let stmt = kvist_sql::parse_one(param_sql).unwrap();
    assert_eq!(
        s.parameter_types(&stmt, &[])
            .unwrap()
            .into_iter()
            .map(|t| t.map(|dt| dt.pg_oid()))
            .collect::<Vec<_>>(),
        vec![Some(3614)]
    );
    assert_eq!(
        describe_col_oids(&s, param_sql),
        vec![
            ("lexeme".to_string(), 25),
            ("positions".to_string(), 1005),
            ("weights".to_string(), 1009),
        ]
    );
    run(
        &mut s,
        "PREPARE p_tsv_cast AS SELECT * FROM unnest($1::tsvector);
         PREPARE p_tsv_typed(tsvector) AS SELECT * FROM unnest($1);",
    );
    assert_eq!(
        q(
            &mut s,
            "EXECUTE p_tsv_cast(to_tsvector('simple', 'alpha beta'))"
        ),
        "alpha|{1}|{D};beta|{2}|{D}"
    );
    assert_eq!(
        q(
            &mut s,
            "EXECUTE p_tsv_typed(to_tsvector('simple', 'gamma'))"
        ),
        "gamma|{1}|{D}"
    );

    // PL/pgSQL FOR loop over unnest(tsvector) and variable conflict awareness
    run(
        &mut s,
        r#"CREATE FUNCTION plpgsql_unnest_tsv(v TSVECTOR) RETURNS TEXT LANGUAGE plpgsql AS $$
           DECLARE
               rec RECORD;
               acc TEXT := '';
           BEGIN
               FOR rec IN SELECT * FROM unnest(v) LOOP
                   acc := acc || rec.lexeme || ':' || array_to_string(rec.positions, ',') || ';';
               END LOOP;
               RETURN acc;
           END;
           $$;
           CREATE FUNCTION plpgsql_unnest_tsv_conflict() RETURNS TEXT LANGUAGE plpgsql AS $$
           #variable_conflict use_column
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w FROM unnest(to_tsvector('simple', 'colvalue')) LIMIT 1;
               RETURN out_w;
           END;
           $$;"#,
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT plpgsql_unnest_tsv(to_tsvector('simple', 'foo bar foo'))"
        ),
        "bar:2;foo:1,3;"
    );
    assert_eq!(
        q(&mut s, "SELECT plpgsql_unnest_tsv_conflict()"),
        "colvalue"
    );

    // pg_catalog.pg_proc metadata for unnest(tsvector)
    assert_eq!(
        q(
            &mut s,
            "SELECT proname, proretset, prorettype::regtype, proargtypes,
                    proallargtypes, proargmodes, proargnames
             FROM pg_proc
             WHERE proname = 'unnest'
             ORDER BY oid"
        ),
        "unnest|t|anyelement|{2277}|NULL|NULL|NULL;\
         unnest|t|record|{3614}|{3614,25,1005,1009}|{i,o,o,o}|{tsvector,lexeme,positions,weights}"
    );

    // Error cases matching PostgreSQL 18
    for (sql, want_code) in [
        ("SELECT * FROM unnest('hello'::text)", "42883"),
        ("SELECT * FROM unnest(123)", "42883"),
        ("SELECT * FROM unnest()", "42883"),
        ("SELECT * FROM unnest('a:1 b:2')", "42725"),
        ("SELECT * FROM unnest(NULL)", "42725"),
        ("SELECT * FROM unnest(COALESCE(NULL, NULL))", "42883"),
        (
            "SELECT * FROM unnest(CASE WHEN true THEN NULL ELSE NULL END)",
            "42883",
        ),
        ("SELECT * FROM unnest(NULLIF(NULL, NULL))", "42883"),
        ("SELECT unnest('hello'::text)", "42883"),
        ("SELECT unnest(123)", "42883"),
        ("SELECT unnest(NULL)", "42725"),
        ("SELECT unnest(COALESCE(NULL, NULL))", "42883"),
        (
            "SELECT unnest(CASE WHEN true THEN NULL ELSE NULL END)",
            "42883",
        ),
        ("SELECT unnest(ARRAY[1], ARRAY[2])", "42883"),
        ("SELECT * FROM unnest(ARRAY[1]) AS u(a, b)", "42P10"),
        // Untyped parameter in PREPARE must be rejected with 42725 (PG 18 parity)
        (
            "PREPARE p_untyped_from AS SELECT * FROM unnest($1)",
            "42725",
        ),
        ("PREPARE p_untyped_sel AS SELECT unnest($1)", "42725"),
    ] {
        assert_eq!(code(&mut s, sql), want_code, "{sql}");
    }

    // Typed PREPARE variants continue to work cleanly
    run(
        &mut s,
        "PREPARE p_typed_arr(int[]) AS SELECT * FROM unnest($1);
         PREPARE p_typed_sel_tsv(tsvector) AS SELECT unnest($1);
         PREPARE p_inferred_tsv AS SELECT * FROM unnest($1) WHERE $1 = to_tsvector('simple', 'hi');",
    );
    assert_eq!(q(&mut s, "EXECUTE p_typed_arr(ARRAY[10, 20])"), "10;20");
    assert_eq!(
        q(
            &mut s,
            "EXECUTE p_typed_sel_tsv(to_tsvector('simple', 'hi'))"
        ),
        "(hi,{1},{D})"
    );
    assert_eq!(
        q(
            &mut s,
            "EXECUTE p_inferred_tsv(to_tsvector('simple', 'hi'))"
        ),
        "hi|{1}|{D}"
    );
}

#[test]
fn unnest_tsvector_review_regressions_plpgsql_conflicts_and_enum_alignment() {
    let st = store();
    let mut s = sess(&st);

    // 1. PL/pgSQL variable/column conflict binding for unnest(v) and unnest(d.tsv)
    run(
        &mut s,
        r#"CREATE TABLE docs_pl (id INT PRIMARY KEY, tsv TSVECTOR, tags TEXT[]);
           INSERT INTO docs_pl VALUES
               (1, to_tsvector('simple', 'colvalue'), ARRAY['tag1']);

           CREATE FUNCTION f_conflict_var_use_col(v TSVECTOR) RETURNS TEXT LANGUAGE plpgsql AS $$
           #variable_conflict use_column
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w FROM unnest(v) LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_conflict_var_err(v TSVECTOR) RETURNS TEXT LANGUAGE plpgsql AS $$
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w FROM unnest(v) LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_conflict_col_use_col() RETURNS TEXT LANGUAGE plpgsql AS $$
           #variable_conflict use_column
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w FROM docs_pl d, unnest(d.tsv) LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_conflict_col_err() RETURNS TEXT LANGUAGE plpgsql AS $$
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w FROM docs_pl d, unnest(d.tsv) LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_conflict_cte_use_col() RETURNS TEXT LANGUAGE plpgsql AS $$
           #variable_conflict use_column
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               WITH c(v) AS (SELECT tsv FROM docs_pl)
               SELECT lexeme INTO out_w FROM c, unnest(c.v) LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_no_false_conflict_array() RETURNS TEXT LANGUAGE plpgsql AS $$
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w FROM docs_pl d, unnest(d.tags) AS t LIMIT 1;
               RETURN out_w;
           END;
           $$;"#,
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT f_conflict_var_use_col(to_tsvector('simple', 'colvalue'))"
        ),
        "colvalue"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT f_conflict_var_err(to_tsvector('simple', 'colvalue'))"
        ),
        "42702"
    );
    assert_eq!(q(&mut s, "SELECT f_conflict_col_use_col()"), "colvalue");
    assert_eq!(code(&mut s, "SELECT f_conflict_col_err()"), "42702");
    assert_eq!(q(&mut s, "SELECT f_conflict_cte_use_col()"), "colvalue");
    assert_eq!(q(&mut s, "SELECT f_no_false_conflict_array()"), "var_value");

    // 2. Enum column alignment in multi-arg unnest(d.tsv, d.arr) across table, CTE, subquery, view
    run(
        &mut s,
        "CREATE TYPE mood2 AS ENUM ('sad', 'happy');
         CREATE TABLE docs_enum2 (id INT PRIMARY KEY, tsv TSVECTOR, arr mood2[]);
         INSERT INTO docs_enum2 VALUES
             (1, to_tsvector('simple', 'a'), ARRAY['happy'::mood2, 'sad'::mood2]);
         CREATE VIEW v_docs_enum2 AS SELECT id, tsv, arr FROM docs_enum2;",
    );
    // Enum order is 'sad' < 'happy' (NOT alphabetical!)
    assert_eq!(
        q(
            &mut s,
            "SELECT l, mv
             FROM docs_enum2 d, LATERAL unnest(d.tsv, d.arr) AS u(l, p, w, mv)
             ORDER BY mv"
        ),
        "NULL|sad;a|happy"
    );
    assert_eq!(
        q(
            &mut s,
            "WITH c AS (SELECT tsv, arr FROM docs_enum2)
             SELECT l, mv
             FROM c, LATERAL unnest(c.tsv, c.arr) AS u(l, p, w, mv)
             ORDER BY mv"
        ),
        "NULL|sad;a|happy"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT l, mv
             FROM (SELECT tsv, arr FROM docs_enum2) s,
                  LATERAL unnest(s.tsv, s.arr) AS u(l, p, w, mv)
             ORDER BY mv"
        ),
        "NULL|sad;a|happy"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT l, mv
             FROM v_docs_enum2 v, LATERAL unnest(v.tsv, v.arr) AS u(l, p, w, mv)
             ORDER BY mv"
        ),
        "NULL|sad;a|happy"
    );

    // 3. PL/pgSQL bind.rs re-review regressions:
    //    (a) Mode::First vs Mode::Again lockstep with late binding (table + ORDER BY lexeme + LIMIT,
    //        GROUP BY lexeme, and RECORD r.*)
    //    (b) Preceding table in FROM must NOT shadow declared tsvector variable in unnest(v)
    //    (c) Multi-arg aliased unnest(d.tsv, d.tags) AS u(l, p, w, t) and unnest(d.tags, d.tsv) AS u(t, l, p, w)
    //        must NOT produce false conflicts for renamed lexeme/positions/weights columns
    run(
        &mut s,
        r#"CREATE TABLE t_late (id INT PRIMARY KEY, label TEXT);
           INSERT INTO t_late VALUES (1, 'ok'), (2, 'other');

           CREATE FUNCTION f_late_order_limit(v TSVECTOR, x INT, lim INT) RETURNS TEXT LANGUAGE plpgsql AS $$
           #variable_conflict use_column
           DECLARE
               lexeme TEXT := 'var_lex';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w
               FROM unnest(v), t_late
               WHERE id = x
               ORDER BY lexeme
               LIMIT lim;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_late_group_by_and_record(v TSVECTOR) RETURNS TEXT LANGUAGE plpgsql AS $$
           #variable_conflict use_column
           DECLARE
               lexeme TEXT := 'var_lex';
               r RECORD;
               out_w TEXT;
           BEGIN
               SELECT 1 AS k INTO r;
               SELECT lexeme INTO out_w
               FROM unnest(v), (SELECT r.*) AS s
               GROUP BY lexeme
               ORDER BY lexeme
               LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_table_before_unnest_var_err(v TSVECTOR) RETURNS TEXT LANGUAGE plpgsql AS $$
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w FROM docs_pl d, unnest(v) LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_table_before_unnest_var_col(v TSVECTOR) RETURNS TEXT LANGUAGE plpgsql AS $$
           #variable_conflict use_column
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w FROM docs_pl d, unnest(v) LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_table_before_unnest_var_var(v TSVECTOR) RETURNS TEXT LANGUAGE plpgsql AS $$
           #variable_conflict use_variable
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w FROM docs_pl d, unnest(v) LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_multi_aliased_default() RETURNS TEXT LANGUAGE plpgsql AS $$
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w
               FROM docs_pl d, unnest(d.tsv, d.tags) AS u(l, p, w, t)
               LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_multi_aliased_use_col() RETURNS TEXT LANGUAGE plpgsql AS $$
           #variable_conflict use_column
           DECLARE
               lexeme TEXT := 'var_value';
               out_w TEXT;
           BEGIN
               SELECT lexeme INTO out_w
               FROM docs_pl d, unnest(d.tsv, d.tags) AS u(l, p, w, t)
               LIMIT 1;
               RETURN out_w;
           END;
           $$;

           CREATE FUNCTION f_multi_aliased_swapped() RETURNS TEXT LANGUAGE plpgsql AS $$
           DECLARE
               positions TEXT := 'var_pos';
               out_w TEXT;
           BEGIN
               SELECT positions INTO out_w
               FROM docs_pl d, unnest(d.tags, d.tsv) AS u(t, l, p, w)
               LIMIT 1;
               RETURN out_w;
           END;
           $$;"#,
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT f_late_order_limit(to_tsvector('simple', 'zebra alpha'), 1, 1)"
        ),
        "alpha"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT f_late_group_by_and_record(to_tsvector('simple', 'zebra alpha'))"
        ),
        "alpha"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT f_table_before_unnest_var_err(to_tsvector('simple', 'colvalue'))"
        ),
        "42702"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT f_table_before_unnest_var_col(to_tsvector('simple', 'colvalue'))"
        ),
        "colvalue"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT f_table_before_unnest_var_var(to_tsvector('simple', 'colvalue'))"
        ),
        "var_value"
    );
    assert_eq!(q(&mut s, "SELECT f_multi_aliased_default()"), "var_value");
    assert_eq!(q(&mut s, "SELECT f_multi_aliased_use_col()"), "var_value");
    assert_eq!(q(&mut s, "SELECT f_multi_aliased_swapped()"), "var_pos");

    // 4. Interaction with PR #532 (SRF in SELECT with GROUP BY)
    assert_eq!(
        q(
            &mut s,
            "SELECT unnest(to_tsvector('simple', 'hello world hello')) AS w, COUNT(*)
             GROUP BY w
             ORDER BY w"
        ),
        "(hello,\"{1,3}\",\"{D,D}\")|1;(world,{2},{D})|1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (unnest(to_tsvector('simple', 'hello world hello'))).lexeme AS w, COUNT(*)
             GROUP BY w
             ORDER BY w"
        ),
        "hello|1;world|1"
    );
    assert_eq!(
        q(
            &mut s,
            "WITH t(tsv) AS (
                 VALUES (to_tsvector('simple', 'hello world')),
                        (to_tsvector('simple', 'hello'))
             )
             SELECT (unnest(t.tsv)).lexeme AS w, COUNT(*)
             FROM t
             GROUP BY w
             ORDER BY w"
        ),
        "hello|2;world|1"
    );
}
