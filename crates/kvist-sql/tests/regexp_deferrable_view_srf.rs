//! Integration tests for:
//! 1. `regexp_match(text, text [, text]) -> text[]` and regex flags
//! 2. `[NOT] DEFERRABLE [INITIALLY DEFERRED | INITIALLY IMMEDIATE]` on `UNIQUE` and `PRIMARY KEY`
//!    constraints, plus `SET CONSTRAINTS`
//! 3. Built-in set-returning / table functions (`jsonb_array_elements`, `jsonb_each`, etc.)
//!    inside `CREATE VIEW`, `WITH ... AS MATERIALIZED`, `CROSS JOIN LATERAL`, and `SELECT`

mod common;

use common::*;
use kvist_sql::TableSchema;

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
