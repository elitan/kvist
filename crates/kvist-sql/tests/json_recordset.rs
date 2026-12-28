//! Integration tests for JSON recordset table functions (`json[b]_to_record[set]`,
//! `json[b]_populate_record[set]`) and typed `FROM` column-definition lists.

mod common;

use common::{code, q, run, sess, store};

#[test]
fn postgrest_bulk_insert_and_upsert() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA api;
         CREATE TABLE api.books (
             id serial PRIMARY KEY,
             author_id int NOT NULL,
             title text NOT NULL,
             rating numeric(3, 1) DEFAULT 0.0
         )",
    );

    // Exact PostgREST bulk INSERT with json_populate_recordset + LATERAL + CTE + RETURNING *
    assert_eq!(
        q(
            &mut s,
            "WITH pgrst_body AS (
                 SELECT '[{\"author_id\": 2, \"title\": \"Book One\"}, {\"author_id\": 3, \"title\": \"Book Two\"}]'::jsonb AS pgrst_scalar
             )
             INSERT INTO api.books (author_id, title)
             SELECT author_id, title
             FROM pgrst_body, LATERAL json_populate_recordset(null::api.books, pgrst_body.pgrst_scalar)
             RETURNING id, author_id, title, rating"
        ),
        "1|2|Book One|0.0;2|3|Book Two|0.0"
    );

    // PostgREST bulk UPSERT (ON CONFLICT DO UPDATE RETURNING *) with jsonb_populate_recordset
    assert_eq!(
        q(
            &mut s,
            "WITH pgrst_body AS (
                 SELECT '[
                     {\"id\": 1, \"author_id\": 2, \"title\": \"Book One (Rev)\", \"rating\": 4.5},
                     {\"id\": 10, \"author_id\": 7, \"title\": \"Book Ten\", \"rating\": 5.0}
                 ]'::jsonb AS pgrst_scalar
             )
             INSERT INTO api.books (id, author_id, title, rating)
             SELECT id, author_id, title, rating
             FROM pgrst_body, LATERAL jsonb_populate_recordset(null::api.books, pgrst_body.pgrst_scalar)
             ON CONFLICT (id) DO UPDATE
               SET title = EXCLUDED.title, rating = EXCLUDED.rating
             RETURNING id, author_id, title, rating"
        ),
        "1|2|Book One (Rev)|4.5;10|7|Book Ten|5.0"
    );

    assert_eq!(
        q(
            &mut s,
            "SELECT id, author_id, title, rating FROM api.books ORDER BY id"
        ),
        "1|2|Book One (Rev)|4.5;2|3|Book Two|0.0;10|7|Book Ten|5.0"
    );
}

#[test]
fn json_and_jsonb_to_recordset_and_to_record() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE status_enum AS ENUM ('draft', 'published', 'archived');
         CREATE TYPE addr AS (city text, zip int);",
    );

    // jsonb_to_recordset with typed column list (all core types)
    assert_eq!(
        q(
            &mut s,
            "SELECT id, name, meta->>'k', tags, active, score, status, loc
             FROM jsonb_to_recordset('[
                 {
                     \"id\": 1,
                     \"name\": \"Alice\",
                     \"meta\": {\"k\": \"v1\"},
                     \"tags\": [\"rust\", \"sql\"],
                     \"active\": true,
                     \"score\": 98.50,
                     \"status\": \"published\",
                     \"loc\": {\"city\": \"Stockholm\", \"zip\": 11122},
                     \"ignored_extra\": 999
                 },
                 {
                     \"id\": \"2\",
                     \"name\": \"Bob\",
                     \"meta\": null,
                     \"tags\": \"{a,b}\",
                     \"active\": \"false\",
                     \"score\": \"12.34\"
                 }
             ]'::jsonb) AS x(
                 id int,
                 name text,
                 meta jsonb,
                 tags text[],
                 active bool,
                 score numeric(10, 2),
                 status status_enum,
                 loc addr
             )
             ORDER BY id"
        ),
        "1|Alice|v1|{rust,sql}|t|98.50|published|(Stockholm,11122);2|Bob|NULL|{a,b}|f|12.34|NULL|NULL"
    );

    // json_to_recordset (json cast and untyped text literal)
    assert_eq!(
        q(
            &mut s,
            "SELECT a, b FROM json_to_recordset('[{\"a\": 10, \"b\": \"hi\"}, {\"a\": 20}]'::json) AS x(a int, b text) ORDER BY a"
        ),
        "10|hi;20|NULL"
    );

    // Without AS keyword: `alias(col type, ...)`
    assert_eq!(
        q(
            &mut s,
            "SELECT x.id, x.label FROM jsonb_to_recordset('[{\"id\": 5, \"label\": \"ok\"}]'::jsonb) x(id int, label text)"
        ),
        "5|ok"
    );

    // Anonymous alias: `AS (col type, ...)`
    assert_eq!(
        q(
            &mut s,
            "SELECT id, label FROM jsonb_to_record('{\"id\": 7, \"label\": \"single\"}'::jsonb) AS (id int, label text)"
        ),
        "7|single"
    );

    // json_to_record single object
    assert_eq!(
        q(
            &mut s,
            "SELECT uid, created, price, raw
             FROM json_to_record('{
                 \"uid\": \"550e8400-e29b-41d4-a716-446655440000\",
                 \"created\": \"2026-01-15T12:30:00Z\",
                 \"price\": 12345678901234567890.25,
                 \"raw\": \"\\\\xdeadbeef\"
             }'::json) AS r(uid uuid, created timestamptz, price numeric, raw bytea)"
        ),
        "550e8400-e29b-41d4-a716-446655440000|2026-01-15 12:30:00+00|12345678901234567890.25|\\xdeadbeef"
    );

    // Explicit JSON null for a jsonb column becomes SQL NULL (matches PostgreSQL)
    assert_eq!(
        q(
            &mut s,
            "SELECT a IS NULL, b IS NULL
             FROM jsonb_to_record('{\"a\": null, \"b\": {\"nested\": null}}'::jsonb) AS x(a jsonb, b jsonb)"
        ),
        "t|f"
    );

    // Case-sensitive JSON key matching with quoted column names
    assert_eq!(
        q(
            &mut s,
            "SELECT id, \"CamelCase\"
             FROM jsonb_to_record('{\"ID\": 99, \"id\": 1, \"CamelCase\": \"yes\"}'::jsonb) AS x(id int, \"CamelCase\" text)"
        ),
        "1|yes"
    );

    // WITH ORDINALITY (both forms)
    assert_eq!(
        q(
            &mut s,
            "SELECT a, ordinality
             FROM jsonb_to_recordset('[{\"a\": \"x\"}, {\"a\": \"y\"}]'::jsonb) WITH ORDINALITY AS t(a text)"
        ),
        "x|1;y|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT v, pos
             FROM jsonb_to_recordset('[{\"a\": \"x\"}, {\"a\": \"y\"}]'::jsonb) AS (a text) WITH ORDINALITY AS t(v, pos)"
        ),
        "x|1;y|2"
    );

    // Enum ordering works on columns emitted by jsonb_to_recordset
    assert_eq!(
        q(
            &mut s,
            "SELECT status
             FROM jsonb_to_recordset('[{\"status\": \"archived\"}, {\"status\": \"draft\"}, {\"status\": \"published\"}]'::jsonb) AS x(status status_enum)
             WHERE status > 'draft'
             ORDER BY status"
        ),
        "published;archived"
    );

    // Untyped column aliases continue to work identically
    assert_eq!(
        q(
            &mut s,
            "SELECT k, v FROM jsonb_each_text('{\"a\": \"1\", \"b\": \"2\"}'::jsonb) AS e(k, v) ORDER BY k"
        ),
        "a|1;b|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT val, ord FROM unnest(ARRAY[10, 20]) WITH ORDINALITY AS u(val, ord)"
        ),
        "10|1;20|2"
    );
}

#[test]
fn populate_record_base_rows_composites_and_scalar() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA app;
         CREATE TYPE app.item AS (id int, name text, note text);
         CREATE TABLE app.books (id int PRIMARY KEY, title text, copies int);
         INSERT INTO app.books VALUES (1, 'Dune', 3), (2, 'Foundation', 5);",
    );

    // Composite type with non-null base: missing key preserves base, explicit JSON null overwrites
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM jsonb_populate_record(
                 ROW(10, 'Original', 'Keep me')::app.item,
                 '{\"name\": \"Updated\", \"note\": null}'::jsonb
             )"
        ),
        "10|Updated|NULL"
    );

    // Table whole-row reference in LATERAL jsonb_populate_record
    assert_eq!(
        q(
            &mut s,
            "SELECT p.id, p.title, p.copies
             FROM app.books b,
                  LATERAL jsonb_populate_record(b, '{\"copies\": 99}'::jsonb) AS p
             ORDER BY p.id"
        ),
        "1|Dune|99;2|Foundation|99"
    );

    // Table base with ROW(...)::app.books cast
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM json_populate_record(
                 ROW(7, 'Old', 1)::app.books,
                 '{\"title\": \"New\"}'::json
             )"
        ),
        "7|New|1"
    );

    // Scalar expression: field access & .* expansion
    assert_eq!(
        q(
            &mut s,
            "SELECT (jsonb_populate_record(null::app.books, '{\"id\": 42, \"title\": \"Scalar\"}'::jsonb)).title"
        ),
        "Scalar"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (jsonb_populate_record(null::app.books, '{\"id\": 42, \"title\": \"Scalar\", \"copies\": 4}'::jsonb)).*"
        ),
        "42|Scalar|4"
    );

    // Unqualified table name in search_path + WITH ORDINALITY + column alias override
    run(&mut s, "CREATE TABLE notes (k int, body text)");
    assert_eq!(
        q(
            &mut s,
            "SELECT col_k, col_body, pos
             FROM jsonb_populate_recordset(null::notes, '[{\"k\": 1, \"body\": \"a\"}, {\"k\": 2, \"body\": \"b\"}]'::jsonb)
             WITH ORDINALITY AS n(col_k, col_body, pos)"
        ),
        "1|a|1;2|b|2"
    );
}

#[test]
fn lateral_multi_row_views_ctes_and_edge_cases() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE batches (batch_id int PRIMARY KEY, payload jsonb);
         INSERT INTO batches VALUES
             (1, '[{\"k\": \"a\", \"n\": 1}, {\"k\": \"b\", \"n\": 2}]'::jsonb),
             (2, '[]'::jsonb),
             (3, NULL),
             (4, '[{\"k\": \"c\", \"n\": 3}]'::jsonb);",
    );

    // LATERAL with multiple outer rows (including empty array and NULL)
    assert_eq!(
        q(
            &mut s,
            "SELECT b.batch_id, x.k, x.n
             FROM batches b, LATERAL jsonb_to_recordset(b.payload) AS x(k text, n int)
             ORDER BY b.batch_id, x.n"
        ),
        "1|a|1;1|b|2;4|c|3"
    );

    // LEFT JOIN LATERAL keeps rows with empty/NULL payloads as NULL
    assert_eq!(
        q(
            &mut s,
            "SELECT b.batch_id, x.k, x.n
             FROM batches b
             LEFT JOIN LATERAL jsonb_to_recordset(b.payload) AS x(k text, n int) ON true
             ORDER BY b.batch_id, x.n"
        ),
        "1|a|1;1|b|2;2|NULL|NULL;3|NULL|NULL;4|c|3"
    );

    // Zero outer rows in LATERAL returns 0 rows cleanly with correct schema
    assert_eq!(
        q(
            &mut s,
            "SELECT x.k, x.n
             FROM batches b, LATERAL jsonb_to_recordset(b.payload) AS x(k text, n int)
             WHERE b.batch_id = 999"
        ),
        ""
    );

    // NULL input and empty array edge cases
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM jsonb_to_recordset(NULL::jsonb) AS x(a int, b text)"
        ),
        ""
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM jsonb_to_recordset('[]'::jsonb) AS x(a int, b text)"
        ),
        ""
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM jsonb_to_record(NULL::jsonb) AS x(a int, b text)"
        ),
        "NULL|NULL"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM jsonb_populate_record(null::batches, NULL::jsonb)"
        ),
        "NULL|NULL"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM jsonb_populate_recordset(null::batches, NULL::jsonb)"
        ),
        ""
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM jsonb_populate_recordset(null::batches, '[]'::jsonb)"
        ),
        ""
    );

    // JSON null element inside recordset array produces an all-NULL (or base) row
    assert_eq!(
        q(
            &mut s,
            "SELECT a, b FROM jsonb_to_recordset('[null, {\"a\": 1, \"b\": \"ok\"}]'::jsonb) AS x(a int, b text)"
        ),
        "NULL|NULL;1|ok"
    );

    // View creation, deparsing, and querying
    run(
        &mut s,
        "CREATE VIEW flat_batches AS
         SELECT b.batch_id, x.k, x.n
         FROM batches b, LATERAL jsonb_to_recordset(b.payload) AS x(k text, n int)",
    );
    assert_eq!(
        q(&mut s, "SELECT * FROM flat_batches ORDER BY batch_id, n"),
        "1|a|1;1|b|2;4|c|3"
    );
    let viewdef = q(&mut s, "SELECT pg_get_viewdef('flat_batches')");
    assert!(
        viewdef.contains("jsonb_to_recordset") && viewdef.contains("integer"),
        "unexpected viewdef: {viewdef}"
    );

    // User-defined RETURNS record function with typed column list
    run(
        &mut s,
        "CREATE FUNCTION make_pair(a int, b text) RETURNS record LANGUAGE sql AS $$ SELECT a, b $$",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT x, y FROM make_pair(42, 'hello') AS p(x int, y text)"
        ),
        "42|hello"
    );
}

#[test]
fn errors_and_validation() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('happy', 'sad');
         CREATE TABLE items (id int PRIMARY KEY, name varchar(5), m mood);",
    );

    // Invalid JSON shapes -> 22023
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_recordset('{\"a\": 1}'::jsonb) AS x(a int)"
        ),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM json_to_recordset('42'::json) AS x(a int)"
        ),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_recordset('null'::jsonb) AS x(a int)"
        ),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('[1, 2]'::jsonb) AS x(a int)"
        ),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM json_to_record('\"hello\"'::json) AS x(a int)"
        ),
        "22023"
    );
    // High-precision JSON number (internally encoded object) must NOT be treated as a JSON object!
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('3.00'::jsonb) AS x(a int)"
        ),
        "22023"
    );
    // Non-object element inside recordset array -> 22023
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_recordset('[1, 2]'::jsonb) AS x(a int)"
        ),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM json_populate_recordset(null::items, '{\"id\": 1}'::jsonb)"
        ),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM json_populate_record(null::items, '[{\"id\": 1}]'::jsonb)"
        ),
        "22023"
    );

    // Invalid type casts -> 22P02 / 22003 / 22001
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('{\"a\": \"not_an_int\"}'::jsonb) AS x(a int)"
        ),
        "22P02"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('{\"a\": 1.5}'::jsonb) AS x(a int)"
        ),
        "22P02"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('{\"b\": \"notabool\"}'::jsonb) AS x(b bool)"
        ),
        "22P02"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('{\"u\": \"not-a-uuid\"}'::jsonb) AS x(u uuid)"
        ),
        "22P02"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_populate_record(null::items, '{\"m\": \"angry\"}'::jsonb)"
        ),
        "22P02"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('{\"a\": 999999999999}'::jsonb) AS x(a int)"
        ),
        "22003"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_populate_record(null::items, '{\"name\": \"too_long\"}'::jsonb)"
        ),
        "22001"
    );

    // Column definition list syntax & semantic errors -> 42601 / 42701 / 42704 / 42P18 / 22023
    assert_eq!(
        code(&mut s, "SELECT * FROM jsonb_to_record('{\"a\": 1}'::jsonb)"),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_recordset('[{\"a\": 1}]'::jsonb) AS x(a)"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_each('{\"a\": 1}'::jsonb) AS x(k text, v jsonb)"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_populate_recordset(null::items, '[]'::jsonb) AS x(id int)"
        ),
        "42601"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('{\"a\": 1}'::jsonb) AS x(a int, a text)"
        ),
        "42701"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_populate_record(null::no_such_table, '{}'::jsonb)"
        ),
        "42704"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_populate_record(null::int, '{}'::jsonb)"
        ),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_populate_record(null::items[], '{}'::jsonb)"
        ),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_populate_record(null, '{}'::jsonb)"
        ),
        "42P18"
    );
}

#[test]
fn review_regressions() {
    let st = store();
    let mut s = sess(&st);

    // #1: Preserve named composite RowType in json[b]_populate_record[set]
    run(
        &mut s,
        "CREATE TYPE my_pair AS (a int, b text);
         CREATE TABLE pairs (p my_pair);",
    );
    run(
        &mut s,
        "INSERT INTO pairs VALUES (jsonb_populate_record(NULL::my_pair, '{\"a\": 1, \"b\": \"hi\"}'::jsonb))",
    );
    assert_eq!(q(&mut s, "SELECT p FROM pairs"), "(1,hi)");
    assert_eq!(
        q(
            &mut s,
            "SELECT pg_typeof(jsonb_populate_record(NULL::my_pair, '{\"a\": 1}'::jsonb))"
        ),
        "my_pair"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT jsonb_populate_record(NULL::my_pair, '{\"a\": 1, \"b\": \"a\"}'::jsonb)
             UNION ALL
             SELECT ROW(2, 'b')::my_pair"
        ),
        "(1,a);(2,b)"
    );

    // #2: Scalar & SELECT-list populate_record[set] with ROW(...)::table_name
    run(
        &mut s,
        "CREATE TABLE rbooks (id int, title text, copies int);",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (jsonb_populate_record(ROW(7, 'Old', 1)::rbooks, '{\"title\": \"New\"}'::jsonb)).title"
        ),
        "New"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT jsonb_populate_recordset(ROW(7, 'Old', 1)::rbooks, '[{\"title\": \"New\"}]'::jsonb)"
        ),
        "(7,New,1)"
    );

    // #3: DROP TYPE dependency tracking + view search_path pinning for col_defs
    run(
        &mut s,
        "CREATE SCHEMA s_dep;
         CREATE TYPE s_dep.mood AS ENUM ('sad', 'happy');
         SET search_path = s_dep, public;
         CREATE VIEW public.v_mood AS
             SELECT * FROM jsonb_to_record('{\"m\": \"happy\"}'::jsonb) AS x(m mood);
         RESET search_path;",
    );
    assert_eq!(code(&mut s, "DROP TYPE s_dep.mood"), "2BP01");
    assert_eq!(q(&mut s, "SELECT m FROM public.v_mood"), "happy");

    // #4: Enum ordering in composites in col_defs, LATERAL whole-row, and scalar populate_record
    run(
        &mut s,
        "CREATE TYPE person AS (name text, m s_dep.mood);
         CREATE TABLE mood_rows (id int, m s_dep.mood);
         INSERT INTO mood_rows VALUES (1, 'happy');",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (x.p).m < 'sad'
             FROM jsonb_to_record('{\"p\": {\"name\": \"a\", \"m\": \"happy\"}}'::jsonb) AS x(p person)"
        ),
        "f"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT x.m < 'sad'
             FROM mood_rows, LATERAL jsonb_populate_record(mood_rows, '{\"id\": 2}'::jsonb) AS x"
        ),
        "f"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT (jsonb_populate_record(NULL::person, '{\"name\": \"a\", \"m\": \"happy\"}'::jsonb)).m < 'sad'"
        ),
        "f"
    );

    // #5: Non-array JSON values (including `{}`) for array column -> 22023 expected JSON array
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('{\"tags\": {}}'::jsonb) AS x(tags int[])"
        ),
        "22023"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('{\"tags\": 123}'::jsonb) AS x(tags int[])"
        ),
        "22023"
    );

    // #6: WITH ORDINALITY AS (col type, ...) + view deparse preserving col_aliases without ordinality
    assert_eq!(
        q(
            &mut s,
            "SELECT a, ordinality
             FROM jsonb_to_recordset('[{\"a\": 10}, {\"a\": 20}]'::jsonb) WITH ORDINALITY AS (a int)"
        ),
        "10|1;20|2"
    );
    run(
        &mut s,
        "CREATE VIEW v_renamed AS
         SELECT renamed FROM jsonb_to_recordset('[{\"a\": 1}]'::jsonb) AS (a int) AS t(renamed)",
    );
    let def = q(&mut s, "SELECT pg_get_viewdef('v_renamed')");
    assert!(
        def.contains("renamed"),
        "viewdef dropped col_aliases: {def}"
    );
    assert_eq!(q(&mut s, "SELECT renamed FROM v_renamed"), "1");

    // #7: Parameter type inference for scalar jsonb_populate_record($1) -> jsonb
    let stmt =
        kvist_sql::parse_one("SELECT (jsonb_populate_record(NULL::rbooks, $1)).title").unwrap();
    assert_eq!(
        s.parameter_types(&stmt, &[]).unwrap(),
        vec![Some(kvist_sql::DataType::Jsonb)]
    );

    // #8: Composite string literal in JSON validates nested enum labels
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM jsonb_to_record('{\"p\": \"(a,angry)\"}'::jsonb) AS x(p person)"
        ),
        "22P02"
    );

    // #9: PL/pgSQL ambiguity detection for composite fields in jsonb_populate_record
    run(
        &mut s,
        "CREATE FUNCTION pl_ambig(a int) RETURNS int LANGUAGE plpgsql AS $$
         DECLARE res int;
         BEGIN
             SELECT a INTO res FROM jsonb_populate_record(NULL::my_pair, '{\"a\": 99, \"b\": \"hi\"}'::jsonb);
             RETURN res;
         END;
         $$",
    );
    assert_eq!(code(&mut s, "SELECT pl_ambig(1)"), "42702");
}
