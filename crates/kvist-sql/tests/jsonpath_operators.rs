//! `jsonb @? jsonpath`, `jsonb @@ jsonpath` and `strict` paths with `.**`, where they meet the rest
//! of the engine. What they return is compared with PostgreSQL in
//! `crates/kvist-db/tests/pg_parity/jsonpath_operators.sql`.

mod common;

use common::*;
use kvist_sql::{DataType, parse_one};

const DOCS: &str = r#"CREATE TABLE docs (id INT PRIMARY KEY, payload JSONB NOT NULL);
    INSERT INTO docs VALUES (1, '[{"email":"a@example.com"}]'), (2, '{"email":"b"}'), (3, '{}');"#;

#[test]
fn queries_of_issue_517() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, DOCS);
    for (sql, want) in [
        (
            r#"SELECT id FROM docs WHERE (payload @? '$[*].email ? (@ == "a@example.com")')"#,
            "1",
        ),
        (
            r#"SELECT '[{"email":"a@example.com"}]'::jsonb @? '$[*].email ? (@ == "a@example.com")'"#,
            "t",
        ),
        (
            r#"SELECT '[{"email":"a@example.com"}]'::jsonb @@ '$[*].email == "a@example.com"'::jsonpath"#,
            "t",
        ),
        (
            r#"SELECT '[{"email":"a@example.com"}]'::jsonb @@ '$[*].email == "a@example.com"'"#,
            "t",
        ),
        (
            r#"SELECT jsonb_path_query_array('{"a": 1, "name": "root", "children":
                [{"a": 2, "name": "child"}]}'::jsonb, 'strict $.**.a')"#,
            "[1, 2]",
        ),
        (
            r#"SELECT jsonb_path_query_array('{"name": "root", "children": [{"a": 2}]}'::jsonb,
                'strict $.**.a')"#,
            "[2]",
        ),
    ] {
        assert_eq!(rows(&mut s, sql), want, "{sql}");
    }
}

/// The path can be a text that is not a literal.
#[test]
fn paths_from_texts() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, DOCS);
    run(
        &mut s,
        "CREATE TABLE paths (n INT PRIMARY KEY, path TEXT);
         INSERT INTO paths VALUES (1, '$.email'), (2, 'exists($.email)'), (3, NULL)",
    );
    let sql = "SELECT n, payload @? path, payload @@ path FROM docs, paths WHERE id = 3 ORDER BY n";
    assert_eq!(rows(&mut s, sql), "1|f|~\n2|t|f\n3|~|~");
    run(&mut s, "INSERT INTO paths VALUES (4, '$.')");
    assert_eq!(code(&mut s, sql), "42601");
}

#[test]
fn types_of_parameters() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, DOCS);
    let (jsonb, text) = (Some(DataType::Jsonb), Some(DataType::Text));
    let texts = Some(DataType::Array(Box::new(DataType::Text)));
    for (sql, want) in [
        ("SELECT $1 @? $2", vec![&jsonb, &text]),
        ("SELECT payload @? $1 FROM docs", vec![&text]),
        ("SELECT payload @@ $1 FROM docs", vec![&text]),
        (
            "SELECT payload @@ $1::jsonpath, payload @? $2::jsonpath FROM docs",
            vec![&text, &text],
        ),
        ("SELECT $1 @@ '$.a'::jsonpath", vec![&jsonb]),
        (
            "SELECT $1 @@ ANY(ARRAY['$.a == 1']::jsonpath[])",
            vec![&jsonb],
        ),
        ("SELECT $1 @@ ANY('{$.a == 1}'::jsonpath[])", vec![&jsonb]),
        ("SELECT $1 @? ANY(ARRAY['$.a']::jsonpath[])", vec![&jsonb]),
        ("SELECT payload @? ANY($1) FROM docs", vec![&texts]),
        ("SELECT payload @@ ANY($1) FROM docs", vec![&texts]),
        ("SELECT jsonb_path_match($1, $2)", vec![&jsonb, &text]),
        // Text search stays as it was.
        (
            "SELECT to_tsvector('a') @@ $1",
            vec![&Some(DataType::TsQuery)],
        ),
    ] {
        let stmt = parse_one(sql).unwrap();
        let params = s.parameter_types(&stmt, &[]).unwrap();
        assert_eq!(params.iter().collect::<Vec<_>>(), want, "{sql}");
        let columns = s.describe(&stmt, &params);
        assert_eq!(columns[0].data_type, DataType::Bool, "{sql}");
    }
}

#[test]
fn operators_for_other_types_do_not_exist() {
    let st = store();
    let mut s = sess(&st);
    for sql in [
        r#"SELECT '{"a":1}'::text @? '$.a'"#,
        "SELECT 1 @? '$.a'",
        "SELECT 1 @@ '$.a'",
        "SELECT '{}'::jsonb @? 1",
        "SELECT '{}'::jsonb @@ 1",
        "SELECT '{}'::jsonb @@ 'a'::tsquery",
        "SELECT 'a'::tsvector @@ '{}'::jsonb",
        "SELECT 'a'::tsvector @? '$'",
        "SELECT '{}'::jsonb @> '{}' @? '$'",
        r#"SELECT '{"a":1}'::text @@ '$.a == 1'::jsonpath"#,
        "SELECT 'a'::tsvector @@ '$.a'::jsonpath",
        "SELECT 'a'::tsquery @@ '$.a'::jsonpath",
        "SELECT '$.a'::jsonpath @@ 'a'::tsvector",
        "SELECT '$.a'::jsonpath @@ '{}'::jsonb",
        r#"SELECT '{"a":1}'::text @@ ANY(ARRAY['$.a == 1']::jsonpath[])"#,
        "SELECT 'a'::tsvector @@ ANY(ARRAY['$.a']::jsonpath[])",
        r#"SELECT '{"a":1}'::text @? ANY(ARRAY['$.a']::jsonpath[])"#,
        "SELECT '{}'::jsonb @@ ANY(ARRAY['a']::tsquery[])",
        "SELECT '{}'::jsonb @? ANY(ARRAY[1])",
    ] {
        assert_eq!(code(&mut s, sql), "42883", "{sql}");
    }
    assert_eq!(code(&mut s, "SELECT '{}' @? 1"), "42883");
    assert_eq!(code(&mut s, "SELECT '{' @? '$'"), "22P02");
}

/// Views, checks, indexes, policies and functions write the operators down and read them again.
#[test]
fn stored_expressions() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, DOCS);
    run(
        &mut s,
        r#"CREATE VIEW mailed AS SELECT id FROM docs
             WHERE payload @? '$.email' AND payload @@ '$.email != "c"'::jsonpath;
           CREATE INDEX docs_mailed ON docs (id) WHERE payload @? '$.email';
           CREATE INDEX docs_is_b ON docs ((payload @@ '$.email == "b"'));
           ALTER TABLE docs ADD CONSTRAINT no_phone CHECK (NOT payload @? '$.phone');
           CREATE FUNCTION has_email(doc JSONB) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
           BEGIN
             IF doc @? '$.email' AND doc @@ 'exists($.email)' THEN RETURN true; END IF;
             RETURN doc @? '$.email';
           END $$"#,
    );
    assert_eq!(rows(&mut s, "SELECT * FROM mailed ORDER BY id"), "1\n2");
    let view = rows(&mut s, "SELECT pg_get_viewdef('mailed'::regclass)");
    assert!(view.contains("@?") && view.contains("@@"), "{view}");
    let sql = "SELECT id FROM docs WHERE payload @? '$.email' ORDER BY id";
    assert_eq!(rows(&mut s, sql), "1\n2");
    let sql = r#"SELECT id FROM docs WHERE payload @@ '$.email == "b"'"#;
    assert_eq!(rows(&mut s, sql), "2");
    let sql = r#"INSERT INTO docs VALUES (4, '{"phone":1}')"#;
    assert_eq!(code(&mut s, sql), "23514");
    let sql = "SELECT id, has_email(payload) FROM docs ORDER BY id";
    assert_eq!(rows(&mut s, sql), "1|t\n2|t\n3|f");
}

/// A condition of a query may not see the rows that a policy hides, not even by its errors.
#[test]
fn policies_come_before_the_operators() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, DOCS);
    run(
        &mut s,
        "CREATE TABLE paths (id INT PRIMARY KEY, path TEXT);
         INSERT INTO paths VALUES (1, '$.email'), (2, '$.');
         CREATE POLICY own ON paths USING (id = 1);
         ALTER TABLE paths ENABLE ROW LEVEL SECURITY;
         CREATE POLICY mailed ON docs USING (payload @? '$.email');
         ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
         SET ROLE reader",
    );
    assert_eq!(rows(&mut s, "SELECT id FROM docs ORDER BY id"), "1\n2");
    let sql = r#"SELECT id FROM paths WHERE '{"email":1}'::jsonb @? path"#;
    assert_eq!(rows(&mut s, sql), "1");
    let sql = r#"SELECT id FROM docs WHERE payload @@ '$.email == "b"'"#;
    assert_eq!(rows(&mut s, sql), "2");
}

/// An index for text search does not serve the `@@` of a `jsonb`, and the other way around.
#[test]
fn both_kinds_of_match_on_one_table() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        r#"CREATE TABLE posts (id INT PRIMARY KEY, body TEXT, meta JSONB, words TSVECTOR);
           INSERT INTO posts SELECT n, 'post ' || n, jsonb_build_object('n', n),
             to_tsvector('english', 'post ' || n) FROM generate_series(1, 300) n;
           CREATE INDEX posts_meta ON posts USING gin (meta);
           CREATE INDEX posts_words ON posts USING gin (words);
           CREATE INDEX posts_body ON posts USING gin (to_tsvector('english', body))"#,
    );
    for (sql, scan) in [
        ("SELECT id FROM posts WHERE meta @@ '$.n == 7'", "SeqScan"),
        (
            "SELECT id FROM posts WHERE meta @? '$.n ? (@ == 7)'",
            "SeqScan",
        ),
        (
            "SELECT id FROM posts WHERE words @@ '7'::tsquery",
            "posts_words",
        ),
        (
            "SELECT id FROM posts WHERE to_tsvector('english', body) @@ '7'::tsquery",
            "posts_body",
        ),
        (
            "SELECT id FROM posts WHERE words @@ '7'::tsquery AND meta @@ '$.n == 7'",
            "posts_words",
        ),
    ] {
        assert_eq!(rows(&mut s, sql), "7", "{sql}");
        let plan = rows(&mut s, &format!("EXPLAIN {sql}"));
        assert!(plan.contains(scan), "{sql}: {plan}");
    }
}

#[test]
fn jsonpath_any_all_and_casts_validate_types_and_syntax() {
    let st = store();
    let mut s = sess(&st);
    for (sql, want) in [
        (
            r#"SELECT '{"a":1}' @@ ANY(ARRAY['$.a == 1']::jsonpath[])"#,
            "t",
        ),
        (
            r#"SELECT '{"a":1}' @@ ANY(ARRAY['$.a == 2']::jsonpath[])"#,
            "f",
        ),
        (
            r#"SELECT '{"a":1}' @@ ANY('{$.a == 1,$.a == 2}'::jsonpath[])"#,
            "t",
        ),
        (
            r#"SELECT '{"a":1}' @@ ANY(ARRAY['$.a == 1'::jsonpath])"#,
            "t",
        ),
        (r#"SELECT '{"a":1}' @? ANY(ARRAY['$.a']::jsonpath[])"#, "t"),
        (r#"SELECT '{"a":1}' @? ANY(ARRAY['$.b']::jsonpath[])"#, "f"),
        ("SELECT pg_typeof('$.a'::jsonpath)::text", "jsonpath"),
        ("SELECT pg_typeof(NULL::jsonpath)::text", "jsonpath"),
        (
            "SELECT pg_typeof(ARRAY['$.a']::jsonpath[])::text",
            "jsonpath[]",
        ),
        (
            "SELECT pg_typeof(ARRAY['$.a'::jsonpath])::text",
            "jsonpath[]",
        ),
        ("SELECT ('$' || '.a')::jsonpath", "$.a"),
        ("SELECT ARRAY['$' || '.a']::jsonpath[]", "{$.a}"),
    ] {
        assert_eq!(rows(&mut s, sql), want, "{sql}");
    }
    for sql in [
        "SELECT pg_typeof(1::jsonpath)",
        "SELECT ARRAY[1]::jsonpath[]",
        "SELECT 1::jsonpath[]",
        "SELECT '{$.a}'::text::jsonpath[]",
    ] {
        assert_eq!(code(&mut s, sql), "42846", "{sql}");
    }
    for sql in [
        "SELECT pg_typeof('$.'::jsonpath)",
        "SELECT pg_typeof('$.'::text::jsonpath)",
        "SELECT pg_typeof(('$' || '.')::jsonpath)",
        "SELECT '{$.}'::jsonpath[]",
        "SELECT ARRAY['$.']::jsonpath[]",
        "SELECT ARRAY['$.a'::jsonpath, '$.']",
        "SELECT '$.'::text::jsonpath",
        "SELECT ('$' || '.')::jsonpath",
        "SELECT NULL::jsonb @? ('$' || '.')::jsonpath",
        "SELECT NULL::jsonb @@ ('$' || '.')::jsonpath",
        "SELECT NULL::jsonb @? '$.'::text::jsonpath",
        "SELECT ARRAY['$' || '.']::jsonpath[]",
        "SELECT NULL::jsonb @? ANY(ARRAY['$' || '.']::jsonpath[])",
    ] {
        assert_eq!(code(&mut s, sql), "42601", "{sql}");
    }
}

#[test]
fn exists_short_circuits_before_strict_errors() {
    let st = store();
    let mut s = sess(&st);
    for (sql, want) in [
        (
            r#"SELECT '[{"a":true}, 2, {"a":true}]'::jsonb @? 'strict $[*].a'"#,
            "t",
        ),
        (
            r#"SELECT jsonb_path_exists('[{"a":true}, 2, {"a":true}]'::jsonb, 'strict $[*].a')"#,
            "t",
        ),
        (
            r#"SELECT jsonb_path_exists('[{"a":true}, 2, {"a":true}]'::jsonb, 'strict $[*].a', '{}', true)"#,
            "t",
        ),
        (
            r#"SELECT '[{"a":{"b":1}}, {"a":2}]'::jsonb @? 'strict $[*].a.b'"#,
            "t",
        ),
        (
            r#"SELECT jsonb_path_exists('[{"a":{"b":1}}, {"a":2}]'::jsonb, 'strict $[*].a.b')"#,
            "t",
        ),
        (
            r#"SELECT '[{"b":1}, 2, {"a":true}]'::jsonb @? 'strict $[*].a'"#,
            "~",
        ),
        (r#"SELECT '[1,2,3]'::jsonb @? 'strict $[0,7,1]'"#, "t"),
        (
            r#"SELECT jsonb_path_exists('[1,2,3]'::jsonb, 'strict $[0,7,1]')"#,
            "t",
        ),
        (r#"SELECT '[1,2,3]'::jsonb @? 'strict $[7,0]'"#, "~"),
        (
            r#"SELECT '[{"a":true}, 2]'::jsonb @@ 'strict exists($[*].a)'"#,
            "t",
        ),
        (
            r#"SELECT '[{"a":true}, 2, {"a":true}]'::jsonb @@ 'strict $[*].a'"#,
            "t",
        ),
    ] {
        assert_eq!(rows(&mut s, sql), want, "{sql}");
    }
    assert_eq!(
        code(
            &mut s,
            r#"SELECT jsonb_path_exists('[{"b":1}, 2, {"a":true}]'::jsonb, 'strict $[*].a')"#
        ),
        "2203A"
    );
    assert_eq!(
        code(
            &mut s,
            r#"SELECT jsonb_path_query_array('[{"a":true}, 2, {"a":true}]'::jsonb, 'strict $[*].a')"#
        ),
        "2203A"
    );
}

#[test]
fn catalog_ddl_subscript_overflow_and_case_insensitive_exists() {
    let st = store();
    let mut s = sess(&st);
    // Major 4: jsonb_path_match in pg_proc
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM pg_catalog.pg_proc WHERE proname = 'jsonb_path_match'"
        ),
        "3"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT 'jsonb_path_match(jsonb,text)'::regprocedure::text"
        ),
        "jsonb_path_match(jsonb,text)"
    );
    assert_eq!(code(&mut s, "SELECT 'jsonb_path_match'::regproc"), "42725");

    // Minor 5: DDL using jsonpath raises 0A000 instead of 42704
    for sql in [
        "CREATE TABLE t_jp (p jsonpath)",
        "CREATE TABLE t_jp_arr (p jsonpath[])",
        "CREATE TYPE c_jp AS (p jsonpath)",
        "CREATE DOMAIN d_jp AS jsonpath",
        "CREATE FUNCTION f_jp(p jsonpath) RETURNS int LANGUAGE sql AS 'SELECT 1'",
    ] {
        assert_eq!(code(&mut s, sql), "0A000", "{sql}");
    }

    // Minor 6: OID 4073 maps to text[]
    assert_eq!(
        DataType::from_pg_oid(4073),
        DataType::Array(Box::new(DataType::Text))
    );

    // Minor 7: subscript overflow after .** in strict mode is skipped
    assert_eq!(
        rows(
            &mut s,
            "SELECT jsonb_path_query_array('[[1,2]]'::jsonb, 'strict $.**[9223372036854775807 + 1]')"
        ),
        "[]"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('[[1,2]]'::jsonb, 'strict $.**[$x]', '{"x": 1e30}')"#
        ),
        "[]"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT jsonb_path_query_array('[1,2]'::jsonb, 'strict $[9223372036854775807 + 1]')"
        ),
        "22033"
    );

    // Nit 8: !EXISTS is case-insensitive
    for (sql, want) in [
        (r#"SELECT '{"a":1}'::jsonb @@ '!EXISTS($.a)'"#, "f"),
        (r#"SELECT '{"a":1}'::jsonb @@ '!EXISTS($.b)'"#, "t"),
        (r#"SELECT '{"a":1}'::jsonb @@ '!Exists($.b)'"#, "t"),
    ] {
        assert_eq!(rows(&mut s, sql), want, "{sql}");
    }
}
