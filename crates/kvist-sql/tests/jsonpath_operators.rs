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
