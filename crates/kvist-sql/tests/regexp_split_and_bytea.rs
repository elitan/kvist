//! Integration tests for:
//! 1. `regexp_split_to_array(string text, pattern text [, flags text]) -> text[]`
//! 2. `regexp_split_to_table(string text, pattern text [, flags text]) -> SETOF text`
//! 3. `get_byte(bytes bytea, offset int) -> int4` and `set_byte(bytes bytea, offset int, new_value int) -> bytea`
//! 4. `log(x)` (1-arg base-10) and `log(base, x)` (2-arg), plus a PL/pgSQL random-ID generator
//!    combining `regexp_split_to_array`, `array_length`, `log`, `<<`, `gen_random_bytes`,
//!    `get_byte`, bitwise `&`, and 1-based array indexing.

mod common;

use std::collections::HashSet;

use common::*;
use kvist_sql::{DataType, parse_one};

// ---- 1. regexp_split_to_array ----

#[test]
fn regexp_split_to_array_semantics_and_flags() {
    let st = store();
    let mut s = sess(&st);

    // Basic splitting and empty pattern (ASCII + Unicode)
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('a,b,c', ',')"),
        "{a,b,c}"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT regexp_split_to_array(E'hello   world\tfoo', '\s+')"
        ),
        "{hello,world,foo}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('abc', '')"),
        "{a,b,c}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('héllo🚀', '')"),
        "{h,é,l,l,o,🚀}"
    );

    // Empty string & consecutive/leading/trailing delimiters (exact PG 17/18 behavior)
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('', '')"),
        "{\"\"}"
    );
    assert_eq!(
        rows(&mut s, "SELECT cardinality(regexp_split_to_array('', ''))"),
        "1"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('', ',')"),
        "{\"\"}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('a,,b', ',')"),
        "{a,\"\",b}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array(',a,', ',')"),
        "{\"\",a,\"\"}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('a', 'a')"),
        "{\"\",\"\"}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('abc', 'x')"),
        "{abc}"
    );

    // Zero-length match edge cases matching PostgreSQL 18.6
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('ab', 'a*')"),
        "{\"\",b}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('aaa', 'a*')"),
        "{\"\",\"\"}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('aba', 'b*')"),
        "{a,a}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('abcda', 'b*')"),
        "{a,c,d,a}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('a,b,', ',*')"),
        "{a,b,\"\"}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('a,,b', ',?')"),
        "{a,\"\",b}"
    );
    assert_eq!(
        rows(&mut s, r"SELECT regexp_split_to_array('a b', '\y')"),
        "{a,\" \",b}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('abc', '^')"),
        "{abc}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('abc', '$')"),
        "{abc}"
    );

    // Flags: i, c, n, m, s, x, q, qx
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('aXbxc', 'x', 'i')"),
        "{a,b,c}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('aXbxc', 'x', 'c')"),
        "{aXb,c}"
    );
    assert_eq!(
        rows(&mut s, r"SELECT regexp_split_to_array(E'a\n\nb', '^', 'n')"),
        "{\"a\n\",\"\n\",b}"
    );
    assert_eq!(
        rows(&mut s, r"SELECT regexp_split_to_array(E'a\nb', '^', 'm')"),
        "{\"a\n\",b}"
    );
    assert_eq!(
        rows(&mut s, r"SELECT regexp_split_to_array(E'a\nb', 'a.b', 's')"),
        "{\"\",\"\"}"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT regexp_split_to_array('a::b::c', ': :', 'x')"
        ),
        "{a,b,c}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('a.b.c', '.', 'q')"),
        "{a,b,c}"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('a b c', ' ', 'qx')"),
        "{a,b,c}"
    );

    // NULL propagation
    assert_eq!(rows(&mut s, "SELECT regexp_split_to_array(NULL, ',')"), "~");
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('a,b', NULL)"),
        "~"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_array('a,b', ',', NULL)"),
        "~"
    );

    // Schema-qualified pg_catalog call and pg_typeof
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_catalog.regexp_split_to_array('x-y', '-'), pg_typeof(regexp_split_to_array('x-y', '-'))"
        ),
        "{x,y}|text[]"
    );

    // Reject 'g' flag with SQLSTATE 22023 (matching PG 17/18)
    let err = s
        .execute_sql("SELECT regexp_split_to_array('a,b', ',', 'g')")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "22023");
    assert!(
        err.to_string()
            .contains("regexp_split_to_array() does not support the \"global\" option"),
        "unexpected error: {err}"
    );

    // Invalid flag, invalid regex, wrong arity
    assert_eq!(
        code(&mut s, "SELECT regexp_split_to_array('a', 'a', 'z')"),
        "22023"
    );
    assert_eq!(
        code(&mut s, "SELECT regexp_split_to_array('a', '(unclosed')"),
        "2201B"
    );
    assert_eq!(code(&mut s, "SELECT regexp_split_to_array('a')"), "42883");
    assert_eq!(
        code(&mut s, "SELECT regexp_split_to_array('a', 'a', 'i', 'x')"),
        "42883"
    );
}

#[test]
fn regexp_split_to_array_in_ddl_and_params() {
    let st = store();
    let mut s = sess(&st);

    // Parameter type inference & result describe
    let stmt = parse_one("SELECT regexp_split_to_array($1, $2, $3)").unwrap();
    let params = s.parameter_types(&stmt, &[]).unwrap();
    assert_eq!(
        params,
        vec![
            Some(DataType::Text),
            Some(DataType::Text),
            Some(DataType::Text),
        ]
    );
    let cols = s.describe(&stmt, &params);
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].data_type, DataType::Array(Box::new(DataType::Text)));

    // IMMUTABLE: works in CHECK, GENERATED STORED, and expression indexes
    run(
        &mut s,
        r"CREATE TABLE items (
            id INT PRIMARY KEY,
            tags TEXT NOT NULL CHECK (array_length(regexp_split_to_array(tags, ','), 1) >= 2),
            parts TEXT[] GENERATED ALWAYS AS (regexp_split_to_array(tags, '\s*,\s*')) STORED
        )",
    );
    run(
        &mut s,
        "CREATE INDEX idx_items_first_tag ON items ((regexp_split_to_array(tags, ',')[1]))",
    );

    run(
        &mut s,
        "INSERT INTO items (id, tags) VALUES (1, 'rust, sql, pg'), (2, 'alpha,beta')",
    );
    assert_eq!(
        code(&mut s, "INSERT INTO items (id, tags) VALUES (3, 'onlyone')"),
        "23514"
    );
    assert_eq!(
        rows(&mut s, "SELECT id, parts FROM items ORDER BY id"),
        "1|{rust,sql,pg}\n2|{alpha,beta}"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM items WHERE (regexp_split_to_array(tags, ','))[1] = 'alpha'"
        ),
        "2"
    );
}

// ---- 2. regexp_split_to_table ----

#[test]
fn regexp_split_to_table_everywhere() {
    let st = store();
    let mut s = sess(&st);

    // SELECT projection
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_table('a,b,c', ',')"),
        "a\nb\nc"
    );
    assert_eq!(
        rows(&mut s, "SELECT regexp_split_to_table('abc', '')"),
        "a\nb\nc"
    );
    assert_eq!(rows(&mut s, "SELECT regexp_split_to_table('', '')"), "");
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM regexp_split_to_table('', '') AS t"
        ),
        "1"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM regexp_split_to_table(NULL, ',') AS t"
        ),
        "0"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM regexp_split_to_table('a,b', NULL) AS t"
        ),
        "0"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM regexp_split_to_table('a,b', ',', NULL) AS t"
        ),
        "0"
    );

    // FROM + WITH ORDINALITY + flags
    assert_eq!(
        rows(
            &mut s,
            "SELECT part, ord FROM regexp_split_to_table('fooXbarXbaz', 'x', 'i') WITH ORDINALITY AS t(part, ord)"
        ),
        "foo|1\nbar|2\nbaz|3"
    );

    // Default column name in FROM
    let from_stmt =
        parse_one("SELECT regexp_split_to_table FROM regexp_split_to_table($1, $2)").unwrap();
    let from_params = s.parameter_types(&from_stmt, &[]).unwrap();
    assert_eq!(
        from_params,
        vec![Some(DataType::Text), Some(DataType::Text)]
    );
    let from_cols = s.describe(&from_stmt, &from_params);
    assert_eq!(from_cols[0].name, "regexp_split_to_table");
    assert_eq!(from_cols[0].data_type, DataType::Text);

    // Parameter inference in SELECT projection too
    let sel_stmt = parse_one("SELECT regexp_split_to_table($1, $2, $3)").unwrap();
    let sel_params = s.parameter_types(&sel_stmt, &[]).unwrap();
    assert_eq!(
        sel_params,
        vec![
            Some(DataType::Text),
            Some(DataType::Text),
            Some(DataType::Text),
        ]
    );

    // LATERAL + CREATE VIEW
    run(
        &mut s,
        "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL)",
    );
    run(
        &mut s,
        "INSERT INTO docs VALUES (1, 'one two'), (2, 'three   four five')",
    );
    run(
        &mut s,
        r"CREATE VIEW doc_words AS
          SELECT d.id, w.word, w.ord
          FROM docs d
          CROSS JOIN LATERAL regexp_split_to_table(d.body, '\s+') WITH ORDINALITY AS w(word, ord)",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, word, ord FROM doc_words ORDER BY id, ord"
        ),
        "1|one|1\n1|two|2\n2|three|1\n2|four|2\n2|five|3"
    );

    // Inside PL/pgSQL
    run(
        &mut s,
        r"CREATE FUNCTION count_tokens(s TEXT, pat TEXT) RETURNS INT LANGUAGE plpgsql AS $$
        DECLARE
            tok TEXT;
            n INT := 0;
        BEGIN
            FOR tok IN SELECT t FROM regexp_split_to_table(s, pat) AS t LOOP
                IF tok <> '' THEN
                    n := n + 1;
                END IF;
            END LOOP;
            RETURN n;
        END;
        $$",
    );
    assert_eq!(rows(&mut s, "SELECT count_tokens('a,,b,c', ',')"), "3");

    // Reject 'g' flag with SQLSTATE 22023
    let err = s
        .execute_sql("SELECT * FROM regexp_split_to_table('a,b', ',', 'g')")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "22023");
    assert!(
        err.to_string()
            .contains("regexp_split_to_table() does not support the \"global\" option"),
        "unexpected error: {err}"
    );
    assert_eq!(
        code(&mut s, "SELECT * FROM regexp_split_to_table('a')"),
        "42883"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM regexp_split_to_table('a', 'a', 'i', 'x')"
        ),
        "42883"
    );

    // Disallowed as SRF in CHECK / GENERATED / index
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad_gen (x TEXT, y TEXT GENERATED ALWAYS AS (regexp_split_to_table(x, ',')) STORED)"
        ),
        "0A000"
    );
}

// ---- 3. get_byte and set_byte ----

#[test]
fn get_byte_and_set_byte_semantics_errors_and_ddl() {
    let st = store();
    let mut s = sess(&st);

    // Basic get_byte across 0..=255 and untyped literal
    assert_eq!(
        rows(
            &mut s,
            r"SELECT get_byte('\x00017f80ff'::bytea, 0), get_byte('\x00017f80ff'::bytea, 2), get_byte('\x00017f80ff'::bytea, 3), get_byte('\x00017f80ff'::bytea, 4)"
        ),
        "0|127|128|255"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT get_byte('abc', 1), get_byte('\x0102'::bytea, 1::int2), pg_typeof(get_byte('\x01'::bytea, 0))"
        ),
        "98|2|integer"
    );

    // set_byte including masking of values outside 0..=255 (exact PG behavior)
    assert_eq!(
        rows(
            &mut s,
            r"SELECT set_byte('\x010203'::bytea, 1, 255), set_byte('\x010203'::bytea, 1, 256), set_byte('\x010203'::bytea, 1, -1), set_byte('\x010203'::bytea, 1, -257)"
        ),
        r"\x01ff03|\x010003|\x01ff03|\x01ff03"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT set_byte('\x0102'::bytea, 1::int2, 65::int2), pg_typeof(set_byte('\x01'::bytea, 0, 2))"
        ),
        r"\x0141|bytea"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT get_byte(set_byte('\x010203'::bytea, 2, 42), 2)"
        ),
        "42"
    );

    // NULL propagation
    assert_eq!(
        rows(
            &mut s,
            r"SELECT get_byte(NULL, 0), get_byte('\x01'::bytea, NULL), set_byte(NULL, 0, 1), set_byte('\x01'::bytea, NULL, 1), set_byte('\x01'::bytea, 0, NULL)"
        ),
        "~|~|~|~|~"
    );

    // Out-of-range offsets -> 2202E with exact PG range messages
    for (sql, expected_msg) in [
        (
            r"SELECT get_byte('\x0102ff'::bytea, -1)",
            "index -1 out of valid range, 0..2",
        ),
        (
            r"SELECT get_byte('\x0102ff'::bytea, 3)",
            "index 3 out of valid range, 0..2",
        ),
        (
            r"SELECT get_byte(''::bytea, 0)",
            "index 0 out of valid range, 0..-1",
        ),
        (
            r"SELECT set_byte('\x010203'::bytea, -1, 0)",
            "index -1 out of valid range, 0..2",
        ),
        (
            r"SELECT set_byte('\x010203'::bytea, 3, 0)",
            "index 3 out of valid range, 0..2",
        ),
        (
            r"SELECT set_byte(''::bytea, 0, 0)",
            "index 0 out of valid range, 0..-1",
        ),
    ] {
        let err = s.execute_sql(sql).unwrap_err();
        assert_eq!(err.sqlstate(), "2202E", "{sql}");
        assert!(
            err.to_string().contains(expected_msg),
            "{sql}: got {err}, expected {expected_msg}"
        );
    }

    // Type / arity errors -> 42883
    assert_eq!(code(&mut s, "SELECT get_byte('abc'::text, 1)"), "42883");
    assert_eq!(
        code(&mut s, r"SELECT get_byte('\x0102'::bytea, 1::int8)"),
        "42883"
    );
    assert_eq!(code(&mut s, r"SELECT get_byte('\x01'::bytea)"), "42883");
    assert_eq!(code(&mut s, "SELECT set_byte('abc'::text, 0, 1)"), "42883");
    assert_eq!(
        code(&mut s, r"SELECT set_byte('\x0102'::bytea, 1::int8, 1)"),
        "42883"
    );
    assert_eq!(
        code(&mut s, r"SELECT set_byte('\x0102'::bytea, 1, 1::int8)"),
        "42883"
    );
    assert_eq!(code(&mut s, r"SELECT set_byte('\x01'::bytea, 0)"), "42883");

    // Parameter type inference & result describe
    let get_stmt = parse_one("SELECT get_byte($1, $2)").unwrap();
    let get_params = s.parameter_types(&get_stmt, &[]).unwrap();
    assert_eq!(
        get_params,
        vec![Some(DataType::Bytea), Some(DataType::Int4)]
    );
    assert_eq!(
        s.describe(&get_stmt, &get_params)[0].data_type,
        DataType::Int4
    );

    let set_stmt = parse_one("SELECT set_byte($1, $2, $3)").unwrap();
    let set_params = s.parameter_types(&set_stmt, &[]).unwrap();
    assert_eq!(
        set_params,
        vec![
            Some(DataType::Bytea),
            Some(DataType::Int4),
            Some(DataType::Int4),
        ]
    );
    assert_eq!(
        s.describe(&set_stmt, &set_params)[0].data_type,
        DataType::Bytea
    );

    // IMMUTABLE: works in CHECK, GENERATED STORED, and expression index
    run(
        &mut s,
        r"CREATE TABLE packets (
            id INT PRIMARY KEY,
            raw BYTEA NOT NULL CHECK (get_byte(raw, 0) = 1),
            version INT GENERATED ALWAYS AS (get_byte(raw, 1)) STORED,
            patched BYTEA GENERATED ALWAYS AS (set_byte(raw, 0, 255)) STORED
        )",
    );
    run(
        &mut s,
        "CREATE INDEX idx_packets_b1 ON packets ((get_byte(raw, 1)))",
    );
    run(
        &mut s,
        r"INSERT INTO packets (id, raw) VALUES (1, '\x010a00'::bytea), (2, '\x01ff00'::bytea)",
    );
    assert_eq!(
        code(
            &mut s,
            r"INSERT INTO packets (id, raw) VALUES (3, '\x020a00'::bytea)"
        ),
        "23514"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, version, patched FROM packets ORDER BY id"
        ),
        "1|10|\\xff0a00\n2|255|\\xffff00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM packets WHERE get_byte(raw, 1) = 255"
        ),
        "2"
    );
}

// ---- 4. log() and PL/pgSQL random-ID generator ----

#[test]
fn log_one_and_two_arg_semantics() {
    let st = store();
    let mut s = sess(&st);

    // 1-arg base-10 log (float8 vs numeric return type matching PG)
    assert_eq!(
        rows(
            &mut s,
            "SELECT log(100), pg_typeof(log(100)), log(100.0), pg_typeof(log(100.0)), log(1000::float8), pg_typeof(log(1000::float8))"
        ),
        "2|double precision|2.0000000000000000|numeric|3|double precision"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT log('Infinity'::float8), log('NaN'::float8), log(NULL)"
        ),
        "Infinity|NaN|~"
    );

    // 2-arg log(base, x)
    assert_eq!(
        rows(
            &mut s,
            "SELECT log(2, 8), pg_typeof(log(2, 8)), log(10, 1000), log(2.0, 16.0), log(NULL, 8), log(2, NULL)"
        ),
        "3.0000000000000000|numeric|3.0000000000000000|4.0000000000000000|~|~"
    );

    // Huge / tiny PgNumeric values beyond f64 range, bases near 1, NaN short-circuit, Infinity
    assert_eq!(
        rows(
            &mut s,
            "SELECT log(1e400::numeric), round(log(1e-400::numeric), 2), log(1e400::numeric, 1e800::numeric)"
        ),
        "400.00000000000000|-400.00|2.000000000000000"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT log(1, 'NaN'::numeric), log('NaN'::numeric, 0), log(0, 'NaN'::numeric), log('NaN'::numeric, -1), log('NaN'::numeric, '-Infinity'::numeric)"
        ),
        "NaN|NaN|NaN|NaN|NaN"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT log('Infinity'::numeric), log(2, 'Infinity'::numeric), log('Infinity'::numeric, 10), log('Infinity'::numeric, 'Infinity'::numeric)"
        ),
        "Infinity|Infinity|0|NaN"
    );
    let near_one: f64 = rows(&mut s, "SELECT log(1.00000000000000000001::numeric, 10)")
        .parse()
        .unwrap();
    assert!(
        (near_one - 2.302585092994046e20).abs() / 2.302585092994046e20 < 1e-12,
        "unexpected near-1 log: {near_one}"
    );

    // Exact expression used in NanoID mask calculation
    assert_eq!(
        rows(
            &mut s,
            "SELECT floor(log(62 - 1) / log(2)), pg_typeof(floor(log(62 - 1) / log(2))), 2 << cast(floor(log(62 - 1) / log(2)) as int)"
        ),
        "5|double precision|64"
    );

    // Domain / division-by-zero / type errors (exact PG SQLSTATEs)
    assert_eq!(code(&mut s, "SELECT log(0)"), "2201E");
    assert_eq!(code(&mut s, "SELECT log(-1)"), "2201E");
    assert_eq!(code(&mut s, "SELECT log(0.0::float8)"), "2201E");
    assert_eq!(code(&mut s, "SELECT log(-1.0::float8)"), "2201E");
    assert_eq!(code(&mut s, "SELECT log(1, 10)"), "22012");
    assert_eq!(code(&mut s, "SELECT log(0, 10)"), "2201E");
    assert_eq!(code(&mut s, "SELECT log(-2, 10)"), "2201E");
    assert_eq!(code(&mut s, "SELECT log(2, 0)"), "2201E");
    assert_eq!(code(&mut s, "SELECT log(2, -1)"), "2201E");
    assert_eq!(
        code(&mut s, "SELECT log(2.0::float8, 8.0::float8)"),
        "42883"
    );
    assert_eq!(code(&mut s, "SELECT log(2.0::float4, 8)"), "42883");
    assert_eq!(code(&mut s, "SELECT log()"), "42883");
    assert_eq!(code(&mut s, "SELECT log(1, 2, 3)"), "42883");
    assert_eq!(code(&mut s, "SELECT log('abc'::text)"), "42883");

    // Parameter type inference
    let log1 = parse_one("SELECT log($1)").unwrap();
    assert_eq!(
        s.parameter_types(&log1, &[]).unwrap(),
        vec![Some(DataType::Float8)]
    );
    let log2 = parse_one("SELECT log($1, $2)").unwrap();
    assert_eq!(
        s.parameter_types(&log2, &[]).unwrap(),
        vec![Some(DataType::Numeric), Some(DataType::Numeric)]
    );
}

#[test]
fn plpgsql_random_id_generator_and_bytea_roundtrip() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        r"CREATE FUNCTION gen_random_id(
            size INT DEFAULT 21,
            alphabet TEXT DEFAULT '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz'
        ) RETURNS TEXT
        LANGUAGE plpgsql
        VOLATILE
        AS $$
        DECLARE
            alphabet_arr TEXT[];
            alphabet_len INT;
            mask INT;
            step INT;
            bytes BYTEA;
            i INT;
            idx INT;
            out_id TEXT := '';
        BEGIN
            alphabet_arr := regexp_split_to_array(alphabet, '');
            alphabet_len := array_length(alphabet_arr, 1);
            mask := (2 << cast(floor(log(alphabet_len - 1) / log(2)) AS int)) - 1;
            step := cast(ceil(1.6 * mask * size / alphabet_len) AS int);
            LOOP
                bytes := gen_random_bytes(step);
                i := 0;
                WHILE i < step LOOP
                    idx := (get_byte(bytes, i) & mask) + 1;
                    IF idx <= alphabet_len THEN
                        out_id := out_id || alphabet_arr[idx];
                        IF length(out_id) = size THEN
                            RETURN out_id;
                        END IF;
                    END IF;
                    i := i + 1;
                END LOOP;
            END LOOP;
        END;
        $$",
    );

    // Also test set_byte + get_byte inside PL/pgSQL
    run(
        &mut s,
        r"CREATE FUNCTION xor_first_byte(raw BYTEA, mask INT) RETURNS BYTEA
        LANGUAGE plpgsql
        IMMUTABLE
        AS $$
        DECLARE
            b INT;
        BEGIN
            b := get_byte(raw, 0);
            RETURN set_byte(raw, 0, (b & mask) + 1);
        END;
        $$",
    );
    assert_eq!(
        rows(&mut s, r"SELECT xor_first_byte('\xff02'::bytea, 15)"),
        r"\x1002"
    );

    let alphabet: HashSet<char> = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
        .chars()
        .collect();
    let mut seen = HashSet::new();
    for _ in 0..10 {
        let id = rows(&mut s, "SELECT gen_random_id()");
        assert_eq!(id.len(), 21, "unexpected id length: {id:?}");
        assert!(
            id.chars().all(|c| alphabet.contains(&c)),
            "character outside alphabet in {id:?}"
        );
        seen.insert(id);
    }
    assert_eq!(seen.len(), 10, "expected 10 distinct random IDs");

    // Custom short alphabet + custom length
    let hex_id = rows(&mut s, "SELECT gen_random_id(16, '0123456789abcdef')");
    assert_eq!(hex_id.len(), 16);
    assert!(hex_id.chars().all(|c| c.is_ascii_hexdigit()));
}
