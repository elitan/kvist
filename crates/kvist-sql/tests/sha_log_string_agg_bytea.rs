//! Tests for issue #516 and its broader patterns:
//! - Core PostgreSQL SHA-2 hash family (`sha224`, `sha256`, `sha384`, `sha512`)
//! - PostgreSQL logarithm family (`ln`, `log10`, `log`)
//! - Polymorphic `string_agg(bytea, bytea) -> bytea` across all aggregate & window execution paths

use std::sync::Arc;

use kvist_sql::{DataType, Session, Value, parse_one};
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};

fn store() -> KvistStore {
    KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SimClock::new(1_700_000_000_000)),
        StoreConfig::default(),
    )
    .unwrap()
}

fn sess(st: &KvistStore) -> Session {
    Session::new(st.clone(), "main")
}

fn run(s: &mut Session, sql: &str) {
    s.execute_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed:\n{sql}\nerror: {e}"));
}

fn rows(s: &mut Session, sql: &str) -> String {
    let res = s
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed:\n{sql}\nerror: {e}"));
    res.last()
        .unwrap()
        .rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Null => "~".to_string(),
                    _ => v.to_pg_text(),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn code(s: &mut Session, sql: &str) -> String {
    s.execute_sql(sql)
        .expect_err(&format!("expected error for: {sql}"))
        .sqlstate()
        .to_string()
}

// ---- 1. Core SHA-2 hash functions (sha224, sha256, sha384, sha512) ----

#[test]
fn sha2_family_digests_types_and_errors() {
    let st = store();
    let mut s = sess(&st);

    // Exact FIPS 180-4 test vectors for 'hello' and '' (raw bytea output, NOT hex text).
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                encode(sha224('hello'::bytea), 'hex'),
                encode(sha256('hello'::bytea), 'hex'),
                encode(sha384('hello'::bytea), 'hex'),
                encode(sha512('hello'::bytea), 'hex')"
        ),
        "ea09ae9cc6768c50fcee903ed054556e5bfc8347907f12598aa24193|\
2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824|\
59e1748777448c69de6b800d7a33bbfb9ff1b463e44354c3553bcdb9c666fa90125a3c79f90397bdf5f6a13de828684f|\
9b71d224bd62f3785d96d46ad3ea3d73319bfbc2890caadae2dff72519673ca72323c3d99ba5c11d7c7acc6e14b8c5da0c4663475c2e5c3adef46f73bcdec043"
    );

    assert_eq!(
        rows(
            &mut s,
            "SELECT
                encode(sha224(''::bytea), 'hex'),
                encode(sha256(''::bytea), 'hex'),
                encode(sha384(''::bytea), 'hex'),
                encode(sha512(''::bytea), 'hex')"
        ),
        "d14a028c2a3a2bc9476102bb288234c415a2b01f828ea62ac5b3e42f|\
e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855|\
38b060a751ac96384cd9327eb1b1e36a21fdb71114be07434c0cc7bf63f6e1da274edebfe76f65fbd51ad2f14898b95b|\
cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e"
    );

    // Return types and raw digest lengths.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                pg_typeof(sha224('hello'::bytea)), octet_length(sha224('hello'::bytea)),
                pg_typeof(sha256('hello'::bytea)), octet_length(sha256('hello'::bytea)),
                pg_typeof(sha384('hello'::bytea)), octet_length(sha384('hello'::bytea)),
                pg_typeof(sha512('hello'::bytea)), octet_length(sha512('hello'::bytea))"
        ),
        "bytea|28|bytea|32|bytea|48|bytea|64"
    );

    // Unknown string literals coerce to bytea (matching PostgreSQL), including hex escape literals.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                sha256('hello') = sha256('hello'::bytea),
                sha256('\\x68656c6c6f') = sha256('hello'::bytea),
                sha256('\\x00ff'::bytea) = digest('\\x00ff'::bytea, 'sha256'),
                sha224('abc') = digest('abc'::bytea, 'sha224'),
                sha384('abc') = digest('abc'::bytea, 'sha384'),
                sha512('abc') = digest('abc'::bytea, 'sha512')"
        ),
        "t|t|t|t|t|t"
    );

    // NULL propagation and typing.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                sha224(NULL), pg_typeof(sha224(NULL)),
                sha256(NULL), pg_typeof(sha256(NULL)),
                sha384(NULL), pg_typeof(sha384(NULL)),
                sha512(NULL), pg_typeof(sha512(NULL))"
        ),
        "~|bytea|~|bytea|~|bytea|~|bytea"
    );

    // Explicit text and non-bytea arguments are rejected with 42883 (matching PostgreSQL).
    for bad in [
        "SELECT sha224('hello'::text)",
        "SELECT sha256('hello'::text)",
        "SELECT sha384('hello'::text)",
        "SELECT sha512('hello'::text)",
        "SELECT sha256(123)",
        "SELECT sha256()",
        "SELECT sha256('a'::bytea, 'b'::bytea)",
    ] {
        assert_eq!(code(&mut s, bad), "42883", "expected 42883 for: {bad}");
    }

    // Parameter type inference and describe().
    for name in ["sha224", "sha256", "sha384", "sha512"] {
        let stmt = parse_one(&format!("SELECT {name}($1)")).unwrap();
        assert_eq!(
            s.parameter_types(&stmt, &[]).unwrap(),
            vec![Some(DataType::Bytea)]
        );
        let cols = s.describe(&stmt, &[Some(DataType::Bytea)]);
        assert_eq!(cols[0].data_type, DataType::Bytea);
    }

    // pg_catalog.pg_proc & regprocedure visibility.
    assert_eq!(
        rows(
            &mut s,
            "SELECT proname, provolatile, proisstrict
             FROM pg_catalog.pg_proc
             WHERE proname IN ('sha224', 'sha256', 'sha384', 'sha512')
             ORDER BY proname"
        ),
        "sha224|i|t\nsha256|i|t\nsha384|i|t\nsha512|i|t"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT 'sha256(bytea)'::regprocedure::text, 'sha512(bytea)'::regprocedure::text"
        ),
        "sha256(bytea)|sha512(bytea)"
    );
}

#[test]
fn sha2_in_tables_parallel_filter_indexes_and_plpgsql() {
    let st = store();
    let mut s = sess(&st);

    // Generated column + expression index + parallel filter scan (>200 rows).
    run(
        &mut s,
        "CREATE TABLE blobs (
            id INT PRIMARY KEY,
            payload BYTEA NOT NULL,
            digest BYTEA GENERATED ALWAYS AS (sha256(payload)) STORED
         );
         CREATE INDEX blobs_sha256_idx ON blobs (sha256(payload));
         INSERT INTO blobs (id, payload)
         SELECT i, convert_to('item-' || i::text, 'UTF8')
         FROM generate_series(1, 500) i;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, digest = sha256('item-42'::bytea)
             FROM blobs
             WHERE sha256(payload) = sha256('item-42'::bytea)"
        ),
        "42|t"
    );

    // PL/pgSQL simple expression path and general path.
    run(
        &mut s,
        "CREATE FUNCTION hash_hex(b BYTEA) RETURNS TEXT LANGUAGE plpgsql IMMUTABLE AS $$
         DECLARE
             h BYTEA;
         BEGIN
             h := sha256(b);
             RETURN encode(h, 'hex');
         END $$;",
    );
    assert_eq!(
        rows(&mut s, "SELECT hash_hex('hello'::bytea)"),
        "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    );
}

// ---- 2. Logarithm family (ln, log10, log) ----

#[test]
fn ln_and_log10_semantics_precision_and_errors() {
    let st = store();
    let mut s = sess(&st);

    // Exact issue #516 queries.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                round(ln(2.718281828::double precision)::numeric, 10),
                pg_typeof(ln(2.718281828::double precision)),
                ln(2.718281828::numeric),
                pg_typeof(ln(2.718281828::numeric))"
        ),
        "0.9999999998|double precision|0.9999999998311267|numeric"
    );

    // Exact float8 value matches Rust f64::ln.
    let f_val = s
        .execute_sql("SELECT ln(2.718281828::double precision)")
        .unwrap()[0]
        .rows[0][0]
        .as_f64()
        .unwrap()
        .unwrap();
    let expected = "2.718281828".parse::<f64>().unwrap().ln();
    assert!((f_val - expected).abs() < 1e-15);

    // Overload resolution: integers, float4, float8, unknown literals -> float8; numeric -> numeric.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                ln(1), pg_typeof(ln(1)),
                ln(1::int2), pg_typeof(ln(1::int2)),
                ln(1::int8), pg_typeof(ln(1::int8)),
                ln(1.0::float4), pg_typeof(ln(1.0::float4)),
                ln('1'), pg_typeof(ln('1')),
                ln(1.0), pg_typeof(ln(1.0)),
                ln(1::numeric), pg_typeof(ln(1::numeric))"
        ),
        "0|double precision|0|double precision|0|double precision|0|double precision|0|double precision|0.0000000000000000|numeric|0.0000000000000000|numeric"
    );

    // High-precision numeric ln: standard constants, fractions, huge/tiny, and near-1.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                ln(2::numeric),
                ln(10::numeric),
                ln(0.5::numeric),
                ln(0.9::numeric),
                ln(1e400::numeric),
                round(ln(1e-400::numeric), 2)"
        ),
        "0.6931471805599453|2.3025850929940457|-0.6931471805599453|-0.10536051565782630|921.03403719761827|-921.03"
    );
    let near_one: f64 = rows(&mut s, "SELECT ln(1.00000000000000000001::numeric)")
        .parse()
        .unwrap();
    assert!((near_one - 1e-20).abs() / 1e-20 < 1e-12);

    // log10(double precision) and log10(numeric).
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                log10(100), pg_typeof(log10(100)),
                log10(100.0), pg_typeof(log10(100.0)),
                log10(1000::float8), pg_typeof(log10(1000::float8)),
                log10(1e400::numeric)"
        ),
        "2|double precision|2.0000000000000000|numeric|3|double precision|400.00000000000000"
    );

    // Special float8 & numeric values and NULL propagation.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                ln('NaN'::float8), ln('Infinity'::float8),
                ln('NaN'::numeric), ln('Infinity'::numeric),
                ln(NULL), pg_typeof(ln(NULL)),
                ln(NULL::numeric), pg_typeof(ln(NULL::numeric)),
                log10('NaN'::float8), log10('Infinity'::float8),
                log10('NaN'::numeric), log10('Infinity'::numeric),
                log10(NULL), pg_typeof(log10(NULL))"
        ),
        "NaN|Infinity|NaN|Infinity|~|double precision|~|numeric|NaN|Infinity|NaN|Infinity|~|double precision"
    );

    // Domain errors (SQLSTATE 2201E) matching PostgreSQL.
    for bad in [
        "SELECT ln(0)",
        "SELECT ln(-0.0::float8)",
        "SELECT ln(-1)",
        "SELECT ln(-1.0::float8)",
        "SELECT ln('-Infinity'::float8)",
        "SELECT ln(0::numeric)",
        "SELECT ln(-0.0::numeric)",
        "SELECT ln(-1::numeric)",
        "SELECT ln('-Infinity'::numeric)",
        "SELECT log10(0)",
        "SELECT log10(-1)",
        "SELECT log10('-Infinity'::float8)",
        "SELECT log10(0::numeric)",
        "SELECT log10(-1::numeric)",
        "SELECT log10('-Infinity'::numeric)",
    ] {
        assert_eq!(code(&mut s, bad), "2201E", "expected 2201E for: {bad}");
    }

    // Type / arity errors (SQLSTATE 42883).
    for bad in [
        "SELECT ln('abc'::text)",
        "SELECT ln()",
        "SELECT ln(2, 8)",
        "SELECT log10('abc'::text)",
        "SELECT log10()",
        "SELECT log10(10, 100)",
    ] {
        assert_eq!(code(&mut s, bad), "42883", "expected 42883 for: {bad}");
    }

    // Parameter type inference.
    for name in ["ln", "log10"] {
        let stmt = parse_one(&format!("SELECT {name}($1)")).unwrap();
        assert_eq!(
            s.parameter_types(&stmt, &[]).unwrap(),
            vec![Some(DataType::Float8)]
        );
    }

    // pg_catalog.pg_proc visibility.
    assert_eq!(
        rows(
            &mut s,
            "SELECT oid::regprocedure::text
             FROM pg_catalog.pg_proc
             WHERE proname IN ('ln', 'log10')
             ORDER BY 1"
        ),
        "ln(double precision)\nln(numeric)\nlog10(double precision)\nlog10(numeric)"
    );

    // Parallel filter + PL/pgSQL.
    run(
        &mut s,
        "CREATE TABLE nums (id INT PRIMARY KEY, x DOUBLE PRECISION, n NUMERIC);
         INSERT INTO nums SELECT i, i::double precision, i::numeric FROM generate_series(1, 300) i;
         CREATE FUNCTION log_sum(a DOUBLE PRECISION, b NUMERIC) RETURNS DOUBLE PRECISION
         LANGUAGE plpgsql IMMUTABLE AS $$
         BEGIN
             RETURN ln(a) + log10(b)::double precision;
         END $$;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) FROM nums WHERE ln(x) > 5.0 AND log10(n) >= 2"
        ),
        "152"
    );
    let ls: f64 = rows(&mut s, "SELECT log_sum(1.0, 1000.0)").parse().unwrap();
    assert!((ls - 3.0).abs() < 1e-12);
}

// ---- 3. Polymorphic string_agg(bytea, bytea) -> bytea ----

#[test]
fn string_agg_bytea_issue_516_and_type_resolution() {
    let st = store();
    let mut s = sess(&st);

    // Exact issue #516 queries.
    let res = s
        .execute_sql(
            "SELECT
                string_agg(b, ''::bytea),
                pg_typeof(string_agg(b, ''::bytea))
             FROM (VALUES ('\\x6865'::bytea), ('\\x6c6c6f'::bytea)) AS t(b)",
        )
        .unwrap();
    assert_eq!(res[0].columns[0].data_type, DataType::Bytea);
    assert_eq!(
        res[0].rows,
        vec![vec![
            Value::Bytea(b"hello".to_vec()),
            Value::Text("bytea".into()),
        ]]
    );

    assert_eq!(
        rows(
            &mut s,
            "SELECT convert_from(string_agg(b, ''::bytea), 'UTF8')
             FROM (VALUES ('\\x6865'::bytea), ('\\x6c6c6f'::bytea)) AS t(b)"
        ),
        "hello"
    );

    assert_eq!(
        rows(
            &mut s,
            "SELECT encode(string_agg(b, '\\x2d'::bytea), 'hex')
             FROM (VALUES ('\\x6865'::bytea), ('\\x6c6c6f'::bytea)) AS t(b)"
        ),
        "68652d6c6c6f"
    );

    // Arbitrary non-UTF8 binary data including NUL bytes in both value and separator.
    let bin = s
        .execute_sql(
            "SELECT string_agg(b, '\\x00ff'::bytea)
             FROM (VALUES ('\\xdead'::bytea), ('\\xbeef'::bytea)) AS t(b)",
        )
        .unwrap();
    assert_eq!(bin[0].columns[0].data_type, DataType::Bytea);
    assert_eq!(
        bin[0].rows[0][0],
        Value::Bytea(vec![0xde, 0xad, 0x00, 0xff, 0xbe, 0xef])
    );

    // Unknown string literal coercion for either argument.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                encode(string_agg(b, ''), 'hex'),
                pg_typeof(string_agg(b, '')),
                encode(string_agg(b, '\\x2d'), 'hex'),
                encode(string_agg(b, '-'), 'hex')
             FROM (VALUES ('\\x6865'::bytea), ('\\x6c6c6f'::bytea)) AS t(b)"
        ),
        "68656c6c6f|bytea|68652d6c6c6f|68652d6c6c6f"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT encode(string_agg('\\x6865', ''::bytea), 'hex'), pg_typeof(string_agg('\\x6865', ''::bytea))"
        ),
        "6865|bytea"
    );

    // Mixed text/bytea arguments and invalid types fail with 42883 (matching PostgreSQL).
    // Unknown-only CASE / COALESCE expressions default to text in PostgreSQL and must also
    // fail with 42883 (never corrupting bytes or returning Value::Text with bytea pg_typeof).
    for bad in [
        "SELECT string_agg('\\x6865'::bytea, ','::text)",
        "SELECT string_agg('a'::text, ''::bytea)",
        "SELECT string_agg(1, ',')",
        "SELECT string_agg('a')",
        "SELECT string_agg(CASE WHEN id > 0 THEN '\\x6865' END, '\\x00ff'::bytea) FROM (VALUES (1), (2)) AS t(id)",
        "SELECT string_agg(CASE WHEN id > 0 THEN '\\x6865' END, '\\x00ff'::bytea) FROM (VALUES (1)) AS t(id) WHERE false",
        "SELECT pg_typeof(string_agg(CASE WHEN id > 0 THEN '\\x6865' END, '\\x00ff'::bytea)) FROM (VALUES (1)) AS t(id)",
        "SELECT string_agg(b, COALESCE(NULL, '\\x2d')) FROM (VALUES ('\\x6865'::bytea), ('\\x6c6c6f'::bytea)) AS t(b)",
        "SELECT string_agg(COALESCE(NULL, '\\x6865'), ''::bytea) FROM (VALUES (1), (2)) AS t(id)",
        "SELECT string_agg((SELECT '\\x6865'), ''::bytea) FROM (VALUES (1)) AS t(id)",
        "SELECT string_agg(b, (SELECT '\\x2d')) FROM (VALUES ('\\x6865'::bytea), ('\\x6c6c6f'::bytea)) AS t(b)",
        "SELECT sha256(COALESCE(NULL, 'hello'))",
        "SELECT sha256(CASE WHEN true THEN 'hello' END)",
    ] {
        assert_eq!(code(&mut s, bad), "42883", "expected 42883 for: {bad}");
    }

    // Explicitly typed bytea CASE / COALESCE expressions succeed and preserve raw bytes.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                encode(string_agg(CASE WHEN id > 0 THEN '\\x6865'::bytea END, '\\x00ff'::bytea), 'hex'),
                convert_from(string_agg(b, COALESCE(NULL, '\\x2d'::bytea)), 'UTF8'),
                convert_from(string_agg(COALESCE(NULL, '\\x6865'::bytea), ''::bytea), 'UTF8')
             FROM (VALUES (1, '\\x6865'::bytea), (2, '\\x6c6c6f'::bytea)) AS t(id, b)"
        ),
        "686500ff6865|he-llo|hehe"
    );

    // NULL values, NULL separator, and empty group (all preserve bytea type).
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                convert_from(string_agg(b, NULL), 'UTF8'),
                pg_typeof(string_agg(b, NULL)),
                convert_from(string_agg(b, NULL::bytea), 'UTF8'),
                pg_typeof(string_agg(b, NULL::bytea))
             FROM (VALUES ('\\x6865'::bytea), ('\\x6c6c6f'::bytea)) AS t(b)"
        ),
        "hello|bytea|hello|bytea"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                convert_from(string_agg(b, '\\x2d'::bytea), 'UTF8'),
                pg_typeof(string_agg(b, '\\x2d'::bytea))
             FROM (VALUES ('\\x61'::bytea), (NULL::bytea), ('\\x62'::bytea)) AS t(b)"
        ),
        "a-b|bytea"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                convert_from(string_agg(b, sep), 'UTF8'),
                pg_typeof(string_agg(b, sep))
             FROM (VALUES
                ('\\x61'::bytea, '\\x31'::bytea),
                (NULL::bytea, '\\x32'::bytea),
                ('\\x62'::bytea, NULL::bytea),
                ('\\x63'::bytea, '\\x34'::bytea)
             ) AS t(b, sep)"
        ),
        "ab4c|bytea"
    );

    // Empty group -> NULL of type bytea.
    let empty = s
        .execute_sql(
            "SELECT string_agg(b, ''::bytea), pg_typeof(string_agg(b, ''::bytea))
             FROM (VALUES ('\\x61'::bytea)) AS t(b)
             WHERE false",
        )
        .unwrap();
    assert_eq!(empty[0].columns[0].data_type, DataType::Bytea);
    assert_eq!(
        empty[0].rows,
        vec![vec![Value::Null, Value::Text("bytea".into())]]
    );

    // Parameter type inference & describe().
    run(
        &mut s,
        "CREATE TABLE p_bin (b BYTEA, t TEXT, v VARCHAR(10))",
    );
    let q_bytea_sep = parse_one("SELECT string_agg(b, $1) FROM p_bin").unwrap();
    assert_eq!(
        s.parameter_types(&q_bytea_sep, &[]).unwrap(),
        vec![Some(DataType::Bytea)]
    );
    assert_eq!(
        s.describe(&q_bytea_sep, &[Some(DataType::Bytea)])[0].data_type,
        DataType::Bytea
    );

    let q_bytea_val = parse_one("SELECT string_agg($1, ''::bytea)").unwrap();
    assert_eq!(
        s.parameter_types(&q_bytea_val, &[]).unwrap(),
        vec![Some(DataType::Bytea)]
    );

    let q_unknown = parse_one("SELECT string_agg($1, $2)").unwrap();
    assert_eq!(
        s.parameter_types(&q_unknown, &[]).unwrap(),
        vec![Some(DataType::Text), Some(DataType::Text)]
    );

    // VARCHAR(n) and ENUM columns still describe and execute as text.
    run(
        &mut s,
        "CREATE TYPE st_enum AS ENUM ('a', 'b');
         CREATE TABLE p_enum (e st_enum);
         INSERT INTO p_enum VALUES ('a'), ('b');",
    );
    let q_varchar = parse_one("SELECT string_agg(v, ',') FROM p_bin").unwrap();
    assert_eq!(s.describe(&q_varchar, &[])[0].data_type, DataType::Text);
    let q_enum = parse_one("SELECT string_agg(e, ',') FROM p_enum").unwrap();
    assert_eq!(s.describe(&q_enum, &[])[0].data_type, DataType::Text);
    assert_eq!(rows(&mut s, "SELECT string_agg(e, ',') FROM p_enum"), "a,b");

    // pg_catalog.pg_proc lists both overloads.
    assert_eq!(
        rows(
            &mut s,
            "SELECT oid::regprocedure::text
             FROM pg_catalog.pg_proc
             WHERE proname = 'string_agg'
             ORDER BY 1"
        ),
        "string_agg(bytea,bytea)\nstring_agg(text,text)"
    );
}

#[test]
fn string_agg_bytea_across_all_aggregate_and_window_paths() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE chunks (
            id INT PRIMARY KEY,
            grp TEXT,
            sub INT,
            b BYTEA,
            sep BYTEA
         );
         INSERT INTO chunks VALUES
            (1, 'g1', 1, '\\x61'::bytea, '\\x2d'::bytea),
            (2, 'g1', 1, '\\x62'::bytea, '\\x2b'::bytea),
            (3, 'g1', 2, '\\x61'::bytea, '\\x2f'::bytea),
            (4, 'g1', 2, NULL, '\\x3a'::bytea),
            (5, 'g2', 1, '\\x78'::bytea, NULL),
            (6, 'g2', 2, '\\x79'::bytea, '\\x3d'::bytea),
            (7, 'g3', 1, NULL, '\\x2d'::bytea);",
    );

    // 1. Grouped aggregation + ORDER BY + HAVING + FILTER + DISTINCT.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                grp,
                convert_from(string_agg(b, '\\x2d'::bytea ORDER BY id), 'UTF8'),
                convert_from(string_agg(b, '\\x2d'::bytea ORDER BY id DESC), 'UTF8'),
                convert_from(string_agg(DISTINCT b, '\\x2d'::bytea ORDER BY b), 'UTF8'),
                convert_from(string_agg(DISTINCT b, '\\x2d'::bytea ORDER BY b DESC), 'UTF8'),
                convert_from(string_agg(b, sep ORDER BY id), 'UTF8'),
                convert_from(string_agg(b, '\\x2d'::bytea ORDER BY id) FILTER (WHERE id <> 2), 'UTF8'),
                pg_typeof(string_agg(b, '\\x2d'::bytea))
             FROM chunks
             GROUP BY grp
             ORDER BY grp"
        ),
        "g1|a-b-a|a-b-a|a-b|b-a|a+b/a|a-a|bytea\n\
g2|x-y|y-x|x-y|y-x|x=y|x-y|bytea\n\
g3|~|~|~|~|~|~|bytea"
    );

    // HAVING using finalize_ref() with bytea equality.
    assert_eq!(
        rows(
            &mut s,
            "SELECT grp
             FROM chunks
             GROUP BY grp
             HAVING string_agg(b, ''::bytea ORDER BY id) = '\\x7879'::bytea"
        ),
        "g2"
    );

    // 2. ROLLUP, CUBE, GROUPING SETS (streaming grouping sets path).
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                grp,
                sub,
                convert_from(string_agg(DISTINCT b, ''::bytea ORDER BY b), 'UTF8'),
                pg_typeof(string_agg(DISTINCT b, ''::bytea ORDER BY b))
             FROM chunks
             WHERE grp IN ('g1', 'g2')
             GROUP BY ROLLUP(grp, sub)
             ORDER BY grp NULLS LAST, sub NULLS LAST"
        ),
        "g1|1|ab|bytea\n\
g1|2|a|bytea\n\
g1|~|ab|bytea\n\
g2|1|x|bytea\n\
g2|2|y|bytea\n\
g2|~|xy|bytea\n\
~|~|abxy|bytea"
    );

    // 3. Window functions: whole partition, partitioned + ordered, sliding frame, varying sep, param sep.
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                id,
                convert_from(string_agg(b, '\\x2d'::bytea) OVER (PARTITION BY grp ORDER BY id), 'UTF8'),
                convert_from(string_agg(b, sep) OVER (PARTITION BY grp ORDER BY id), 'UTF8'),
                convert_from(string_agg(b, ''::bytea) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), 'UTF8'),
                pg_typeof(string_agg(b, ''::bytea) OVER (PARTITION BY grp))
             FROM chunks
             WHERE grp = 'g1'
             ORDER BY id"
        ),
        "1|a|a|a|bytea\n\
2|a-b|a+b|ab|bytea\n\
3|a-b-a|a+b/a|ba|bytea\n\
4|a-b-a|a+b/a|a|bytea"
    );

    // Parameterized separator in whole-partition window.
    let win_param = parse_one(
        "SELECT id, convert_from(string_agg(b, $1) OVER (), 'UTF8')
         FROM chunks WHERE grp = 'g2' ORDER BY id",
    )
    .unwrap();
    let win_res = s
        .execute_stmt(&win_param, &[Value::Bytea(b":".to_vec())])
        .unwrap();
    assert_eq!(win_res.rows.len(), 2);
    assert_eq!(win_res.rows[0][1], Value::Text("x:y".into()));
    assert_eq!(win_res.rows[1][1], Value::Text("x:y".into()));

    // 4. Large table (>2000 rows) to exercise parallel streaming aggregation & merging across workers.
    run(
        &mut s,
        "CREATE TABLE big_bin (id INT PRIMARY KEY, g INT, b BYTEA);
         INSERT INTO big_bin
         SELECT i, i % 4, CASE WHEN i % 5 = 0 THEN NULL ELSE '\\x61'::bytea END
         FROM generate_series(1, 2500) i;",
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                octet_length(string_agg(b, ''::bytea)),
                octet_length(string_agg(b, '\\x2d'::bytea)),
                pg_typeof(string_agg(b, ''::bytea)),
                encode(string_agg(DISTINCT b, '\\x2d'::bytea ORDER BY b), 'hex')
             FROM big_bin"
        ),
        "2000|3999|bytea|61"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT
                g,
                octet_length(string_agg(b, ''::bytea)),
                octet_length(string_agg(b, NULL)),
                pg_typeof(string_agg(b, ''::bytea))
             FROM big_bin
             GROUP BY g
             ORDER BY g"
        ),
        "0|500|500|bytea\n1|500|500|bytea\n2|500|500|bytea\n3|500|500|bytea"
    );

    // Streaming GROUP BY ROLLUP on large table.
    assert_eq!(
        rows(
            &mut s,
            "SELECT g, octet_length(string_agg(b, ''::bytea))
             FROM big_bin
             GROUP BY ROLLUP(g)
             ORDER BY g NULLS LAST"
        ),
        "0|500\n1|500\n2|500\n3|500\n~|2000"
    );
}
