//! Integration tests for:
//! 1. `U&'...' [UESCAPE 'c']` Unicode escape string literals (SQL + PL/pgSQL)
//! 2. `NORMALIZE(text [, NFC | NFD | NFKC | NFKD]) -> text`
//! 3. `starts_with(string text, prefix text) -> bool`
//! 4. `convert_from(bytea, text) -> text` and `convert_to(text, text) -> bytea`
//! 5. `hashtext(text) -> int4` and `hashtextextended(text, bigint) -> int8`
//! 6. `array_fill(anyelement, int[] [, int[]]) -> anyarray`
//! 7. `tsvector_to_array(tsvector) -> text[]`
//! 8. `jsonb_path_query`, `jsonb_path_query_array`, and `jsonb_path_query_first`

mod common;

use common::*;
use kvist_sql::{DataType, Session, parse_one};

#[track_caller]
fn assert_param_and_result_types(
    s: &Session,
    sql: &str,
    want_params: &[DataType],
    want_col: DataType,
) {
    let stmt = parse_one(sql).unwrap();
    let inferred = s.parameter_types(&stmt, &[]).unwrap();
    let expected: Vec<Option<DataType>> = want_params.iter().cloned().map(Some).collect();
    assert_eq!(inferred, expected, "param types for {sql}");
    let cols = s.describe(&stmt, &inferred);
    assert_eq!(cols[0].data_type, want_col, "result type for {sql}");
}

// ---- 1. U&'...' [UESCAPE 'c'] ----

#[test]
fn unicode_escape_string_literals_and_errors() {
    let st = store();
    let mut s = sess(&st);

    // Basic 4-digit and 6-digit Unicode escapes, upper and lower u&
    assert_eq!(rows(&mut s, r"SELECT U&'d\0061t\+000061'"), "data");
    assert_eq!(rows(&mut s, r"SELECT u&'caf\00e9'"), "café");
    assert_eq!(rows(&mut s, r"SELECT U&'\+01F680'"), "🚀");
    assert_eq!(
        rows(&mut s, r"SELECT U&'[\0300-\036f]'"),
        "[\u{0300}-\u{036f}]"
    );

    // UTF-16 surrogate pairs (4-digit and 6-digit forms)
    assert_eq!(rows(&mut s, r"SELECT U&'\D83D\DE00'"), "😀");
    assert_eq!(rows(&mut s, r"SELECT U&'\d83d\de80'"), "🚀");
    assert_eq!(rows(&mut s, r"SELECT U&'\+00D83D\+00DE00'"), "😀");

    // Escaped escape char and doubled single quotes
    assert_eq!(rows(&mut s, r"SELECT U&'a\\b'"), r"a\b");
    assert_eq!(rows(&mut s, r"SELECT U&'it''s \00e9'"), "it's é");

    // Custom UESCAPE (case-insensitive, with comments/whitespace)
    assert_eq!(
        rows(&mut s, r"SELECT U&'d!0061t!+000061' UESCAPE '!'"),
        "data"
    );
    assert_eq!(
        rows(&mut s, r"SELECT u&'a##b #00e9' /* c */ uescape '#'"),
        "a#b é"
    );
    assert_eq!(
        rows(&mut s, r"SELECT U&'it''s ?D83D?DE00' UESCAPE '?'"),
        "it's 😀"
    );

    // SQL-standard newline-separated continuation before UESCAPE
    assert_eq!(rows(&mut s, "SELECT U&'#0061'\n'#0062' UESCAPE '#'"), "ab");

    // Normal bitwise AND with identifier `u` is unaffected
    assert_eq!(rows(&mut s, "SELECT u & 3 FROM (SELECT 7 AS u) t"), "3");

    // Invalid Unicode escapes -> 22025
    for bad in [
        r"SELECT U&'\00e'",
        r"SELECT U&'\+01F68'",
        r"SELECT U&'\zzzz'",
        r"SELECT U&'abc\'",
        r"SELECT U&'\0000'",
        r"SELECT U&'\+000000'",
        r"SELECT U&'\+110000'",
        r"SELECT U&'\+FFFFFF'",
        r"SELECT U&'\D83D'",
        r"SELECT U&'\D83Dabc'",
        r"SELECT U&'\D83D\0041'",
        r"SELECT U&'\D83D\D83D'",
        r"SELECT U&'\D83D\\'",
        r"SELECT U&'\DE00'",
        r"SELECT U&'a\DC00'",
    ] {
        assert_eq!(code(&mut s, bad), "22025", "expected 22025 for {bad}");
    }

    // Invalid UESCAPE character or syntax -> 42601
    for bad in [
        "SELECT U&'abc' UESCAPE 'a'",
        "SELECT U&'abc' UESCAPE '0'",
        "SELECT U&'abc' UESCAPE '+'",
        "SELECT U&'abc' UESCAPE ''''",
        "SELECT U&'abc' UESCAPE '\"'",
        "SELECT U&'abc' UESCAPE ' '",
        "SELECT U&'abc' UESCAPE ''",
        "SELECT U&'abc' UESCAPE '##'",
        "SELECT U&'abc' UESCAPE 'é'",
        "SELECT U&'abc' UESCAPE 123",
        "SELECT U&'unterminated",
    ] {
        assert_eq!(code(&mut s, bad), "42601", "expected 42601 for {bad}");
    }
}

// ---- 2 & 3. NORMALIZE + U& + starts_with ----

#[test]
fn normalize_and_starts_with_semantics_and_combined_functions() {
    let st = store();
    let mut s = sess(&st);

    // Default NFC, explicit NFC/NFD/NFKC/NFKD (case-insensitive form keyword)
    assert_eq!(rows(&mut s, r"SELECT NORMALIZE(U&'e\0301') = 'é'"), "t");
    assert_eq!(
        rows(&mut s, r"SELECT NORMALIZE(U&'e\0301', NFC) = 'é'"),
        "t"
    );
    assert_eq!(
        rows(&mut s, r"SELECT NORMALIZE('é', nfd) = U&'e\0301'"),
        "t"
    );
    assert_eq!(rows(&mut s, r"SELECT length(NORMALIZE('é', NFD))"), "2");
    assert_eq!(rows(&mut s, r"SELECT length(NORMALIZE('é', NFC))"), "1");
    assert_eq!(rows(&mut s, r"SELECT NORMALIZE(U&'\FB01', NFKC)"), "fi");
    assert_eq!(rows(&mut s, r"SELECT NORMALIZE(U&'\FB01', nfkd)"), "fi");
    assert_eq!(
        rows(&mut s, r"SELECT NORMALIZE(U&'\FB01', NFC)"),
        "\u{FB01}"
    );
    assert_eq!(rows(&mut s, r"SELECT NORMALIZE(U&'\00B2', NFKC)"), "2");
    assert_eq!(rows(&mut s, "SELECT NORMALIZE(NULL, NFD)"), "~");
    assert_eq!(rows(&mut s, "SELECT NORMALIZE(NULL)"), "~");
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(NORMALIZE('a', NFD))"),
        "text"
    );

    // Syntax & type errors for NORMALIZE
    assert_eq!(code(&mut s, "SELECT NORMALIZE('a', XYZ)"), "42601");
    assert_eq!(code(&mut s, "SELECT NORMALIZE('a', 'NFC')"), "42601");
    assert_eq!(
        rows(
            &mut s,
            r"SELECT pg_catalog.normalize('é', 'NFD') = U&'e\0301'"
        ),
        "t"
    );
    assert_eq!(code(&mut s, "SELECT NORMALIZE()"), "42601");
    assert_eq!(code(&mut s, "SELECT NORMALIZE(123, NFD)"), "42883");

    // starts_with semantics
    assert_eq!(rows(&mut s, "SELECT starts_with('alphabet', 'alph')"), "t");
    assert_eq!(rows(&mut s, "SELECT starts_with('alphabet', 'Alph')"), "f");
    assert_eq!(rows(&mut s, "SELECT starts_with('alphabet', '')"), "t");
    assert_eq!(rows(&mut s, "SELECT starts_with('', '')"), "t");
    assert_eq!(rows(&mut s, "SELECT starts_with('', 'a')"), "f");
    assert_eq!(rows(&mut s, "SELECT starts_with('café', 'caf')"), "t");
    assert_eq!(rows(&mut s, "SELECT starts_with('🚀launch', '🚀')"), "t");
    assert_eq!(rows(&mut s, "SELECT starts_with(NULL, 'a')"), "~");
    assert_eq!(rows(&mut s, "SELECT starts_with('a', NULL)"), "~");
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(starts_with('abc', 'a'))"),
        "boolean"
    );
    assert_eq!(code(&mut s, "SELECT starts_with('a')"), "42883");
    assert_eq!(code(&mut s, "SELECT starts_with(123, '1')"), "42883");

    // SQL function combining NORMALIZE(val, NFD) + U&'[\0300-\036f]' + starts_with
    run(
        &mut s,
        r"CREATE FUNCTION strip_accents(val TEXT) RETURNS TEXT
          LANGUAGE sql IMMUTABLE STRICT AS $$
              SELECT regexp_replace(NORMALIZE(val, NFD), U&'[\0300-\036f]', '', 'g')
          $$;
          CREATE FUNCTION accent_starts_with(val TEXT, prefix TEXT) RETURNS BOOLEAN
          LANGUAGE sql IMMUTABLE STRICT AS $$
              SELECT starts_with(lower(strip_accents(val)), lower(strip_accents(prefix)))
          $$;",
    );
    assert_eq!(
        rows(&mut s, "SELECT strip_accents('Crème Brûlée & Éclair')"),
        "Creme Brulee & Eclair"
    );
    assert_eq!(
        rows(&mut s, "SELECT accent_starts_with('Éclair', 'ecl')"),
        "t"
    );
    assert_eq!(
        rows(&mut s, "SELECT accent_starts_with('Crème', 'brul')"),
        "f"
    );

    // PL/pgSQL function using U&'...' [UESCAPE] + NORMALIZE + starts_with
    run(
        &mut s,
        r"CREATE FUNCTION pl_clean(val TEXT) RETURNS TEXT
          LANGUAGE plpgsql IMMUTABLE STRICT AS $$
          DECLARE
              cleaned TEXT;
          BEGIN
              cleaned := regexp_replace(NORMALIZE(val, NFD), U&'[#0300-#036f]' UESCAPE '#', '', 'g');
              IF starts_with(cleaned, 'cafe') THEN
                  RETURN 'matched:' || cleaned;
              END IF;
              RETURN cleaned;
          END;
          $$;",
    );
    assert_eq!(
        rows(&mut s, "SELECT pl_clean('café latte')"),
        "matched:cafe latte"
    );
    assert_eq!(rows(&mut s, "SELECT pl_clean('naïve')"), "naive");

    // IMMUTABLE in CHECK, GENERATED, expression index, and CREATE VIEW (with deparsing!)
    run(
        &mut s,
        r"CREATE TABLE names (
            id INT PRIMARY KEY,
            raw_name TEXT NOT NULL CHECK (starts_with(NORMALIZE(raw_name, NFC), 'A') OR starts_with(NORMALIZE(raw_name, NFC), 'É')),
            norm_nfd TEXT GENERATED ALWAYS AS (NORMALIZE(raw_name, NFD)) STORED
        );
        CREATE INDEX idx_names_norm ON names ((NORMALIZE(raw_name, NFKC)));
        CREATE VIEW v_names AS
            SELECT id, NORMALIZE(raw_name) AS nfc, NORMALIZE(raw_name, NFD) AS nfd
            FROM names
            WHERE starts_with(NORMALIZE(raw_name, NFC), 'É');
        INSERT INTO names (id, raw_name) VALUES (1, U&'E\0301clair'), (2, 'Alpha');",
    );
    assert_eq!(rows(&mut s, "SELECT id, nfc FROM v_names"), "1|Éclair");
    assert_eq!(
        rows(&mut s, "SELECT length(norm_nfd) FROM names WHERE id = 1"),
        "7"
    );
    // CHECK rejects invalid row
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO names (id, raw_name) VALUES (3, 'Beta')"
        ),
        "23514"
    );
    // View definition deparses NORMALIZE cleanly and round-trips
    let viewdef = rows(&mut s, "SELECT pg_get_viewdef('v_names'::regclass)");
    assert!(viewdef.contains("NORMALIZE("), "viewdef: {viewdef}");
    parse_one(&viewdef).expect("deparsed view with NORMALIZE should re-parse");

    // Parameter type inference
    assert_param_and_result_types(
        &s,
        "SELECT NORMALIZE($1, NFD)",
        &[DataType::Text],
        DataType::Text,
    );
    assert_param_and_result_types(
        &s,
        "SELECT starts_with($1, $2)",
        &[DataType::Text, DataType::Text],
        DataType::Bool,
    );
}

// ---- 4. convert_from / convert_to ----

#[test]
fn convert_from_and_convert_to_semantics_and_percent_decoding() {
    let st = store();
    let mut s = sess(&st);

    // UTF8 / UTF-8 / UNICODE round-trip (case-insensitive)
    assert_eq!(
        rows(&mut s, "SELECT convert_to('café', 'UTF8')"),
        r"\x636166c3a9"
    );
    assert_eq!(
        rows(&mut s, "SELECT convert_to('café', 'utf-8')"),
        r"\x636166c3a9"
    );
    assert_eq!(
        rows(&mut s, "SELECT convert_to('café', 'UNICODE')"),
        r"\x636166c3a9"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT convert_from('\x636166c3a9'::bytea, 'UTF8')"
        ),
        "café"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT convert_from('\x636166c3a9'::bytea, 'utf-8')"
        ),
        "café"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT convert_from('\x636166c3a9'::bytea, 'unicode')"
        ),
        "café"
    );

    // LATIN1 / ISO88591 / SQL_ASCII
    assert_eq!(
        rows(&mut s, "SELECT convert_to('café', 'LATIN1')"),
        r"\x636166e9"
    );
    assert_eq!(
        rows(&mut s, "SELECT convert_to('café', 'iso88591')"),
        r"\x636166e9"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT convert_from('\x636166e9'::bytea, 'LATIN1')"
        ),
        "café"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT convert_from('\x636166e9'::bytea, 'ISO88591')"
        ),
        "café"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT convert_from('\x68656c6c6f'::bytea, 'SQL_ASCII')"
        ),
        "hello"
    );
    assert_eq!(
        rows(&mut s, "SELECT convert_to('hello', 'sql_ascii')"),
        r"\x68656c6c6f"
    );
    assert_eq!(
        rows(&mut s, "SELECT convert_to('café', 'UTF_8')"),
        r"\x636166c3a9"
    );
    assert_eq!(
        rows(&mut s, "SELECT convert_to('café', 'ISO 8859-1')"),
        r"\x636166e9"
    );

    // Untyped bytea literal accepted by convert_from, typed text rejected
    assert_eq!(rows(&mut s, r"SELECT convert_from('\x6869', 'UTF8')"), "hi");
    assert_eq!(
        code(&mut s, "SELECT convert_from('hi'::text, 'UTF8')"),
        "42883"
    );

    // STRICT NULL propagation
    assert_eq!(rows(&mut s, "SELECT convert_from(NULL, 'UTF8')"), "~");
    assert_eq!(
        rows(&mut s, r"SELECT convert_from('\x61'::bytea, NULL)"),
        "~"
    );
    assert_eq!(rows(&mut s, "SELECT convert_to(NULL, 'UTF8')"), "~");
    assert_eq!(rows(&mut s, "SELECT convert_to('a', NULL)"), "~");

    // Error codes matching PostgreSQL
    assert_eq!(
        code(&mut s, r"SELECT convert_from('\xfffe'::bytea, 'UTF8')"),
        "22021"
    );
    assert_eq!(
        code(&mut s, "SELECT convert_from(decode('fffe', 'hex'), 'UTF8')"),
        "22021"
    );
    assert_eq!(
        code(&mut s, r"SELECT convert_from('\x00'::bytea, 'UTF8')"),
        "22021"
    );
    assert_eq!(
        code(&mut s, r"SELECT convert_from('\x00'::bytea, 'LATIN1')"),
        "22021"
    );
    assert_eq!(
        code(&mut s, r"SELECT convert_from('\x61'::bytea, 'BOGUS_ENC')"),
        "22023"
    );
    assert_eq!(
        code(&mut s, "SELECT convert_to('abc', 'BOGUS_ENC')"),
        "22023"
    );
    assert_eq!(code(&mut s, "SELECT convert_to('€', 'LATIN1')"), "22P05");

    // Percent-decoding helper using decode(..., 'hex') + convert_from(..., 'UTF8')
    run(
        &mut s,
        r"CREATE FUNCTION url_decode_utf8(raw TEXT) RETURNS TEXT
          LANGUAGE plpgsql IMMUTABLE STRICT AS $$
          DECLARE
              out_hex TEXT := '';
              i INT := 1;
              n INT := length(raw);
              ch TEXT;
          BEGIN
              WHILE i <= n LOOP
                  ch := substr(raw, i, 1);
                  IF ch = '%' AND i + 2 <= n THEN
                      out_hex := out_hex || substr(raw, i + 1, 2);
                      i := i + 3;
                  ELSIF ch = '+' THEN
                      out_hex := out_hex || '20';
                      i := i + 1;
                  ELSE
                      out_hex := out_hex || encode(convert_to(ch, 'UTF8'), 'hex');
                      i := i + 1;
                  END IF;
              END LOOP;
              RETURN convert_from(decode(out_hex, 'hex'), 'UTF8');
          END;
          $$;",
    );
    assert_eq!(
        rows(&mut s, "SELECT url_decode_utf8('caf%C3%A9+%F0%9F%9A%80')"),
        "café 🚀"
    );

    // IMMUTABLE in generated column + parameter type inference
    run(
        &mut s,
        "CREATE TABLE blobs (
            id INT PRIMARY KEY,
            raw BYTEA NOT NULL,
            decoded TEXT GENERATED ALWAYS AS (convert_from(raw, 'UTF8')) STORED
        );
        INSERT INTO blobs (id, raw) VALUES (1, convert_to('hello', 'UTF8'));",
    );
    assert_eq!(
        rows(&mut s, "SELECT decoded FROM blobs WHERE id = 1"),
        "hello"
    );

    assert_param_and_result_types(
        &s,
        "SELECT convert_from($1, $2)",
        &[DataType::Bytea, DataType::Text],
        DataType::Text,
    );
    assert_param_and_result_types(
        &s,
        "SELECT convert_to($1, $2)",
        &[DataType::Text, DataType::Text],
        DataType::Bytea,
    );
}

// ---- 5. hashtext / hashtextextended + advisory locks ----

#[test]
fn hashtext_and_hashtextextended_with_advisory_locks() {
    let st = store();
    let mut s1 = sess(&st);
    let mut s2 = sess(&st);

    // Determinism, types, range, seed sensitivity, NULL handling
    assert_eq!(
        rows(&mut s1, "SELECT pg_typeof(hashtext('hello'))"),
        "integer"
    );
    assert_eq!(
        rows(&mut s1, "SELECT pg_typeof(hashtextextended('hello', 0))"),
        "bigint"
    );
    assert_eq!(
        rows(&mut s1, "SELECT hashtext('hello') = hashtext('hello')"),
        "t"
    );
    assert_eq!(
        rows(&mut s1, "SELECT hashtext('hello') <> hashtext('world')"),
        "t"
    );
    let h32: i64 = rows(&mut s1, "SELECT hashtext('range-check')")
        .parse()
        .unwrap();
    assert!(
        i32::try_from(h32).is_ok(),
        "hashtext out of int4 range: {h32}"
    );
    let h64: i64 = rows(&mut s1, "SELECT hashtextextended('range-check', 0)")
        .parse()
        .unwrap();
    assert_eq!(h32, i64::from(h64 as i32));

    assert_eq!(
        rows(
            &mut s1,
            "SELECT hashtextextended('k', 1) = hashtextextended('k', 1)"
        ),
        "t"
    );
    assert_eq!(
        rows(
            &mut s1,
            "SELECT hashtextextended('k', 1) <> hashtextextended('k', 2)"
        ),
        "t"
    );
    assert_eq!(rows(&mut s1, "SELECT hashtext(NULL)"), "~");
    assert_eq!(rows(&mut s1, "SELECT hashtextextended(NULL, 0)"), "~");
    assert_eq!(rows(&mut s1, "SELECT hashtextextended('k', NULL)"), "~");

    // Wrong arity / arg types -> 42883
    assert_eq!(code(&mut s1, "SELECT hashtext()"), "42883");
    assert_eq!(code(&mut s1, "SELECT hashtext(42)"), "42883");
    assert_eq!(code(&mut s1, "SELECT hashtextextended('a')"), "42883");
    assert_eq!(
        code(&mut s1, "SELECT hashtextextended('a', 'bad')"),
        "22P02"
    );

    // Composes cleanly with pg_advisory_xact_lock / pg_try_advisory_xact_lock
    run(
        &mut s1,
        "BEGIN; SELECT pg_advisory_xact_lock(hashtextextended('job:42', 99));",
    );
    run(&mut s2, "BEGIN;");
    assert_eq!(
        rows(
            &mut s2,
            "SELECT pg_try_advisory_xact_lock(hashtextextended('job:42', 99))"
        ),
        "f"
    );
    assert_eq!(
        rows(
            &mut s2,
            "SELECT pg_try_advisory_xact_lock(hashtextextended('job:43', 99))"
        ),
        "t"
    );
    run(&mut s1, "COMMIT;");
    assert_eq!(
        rows(
            &mut s2,
            "SELECT pg_try_advisory_xact_lock(hashtextextended('job:42', 99))"
        ),
        "t"
    );
    run(&mut s2, "COMMIT;");

    // IMMUTABLE in generated column and expression index
    run(
        &mut s1,
        "CREATE TABLE keys_t (
            id INT PRIMARY KEY,
            k TEXT NOT NULL,
            h4 INT GENERATED ALWAYS AS (hashtext(k)) STORED,
            h8 BIGINT GENERATED ALWAYS AS (hashtextextended(k, 7)) STORED
        );
        CREATE INDEX idx_keys_h8 ON keys_t ((hashtextextended(k, 7)));
        INSERT INTO keys_t (id, k) VALUES (1, 'alpha');",
    );
    assert_eq!(
        rows(
            &mut s1,
            "SELECT h4 = hashtext('alpha'), h8 = hashtextextended('alpha', 7) FROM keys_t"
        ),
        "t|t"
    );

    // Parameter type inference
    assert_param_and_result_types(
        &s1,
        "SELECT hashtext($1)",
        &[DataType::Text],
        DataType::Int4,
    );
    assert_param_and_result_types(
        &s1,
        "SELECT hashtextextended($1, $2)",
        &[DataType::Text, DataType::Int8],
        DataType::Int8,
    );
}

// ---- 6. array_fill ----

#[test]
fn array_fill_semantics_and_errors() {
    let st = store();
    let mut s = sess(&st);

    // 1D, 0-length, multi-dimensional, NULL element value, lower_bounds, string dims
    assert_eq!(rows(&mut s, "SELECT array_fill(7, ARRAY[3])"), "{7,7,7}");
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(array_fill(7, ARRAY[3]))"),
        "integer[]"
    );
    assert_eq!(rows(&mut s, "SELECT array_fill(7, ARRAY[0])"), "{}");
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(array_fill(7, ARRAY[0]))"),
        "integer[]"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT cardinality(array_fill(7, ARRAY[0])), array_length(array_fill(7, ARRAY[0]), 1)"
        ),
        "0|~"
    );
    assert_eq!(
        rows(&mut s, "SELECT array_fill('x', ARRAY[2, 3])"),
        "{{x,x,x},{x,x,x}}"
    );
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(array_fill('x', ARRAY[2, 3]))"),
        "text[]"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT array_length(array_fill('x', ARRAY[2, 3]), 1), array_length(array_fill('x', ARRAY[2, 3]), 2), cardinality(array_fill('x', ARRAY[2, 3]))"
        ),
        "2|3|6"
    );
    assert_eq!(
        rows(&mut s, "SELECT array_fill(NULL::int, ARRAY[3])"),
        "{NULL,NULL,NULL}"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_typeof(array_fill(NULL::bigint, ARRAY[0]))"
        ),
        "bigint[]"
    );
    assert_eq!(
        rows(&mut s, "SELECT array_fill(true, ARRAY[2], ARRAY[0])"),
        "{t,t}"
    );
    assert_eq!(rows(&mut s, "SELECT array_fill(1, ARRAY[]::int[])"), "{}");
    assert_eq!(rows(&mut s, "SELECT array_fill(1, ARRAY[2, 0])"), "{}");
    assert_eq!(
        rows(&mut s, "SELECT array_fill(5, '{2,2}')"),
        "{{5,5},{5,5}}"
    );

    // Negative / NULL / mismatched dims & lower_bounds -> 2202E
    for bad in [
        "SELECT array_fill(1, ARRAY[-1])",
        "SELECT array_fill(1, ARRAY[0, -1])",
        "SELECT array_fill(1, NULL)",
        "SELECT array_fill(1, NULL::int[])",
        "SELECT array_fill(1, ARRAY[NULL::int])",
        "SELECT array_fill(1, ARRAY[2, NULL])",
        "SELECT array_fill(1, ARRAY[2], NULL)",
        "SELECT array_fill(1, ARRAY[2], ARRAY[1, 2])",
        "SELECT array_fill(1, ARRAY[2], ARRAY[NULL::int])",
        "SELECT array_fill(1, ARRAY[2], ARRAY[2147483647])",
        "SELECT array_fill(1, ARRAY[[2, 2]])",
    ] {
        assert_eq!(code(&mut s, bad), "2202E", "expected 2202E for {bad}");
    }

    // Too many dimensions (> 6) -> 54000
    assert_eq!(
        code(&mut s, "SELECT array_fill(1, ARRAY[1,1,1,1,1,1,1])"),
        "54000"
    );
    // Nested array element type rejected -> 42704; bigint[] and smallint[] dims rejected -> 42883
    assert_eq!(
        code(&mut s, "SELECT array_fill(ARRAY[1], ARRAY[2])"),
        "42704"
    );
    assert_eq!(
        code(&mut s, "SELECT array_fill(1, ARRAY[2]::bigint[])"),
        "42883"
    );
    assert_eq!(
        code(&mut s, "SELECT array_fill(1, ARRAY[2]::smallint[])"),
        "42883"
    );
    // Byte-size DoS guard in array_fill -> 54000
    let big_fill = format!("SELECT array_fill('{}', ARRAY[10000])", "x".repeat(10_000));
    assert_eq!(code(&mut s, &big_fill), "54000");

    // IMMUTABLE in generated column + parameter type inference
    run(
        &mut s,
        "CREATE TABLE grids (
            id INT PRIMARY KEY,
            n INT NOT NULL,
            zeros INT[] GENERATED ALWAYS AS (array_fill(0, ARRAY[n])) STORED
        );
        INSERT INTO grids (id, n) VALUES (1, 0), (2, 4);",
    );
    assert_eq!(
        rows(&mut s, "SELECT id, zeros FROM grids ORDER BY id"),
        "1|{}\n2|{0,0,0,0}"
    );
    assert_param_and_result_types(
        &s,
        "SELECT array_fill($1::int, $2)",
        &[DataType::Int4, DataType::Array(Box::new(DataType::Int4))],
        DataType::Array(Box::new(DataType::Int4)),
    );
}

// ---- 7. tsvector_to_array ----

#[test]
fn tsvector_to_array_semantics() {
    let st = store();
    let mut s = sess(&st);

    assert_eq!(
        rows(
            &mut s,
            "SELECT tsvector_to_array('fat:2,4 cat:3 rat:5A'::tsvector)"
        ),
        "{cat,fat,rat}"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT tsvector_to_array(to_tsvector('english', 'The fat cats ate fat rats'))"
        ),
        "{ate,cat,fat,rat}"
    );
    assert_eq!(rows(&mut s, "SELECT tsvector_to_array(''::tsvector)"), "{}");
    assert_eq!(
        rows(
            &mut s,
            "SELECT cardinality(tsvector_to_array(''::tsvector))"
        ),
        "0"
    );
    assert_eq!(rows(&mut s, "SELECT tsvector_to_array(NULL)"), "~");
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_typeof(tsvector_to_array('a:1'::tsvector))"
        ),
        "text[]"
    );
    assert_eq!(code(&mut s, "SELECT tsvector_to_array(42)"), "42883");

    // IMMUTABLE in generated column + index + parameter inference
    run(
        &mut s,
        "CREATE TABLE articles (
            id INT PRIMARY KEY,
            tsv TSVECTOR NOT NULL,
            lexemes TEXT[] GENERATED ALWAYS AS (tsvector_to_array(tsv)) STORED
        );
        CREATE INDEX idx_articles_lex ON articles ((tsvector_to_array(tsv)));
        INSERT INTO articles (id, tsv) VALUES (1, to_tsvector('english', 'Rust database engine'));",
    );
    assert_eq!(
        rows(&mut s, "SELECT lexemes FROM articles WHERE id = 1"),
        "{databas,engin,rust}"
    );

    assert_param_and_result_types(
        &s,
        "SELECT tsvector_to_array($1)",
        &[DataType::TsVector],
        DataType::Array(Box::new(DataType::Text)),
    );
}

// ---- 8. jsonb_path_query / jsonb_path_query_array / jsonb_path_query_first ----

#[test]
fn jsonb_path_query_srf_and_scalar_helpers() {
    let st = store();
    let mut s = sess(&st);

    // strict $.** recursive descent returning root + all descendants
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT * FROM jsonb_path_query('{"a": [1, {"b": 2}]}'::jsonb, 'strict $.**')"#
        ),
        "{\"a\": [1, {\"b\": 2}]}\n[1, {\"b\": 2}]\n1\n{\"b\": 2}\n2"
    );

    // Level-bounded .**{n} and .**{n to m}
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"a": [1, {"b": 2}]}'::jsonb, 'strict $.**{0}')"#
        ),
        r#"[{"a": [1, {"b": 2}]}]"#
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"a": [1, {"b": 2}]}'::jsonb, 'strict $.**{1}')"#
        ),
        r#"[[1, {"b": 2}]]"#
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"a": [1, {"b": 2}]}'::jsonb, 'strict $.**{2}')"#
        ),
        r#"[1, {"b": 2}]"#
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"a": [1, {"b": 2}]}'::jsonb, 'strict $.**{2 to 3}')"#
        ),
        r#"[1, {"b": 2}, 2]"#
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"a": [1, {"b": 2}]}'::jsonb, 'strict $.**{2 to last}')"#
        ),
        r#"[1, {"b": 2}, 2]"#
    );

    // Member, quoted member, wildcard member, array wildcard, subscripts, ranges, last
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_first('{"a.b": {"c": [10, 20, 30]}}'::jsonb, '$."a.b".c[last - 1]')"#
        ),
        "20"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"arr": [{"x": 1}, {"x": 2}, {"y": 3}]}'::jsonb, 'lax $.arr.x')"#
        ),
        "[1, 2]"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"a": 1, "b": 2}'::jsonb, '$.*')"#
        ),
        "[1, 2]"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('[10, 20, 30, 40]'::jsonb, '$[0, 2 to last]')"#
        ),
        "[10, 30, 40]"
    );
    // lax auto-wraps scalar for [*] and [0]
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('42'::jsonb, 'lax $[*]')"#
        ),
        "[42]"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_first('42'::jsonb, 'lax $[0]')"#
        ),
        "42"
    );

    // $var substitution from vars (root and subscript)
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_first('[10, 20, 30]'::jsonb, '$[$i]', '{"i": 1}'::jsonb)"#
        ),
        "20"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_first('{}'::jsonb, '$cfg.host', '{"cfg": {"host": "db"}}'::jsonb)"#
        ),
        "\"db\""
    );

    // Lax paths look into one level of arrays, fractional subscripts, inverted level range
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('[{"x": 1}, [{"x": 2}]]'::jsonb, 'lax $.x')"#
        ),
        "[1]"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('[[{"x": 1}]]'::jsonb, 'lax $.*')"#
        ),
        "[]"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_first('[10, 20, 30]'::jsonb, '$[$i]', '{"i": 1.9}'::jsonb)"#
        ),
        "20"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"a": [1, 2]}'::jsonb, 'strict $.**{3 to 1}')"#
        ),
        "[]"
    );

    // strict errors (2203A missing key or not an object, 2203C `.*`, 22039 non-array, 22033 oob) vs silent
    assert_eq!(
        code(
            &mut s,
            r#"SELECT * FROM jsonb_path_query('{"a": 1}'::jsonb, 'strict $.missing')"#
        ),
        "2203A"
    );
    assert_eq!(
        code(
            &mut s,
            r#"SELECT jsonb_path_query_first('[1, 2]'::jsonb, 'strict $.a')"#
        ),
        "2203A"
    );
    assert_eq!(
        code(
            &mut s,
            r#"SELECT jsonb_path_query_first('[1, 2]'::jsonb, 'strict $.*')"#
        ),
        "2203C"
    );
    // Typed text rejected even in FROM jsonb_path_query and CREATE VIEW
    assert_eq!(
        code(
            &mut s,
            r#"SELECT * FROM jsonb_path_query('{"a": 1}'::text, '$.a')"#
        ),
        "42883"
    );
    assert_eq!(
        code(
            &mut s,
            r#"CREATE VIEW bad_jp_view AS SELECT * FROM jsonb_path_query('{"a": 1}'::text, '$.a')"#
        ),
        "42883"
    );
    // 1-arg calls rejected in CREATE VIEW (needs_resolve coverage)
    assert_eq!(
        code(&mut s, "CREATE VIEW bad_sw_view AS SELECT starts_with('a')"),
        "42883"
    );
    // Deep subscript chain & exponential expansion guards
    let deep_sub = format!(
        "SELECT jsonb_path_query_first('[1]'::jsonb, '$[0{}]')",
        "+0".repeat(200)
    );
    assert_eq!(code(&mut s, &deep_sub), "54001");
    let blowup = format!(
        "SELECT jsonb_path_query_array('1'::jsonb, 'lax ${}')",
        "[0,0,0,0,0,0,0,0,0,0]".repeat(6)
    );
    assert_eq!(code(&mut s, &blowup), "54000");
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"a": 1}'::jsonb, 'strict $.missing', '{}'::jsonb, true)"#
        ),
        "[]"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_first('{"a": 1}'::jsonb, 'strict $.missing', '{}'::jsonb, true)"#
        ),
        "~"
    );
    assert_eq!(
        code(
            &mut s,
            r#"SELECT jsonb_path_query_first('{"a": 1}'::jsonb, 'strict $[0]')"#
        ),
        "22039"
    );
    assert_eq!(
        code(
            &mut s,
            r#"SELECT jsonb_path_query_first('[1, 2]'::jsonb, 'strict $[5]')"#
        ),
        "22033"
    );
    assert_eq!(
        code(
            &mut s,
            r#"SELECT jsonb_path_query_first('{}'::jsonb, '$missing_var', '{}'::jsonb, true)"#
        ),
        "42704"
    );
    assert_eq!(
        code(
            &mut s,
            r#"SELECT jsonb_path_query_first('{}'::jsonb, '$', '[1,2]'::jsonb)"#
        ),
        "22023"
    );
    // Syntax error is NOT suppressed by silent = true
    assert_eq!(
        code(
            &mut s,
            r#"SELECT jsonb_path_query_first('{}'::jsonb, 'strict $..bad', '{}'::jsonb, true)"#
        ),
        "42601"
    );

    // JSON null vs SQL NULL in jsonb_path_query_first, and STRICT NULL propagation
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_first('{"a": null}'::jsonb, '$.a') IS NULL"#
        ),
        "f"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_first('{"a": 1}'::jsonb, '$.b') IS NULL"#
        ),
        "t"
    );
    assert_eq!(
        rows(&mut s, "SELECT jsonb_path_query_array(NULL, '$.a')"),
        "~"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_array('{"a": 1}'::jsonb, '$.a', NULL)"#
        ),
        "~"
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT jsonb_path_query_first('{"a": 1}'::jsonb, '$.a', '{}'::jsonb, NULL)"#
        ),
        "~"
    );
    assert_eq!(
        rows(&mut s, "SELECT count(*) FROM jsonb_path_query(NULL, '$.a')"),
        "0"
    );

    // FROM, LATERAL, CREATE VIEW, SELECT target list, and PL/pgSQL
    run(
        &mut s,
        r#"CREATE TABLE docs (
            id INT PRIMARY KEY,
            body JSONB NOT NULL,
            first_tag JSONB GENERATED ALWAYS AS (jsonb_path_query_first(body, 'lax $.tags[0]')) STORED
        );
        CREATE INDEX idx_docs_tags ON docs ((jsonb_path_query_array(body, 'lax $.tags[*]')));
        INSERT INTO docs (id, body) VALUES
            (1, '{"tags": ["rust", "sql"], "meta": {"stars": 5}}'),
            (2, '{"tags": ["json"], "meta": {"stars": 9}}');
        CREATE VIEW v_doc_scalars AS
            SELECT d.id, val
            FROM docs d
            CROSS JOIN LATERAL jsonb_path_query(d.body, 'strict $.**') AS val
            WHERE jsonb_typeof(val) = 'string';"#,
    );
    assert_eq!(
        rows(&mut s, "SELECT id, first_tag FROM docs ORDER BY id"),
        "1|\"rust\"\n2|\"json\""
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, val FROM v_doc_scalars ORDER BY id, val::text"
        ),
        "1|\"rust\"\n1|\"sql\"\n2|\"json\""
    );
    // Target list SRF
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, jsonb_path_query(body, 'lax $.tags[*]') FROM docs WHERE id = 1"
        ),
        "1|\"rust\"\n1|\"sql\""
    );
    // PL/pgSQL function using jsonb_path_query in FROM
    run(
        &mut s,
        r"CREATE FUNCTION count_nodes(doc JSONB) RETURNS BIGINT
          LANGUAGE plpgsql IMMUTABLE STRICT AS $$
          DECLARE
              cnt BIGINT;
          BEGIN
              SELECT count(*) INTO cnt FROM jsonb_path_query(doc, 'strict $.**') AS n;
              RETURN cnt;
          END;
          $$;",
    );
    assert_eq!(
        rows(
            &mut s,
            r#"SELECT count_nodes('{"a": [1, {"b": 2}]}'::jsonb)"#
        ),
        "5"
    );

    // SRF disallowed in CHECK / WHERE
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE bad_jp (j JSONB CHECK (jsonb_path_query(j, '$') IS NOT NULL))"
        ),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT 1 WHERE jsonb_path_query('{\"a\":1}'::jsonb, '$.a') IS NOT NULL"
        ),
        "0A000"
    );

    // Parameter type inference for all three functions
    for sql in [
        "SELECT * FROM jsonb_path_query($1, $2, $3, $4)",
        "SELECT jsonb_path_query_array($1, $2, $3, $4)",
        "SELECT jsonb_path_query_first($1, $2, $3, $4)",
    ] {
        assert_param_and_result_types(
            &s,
            sql,
            &[
                DataType::Jsonb,
                DataType::Text,
                DataType::Jsonb,
                DataType::Bool,
            ],
            DataType::Jsonb,
        );
    }
}
