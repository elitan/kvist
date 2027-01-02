//! Integration tests for PostgreSQL regex lookahead/lookbehind assertions and backreferences
//! across all regex operators and functions (issue #541).

mod common;

use common::*;

#[test]
fn issue_541_reproduction_cases() {
    let st = store();
    let mut s = sess(&st);

    // Operators: ~, ~*, !~, !~*
    assert_eq!(q(&mut s, r"SELECT 'item:42 ' ~ 'item:42(?!\d)'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'ITEM:42 ' ~* 'item:42(?!\d)'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'item:420' !~ 'item:42(?!\d)'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'ITEM:420' !~* 'item:42(?!\d)'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'ITEM:42 ' !~* 'item:42(?!\d)'"), "f");
    assert_eq!(q(&mut s, r"SELECT 'ab' ~ 'a(?=b)'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'ac' ~ 'a(?=b)'"), "f");
    assert_eq!(q(&mut s, r"SELECT 'ab' ~ '(?<=a)b'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'xb' ~ '(?<=a)b'"), "f");
    assert_eq!(q(&mut s, r"SELECT 'xb' ~ '(?<!a)b'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'ab' ~ '(?<!a)b'"), "f");

    // Backreferences on operators
    assert_eq!(q(&mut s, r"SELECT 'aa' ~ '(\w)\1'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'ab' ~ '(\w)\1'"), "f");
    assert_eq!(q(&mut s, r"SELECT 'aA' ~* '(\w)\1'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'aA' ~ '(\w)\1'"), "f");
    assert_eq!(q(&mut s, r"SELECT 'ab' !~ '(\w)\1'"), "t");
    assert_eq!(q(&mut s, r"SELECT 'aA' !~* '(\w)\1'"), "f");

    // regexp_matches, regexp_match, regexp_replace
    assert_eq!(
        rows(
            &mut s,
            r"SELECT regexp_matches('item:42 item:420', 'item:(\d+)(?!\d)', 'g')"
        ),
        "{42}\n{420}"
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match('item:42 ', 'item:(\d+)(?!\d)')"
        ),
        "{42}"
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_replace('item:42 ', 'item:(\d+)(?!\d)', 'X', 'g')"
        ),
        "X "
    );
    assert_eq!(q(&mut s, r"SELECT regexp_replace('aa', '(a)\1', 'b')"), "b");

    // substring(text FROM pattern)
    assert_eq!(
        q(
            &mut s,
            r"SELECT substring('item:42 item:420' FROM 'item:(\d+)(?!\d)')"
        ),
        "42"
    );
    assert_eq!(q(&mut s, r"SELECT substring('ab' FROM 'a(?=b)')"), "a");
    assert_eq!(q(&mut s, r"SELECT substring('xxaayy' FROM '(a)\1')"), "a");
}

#[test]
fn replacement_backrefs_and_capture_groups() {
    let st = store();
    let mut s = sess(&st);

    // \1, \&, \\ with lookarounds on fancy path
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_replace('item:42 ', 'item:(\d+)(?!\d)', '[\1|\&|\\]', 'g')"
        ),
        r"[42|item:42|\] "
    );
    // \1, \2, \& with pattern backreference
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_replace('aabbcc', '(\w)\1', '[\1=\&]', 'g')"
        ),
        "[a=aa][b=bb][c=cc]"
    );
    // start and nth parameters with backreference
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_replace('aabbcc', '(\w)\1', '[\1]', 1, 2)"
        ),
        "aa[b]cc"
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_replace('aabbcc', '(\w)\1', '[\1]', 3, 1)"
        ),
        "aa[b]cc"
    );
    // Zero-width lookaround replacements (must not loop)
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_replace('camelCaseWord', '(?=[A-Z])', '-', 'g')"
        ),
        "camel-Case-Word"
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_replace('a,b,c', '(?<=,)', ' ', 'g')"
        ),
        "a, b, c"
    );
    // Fast-path replacement backrefs still work identically
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_replace('item:42 ', 'item:(\d+)', '[\1|\&|\\]', 'g')"
        ),
        r"[42|item:42|\] "
    );
    // Multiple capture groups with lookbehind + lookahead
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match('id=42;tag=ok', '(?<=id=)(\d+)(?=;)')"
        ),
        "{42}"
    );
    // Optional unmatched capture group with lookaround -> NULL element
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match('item:42 ', 'item:(\d+)(x)?(?!\d)')"
        ),
        "{42,NULL}"
    );
}

#[test]
fn regexp_split_with_lookarounds_and_backrefs() {
    let st = store();
    let mut s = sess(&st);

    // Zero-width lookbehind and lookahead splits
    assert_eq!(
        q(&mut s, r"SELECT regexp_split_to_array('a,b,c', '(?<=,)')"),
        r#"{"a,","b,",c}"#
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_split_to_array('camelCaseWord', '(?=[A-Z])')"
        ),
        "{camel,Case,Word}"
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_split_to_array('CamelCase', '(?=[A-Z])')"
        ),
        "{Camel,Case}"
    );
    assert_eq!(
        q(&mut s, r"SELECT regexp_split_to_array('a,b,', '(?<=,)')"),
        r#"{"a,","b,"}"#
    );
    assert_eq!(
        q(&mut s, r"SELECT regexp_split_to_array('a11b22c', '(\d)\1')"),
        "{a,b,c}"
    );

    // regexp_split_to_table with zero-width lookarounds, WITH ORDINALITY, flags, and LATERAL
    assert_eq!(
        rows(
            &mut s,
            r"SELECT part, ord FROM regexp_split_to_table('camelCaseWord', '(?=[A-Z])') WITH ORDINALITY AS t(part, ord)"
        ),
        "camel|1\nCase|2\nWord|3"
    );
    assert_eq!(
        rows(&mut s, r"SELECT regexp_split_to_table('a,b,c', '(?<=,)')"),
        "a,\nb,\nc"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT regexp_split_to_table('xAaYyZz', '([a-z])\1', 'i')"
        ),
        "x\n\n\n"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT regexp_split_to_table('1aA2bB3', '([a-z])\1', 'i')"
        ),
        "1\n2\n3"
    );

    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, body TEXT);
         INSERT INTO items VALUES (1, 'item:42 item:420'), (2, 'item:7 item:70');",
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT i.id, m[1]
              FROM items i
              CROSS JOIN LATERAL regexp_matches(i.body, 'item:(\d+)(?!\d)', 'g') AS m
              ORDER BY i.id, m[1]"
        ),
        "1|42\n1|420\n2|7\n2|70"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT i.id, w
              FROM (VALUES (1, 'fooBar'), (2, 'bazQux')) AS i(id, txt)
              CROSS JOIN LATERAL regexp_split_to_table(i.txt, '(?=[A-Z])') AS w
              ORDER BY i.id, w"
        ),
        "1|Bar\n1|foo\n2|Qux\n2|baz"
    );
}

#[test]
fn flags_consistency_across_fast_and_fancy_engines() {
    let st = store();
    let mut s = sess(&st);

    // 'i' vs 'c'
    assert_eq!(
        q(&mut s, r"SELECT regexp_match('AB', 'a(?=b)', 'i')"),
        "{A}"
    );
    assert_eq!(
        q(&mut s, r"SELECT regexp_match('AB', 'a(?=b)', 'c')"),
        "NULL"
    );
    assert_eq!(
        q(&mut s, r"SELECT regexp_match('aA', '([a-z])\1', 'i')"),
        "{a}"
    );
    assert_eq!(
        q(&mut s, r"SELECT regexp_match('aA', '([a-z])\1', 'c')"),
        "NULL"
    );

    // 'm' / 'n': multiline ^/$ and '.' does not match '\n'
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match(E'foo\nbar', '^b(?=ar)$', 'm')"
        ),
        "NULL"
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match(E'foo\nbar', '^bar(?=$)', 'm')"
        ),
        "{bar}"
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match(E'foo\nbar', '^bar(?=$)', 'n')"
        ),
        "{bar}"
    );
    assert_eq!(
        q(&mut s, r"SELECT regexp_match(E'a\nb', 'a.(?=b)', 'n')"),
        "NULL"
    );

    // 's': '.' matches '\n', ^/$ match whole string
    assert_eq!(
        q(&mut s, r"SELECT regexp_match(E'a\nb', 'a.(?=b)', 's')"),
        "{\"a\n\"}"
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match(E'foo\nbar', '^bar(?=$)', 's')"
        ),
        "NULL"
    );

    // 'p': '.' does not match '\n', ^/$ match whole string
    assert_eq!(
        q(&mut s, r"SELECT regexp_match(E'a\nb', 'a.(?=b)', 'p')"),
        "NULL"
    );
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match(E'foo\nbar', '^bar(?=$)', 'p')"
        ),
        "NULL"
    );

    // 'w': multiline ^/$ AND '.' matches '\n'
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match(E'foo\nbar', '^foo.(?=bar)', 'w')"
        ),
        "{\"foo\n\"}"
    );

    // 'x': expanded mode ignoring whitespace and comments
    assert_eq!(
        q(
            &mut s,
            r"SELECT regexp_match('item:42 ', E'item: (\\d+) # number\n (?! \\d )', 'x')"
        ),
        "{42}"
    );

    // 'q': literal mode must not treat lookarounds or backrefs as regex syntax
    assert_eq!(
        q(&mut s, r"SELECT regexp_match('a(?=b)', 'a(?=b)', 'q')"),
        "{a(?=b)}"
    );
    assert_eq!(
        q(&mut s, r"SELECT regexp_match('(a)\1', '(a)\1', 'q')"),
        r#"{"(a)\\1"}"#
    );

    // Table WHERE + JSONPath like_regex with lookaround
    run(
        &mut s,
        "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT);
         INSERT INTO docs VALUES (1, 'item:42 '), (2, 'item:420'), (3, 'ITEM:42 ');",
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT id FROM docs WHERE body ~ 'item:42(?!\d)' ORDER BY id"
        ),
        "1"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT id FROM docs WHERE body ~* 'item:42(?!\d)' ORDER BY id"
        ),
        "1\n3"
    );
    assert_eq!(
        rows(
            &mut s,
            r"SELECT id FROM docs WHERE body !~ 'item:42(?!\d)' ORDER BY id"
        ),
        "2\n3"
    );
    assert_eq!(
        q(
            &mut s,
            r#"SELECT jsonb_path_exists('"item:42 "', '$ ? (@ like_regex "item:42(?!\\d)")')"#
        ),
        "t"
    );
}

#[test]
fn invalid_regex_and_redos_backtrack_limit() {
    let st = store();
    let mut s = sess(&st);

    // Invalid lookaround/backref patterns return 2201B
    for sql in [
        r"SELECT 'ab' ~ 'a(?=b'",
        r"SELECT 'aa' ~ '(a)\2'",
        r"SELECT 'ab' ~ '(?=a)*'",
        r"SELECT 'ab' ~ '(?=*a)'",
        r"SELECT 'ab' ~ '(?<=*a)'",
        r"SELECT regexp_match('aa', '(a)\9')",
        r"SELECT regexp_replace('ab', 'a(?=b', 'x')",
        r"SELECT regexp_split_to_array('ab', 'a(?!b')",
    ] {
        assert_eq!(code(&mut s, sql), "2201B", "expected 2201B for {sql}");
    }

    // ReDoS protection: catastrophic backtracking hits backtrack limit quickly with SQLSTATE 2201B
    for sql in [
        r"SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaXY' ~ '^((a|aa)+)X\1$'",
        r"SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaXY' !~ '^((a|aa)+)X\1$'",
        r"SELECT regexp_match('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaXY', '^((a|aa)+)X\1$')",
        r"SELECT regexp_matches('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaXY', '^((a|aa)+)X\1$', 'g')",
        r"SELECT regexp_replace('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaXY', '^((a|aa)+)X\1$', 'x')",
        r"SELECT regexp_split_to_array('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaXY', '^((a|aa)+)X\1$')",
    ] {
        let t0 = std::time::Instant::now();
        let err = s.execute_sql(sql).unwrap_err();
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(2),
            "ReDoS guard too slow for {sql}: {:?}",
            t0.elapsed()
        );
        assert_eq!(
            err.sqlstate(),
            "2201B",
            "unexpected sqlstate for {sql}: {err}"
        );
        assert!(
            err.to_string().contains("backtrack limit exceeded"),
            "unexpected error for {sql}: {err}"
        );
    }

    // Fast linear-time path is completely unaffected for ordinary patterns
    let t0 = std::time::Instant::now();
    assert_eq!(
        q(
            &mut s,
            "SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaab' ~ '^a*a*a*a*a*a*a*a*a*a*c$'"
        ),
        "f"
    );
    assert!(
        t0.elapsed() < std::time::Duration::from_secs(1),
        "fast linear-time path regressed"
    );
}
