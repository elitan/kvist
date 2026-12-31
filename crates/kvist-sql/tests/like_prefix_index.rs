//! End-to-end tests for B-Tree prefix range scans on `LIKE`, `ILIKE`, `starts_with`, and `^@`.

use std::sync::Arc;

use kvist_sql::{Session, Value};
use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

fn session() -> Session {
    let store = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s = Session::new(store, "main");
    s.execute_sql("SET statement_timeout = '60s'").unwrap();
    s
}

fn rows_text(s: &mut Session, sql: &str) -> Vec<Vec<String>> {
    let res = s
        .execute_sql(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .pop()
        .unwrap();
    res.rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Null => "NULL".into(),
                    v => v.to_pg_text(),
                })
                .collect()
        })
        .collect()
}

fn explain(s: &mut Session, sql: &str) -> String {
    rows_text(s, &format!("EXPLAIN {sql}"))
        .into_iter()
        .map(|r| r.join(" "))
        .collect::<Vec<_>>()
        .join("\n")
}

fn exec_params(s: &mut Session, sql: &str, params: &[Value]) -> Vec<Vec<String>> {
    let stmt = kvist_sql::parse_one(sql).unwrap();
    let res = s
        .execute_stmt(&stmt, params)
        .unwrap_or_else(|e| panic!("{sql} with {params:?}: {e}"));
    res.rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Null => "NULL".into(),
                    v => v.to_pg_text(),
                })
                .collect()
        })
        .collect()
}

fn explain_params(s: &mut Session, sql: &str, params: &[Value]) -> String {
    exec_params(s, &format!("EXPLAIN {sql}"), params)
        .into_iter()
        .map(|r| r.join(" "))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn like_starts_with_caret_at_and_expression_index_plans_and_parity() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, account_id INT, email TEXT);
         CREATE INDEX users_email_idx ON users (email);
         CREATE INDEX users_lower_email_idx ON users (lower(email));
         CREATE INDEX users_acct_email_idx ON users (account_id, email);
         INSERT INTO users
         SELECT i, i % 10, 'User' || i || '@example.test'
         FROM generate_series(1, 2000) i;
         INSERT INTO users VALUES
           (2001, 1, NULL),
           (2002, 1, ''),
           (2003, 1, 'User500'),
           (2004, 1, 'User%500_a\\b'),
           (2005, 1, 'UserX500_a\\b'),
           (2006, 1, '2026-01-alpha'),
           (2007, 1, '2026-01-ALPHA'),
           (2008, 1, 'user500@example.test'),
           (2009, 2, 'User500_special'),
           (2010, 1, 'User500\\a_lit');",
    )
    .unwrap();

    // Basic prefix LIKE, starts_with, ^@, OPERATOR(^@), and expression index lower(email).
    let indexed_queries = [
        (
            "SELECT id FROM users WHERE email LIKE 'User500%' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email LIKE 'User500%' ORDER BY email LIMIT 5",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email LIKE 'User500%' ORDER BY email DESC LIMIT 5",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email LIKE 'User500%test' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email LIKE 'User500_' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email LIKE 'User500' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email LIKE '' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE starts_with(email, 'User500') ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email ^@ 'User500' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email OPERATOR(pg_catalog.^@) 'User500' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email LIKE 'User\\%500%' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email LIKE 'User!%500!_a%' ESCAPE '!' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email LIKE 'User500\\a%' ESCAPE '' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email ILIKE '2026-01-%' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE email ILIKE '2026-01-%alpha' ORDER BY id",
            "users_email_idx",
        ),
        (
            "SELECT id FROM users WHERE lower(email) LIKE 'user500%' ORDER BY id",
            "users_lower_email_idx",
        ),
        (
            "SELECT id FROM users WHERE lower(email) LIKE 'user500%test' ORDER BY id",
            "users_lower_email_idx",
        ),
        (
            "SELECT id FROM users WHERE starts_with(lower(email), 'user500') ORDER BY id",
            "users_lower_email_idx",
        ),
        (
            "SELECT id FROM users WHERE lower(email) ^@ 'user500' ORDER BY id",
            "users_lower_email_idx",
        ),
        (
            "SELECT id FROM users WHERE account_id = 2 AND email LIKE 'User500%' ORDER BY id",
            "users_acct_email_idx",
        ),
    ];

    for (sql, want_idx) in indexed_queries {
        let plan = explain(&mut s, sql);
        assert!(
            plan.contains("IndexRangeScan") && plan.contains(want_idx),
            "expected IndexRangeScan using {want_idx} for `{sql}`, got:\n{plan}"
        );
        // Compare against forced SeqScan via COALESCE(pred, false).
        let (head, tail) = sql.split_once(" WHERE ").unwrap();
        let (pred, rest) = tail.split_once(" ORDER BY ").unwrap();
        let seq_sql = format!("{head} WHERE COALESCE(({pred}), false) ORDER BY {rest}");
        assert_eq!(
            rows_text(&mut s, sql),
            rows_text(&mut s, &seq_sql),
            "result mismatch for `{sql}`"
        );
    }

    // ORDER BY id LIMIT 5 with a selective prefix LIKE returns exact rows (and skips PK walk
    // via `max_waste` because the email prefix range is small).
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM users WHERE email LIKE 'User500%' ORDER BY id LIMIT 5"
        ),
        rows_text(
            &mut s,
            "SELECT id FROM users WHERE COALESCE(email LIKE 'User500%', false) ORDER BY id LIMIT 5"
        )
    );

    // ORDER BY email LIMIT pushdown works forward and backward.
    let fwd = explain(
        &mut s,
        "SELECT id FROM users WHERE email LIKE 'User500%' ORDER BY email LIMIT 3",
    );
    assert!(fwd.contains("LIMIT pushdown=3"), "{fwd}");
    let rev = explain(
        &mut s,
        "SELECT id FROM users WHERE email LIKE 'User500%' ORDER BY email DESC LIMIT 3",
    );
    assert!(rev.contains("LIMIT pushdown=3, backward"), "{rev}");
    // Trailing pattern after prefix must still filter rows with ORDER BY + LIMIT.
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM users WHERE email LIKE 'User500%special' ORDER BY email LIMIT 5"
        ),
        vec![vec!["2009".to_string()]]
    );

    // Non-indexable patterns stay SeqScan and return exact results.
    let seq_queries = [
        "SELECT id FROM users WHERE email ILIKE 'User500%' ORDER BY id",
        "SELECT id FROM users WHERE email LIKE '%500%' ORDER BY id",
        "SELECT id FROM users WHERE email LIKE '%' ORDER BY id",
        "SELECT id FROM users WHERE email LIKE '_ser500%' ORDER BY id",
        "SELECT id FROM users WHERE starts_with(email, '') ORDER BY id",
        "SELECT id FROM users WHERE email ^@ '' ORDER BY id",
        "SELECT id FROM users WHERE email NOT LIKE 'User500%' ORDER BY id",
        "SELECT id FROM users WHERE email LIKE ANY(ARRAY['User500%', '2026-01-%']) ORDER BY id",
    ];
    for sql in seq_queries {
        let plan = explain(&mut s, sql);
        assert!(
            plan.contains("SeqScan"),
            "expected SeqScan for `{sql}`, got:\n{plan}"
        );
        let (head, tail) = sql.split_once(" WHERE ").unwrap();
        let (pred, rest) = tail.split_once(" ORDER BY ").unwrap();
        let seq_sql = format!("{head} WHERE COALESCE(({pred}), false) ORDER BY {rest}");
        assert_eq!(
            rows_text(&mut s, sql),
            rows_text(&mut s, &seq_sql),
            "result mismatch for `{sql}`"
        );
    }

    // ANALYZE stats: selective LIKE keeps IndexRangeScan, wide LIKE ('User%') chooses SeqScan.
    s.execute_sql("ANALYZE users").unwrap();
    let selective = explain(&mut s, "SELECT id FROM users WHERE email LIKE 'User500%'");
    assert!(
        selective.contains("IndexRangeScan"),
        "expected IndexRangeScan after ANALYZE, got:\n{selective}"
    );
    let wide = explain(&mut s, "SELECT id FROM users WHERE email LIKE 'User%'");
    assert!(
        wide.contains("SeqScan"),
        "expected SeqScan for wide prefix after ANALYZE, got:\n{wide}"
    );
}

#[test]
fn like_prefix_utf8_boundaries_nulls_params_and_errors() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE utf (id INT PRIMARY KEY, s TEXT);
         CREATE INDEX utf_s_idx ON utf (s);
         INSERT INTO utf VALUES
           (1, NULL),
           (2, ''),
           (3, '\x7F'),
           (4, '\x7Fa'),
           (5, '\u{80}'),
           (6, 'ß'),
           (7, 'ßx'),
           (8, 'à'),
           (9, 'ÿ'),
           (10, 'ÿz'),
           (11, '\u{D7FF}'),
           (12, '\u{D7FF}x'),
           (13, '\u{E000}'),
           (14, '\u{10FFFF}'),
           (15, '\u{10FFFF}x'),
           (16, 'a\u{10FFFF}'),
           (17, 'a\u{10FFFF}x'),
           (18, 'b'),
           (19, '😀'),
           (20, '😀!'),
           (21, '😁');",
    )
    .unwrap();
    // Add filler rows so IndexRangeScan beats SeqScan.
    s.execute_sql("INSERT INTO utf SELECT i, 'fill_' || i FROM generate_series(100, 1500) i;")
        .unwrap();

    for pat in [
        "\x7F%",
        "ß%",
        "ÿ%",
        "\u{D7FF}%",
        "\u{E000}%",
        "\u{10FFFF}%",
        "a\u{10FFFF}%",
        "😀%",
    ] {
        let got = exec_params(
            &mut s,
            "SELECT id FROM utf WHERE s LIKE $1 ORDER BY id",
            &[Value::Text(pat.into())],
        );
        let want = exec_params(
            &mut s,
            "SELECT id FROM utf WHERE COALESCE(s LIKE $1, false) ORDER BY id",
            &[Value::Text(pat.into())],
        );
        assert_eq!(got, want, "pattern {pat:?}");
        assert!(!got.is_empty(), "expected matches for {pat:?}");
        assert!(
            !got.iter().any(|r| r[0] == "1"),
            "NULL row must never match {pat:?}"
        );
    }

    // Parameter patterns: selective -> IndexRangeScan, unescaped `_` turning prefix into wide
    // `'fill'` -> SeqScan, `'%'` -> SeqScan, `'fill_%'` -> SeqScan, NULL -> empty.
    let p_sel = explain_params(
        &mut s,
        "SELECT id FROM utf WHERE s LIKE $1",
        &[Value::Text("fill\\_500%".into())],
    );
    assert!(p_sel.contains("IndexRangeScan"), "{p_sel}");
    let p_wide_underscore = explain_params(
        &mut s,
        "SELECT id FROM utf WHERE s LIKE $1",
        &[Value::Text("fill_500%".into())],
    );
    assert!(p_wide_underscore.contains("SeqScan"), "{p_wide_underscore}");
    let p_all = explain_params(
        &mut s,
        "SELECT id FROM utf WHERE s LIKE $1",
        &[Value::Text("%".into())],
    );
    assert!(p_all.contains("SeqScan"), "{p_all}");
    let p_wide = explain_params(
        &mut s,
        "SELECT id FROM utf WHERE s LIKE $1",
        &[Value::Text("fill\\_%".into())],
    );
    assert!(p_wide.contains("SeqScan"), "{p_wide}");
    assert!(exec_params(&mut s, "SELECT id FROM utf WHERE s LIKE $1", &[Value::Null]).is_empty());
    assert!(
        exec_params(
            &mut s,
            "SELECT id FROM utf WHERE starts_with(s, $1)",
            &[Value::Null]
        )
        .is_empty()
    );
    // Parameterized ESCAPE.
    assert_eq!(
        exec_params(
            &mut s,
            "SELECT id FROM utf WHERE s LIKE $1 ESCAPE $2 ORDER BY id",
            &[Value::Text("fill!_500%".into()), Value::Text("!".into())],
        ),
        vec![vec!["500".to_string()]]
    );

    // Invalid patterns (trailing escape, invalid escape string) must not fail on empty table
    // and must raise the exact PostgreSQL SQLSTATE when evaluated on a matching row.
    s.execute_sql(
        "CREATE TABLE empty_t (id INT PRIMARY KEY, s TEXT); CREATE INDEX ON empty_t (s);",
    )
    .unwrap();
    assert!(rows_text(&mut s, "SELECT id FROM empty_t WHERE s LIKE 'abc\\'").is_empty());
    assert!(
        rows_text(
            &mut s,
            "SELECT id FROM empty_t WHERE s LIKE 'abc%' ESCAPE '!!'"
        )
        .is_empty()
    );
    let err1 = s
        .execute_sql("SELECT id FROM utf WHERE s LIKE 'fill_50\\'")
        .unwrap_err();
    assert_eq!(err1.sqlstate(), "22025");
    let err2 = s
        .execute_sql("SELECT id FROM utf WHERE s LIKE 'fill_500%' ESCAPE '!!'")
        .unwrap_err();
    assert_eq!(err2.sqlstate(), "22019");
}

#[test]
fn like_prefix_types_partial_composite_tx_and_rls() {
    let mut s = session();
    // 1. varchar, char(n), citext, COLLATE, text PK, composite expression index, partial index.
    s.execute_sql(
        "CREATE TYPE level AS ENUM ('z_low', 'a_high', 'm_mid');
         CREATE TABLE typed (
             code TEXT PRIMARY KEY,
             v VARCHAR(40),
             c CHAR(10),
             ci CITEXT,
             lvl level,
             active BOOLEAN,
             tenant_id INT
         );
         CREATE INDEX typed_v_idx ON typed (v);
         CREATE INDEX typed_c_idx ON typed (c);
         CREATE INDEX typed_ci_idx ON typed (ci);
         CREATE INDEX typed_lvl_idx ON typed (lvl);
         CREATE INDEX typed_active_v ON typed (v) WHERE active;
         CREATE INDEX typed_tenant_lower ON typed (tenant_id, lower(v));
         CREATE INDEX typed_partial_lower ON typed (lower(v)) WHERE active;
         INSERT INTO typed
         SELECT 'K' || i, 'Val' || i, 'C' || (i % 100), 'Ci' || i,
                CASE i % 3 WHEN 0 THEN 'z_low'::level WHEN 1 THEN 'a_high'::level ELSE 'm_mid'::level END,
                (i % 2 = 0),
                i % 5
         FROM generate_series(1, 1500) i;",
    )
    .unwrap();

    // Text PK prefix range.
    let pk_plan = explain(&mut s, "SELECT code FROM typed WHERE code LIKE 'K500%'");
    assert!(
        pk_plan.contains("IndexRangeScan") && pk_plan.contains("PRIMARY KEY"),
        "{pk_plan}"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE code LIKE 'K500%' ORDER BY code"
        ),
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE COALESCE(code LIKE 'K500%', false) ORDER BY code"
        )
    );

    // varchar, char(n), citext, COLLATE.
    for sql in [
        "SELECT code FROM typed WHERE v LIKE 'Val500%' ORDER BY code",
        "SELECT code FROM typed WHERE v COLLATE \"C\" LIKE 'Val500%' ORDER BY code",
        "SELECT code FROM typed WHERE c LIKE 'C50%' ORDER BY code",
        "SELECT code FROM typed WHERE ci LIKE 'Ci500%' ORDER BY code",
    ] {
        let (head, tail) = sql.split_once(" WHERE ").unwrap();
        let (pred, rest) = tail.split_once(" ORDER BY ").unwrap();
        let seq_sql = format!("{head} WHERE COALESCE(({pred}), false) ORDER BY {rest}");
        assert_eq!(rows_text(&mut s, sql), rows_text(&mut s, &seq_sql), "{sql}");
    }

    // Enum column keeps enum declaration order (z_low < a_high < m_mid).
    let enum_ord = rows_text(&mut s, "SELECT DISTINCT lvl FROM typed ORDER BY lvl");
    assert_eq!(
        enum_ord,
        vec![
            vec!["z_low".to_string()],
            vec!["a_high".to_string()],
            vec!["m_mid".to_string()],
        ]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE lvl > 'z_low'::level AND v LIKE 'Val50%' ORDER BY code"
        ),
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE COALESCE(lvl > 'z_low'::level AND v LIKE 'Val50%', false) ORDER BY code"
        )
    );

    // Composite expression index after equality + partial indexes.
    let comp_expr_plan = explain(
        &mut s,
        "SELECT code FROM typed WHERE tenant_id = 2 AND lower(v) LIKE 'val50%'",
    );
    assert!(
        comp_expr_plan.contains("IndexRangeScan") && comp_expr_plan.contains("typed_tenant_lower"),
        "{comp_expr_plan}"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE tenant_id = 2 AND lower(v) LIKE 'val50%' ORDER BY code"
        ),
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE COALESCE(tenant_id = 2 AND lower(v) LIKE 'val50%', false) ORDER BY code"
        )
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE active AND v LIKE 'Val50%' ORDER BY code"
        ),
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE COALESCE(active AND v LIKE 'Val50%', false) ORDER BY code"
        )
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE active AND lower(v) LIKE 'val50%' ORDER BY code"
        ),
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE COALESCE(active AND lower(v) LIKE 'val50%', false) ORDER BY code"
        )
    );

    // Same-transaction uncommitted INSERT / UPDATE / DELETE.
    s.execute_sql("BEGIN").unwrap();
    s.execute_sql(
        "INSERT INTO typed VALUES ('K9999', 'Val500_tx', 'C50', 'Ci500', 'z_low', true, 2);
         UPDATE typed SET v = 'Other' WHERE code = 'K500';
         DELETE FROM typed WHERE code = 'K50';",
    )
    .unwrap();
    let tx_plain = rows_text(
        &mut s,
        "SELECT code FROM typed WHERE v LIKE 'Val500%' ORDER BY code",
    );
    assert_eq!(tx_plain, vec![vec!["K9999".to_string()]]);
    let tx_expr = rows_text(
        &mut s,
        "SELECT code FROM typed WHERE lower(v) LIKE 'val500%' ORDER BY code",
    );
    assert_eq!(tx_expr, vec![vec!["K9999".to_string()]]);
    s.execute_sql("ROLLBACK").unwrap();
    // After ROLLBACK, K500 is back.
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT code FROM typed WHERE v LIKE 'Val500%' ORDER BY code"
        ),
        vec![vec!["K500".to_string()]]
    );

    // RLS: policy order must be preserved (valid LIKE filters within policy; invalid LIKE stays
    // behind RLS barrier so hidden rows cannot trigger 22025).
    s.execute_sql(
        "CREATE TABLE secrets (id INT PRIMARY KEY, tenant INT, email TEXT);
         CREATE INDEX secrets_email_idx ON secrets (email);
         INSERT INTO secrets SELECT i, CASE WHEN i = 500 THEN 2 ELSE 1 END, 'User' || i FROM generate_series(1, 1000) i;
         ALTER TABLE secrets ENABLE ROW LEVEL SECURITY;
         ALTER TABLE secrets FORCE ROW LEVEL SECURITY;
         CREATE POLICY tenant_iso ON secrets USING (tenant = current_setting('app.tenant')::int);",
    )
    .unwrap();
    let before_commit = rows_text(&mut s, "SELECT kvist_current_commit()")[0][0].clone();
    s.execute_sql("SET app.tenant = '1'").unwrap();
    // Tenant 1 must NOT see row 500 (belongs to tenant 2).
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM secrets WHERE email LIKE 'User500%' ORDER BY id"
        ),
        Vec::<Vec<String>>::new()
    );
    // Invalid trailing escape on 'User500\' must stay behind RLS barrier: tenant 1 has no
    // 'User500*' row, so tenant 2's row must NOT trigger 22025.
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM secrets WHERE email LIKE 'User500\\'"
        ),
        Vec::<Vec<String>>::new()
    );
    // RLS with `SET kvist.as_of_commit`: today's RLS policy still applies.
    s.execute_sql(&format!("SET kvist.as_of_commit = '{before_commit}'"))
        .unwrap();
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM secrets WHERE email LIKE 'User500%' ORDER BY id"
        ),
        Vec::<Vec<String>>::new()
    );
    s.execute_sql("RESET kvist.as_of_commit").unwrap();
}

#[test]
fn prepared_statement_and_plpgsql_rebind_prefix_patterns() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE items (id INT PRIMARY KEY, email TEXT);
         CREATE INDEX items_email_idx ON items (email);
         INSERT INTO items VALUES
           (1, 'abc_one'),
           (2, 'abc_two'),
           (3, 'xyz_one'),
           (4, 'ba_match'),
           (5, 'za_match'),
           (6, 'other'),
           (7, NULL);
         INSERT INTO items
           SELECT 100 + i, 'fill_' || lpad(i::text, 4, '0')
           FROM generate_series(1, 500) i;
         ANALYZE items;",
    )
    .unwrap();

    // 1. One parsed parameterized statement re-executed with different `$1` patterns in turn.
    let stmt =
        kvist_sql::parse_one("SELECT id FROM items WHERE email LIKE $1 ORDER BY id").unwrap();
    let run_stmt = |s: &mut Session, pat: Value| -> Vec<String> {
        let res = s.execute_stmt(&stmt, &[pat]).unwrap();
        res.rows.into_iter().map(|r| r[0].to_pg_text()).collect()
    };
    let expected_all: Vec<String> = [1, 2, 3, 4, 5, 6]
        .into_iter()
        .chain(101..=600)
        .map(|i| i.to_string())
        .collect();
    assert_eq!(run_stmt(&mut s, Value::Text("abc%".into())), vec!["1", "2"]);
    assert_eq!(run_stmt(&mut s, Value::Text("xyz%".into())), vec!["3"]);
    assert_eq!(run_stmt(&mut s, Value::Null), Vec::<String>::new());
    assert_eq!(run_stmt(&mut s, Value::Text("%".into())), expected_all);
    assert_eq!(run_stmt(&mut s, Value::Text("_a%".into())), vec!["4", "5"]);
    assert_eq!(run_stmt(&mut s, Value::Text("abc%".into())), vec!["1", "2"]);

    // 2. PL/pgSQL function called repeatedly with different pattern arguments.
    s.execute_sql(
        "CREATE FUNCTION find_like(pat TEXT) RETURNS TABLE(id INT) LANGUAGE plpgsql AS $$
         BEGIN
             RETURN QUERY SELECT items.id FROM items WHERE items.email LIKE pat ORDER BY items.id;
         END;
         $$;",
    )
    .unwrap();
    let run_fn = |s: &mut Session, sql: &str| -> Vec<String> {
        rows_text(s, sql)
            .into_iter()
            .map(|mut r| r.remove(0))
            .collect()
    };
    assert_eq!(
        run_fn(&mut s, "SELECT id FROM find_like('abc%')"),
        vec!["1", "2"]
    );
    assert_eq!(
        run_fn(&mut s, "SELECT id FROM find_like('xyz%')"),
        vec!["3"]
    );
    assert_eq!(
        run_fn(&mut s, "SELECT id FROM find_like(NULL)"),
        Vec::<String>::new()
    );
    assert_eq!(
        run_fn(&mut s, "SELECT id FROM find_like('%')"),
        expected_all
    );
    assert_eq!(
        run_fn(&mut s, "SELECT id FROM find_like('_a%')"),
        vec!["4", "5"]
    );
    assert_eq!(
        run_fn(&mut s, "SELECT id FROM find_like('abc%')"),
        vec!["1", "2"]
    );

    // 3. Small indexed table boundary: <= 128 rows stays on SeqScan, 129 rows uses IndexRangeScan
    // (both analyzed via cached stats and unanalyzed via live size).
    s.execute_sql(
        "CREATE TABLE tiny (id INT PRIMARY KEY, email TEXT);
         CREATE INDEX tiny_email_idx ON tiny (email);
         INSERT INTO tiny SELECT i, 'Row' || lpad(i::text, 4, '0') FROM generate_series(1, 128) i;",
    )
    .unwrap();
    let tiny_unanal = explain(&mut s, "SELECT id FROM tiny WHERE email LIKE 'Row0025%'");
    assert!(
        tiny_unanal.contains("SeqScan") && !tiny_unanal.contains("tiny_email_idx"),
        "unanalyzed 128-row table must stay on SeqScan:\n{tiny_unanal}"
    );
    s.execute_sql("ANALYZE tiny").unwrap();
    let tiny_anal = explain(&mut s, "SELECT id FROM tiny WHERE email LIKE 'Row0025%'");
    assert!(
        tiny_anal.contains("SeqScan") && !tiny_anal.contains("tiny_email_idx"),
        "analyzed 128-row table must stay on SeqScan:\n{tiny_anal}"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id FROM tiny WHERE email LIKE 'Row0025%'"),
        vec![vec!["25".to_string()]]
    );
    // Crossing to 129 rows switches to IndexRangeScan.
    s.execute_sql("INSERT INTO tiny VALUES (129, 'Row0129'); ANALYZE tiny;")
        .unwrap();
    let grown_anal = explain(&mut s, "SELECT id FROM tiny WHERE email LIKE 'Row0025%'");
    assert!(
        grown_anal.contains("tiny_email_idx"),
        "analyzed 129-row table must use IndexRangeScan:\n{grown_anal}"
    );
    s.execute_sql(
        "CREATE TABLE tiny_raw (id INT PRIMARY KEY, email TEXT);
         CREATE INDEX tiny_raw_email_idx ON tiny_raw (email);
         INSERT INTO tiny_raw SELECT i, 'Row' || lpad(i::text, 4, '0') FROM generate_series(1, 250) i;",
    )
    .unwrap();
    let grown_unanal = explain(
        &mut s,
        "SELECT id FROM tiny_raw WHERE email LIKE 'Row0025%'",
    );
    assert!(
        grown_unanal.contains("tiny_raw_email_idx"),
        "unanalyzed 250-row table must use IndexRangeScan:\n{grown_unanal}"
    );

    // 4. Composite expression index EXPLAIN shows leading column / expression name (not blank).
    s.execute_sql(
        "CREATE TABLE comp_exp (id INT PRIMARY KEY, account_id INT, grp TEXT, email TEXT);
         CREATE INDEX comp_exp_acct_idx ON comp_exp (account_id, lower(email));
         CREATE INDEX comp_exp_two_expr_idx ON comp_exp (lower(grp), lower(email));
         INSERT INTO comp_exp
           SELECT i, i % 10, 'G' || (i % 5), 'User' || lpad(i::text, 4, '0')
           FROM generate_series(1, 500) i;
         ANALYZE comp_exp;",
    )
    .unwrap();
    let comp_plan = explain(
        &mut s,
        "SELECT id FROM comp_exp WHERE account_id = 3 AND lower(email) LIKE 'user01%'",
    );
    assert!(
        comp_plan.contains("with one value of account_id"),
        "expected column name in EXPLAIN, got:\n{comp_plan}"
    );
    let two_expr_plan = explain(
        &mut s,
        "SELECT id FROM comp_exp WHERE lower(grp) = 'g2' AND lower(email) LIKE 'user01%'",
    );
    assert!(
        two_expr_plan.contains("with one value of lower(grp)"),
        "expected expression SQL in EXPLAIN, got:\n{two_expr_plan}"
    );

    // 5. `^@ ANY(...)` / `SOME(...)` / `ALL(...)` / `OPERATOR(^@) ANY(...)`.
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM items WHERE email ^@ ANY(ARRAY['abc', 'xyz']) ORDER BY id"
        ),
        vec![
            vec!["1".to_string()],
            vec!["2".to_string()],
            vec!["3".to_string()],
        ]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM items WHERE email ^@ SOME(ARRAY['xyz', NULL]) ORDER BY id"
        ),
        vec![vec!["3".to_string()]]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM items WHERE email ^@ ALL(ARRAY['a', 'ab', 'abc']) ORDER BY id"
        ),
        vec![vec!["1".to_string()], vec!["2".to_string()]]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM items WHERE email ^@ ANY(SELECT p FROM (VALUES ('abc'), ('xyz')) AS v(p)) ORDER BY id"
        ),
        vec![
            vec!["1".to_string()],
            vec!["2".to_string()],
            vec!["3".to_string()],
        ]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM items WHERE email OPERATOR(^@) ANY(ARRAY['abc']) ORDER BY id"
        ),
        vec![vec!["1".to_string()], vec!["2".to_string()]]
    );

    // 6. `NeedsOffload` fault injection across prefix paths: propagates unchanged and retries cleanly.
    for sql in [
        "SELECT id FROM items WHERE email LIKE 'abc%' ORDER BY id",
        "SELECT id FROM items WHERE starts_with(email, 'abc') ORDER BY email LIMIT 2",
        "SELECT id FROM comp_exp WHERE account_id = 3 AND lower(email) LIKE 'user01%' ORDER BY id",
    ] {
        let expected = rows_text(&mut s, sql);
        let stmt = kvist_sql::parse_one(sql).unwrap();
        let mut saw_offload = false;
        for every in 1..=12 {
            let _fault = kvist_store::enter_thread_inline_fault_inject(every);
            let _guard = kvist_store::enter_inline_guard();
            let res = s.execute_stmt(&stmt, &[]);
            drop(_guard);
            drop(_fault);
            if res
                .as_ref()
                .is_err_and(kvist_sql::SqlError::is_needs_offload)
            {
                saw_offload = true;
            } else {
                res.unwrap_or_else(|e| panic!("unexpected error on {sql} (every={every}): {e}"));
            }
        }
        assert!(saw_offload, "expected NeedsOffload during {sql}");
        assert_eq!(
            rows_text(&mut s, sql),
            expected,
            "clean retry after offload failed for {sql}"
        );
    }
}
