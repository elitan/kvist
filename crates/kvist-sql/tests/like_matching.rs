//! End-to-end SQL tests for compiled and uncompiled `LIKE` / `ILIKE` / `NOT LIKE` / `NOT ILIKE`.

use std::sync::Arc;

use kvist_sql::{Session, Value, parse_one};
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

fn q(s: &mut Session, sql: &str) -> String {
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
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join(";")
}

fn err_code(s: &mut Session, sql: &str) -> String {
    s.execute_sql(sql)
        .expect_err(&format!("expected error for {sql}"))
        .sqlstate()
        .to_string()
}

#[test]
fn like_nulls_empty_types_and_escape() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, pat TEXT, n INT, flag BOOL, d DATE);
         INSERT INTO t VALUES
           (1, '', '', 10, true, '2026-01-02'),
           (2, 'alpha', 'a%a', 202, false, '2026-12-31'),
           (3, 'a%b_c', 'a!%b!_c', 303, true, '2025-05-05'),
           (4, NULL, '%', NULL, NULL, NULL),
           (5, 'beta', NULL, 505, false, '2026-03-04'),
           (6, 'Äpfel', '%ä%', 606, true, '2026-04-05'),
           (7, 'İstanbul', 'i_%', 707, false, '2026-06-07'),
           (8, 'ΟΔΟΣ', '%ς', 808, true, '2026-08-09'),
           (9, 'a😀b', 'a_b', 909, false, '2026-09-10')",
    )
    .unwrap();

    // NULL on either side yields NULL (filtered out in WHERE, NULL in projection).
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE name LIKE '%' ORDER BY id"),
        "1;2;3;5;6;7;8;9"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE name NOT LIKE 'zzz' ORDER BY id"
        ),
        "1;2;3;5;6;7;8;9"
    );
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name LIKE NULL"), "");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name NOT LIKE NULL"), "");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name ILIKE NULL"), "");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name NOT ILIKE NULL"), "");
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE name LIKE '%' ESCAPE NULL"),
        ""
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT name LIKE NULL, name NOT LIKE NULL FROM t WHERE id = 2"
        ),
        "NULL|NULL"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT name LIKE '%', name NOT LIKE '%' FROM t WHERE id = 4"
        ),
        "NULL|NULL"
    );

    // Empty text and empty pattern.
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE name LIKE '' ORDER BY id"),
        "1"
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE name ILIKE '' ORDER BY id"),
        "1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE name NOT LIKE '' ORDER BY id"
        ),
        "2;3;5;6;7;8;9"
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE name LIKE '%%' ORDER BY id"),
        "1;2;3;5;6;7;8;9"
    );

    // Non-text columns coerced via text representation.
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE n::text LIKE '%0%' ORDER BY id"
        ),
        "1;2;3;5;6;7;8;9"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE d::text LIKE '2026-%' ORDER BY id"
        ),
        "1;2;5;6;7;8;9"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE flag::text LIKE 't%' ORDER BY id"
        ),
        "1;3;6;8"
    );
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE id::text LIKE '2'"), "2");

    // ESCAPE (constant, empty escape, invalid multi-char escape).
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE name LIKE 'a!%b!_c' ESCAPE '!'"
        ),
        "3"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE name NOT LIKE 'a!%b!_c' ESCAPE '!' ORDER BY id"
        ),
        "1;2;5;6;7;8;9"
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE name LIKE 'a\\%b\\_c'"),
        "3"
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE name LIKE 'alpha' ESCAPE ''"),
        "2"
    );
    assert_eq!(
        err_code(&mut s, "SELECT id FROM t WHERE name LIKE 'a' ESCAPE 'ab'"),
        "22019"
    );

    // Unicode ILIKE & LIKE (umlaut, İ, final sigma, emoji).
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name ILIKE '%ä%'"), "6");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name ILIKE 'i_%'"), "7");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name ILIKE '%ς'"), "8");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name LIKE 'a_b'"), "9");
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name LIKE 'a__b'"), "");

    // Pattern from another column (changes per row, includes NULL and Unicode).
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE name LIKE pat ORDER BY id"),
        "1;2;9"
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE name ILIKE pat ORDER BY id"),
        "1;2;6;7;8;9"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE name NOT LIKE pat ORDER BY id"
        ),
        "3;6;7;8"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE name LIKE pat ESCAPE '!' ORDER BY id"
        ),
        "1;2;3;9"
    );
}

fn q_params(s: &mut Session, stmt: &kvist_sql::ast::Statement, params: &[Value]) -> String {
    let res = s
        .execute_stmt(stmt, params)
        .unwrap_or_else(|e| panic!("{stmt:?}: {e}"));
    res.rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|v| match v {
                    Value::Null => "NULL".into(),
                    v => v.to_pg_text(),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join(";")
}

fn err_code_params(s: &mut Session, stmt: &kvist_sql::ast::Statement, params: &[Value]) -> String {
    s.execute_stmt(stmt, params)
        .expect_err("expected error")
        .sqlstate()
        .to_string()
}

#[test]
fn prepared_statements_change_pattern_between_runs() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT);
         INSERT INTO t VALUES (1, 'alpha'), (2, 'Beta'), (3, 'gamma%x'), (4, NULL)",
    )
    .unwrap();

    // Reuse the same parsed Statement with changing `$1` parameters (extended query / prepared).
    let stmt = parse_one("SELECT id FROM t WHERE name LIKE $1 ORDER BY id").unwrap();
    let txt = |v: &str| Value::Text(v.into());
    assert_eq!(q_params(&mut s, &stmt, &[txt("a%")]), "1");
    assert_eq!(q_params(&mut s, &stmt, &[txt("%et%")]), "2");
    assert_eq!(q_params(&mut s, &stmt, &[txt("%a")]), "1;2");
    assert_eq!(q_params(&mut s, &stmt, &[txt("Beta")]), "2");
    assert_eq!(q_params(&mut s, &stmt, &[Value::Null]), "");
    assert_eq!(q_params(&mut s, &stmt, &[txt("gamma\\%x")]), "3");
    assert_eq!(q_params(&mut s, &stmt, &[txt("nope\\")]), "");
    assert_eq!(err_code_params(&mut s, &stmt, &[txt("a\\")]), "22025");

    let stmt_ilike = parse_one("SELECT count(*) FROM t WHERE name ILIKE $1").unwrap();
    assert_eq!(q_params(&mut s, &stmt_ilike, &[txt("BETA")]), "1");
    assert_eq!(q_params(&mut s, &stmt_ilike, &[txt("%A%")]), "3");
    assert_eq!(q_params(&mut s, &stmt_ilike, &[Value::Null]), "0");

    let stmt_esc = parse_one("SELECT id FROM t WHERE name LIKE $1 ESCAPE $2 ORDER BY id").unwrap();
    assert_eq!(
        q_params(&mut s, &stmt_esc, &[txt("gamma!%x"), txt("!")]),
        "3"
    );
    assert_eq!(
        q_params(&mut s, &stmt_esc, &[txt("gamma#%x"), txt("#")]),
        "3"
    );
    assert_eq!(
        q_params(&mut s, &stmt_esc, &[txt("gamma!%x"), Value::Null]),
        ""
    );
    assert_eq!(
        err_code_params(&mut s, &stmt_esc, &[txt("a"), txt("!!")]),
        "22019"
    );
}

#[test]
fn trailing_escape_error_22025_preserved_across_threads_and_joins() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT, pat TEXT);
         INSERT INTO t SELECT i, 'row_' || i, CASE WHEN i = 2500 THEN 'row_250\\' ELSE '%99999%' END
         FROM generate_series(1, 3000) i",
    )
    .unwrap();

    // No row reaches the trailing `\`: must succeed with 0 rows on both SELECT * and count(*).
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE name LIKE 'zzz\\'"), "");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE name LIKE 'zzz\\'"),
        "0"
    );
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE name ILIKE 'ZZZ\\'"),
        "0"
    );

    // Prefix matches exact full text of row 1 ('row_1'), leaving 0 chars at trailing `\`: no error!
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE name LIKE 'row_1\\' AND id = 1"
        ),
        ""
    );
    // Row 10 ('row_10') has a char left when reaching trailing `\`: must raise 22025!
    assert_eq!(
        err_code(&mut s, "SELECT id FROM t WHERE name LIKE 'row_1\\'"),
        "22025"
    );
    assert_eq!(
        err_code(&mut s, "SELECT count(*) FROM t WHERE name LIKE 'row_1\\'"),
        "22025"
    );
    assert_eq!(
        err_code(&mut s, "SELECT count(*) FROM t WHERE name ILIKE 'ROW_1\\'"),
        "22025"
    );

    // Column pattern with trailing `\` on row 2500 ('row_2500' vs 'row_250\'):
    // row 2500 has char '0' left -> 22025.
    assert_eq!(
        err_code(&mut s, "SELECT id FROM t WHERE name LIKE pat"),
        "22025"
    );
    assert_eq!(
        err_code(&mut s, "SELECT count(*) FROM t WHERE name LIKE pat"),
        "22025"
    );

    // When another predicate excludes row 2500, no error.
    assert_eq!(
        q(&mut s, "SELECT id FROM t WHERE id < 100 AND name LIKE pat"),
        ""
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM t WHERE id < 100 AND name LIKE pat"
        ),
        "0"
    );

    // In a join where the failing row of `t` does not match `a`, the query must still succeed.
    s.execute_sql("CREATE TABLE a (id INT PRIMARY KEY); INSERT INTO a VALUES (1), (2)")
        .unwrap();
    assert_eq!(
        q(
            &mut s,
            "SELECT a.id FROM a JOIN t ON t.id = a.id WHERE t.name LIKE 'row_10\\'"
        ),
        ""
    );
}

#[test]
fn trigram_index_and_explain_unchanged_for_select_and_count() {
    let mut s = session();
    s.execute_sql(
        "CREATE EXTENSION pg_trgm;
         CREATE TABLE t (id INT PRIMARY KEY, name TEXT);
         INSERT INTO t SELECT i, 'item_' || i || '_branch' FROM generate_series(1, 500) i;
         CREATE INDEX t_trgm ON t USING gin (name gin_trgm_ops)",
    )
    .unwrap();

    for sql in [
        "SELECT * FROM t WHERE name LIKE '%branch%'",
        "SELECT count(*) FROM t WHERE name LIKE '%branch%'",
        "SELECT count(*) FROM t WHERE name ILIKE '%BRANCH%'",
        "SELECT * FROM t WHERE name LIKE 'item_12%'",
        "SELECT count(*) FROM t WHERE name LIKE 'item_12%'",
    ] {
        let plan = q(&mut s, &format!("EXPLAIN {sql}"));
        assert!(
            plan.contains("GinTrigramScan"),
            "expected GinTrigramScan for {sql}, got: {plan}"
        );
    }
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE name LIKE '%branch%'"),
        "500"
    );
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE name LIKE 'item_12%'"),
        "11"
    );
}

#[test]
fn parallel_scan_like_and_ilike_match_across_query_forms() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE t (id INT PRIMARY KEY, grp INT, name TEXT);
         INSERT INTO t SELECT i, i % 5,
           CASE WHEN i % 100 = 0 THEN 'Äpfel_' || i
                WHEN i % 70 = 0 THEN 'İstanbul_' || i
                WHEN i % 50 = 0 THEN NULL
                ELSE 'user_' || i || '_name'
           END
         FROM generate_series(1, 3000) i",
    )
    .unwrap();

    for cond in [
        "name LIKE 'user_12%'",
        "name LIKE '%_name'",
        "name LIKE '%99%'",
        "name LIKE '%user%9%name%'",
        "name LIKE 'user_1_9_name'",
        "name ILIKE '%USER_12%'",
        "name ILIKE '%äpfel%'",
        "name ILIKE 'i_%'",
        "name NOT LIKE '%_name'",
        "name NOT ILIKE '%USER%'",
        "name LIKE 'user!_12%' ESCAPE '!'",
    ] {
        let count_star = q(&mut s, &format!("SELECT count(*) FROM t WHERE {cond}"));
        let rows_len = s
            .execute_sql(&format!("SELECT id FROM t WHERE {cond}"))
            .unwrap()
            .pop()
            .unwrap()
            .rows
            .len()
            .to_string();
        assert_eq!(
            count_star, rows_len,
            "count(*) vs SELECT id mismatch for {cond}"
        );

        // Use `substr(name, 1)` to force the general interpreter while preserving NULL.
        let uncompiled = cond.replacen("name", "substr(name, 1)", 1);
        let want = q(
            &mut s,
            &format!("SELECT count(*) FROM t WHERE {uncompiled}"),
        );
        assert_eq!(
            count_star, want,
            "compiled vs interpreted mismatch for {cond}"
        );
    }
}

#[test]
fn compile_expr_compiles_like_except_trailing_escape() {
    use kvist_sql::ast::{Query, SetExpr, Statement};
    use kvist_sql::compiled::{CompiledExpr, compile_expr};

    let cols = vec![(None, "name".to_string()), (None, "pat".to_string())];
    let where_of = |sql: &str| {
        let Statement::Query(Query {
            body: SetExpr::Select(sel),
            ..
        }) = parse_one(sql).unwrap()
        else {
            unreachable!()
        };
        sel.where_clause.unwrap()
    };

    assert!(matches!(
        compile_expr(
            &where_of("SELECT 1 FROM t WHERE name LIKE '%abc%'"),
            &cols,
            &[]
        ),
        Some(CompiledExpr::Like {
            pattern: Some(_),
            negated: false,
            ..
        })
    ));
    assert!(matches!(
        compile_expr(
            &where_of("SELECT 1 FROM t WHERE name NOT ILIKE 'a%'"),
            &cols,
            &[]
        ),
        Some(CompiledExpr::Like {
            pattern: Some(_),
            negated: true,
            ..
        })
    ));
    assert!(matches!(
        compile_expr(&where_of("SELECT 1 FROM t WHERE name !~~ 'a%'"), &cols, &[]),
        Some(CompiledExpr::Like {
            pattern: Some(_),
            negated: true,
            ..
        })
    ));
    assert!(matches!(
        compile_expr(
            &where_of("SELECT 1 FROM t WHERE name NOT LIKE pat"),
            &cols,
            &[]
        ),
        Some(CompiledExpr::LikeDynamic { negated: true, .. })
    ));
    assert!(matches!(
        compile_expr(
            &where_of("SELECT 1 FROM t WHERE name LIKE 'a!%b' ESCAPE '!'"),
            &cols,
            &[],
        ),
        Some(CompiledExpr::Like {
            pattern: Some(_),
            negated: false,
            ..
        })
    ));
    assert!(matches!(
        compile_expr(
            &where_of("SELECT 1 FROM t WHERE name LIKE NULL"),
            &cols,
            &[]
        ),
        Some(CompiledExpr::Like { pattern: None, .. })
    ));
    assert!(matches!(
        compile_expr(
            &where_of("SELECT 1 FROM t WHERE name LIKE $1"),
            &cols,
            &[Value::Text("%foo%".into())],
        ),
        Some(CompiledExpr::Like {
            pattern: Some(_),
            ..
        })
    ));
    assert!(matches!(
        compile_expr(&where_of("SELECT 1 FROM t WHERE name LIKE pat"), &cols, &[]),
        Some(CompiledExpr::LikeDynamic { .. })
    ));
    // Trailing unescaped `\` falls back to the interpreter so 22025 stays exact everywhere.
    assert!(
        compile_expr(
            &where_of("SELECT 1 FROM t WHERE name LIKE 'abc\\'"),
            &cols,
            &[]
        )
        .is_none()
    );
    assert!(
        compile_expr(
            &where_of("SELECT 1 FROM t WHERE name LIKE 'abc!' ESCAPE '!'"),
            &cols,
            &[],
        )
        .is_none()
    );
}
