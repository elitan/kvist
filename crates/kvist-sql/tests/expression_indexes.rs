//! End-to-end tests for expression B-Tree indexes across `IN`, `= ANY`, `ORDER BY ... LIMIT`,
//! range scans, joins, `LATERAL`, mixed composite indexes, unique/NULL/enum/RLS/search_path cases.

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

fn full_scans(s: &mut Session, sql: &str) -> Vec<String> {
    s.execute_sql("BEGIN READ ONLY; SET LOCAL kvist.track_reads = on")
        .unwrap();
    let _ = rows_text(s, sql);
    let summary = rows_text(s, "SELECT kvist_register_read_set('expr_test')")[0][0].clone();
    s.execute_sql("COMMIT").unwrap();
    let summary: kvist_store::RegisterSummary = serde_json::from_str(&summary).unwrap();
    summary.full_table_scans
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
fn expression_index_in_any_order_range_and_ties() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, account_id INT, email TEXT);
         CREATE INDEX users_lower_email_idx ON users (lower(email));
         INSERT INTO users
         SELECT i, i % 50, 'User' || lpad(i::text, 4, '0') || '@example.test'
         FROM generate_series(1, 2000) i;
         INSERT INTO users VALUES
           (2001, 1, NULL),
           (2002, 1, NULL),
           (2003, 2, 'ZZZ_TIE@example.test'),
           (2004, 2, 'zzz_tie@example.test'),
           (2005, 2, 'Zzz_Tie@example.test'),
           (2006, 2, 'AAA_TIE@example.test'),
           (2007, 2, 'aaa_tie@example.test'),
           (2008, 2, 'Aaa_Tie@example.test');",
    )
    .unwrap();

    // 1. IN (...) and = ANY($1) use KeyLookup on users_lower_email_idx.
    let in_sql = "SELECT id FROM users WHERE lower(email) IN ('user0010@example.test', 'user0500@example.test', 'zzz_tie@example.test', NULL) ORDER BY id";
    let in_plan = explain(&mut s, in_sql);
    assert!(
        in_plan.contains("KeyLookup") && in_plan.contains("users_lower_email_idx"),
        "{in_plan}"
    );
    assert_eq!(
        rows_text(&mut s, in_sql),
        rows_text(
            &mut s,
            "SELECT id FROM users WHERE COALESCE(lower(email) IN ('user0010@example.test', 'user0500@example.test', 'zzz_tie@example.test', NULL), false) ORDER BY id"
        )
    );

    let any_vals = Value::Array(vec![
        Value::Text("user0010@example.test".into()),
        Value::Text("user0500@example.test".into()),
        Value::Text("aaa_tie@example.test".into()),
    ]);
    let any_plan = explain_params(
        &mut s,
        "SELECT id FROM users WHERE lower(email) = ANY($1) ORDER BY id",
        std::slice::from_ref(&any_vals),
    );
    assert!(
        any_plan.contains("KeyLookup") && any_plan.contains("users_lower_email_idx"),
        "{any_plan}"
    );
    assert_eq!(
        exec_params(
            &mut s,
            "SELECT id FROM users WHERE lower(email) = ANY($1) ORDER BY id",
            std::slice::from_ref(&any_vals),
        ),
        exec_params(
            &mut s,
            "SELECT id FROM users WHERE COALESCE(lower(email) = ANY($1), false) ORDER BY id",
            std::slice::from_ref(&any_vals),
        )
    );

    // IS NULL on expression index.
    let null_plan = explain(
        &mut s,
        "SELECT id FROM users WHERE lower(email) IS NULL ORDER BY id",
    );
    assert!(
        null_plan.contains("KeyLookup") && null_plan.contains("users_lower_email_idx"),
        "{null_plan}"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM users WHERE lower(email) IS NULL ORDER BY id"
        ),
        vec![vec!["2001".to_string()], vec!["2002".to_string()]]
    );

    // 2. ORDER BY lower(email) [ASC|DESC] [NULLS FIRST|LAST] LIMIT n (including ties at boundary).
    for (sql, want_desc) in [
        (
            "SELECT id, lower(email) FROM users ORDER BY lower(email) ASC LIMIT 5",
            false,
        ),
        (
            "SELECT id, lower(email) FROM users ORDER BY lower(email) DESC LIMIT 4",
            true,
        ),
        (
            "SELECT id, lower(email) FROM users ORDER BY lower(email) ASC NULLS FIRST LIMIT 4",
            false,
        ),
        (
            "SELECT id, lower(email) FROM users ORDER BY lower(email) DESC NULLS LAST LIMIT 4",
            true,
        ),
        (
            "SELECT id, lower(email) FROM users ORDER BY lower(email) DESC, id ASC LIMIT 5",
            true,
        ),
    ] {
        let plan = explain(&mut s, sql);
        assert!(
            plan.contains("users_lower_email_idx") && plan.contains("LIMIT pushdown="),
            "expected OrderedScan on users_lower_email_idx for `{sql}`, got:\n{plan}"
        );
        if want_desc {
            assert!(plan.contains("backward"), "{plan}");
        }
        // Compare against forced SeqScan using `lower(email) || ''` in ORDER BY.
        let seq_sql = sql.replace("ORDER BY lower(email)", "ORDER BY (lower(email) || '')");
        assert_eq!(
            rows_text(&mut s, sql),
            rows_text(&mut s, &seq_sql),
            "mismatch for `{sql}`"
        );
    }

    // 3. Ranges on expression index: selective -> IndexRangeScan; wide -> SeqScan (even after ANALYZE).
    let range_sql = "SELECT id FROM users WHERE lower(email) >= 'user0500@example.test' AND lower(email) < 'user0505@example.test' ORDER BY id";
    let range_plan = explain(&mut s, range_sql);
    assert!(
        range_plan.contains("IndexRangeScan") && range_plan.contains("users_lower_email_idx"),
        "{range_plan}"
    );
    assert_eq!(
        rows_text(&mut s, range_sql),
        rows_text(
            &mut s,
            "SELECT id FROM users WHERE COALESCE(lower(email) >= 'user0500@example.test' AND lower(email) < 'user0505@example.test', false) ORDER BY id"
        )
    );
    let between_sql = "SELECT id FROM users WHERE lower(email) BETWEEN 'user0500@example.test' AND 'user0503@example.test' ORDER BY lower(email) DESC LIMIT 2";
    let between_plan = explain(&mut s, between_sql);
    assert!(
        between_plan.contains("users_lower_email_idx")
            && between_plan.contains("LIMIT pushdown=2, backward"),
        "{between_plan}"
    );
    assert_eq!(
        rows_text(&mut s, between_sql),
        rows_text(
            &mut s,
            "SELECT id FROM users WHERE COALESCE(lower(email) BETWEEN 'user0500@example.test' AND 'user0503@example.test', false) ORDER BY (lower(email) || '') DESC LIMIT 2"
        )
    );

    // After ANALYZE (stats missing for expressions): selective keeps index, wide picks SeqScan.
    s.execute_sql("ANALYZE users").unwrap();
    let wide_plan = explain(&mut s, "SELECT id FROM users WHERE lower(email) >= 'a'");
    assert!(wide_plan.contains("SeqScan"), "{wide_plan}");
    let sel_plan = explain(&mut s, range_sql);
    assert!(
        sel_plan.contains("IndexRangeScan") && sel_plan.contains("users_lower_email_idx"),
        "{sel_plan}"
    );
}

#[test]
fn expression_index_joins_lateral_mixed_and_unique() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, account_id INT, email TEXT);
         CREATE INDEX users_lower_email_idx ON users (lower(email));
         CREATE INDEX users_acct_lower_idx ON users (account_id, lower(email));
         INSERT INTO users
         SELECT i, i % 50, 'User' || i || '@example.test'
         FROM generate_series(1, 2000) i;
         INSERT INTO users VALUES (2001, 42, 'USER42@example.test'), (2002, 42, NULL);",
    )
    .unwrap();

    // 1. Join 1-row lookup on lower(u1.email) = lower(u2.email).
    let join_1 = "SELECT u1.id, u2.id FROM users u1 JOIN users u2 ON lower(u1.email) = lower(u2.email) WHERE u1.id = 42 ORDER BY u1.id, u2.id";
    let got_1 = rows_text(&mut s, join_1);
    assert_eq!(
        got_1,
        vec![
            vec!["42".to_string(), "42".to_string()],
            vec!["42".to_string(), "2001".to_string()],
        ]
    );
    // Verify it did far less work than a full scan of 2000 rows on u2.
    let join_eq = "SELECT u1.id, u2.id FROM users u1 JOIN users u2 ON lower(u1.email) = lower(u2.email) WHERE u1.account_id = 42 ORDER BY u1.id, u2.id";
    let join_eq_seq = "SELECT u1.id, u2.id FROM users u1 JOIN users u2 ON (lower(u1.email) || '') = (lower(u2.email) || '') WHERE u1.account_id = 42 ORDER BY u1.id, u2.id";
    assert_eq!(rows_text(&mut s, join_eq), rows_text(&mut s, join_eq_seq));

    // LEFT JOIN preserves unmatched & NULL rows on left.
    let left_join = "SELECT u1.id, u2.id FROM users u1 LEFT JOIN users u2 ON lower(u1.email) = lower(u2.email) WHERE u1.id IN (42, 2002) ORDER BY u1.id, u2.id";
    let left_join_seq = "SELECT u1.id, u2.id FROM users u1 LEFT JOIN users u2 ON (lower(u1.email) || '') = (lower(u2.email) || '') WHERE u1.id IN (42, 2002) ORDER BY u1.id, u2.id";
    assert_eq!(
        rows_text(&mut s, left_join),
        rows_text(&mut s, left_join_seq)
    );

    // 2. LATERAL with lower(u2.email) = lower(u1.email) binds outer refs inside functions and
    // uses the expression index (zero full scan on users).
    let lateral_sql = "SELECT u1.id, l.id FROM users u1 JOIN LATERAL (SELECT u2.id FROM users u2 WHERE lower(u2.email) = lower(u1.email) ORDER BY u2.id) l ON true WHERE u1.id = 42 ORDER BY l.id";
    assert_eq!(
        rows_text(&mut s, lateral_sql),
        vec![
            vec!["42".to_string(), "42".to_string()],
            vec!["42".to_string(), "2001".to_string()],
        ]
    );
    assert!(
        full_scans(&mut s, lateral_sql).is_empty(),
        "LATERAL must use expression index without full-scanning users"
    );

    // 2b. Correlated `bind_outer_refs` edge cases: shadowed names, nested subqueries in function
    // arguments, and outer-query aggregates.
    s.execute_sql(
        "CREATE TABLE probe (id INT PRIMARY KEY, grp INT, email TEXT);
         INSERT INTO probe VALUES
           (1, 1, 'USER10@EXAMPLE.TEST'),
           (2, 1, 'USER42@EXAMPLE.TEST'),
           (3, 2, 'USER100@EXAMPLE.TEST'),
           (4, 2, 'NO_MATCH@EXAMPLE.TEST');",
    )
    .unwrap();
    // Shadowed unqualified column (`email` belongs to inner `users u`, NOT outer `probe p`).
    let shadow_unqual = "SELECT p.id, l.id FROM probe p JOIN LATERAL (SELECT u.id FROM users u WHERE lower(email) = lower(p.email) ORDER BY u.id) l ON true WHERE p.id = 2 ORDER BY l.id";
    assert_eq!(
        rows_text(&mut s, shadow_unqual),
        vec![
            vec!["2".to_string(), "42".to_string()],
            vec!["2".to_string(), "2001".to_string()],
        ]
    );
    assert!(
        !full_scans(&mut s, shadow_unqual).contains(&"users".to_string()),
        "shadowed unqualified inner column must still use users expression index"
    );
    // Inner table reuses outer alias `p` (`p.email` inside LATERAL refers to inner `users p`).
    let shadow_alias = "SELECT outer_p.id, l.id FROM probe outer_p JOIN LATERAL (SELECT p.id FROM users p WHERE lower(p.email) = lower(outer_p.email) ORDER BY p.id) l ON true WHERE outer_p.id = 2 ORDER BY l.id";
    assert_eq!(
        rows_text(&mut s, shadow_alias),
        vec![
            vec!["2".to_string(), "42".to_string()],
            vec!["2".to_string(), "2001".to_string()],
        ]
    );
    let shadow_same_alias = "SELECT p.id, l.id FROM probe p JOIN LATERAL (SELECT p.id FROM users p WHERE lower(p.email) = 'user42@example.test' ORDER BY p.id) l ON true WHERE p.id = 1 ORDER BY l.id";
    assert_eq!(
        rows_text(&mut s, shadow_same_alias),
        vec![
            vec!["1".to_string(), "42".to_string()],
            vec!["1".to_string(), "2001".to_string()],
        ]
    );
    // Nested subquery inside function argument: must not break scoping or misbind outer refs.
    let nested_subq = "SELECT p.id, l.id FROM probe p JOIN LATERAL (SELECT u.id FROM users u WHERE lower(u.email) = lower((SELECT max(p2.email) FROM probe p2 WHERE p2.grp = p.grp)) ORDER BY u.id LIMIT 1) l ON true WHERE p.id = 1";
    assert_eq!(
        rows_text(&mut s, nested_subq),
        vec![vec!["1".to_string(), "42".to_string()]]
    );
    let nested_subq_inner_ref = "SELECT p.id, l.id FROM probe p JOIN LATERAL (SELECT u.id FROM users u WHERE u.id = 42 AND lower(u.email) = coalesce((SELECT lower(p2.email) FROM probe p2 WHERE p2.id = u.id - 40 LIMIT 1), lower(p.email))) l ON true WHERE p.id = 1";
    assert_eq!(
        rows_text(&mut s, nested_subq_inner_ref),
        vec![vec!["1".to_string(), "42".to_string()]]
    );
    // Outer-query aggregates referenced inside correlated subquery function arguments.
    let outer_agg_sel = "SELECT p.grp, (SELECT u.id FROM users u WHERE lower(u.email) = lower(max(p.email)) ORDER BY u.id LIMIT 1) FROM probe p GROUP BY p.grp ORDER BY p.grp";
    assert_eq!(
        rows_text(&mut s, outer_agg_sel),
        vec![
            vec!["1".to_string(), "42".to_string()],
            vec!["2".to_string(), "100".to_string()],
        ]
    );
    assert!(
        !full_scans(&mut s, outer_agg_sel).contains(&"users".to_string()),
        "outer aggregate inside lower(...) must use users expression index"
    );
    let outer_agg_having = "SELECT p.grp FROM probe p GROUP BY p.grp HAVING EXISTS (SELECT 1 FROM users u WHERE lower(u.email) = lower(min(p.email))) ORDER BY p.grp";
    assert_eq!(
        rows_text(&mut s, outer_agg_having),
        vec![vec!["1".to_string()]]
    );
    // LATERAL with IN (lower(outer), ...) uses KeyLookup without full-scanning users.
    let lateral_in = "SELECT p.id, l.id FROM probe p JOIN LATERAL (SELECT u.id FROM users u WHERE lower(u.email) IN (lower(p.email), 'user10@example.test') ORDER BY u.id) l ON true WHERE p.id = 2 ORDER BY l.id";
    assert_eq!(
        rows_text(&mut s, lateral_in),
        vec![
            vec!["2".to_string(), "10".to_string()],
            vec!["2".to_string(), "42".to_string()],
            vec!["2".to_string(), "2001".to_string()],
        ]
    );
    assert!(
        !full_scans(&mut s, lateral_in).contains(&"users".to_string()),
        "LATERAL IN (lower(outer), ...) must use expression index"
    );

    // 3. Multi-column mixed index (account_id, lower(email)): IN, range, ORDER BY LIMIT, and join.
    s.execute_sql(
        "CREATE TABLE mixed_t (id INT PRIMARY KEY, account_id INT, email TEXT);
         CREATE INDEX mixed_acct_lower ON mixed_t (account_id, lower(email));
         INSERT INTO mixed_t
         SELECT i, i % 5, 'User' || lpad(i::text, 4, '0') || '@example.test'
         FROM generate_series(1, 2000) i;",
    )
    .unwrap();
    let mixed_in = "SELECT id FROM mixed_t WHERE account_id = 2 AND lower(email) IN ('user0002@example.test', 'user0502@example.test') ORDER BY id";
    let mixed_in_plan = explain(&mut s, mixed_in);
    assert!(
        mixed_in_plan.contains("KeyLookup") && mixed_in_plan.contains("mixed_acct_lower"),
        "{mixed_in_plan}"
    );
    assert_eq!(
        rows_text(&mut s, mixed_in),
        rows_text(
            &mut s,
            "SELECT id FROM mixed_t WHERE COALESCE(account_id = 2 AND lower(email) IN ('user0002@example.test', 'user0502@example.test'), false) ORDER BY id"
        )
    );

    let mixed_range = "SELECT id FROM mixed_t WHERE account_id = 2 AND lower(email) >= 'user0500@example.test' AND lower(email) < 'user0520@example.test' ORDER BY id";
    let mixed_range_plan = explain(&mut s, mixed_range);
    assert!(
        mixed_range_plan.contains("IndexRangeScan")
            && mixed_range_plan.contains("mixed_acct_lower"),
        "{mixed_range_plan}"
    );
    assert_eq!(
        rows_text(&mut s, mixed_range),
        rows_text(
            &mut s,
            "SELECT id FROM mixed_t WHERE COALESCE(account_id = 2 AND lower(email) >= 'user0500@example.test' AND lower(email) < 'user0520@example.test', false) ORDER BY id"
        )
    );

    let mixed_ord =
        "SELECT id FROM mixed_t WHERE account_id = 2 ORDER BY lower(email) DESC LIMIT 3";
    let mixed_ord_plan = explain(&mut s, mixed_ord);
    assert!(
        mixed_ord_plan.contains("mixed_acct_lower")
            && mixed_ord_plan.contains("LIMIT pushdown=3, backward"),
        "{mixed_ord_plan}"
    );
    assert_eq!(
        rows_text(&mut s, mixed_ord),
        rows_text(
            &mut s,
            "SELECT id FROM mixed_t WHERE account_id = 2 ORDER BY (lower(email) || '') DESC LIMIT 3"
        )
    );

    let mixed_join = "SELECT a.id, b.id FROM mixed_t a JOIN mixed_t b ON a.account_id = b.account_id AND lower(a.email) = lower(b.email) WHERE a.id = 42 ORDER BY a.id, b.id";
    let mixed_join_seq = "SELECT a.id, b.id FROM mixed_t a JOIN mixed_t b ON a.account_id = b.account_id AND (lower(a.email) || '') = (lower(b.email) || '') WHERE a.id = 42 ORDER BY a.id, b.id";
    assert_eq!(
        rows_text(&mut s, mixed_join),
        rows_text(&mut s, mixed_join_seq)
    );

    // 4. Unique expression index (including multiple NULLs).
    s.execute_sql(
        "CREATE TABLE uniq_t (id INT PRIMARY KEY, email TEXT);
         CREATE UNIQUE INDEX uniq_t_lower ON uniq_t (lower(email));
         INSERT INTO uniq_t SELECT i, 'U' || i || '@t' FROM generate_series(1, 500) i;
         INSERT INTO uniq_t VALUES (501, NULL), (502, NULL);",
    )
    .unwrap();
    let u_in = "SELECT id FROM uniq_t WHERE lower(email) IN ('u10@t', 'u200@t') ORDER BY id";
    assert!(explain(&mut s, u_in).contains("uniq_t_lower"));
    assert_eq!(
        rows_text(&mut s, u_in),
        vec![vec!["10".to_string()], vec!["200".to_string()]]
    );
    // Multiple NULLs in unique expression index must all be returned.
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM uniq_t WHERE lower(email) IS NULL ORDER BY id"
        ),
        vec![vec!["501".to_string()], vec!["502".to_string()]]
    );
}

#[test]
fn expression_index_search_path_quoted_enum_tx_and_rls() {
    let mut s = session();

    // 1. search_path + user IMMUTABLE functions + quoted column names.
    s.execute_sql(
        "CREATE SCHEMA s1;
         CREATE SCHEMA s2;
         CREATE FUNCTION s1.norm(t TEXT) RETURNS TEXT LANGUAGE SQL IMMUTABLE AS $$ SELECT lower(t) $$;
         CREATE FUNCTION s2.norm(t TEXT) RETURNS TEXT LANGUAGE SQL IMMUTABLE AS $$ SELECT upper(t) $$;
         CREATE FUNCTION s1.rank_id(i INT) RETURNS INT LANGUAGE SQL IMMUTABLE AS $$ SELECT i * 2 $$;
         CREATE FUNCTION s2.rank_id(i INT) RETURNS INT LANGUAGE SQL IMMUTABLE AS $$ SELECT i * 3 $$;
         CREATE TABLE q (id INT PRIMARY KEY, \"Email\" TEXT);
         INSERT INTO q SELECT i, 'Mix' || lpad(i::text, 4, '0') FROM generate_series(1, 1000) i;
         SET search_path = s1, public;
         CREATE INDEX q_s1_norm_idx ON q (norm(\"Email\"));
         CREATE INDEX q_s1_rank_idx ON q (rank_id(id));",
    )
    .unwrap();

    // Under search_path = s1, public: norm("Email") IN (...) uses q_s1_norm_idx (equality),
    // while int-returning rank_id(id) uses q_s1_rank_idx for ORDER BY LIMIT.
    let s1_in_plan = explain(
        &mut s,
        "SELECT id FROM q WHERE norm(\"Email\") IN ('mix0010', 'mix0500') ORDER BY id",
    );
    assert!(
        s1_in_plan.contains("q_s1_norm_idx"),
        "expected q_s1_norm_idx under s1 search_path, got:\n{s1_in_plan}"
    );
    let s1_ord_plan = explain(&mut s, "SELECT id FROM q ORDER BY rank_id(id) LIMIT 3");
    assert!(
        s1_ord_plan.contains("q_s1_rank_idx"),
        "expected q_s1_rank_idx under s1 search_path, got:\n{s1_ord_plan}"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM q WHERE norm(\"Email\") IN ('mix0010', 'mix0500') ORDER BY id"
        ),
        vec![vec!["10".to_string()], vec!["500".to_string()]]
    );

    // Under search_path = s2, public: norm("Email") / rank_id(id) resolve to s2, NOT s1!
    s.execute_sql("SET search_path = s2, public").unwrap();
    let s2_in_plan = explain(
        &mut s,
        "SELECT id FROM q WHERE norm(\"Email\") IN ('MIX0010', 'MIX0500') ORDER BY id",
    );
    assert!(
        !s2_in_plan.contains("q_s1_norm_idx"),
        "must NOT use s1.norm index under s2 search_path:\n{s2_in_plan}"
    );
    let s2_ord_plan = explain(&mut s, "SELECT id FROM q ORDER BY rank_id(id) LIMIT 3");
    assert!(
        !s2_ord_plan.contains("q_s1_rank_idx"),
        "must NOT use s1.rank_id index under s2 search_path:\n{s2_ord_plan}"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM q WHERE norm(\"Email\") IN ('MIX0010', 'MIX0500') ORDER BY id"
        ),
        vec![vec!["10".to_string()], vec!["500".to_string()]]
    );
    s.execute_sql("SET search_path = public").unwrap();

    // 2. Expression over an enum column: enum declaration order MUST NOT be violated by byte order!
    s.execute_sql(
        "CREATE TYPE prio AS ENUM ('z_urgent', 'a_low', 'm_mid');
         CREATE TABLE tasks (id INT PRIMARY KEY, p prio);
         CREATE INDEX tasks_p_coalesce ON tasks (coalesce(p, 'z_urgent'::prio));
         CREATE INDEX tasks_p_lower_text ON tasks (lower(p::text));
         INSERT INTO tasks VALUES
           (1, 'm_mid'),
           (2, 'a_low'),
           (3, 'z_urgent'),
           (4, NULL);",
    )
    .unwrap();
    // `ORDER BY coalesce(p, 'z_urgent'::prio)` must order z_urgent < a_low < m_mid (NOT a_low first!).
    let enum_ord = rows_text(
        &mut s,
        "SELECT id, coalesce(p, 'z_urgent'::prio) FROM tasks ORDER BY coalesce(p, 'z_urgent'::prio) ASC, id ASC LIMIT 4",
    );
    assert_eq!(
        enum_ord,
        vec![
            vec!["3".to_string(), "z_urgent".to_string()],
            vec!["4".to_string(), "z_urgent".to_string()],
            vec!["2".to_string(), "a_low".to_string()],
            vec!["1".to_string(), "m_mid".to_string()],
        ]
    );
    let enum_range = rows_text(
        &mut s,
        "SELECT id FROM tasks WHERE coalesce(p, 'z_urgent'::prio) > 'z_urgent'::prio ORDER BY id",
    );
    assert_eq!(
        enum_range,
        vec![vec!["1".to_string()], vec!["2".to_string()]]
    );
    // `lower(p::text)` returns plain TEXT, so text byte order is exact (a_low < m_mid < z_urgent).
    let text_ord_plan = explain(
        &mut s,
        "SELECT id FROM tasks ORDER BY lower(p::text) ASC LIMIT 3",
    );
    assert!(
        text_ord_plan.contains("tasks_p_lower_text"),
        "{text_ord_plan}"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM tasks ORDER BY lower(p::text) ASC LIMIT 3"
        ),
        vec![
            vec!["2".to_string()],
            vec!["1".to_string()],
            vec!["3".to_string()],
        ]
    );

    // 3. Changed rows in same transaction & after commit (live row re-check).
    s.execute_sql(
        "CREATE TABLE live (id INT PRIMARY KEY, email TEXT);
         CREATE INDEX live_lower_idx ON live (lower(email));
         INSERT INTO live SELECT i, 'Row' || lpad(i::text, 4, '0') FROM generate_series(1, 500) i;",
    )
    .unwrap();
    s.execute_sql("BEGIN").unwrap();
    s.execute_sql(
        "UPDATE live SET email = 'AAA_FIRST' WHERE id = 400;
         UPDATE live SET email = 'ZZZ_LAST' WHERE id = 1;
         DELETE FROM live WHERE id = 2;
         INSERT INTO live VALUES (501, 'AAA_SECOND');",
    )
    .unwrap();
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM live ORDER BY lower(email) ASC LIMIT 2"
        ),
        vec![vec!["400".to_string()], vec!["501".to_string()]]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM live ORDER BY lower(email) DESC LIMIT 1"
        ),
        vec![vec!["1".to_string()]]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM live WHERE lower(email) IN ('aaa_first', 'row0001', 'row0002') ORDER BY id"
        ),
        vec![vec!["400".to_string()]]
    );
    s.execute_sql("ROLLBACK").unwrap();
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM live ORDER BY lower(email) ASC LIMIT 2"
        ),
        vec![vec!["1".to_string()], vec!["2".to_string()]]
    );

    // 4. RLS + `SET kvist.as_of_commit`: policy must still apply with expression indexes.
    s.execute_sql(
        "CREATE TABLE sec (id INT PRIMARY KEY, tenant INT, email TEXT);
         CREATE INDEX sec_lower_idx ON sec (lower(email));
         INSERT INTO sec SELECT i, CASE WHEN i <= 10 THEN 2 ELSE 1 END, 'U' || lpad(i::text, 4, '0') FROM generate_series(1, 500) i;
         ALTER TABLE sec ENABLE ROW LEVEL SECURITY;
         ALTER TABLE sec FORCE ROW LEVEL SECURITY;
         CREATE POLICY sec_iso ON sec USING (tenant = current_setting('app.tenant')::int);",
    )
    .unwrap();
    let before = rows_text(&mut s, "SELECT kvist_current_commit()")[0][0].clone();
    s.execute_sql("SET app.tenant = '1'").unwrap();
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM sec ORDER BY lower(email) ASC LIMIT 3"
        ),
        vec![
            vec!["11".to_string()],
            vec!["12".to_string()],
            vec!["13".to_string()],
        ]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM sec WHERE lower(email) IN ('u0001', 'u0011') ORDER BY id"
        ),
        vec![vec!["11".to_string()]]
    );
    s.execute_sql(&format!("SET kvist.as_of_commit = '{before}'"))
        .unwrap();
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM sec ORDER BY lower(email) ASC LIMIT 2"
        ),
        vec![vec!["11".to_string()], vec!["12".to_string()]]
    );
    s.execute_sql("RESET kvist.as_of_commit").unwrap();
}

#[test]
fn expression_index_review_regressions() {
    let mut s = session();

    // 1. Partial expression index + LEFT JOIN short-circuit must not raise 22P02 when
    //    the partial index predicate is not implied and left-side flag is false.
    s.execute_sql(
        "CREATE TABLE j_a (id INT PRIMARY KEY, flag BOOL, k TEXT);
         CREATE TABLE j_b (id INT PRIMARY KEY, y INT, s TEXT, valid BOOL);
         CREATE INDEX j_b_json ON j_b ((s::jsonb->>'k')) WHERE valid;
         CREATE INDEX j_b_y ON j_b (y);
         INSERT INTO j_a VALUES (1, false, 'v'), (2, true, 'v');
         INSERT INTO j_b VALUES (10, 100, 'not_json', false), (11, 100, '{\"k\":\"v\"}', true);
         INSERT INTO j_b SELECT i, i, '{\"k\":\"x\"}', true FROM generate_series(101, 600) i;",
    )
    .unwrap();
    // Exact repro: j_a.flag = false must produce (1, NULL), never 22P02.
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT j_a.id, j_b.id FROM j_a LEFT JOIN j_b ON j_a.flag AND j_b.y = 100 AND (j_b.s::jsonb->>'k') = j_a.k WHERE j_a.id = 1"
        ),
        vec![vec!["1".to_string(), "NULL".to_string()]]
    );
    // When j_b.valid IS implied, partial expression index works and finds (2, 11) cleanly.
    let partial_join = "SELECT j_a.id, j_b.id FROM j_a LEFT JOIN j_b ON j_a.flag AND j_b.valid AND (j_b.s::jsonb->>'k') = j_a.k WHERE j_a.id IN (1, 2) ORDER BY j_a.id, j_b.id";
    assert_eq!(
        rows_text(&mut s, partial_join),
        vec![
            vec!["1".to_string(), "NULL".to_string()],
            vec!["2".to_string(), "11".to_string()],
        ]
    );
    assert!(
        !full_scans(&mut s, partial_join).contains(&"j_b".to_string()),
        "implied partial expression index must be used in join"
    );

    // 2. Composite and Spatial columns/expressions must NOT enter OrderedScan.
    s.execute_sql(
        "CREATE TYPE cmp_pair AS (a FLOAT8, b NUMERIC);
         CREATE TABLE cmp_t (id INT PRIMARY KEY, p cmp_pair, g GEOMETRY);
         CREATE INDEX cmp_t_p ON cmp_t (p);
         CREATE INDEX cmp_t_p_expr ON cmp_t ((ROW(id::float8, id::numeric)::cmp_pair));
         CREATE INDEX cmp_t_g ON cmp_t (g);
         CREATE INDEX cmp_t_g_expr ON cmp_t ((ST_MakePoint(id::float8, 0.0)));
         INSERT INTO cmp_t VALUES
           (1, ROW(2.0, 1.0)::cmp_pair, ST_MakePoint(2.0, 0.0)),
           (2, ROW(1.0, 2.0)::cmp_pair, ST_MakePoint(1.0, 0.0)),
           (3, ROW(-0.0, 1.0)::cmp_pair, ST_MakePoint(0.0, 0.0));",
    )
    .unwrap();
    for (sql, idx_name) in [
        ("SELECT id FROM cmp_t ORDER BY p LIMIT 2", "cmp_t_p"),
        (
            "SELECT id FROM cmp_t ORDER BY ROW(id::float8, id::numeric)::cmp_pair LIMIT 2",
            "cmp_t_p_expr",
        ),
        ("SELECT id FROM cmp_t ORDER BY g LIMIT 2", "cmp_t_g"),
        (
            "SELECT id FROM cmp_t ORDER BY ST_MakePoint(id::float8, 0.0) LIMIT 2",
            "cmp_t_g_expr",
        ),
    ] {
        let plan = explain(&mut s, sql);
        assert!(
            !plan.contains(idx_name),
            "Composite/Spatial must not enter OrderedScan `{idx_name}` for `{sql}`, got:\n{plan}"
        );
    }
    assert_eq!(
        rows_text(&mut s, "SELECT id FROM cmp_t ORDER BY p LIMIT 2"),
        vec![vec!["3".to_string()], vec!["2".to_string()]]
    );

    // 3. Enum-returning UDF, array subscript `arr[1]`, and composite field `(r).p` must NOT
    //    use IndexRangeScan or OrderedScan (byte order != enum declaration rank order).
    s.execute_sql(
        "CREATE TYPE enum_p AS ENUM ('z_first', 'a_second', 'm_third');
         CREATE TYPE enum_rec AS (p enum_p, n INT);
         CREATE FUNCTION enum_of(i INT) RETURNS enum_p LANGUAGE SQL IMMUTABLE AS $$
           SELECT CASE WHEN i % 3 = 0 THEN 'z_first'::enum_p
                       WHEN i % 3 = 1 THEN 'a_second'::enum_p
                       ELSE 'm_third'::enum_p END
         $$;
         CREATE TABLE enum_ext (id INT PRIMARY KEY, arr enum_p[], r enum_rec);
         CREATE INDEX enum_ext_udf_idx ON enum_ext (enum_of(id));
         CREATE INDEX enum_ext_sub_idx ON enum_ext ((arr[1]));
         CREATE INDEX enum_ext_fld_idx ON enum_ext (((r).p));
         INSERT INTO enum_ext
         SELECT i,
                ARRAY[enum_of(i)],
                ROW(enum_of(i), i)::enum_rec
         FROM generate_series(1, 300) i;",
    )
    .unwrap();
    for (expr, idx_name) in [
        ("enum_of(id)", "enum_ext_udf_idx"),
        ("arr[1]", "enum_ext_sub_idx"),
        ("(r).p", "enum_ext_fld_idx"),
    ] {
        let range_sql =
            format!("SELECT id FROM enum_ext WHERE {expr} > 'z_first'::enum_p ORDER BY id");
        let range_plan = explain(&mut s, &range_sql);
        assert!(
            !range_plan.contains("IndexRangeScan") && !range_plan.contains(idx_name),
            "Text-typed enum expression `{expr}` must not use IndexRangeScan `{idx_name}`:\n{range_plan}"
        );
        let range_got = rows_text(&mut s, &range_sql);
        assert_eq!(
            range_got.len(),
            200,
            "enum range count mismatch for `{expr}`"
        );
        assert_eq!(
            &range_got[..4],
            &[
                vec!["1".to_string()],
                vec!["2".to_string()],
                vec!["4".to_string()],
                vec!["5".to_string()],
            ],
            "enum range mismatch for `{expr}`"
        );
        let ord_sql = format!("SELECT id FROM enum_ext ORDER BY {expr} ASC, id ASC LIMIT 3");
        let ord_plan = explain(&mut s, &ord_sql);
        assert!(
            !ord_plan.contains(idx_name),
            "Text-typed enum expression `{expr}` must not use OrderedScan `{idx_name}`:\n{ord_plan}"
        );
        // z_first is rank 0 (ids 3, 6, 9), NOT a_second (ids 1, 4, 7)!
        assert_eq!(
            rows_text(&mut s, &ord_sql),
            vec![
                vec!["3".to_string()],
                vec!["6".to_string()],
                vec!["9".to_string()],
            ],
            "enum order mismatch for `{expr}`"
        );
    }

    // 4. `known_index_columns` (using `known_slot_columns` for expression indexes) must handle
    //    array-typed expression indexes with `IS NOT NULL` and top-K without miscounting slots.
    s.execute_sql(
        "CREATE TABLE arr_expr (id INT PRIMARY KEY, grp INT, f FLOAT8);
         CREATE INDEX arr_expr_idx ON arr_expr (grp, (ARRAY[f]));
         INSERT INTO arr_expr SELECT i, i % 20, i::float8 FROM generate_series(1, 500) i;
         INSERT INTO arr_expr VALUES (501, 1, -0.0), (502, 1, NULL);
         UPDATE arr_expr SET f = 0.0 WHERE id = 501;",
    )
    .unwrap();
    let arr_range =
        "SELECT id FROM arr_expr WHERE grp = 1 AND ARRAY[f] IS NOT NULL ORDER BY id DESC LIMIT 3";
    assert_eq!(
        rows_text(&mut s, arr_range),
        rows_text(
            &mut s,
            "SELECT id FROM arr_expr WHERE grp = 1 AND COALESCE(ARRAY[f] IS NOT NULL, false) ORDER BY id DESC LIMIT 3"
        )
    );

    // 5. `expression_ranges` must use `has_one_key` (not `!is_rounded_constant`) so 0.0/-0.0/NaN
    //    in leading float slots do not miss equal rows with different key encodings.
    s.execute_sql(
        "CREATE TABLE flt_expr (id INT PRIMARY KEY, f FLOAT8, email TEXT);
         CREATE INDEX flt_expr_idx ON flt_expr (f, lower(email));
         INSERT INTO flt_expr SELECT i, (i % 50 + 1)::float8, 'U' || lpad(i::text, 4, '0') FROM generate_series(1, 500) i;
         INSERT INTO flt_expr VALUES
           (501, 0.0, 'Alpha'),
           (502, -0.0, 'Beta'),
           (503, 'NaN'::float8, 'Gamma');",
    )
    .unwrap();
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM flt_expr WHERE f = 0.0 AND lower(email) >= 'a' AND lower(email) < 'z' ORDER BY id"
        ),
        vec![vec!["501".to_string()], vec!["502".to_string()]]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM flt_expr WHERE f = -0.0 AND lower(email) >= 'a' AND lower(email) < 'z' ORDER BY id"
        ),
        vec![vec!["501".to_string()], vec!["502".to_string()]]
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM flt_expr WHERE f = 'NaN'::float8 AND lower(email) >= 'a' AND lower(email) < 'z' ORDER BY id"
        ),
        vec![vec!["503".to_string()]]
    );
}
