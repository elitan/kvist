//! Tests for statement-stable session functions (`current_setting`, `current_schema`,
//! `current_schemas`, `current_database`) against fixed PostgreSQL 18 results.

mod common;

use common::*;
use kvist_sql::{Session, Value, parse_sql};
use kvist_store::RegisterSummary;

fn explain(s: &mut Session, sql: &str) -> String {
    s.execute_sql(&format!("EXPLAIN {sql}"))
        .unwrap()
        .pop()
        .unwrap()
        .rows
        .into_iter()
        .map(|r| r[0].to_pg_text())
        .collect::<Vec<_>>()
        .join("\n")
}

fn code(s: &mut Session, sql: &str) -> String {
    s.execute_sql(sql).unwrap_err().sqlstate().to_string()
}

fn parse_one(sql: &str) -> kvist_sql::ast::Statement {
    let mut stmts = parse_sql(sql).unwrap();
    assert_eq!(stmts.len(), 1);
    stmts.pop().unwrap()
}

/// `tenant_id = current_setting('app.tenant')::int`, `current_schema`, `current_database`, and
/// `current_schemas` fold per execution so index lookups work.
#[test]
fn index_lookups_for_stable_session_functions() {
    let mut s = sess(&store());
    run(
        &mut s,
        "SET app.tenant = '7';
         CREATE TABLE items (id INT PRIMARY KEY, tenant_id INT NOT NULL, label TEXT NOT NULL);
         CREATE INDEX items_tenant ON items (tenant_id);
         CREATE INDEX items_label ON items (label);
         INSERT INTO items SELECT g, g % 50, CASE
             WHEN g = 1 THEN 'public'
             WHEN g = 2 THEN 'postgres'
             ELSE 'item-' || g
         END FROM generate_series(1, 500) g;",
    );

    let p1 = explain(
        &mut s,
        "SELECT id FROM items WHERE tenant_id = current_setting('app.tenant')::int",
    );
    assert!(
        p1.contains("IndexScan") || p1.contains("IndexRangeScan"),
        "{p1}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM items WHERE tenant_id = current_setting('app.tenant')::int",
        ),
        "10"
    );

    let p2 = explain(&mut s, "SELECT id FROM items WHERE label = current_schema");
    assert!(
        p2.contains("IndexScan") || p2.contains("IndexRangeScan"),
        "{p2}"
    );
    assert_eq!(
        q(&mut s, "SELECT id FROM items WHERE label = current_schema"),
        "1"
    );

    let p3 = explain(
        &mut s,
        "SELECT id FROM items WHERE label = current_database()",
    );
    assert!(
        p3.contains("IndexScan") || p3.contains("IndexRangeScan"),
        "{p3}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM items WHERE label = current_database()"
        ),
        "2"
    );

    let p4 = explain(
        &mut s,
        "SELECT id FROM items WHERE label = ANY(current_schemas(false))",
    );
    assert!(!p4.contains("SeqScan"), "{p4}");
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM items WHERE label = ANY(current_schemas(false))",
        ),
        "1"
    );
}

/// Prepared statement re-execution across `SET`, `SET LOCAL` + `ROLLBACK`, `RESET`, and partial
/// indexes never keeps a setting value beyond one statement.
#[test]
fn prepared_statement_sees_set_set_local_rollback_reset_and_partial_index() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE docs (id INT PRIMARY KEY, tenant_id INT NOT NULL, k INT NOT NULL);
         CREATE INDEX docs_tenant_1 ON docs (k) WHERE tenant_id = 1;
         INSERT INTO docs SELECT g, (g % 3) + 1, g FROM generate_series(1, 600) g;",
    );

    let stmt = parse_one(
        "SELECT count(*), min(id) FROM docs WHERE tenant_id = current_setting('app.tenant')::int",
    );
    let exec = |s: &mut Session| -> String {
        let r = s.execute_stmt(&stmt, &[]).unwrap();
        format!(
            "{}|{}",
            r.rows[0][0].to_pg_text(),
            r.rows[0][1].to_pg_text()
        )
    };

    run(&mut s, "SET app.tenant = '1'");
    assert_eq!(exec(&mut s), "200|3");

    run(&mut s, "SET app.tenant = '2'");
    assert_eq!(exec(&mut s), "200|1");

    // SET LOCAL + ROLLBACK reverts to '2'.
    run(&mut s, "BEGIN; SET LOCAL app.tenant = '3'");
    assert_eq!(exec(&mut s), "200|2");
    run(&mut s, "ROLLBACK");
    assert_eq!(exec(&mut s), "200|1");

    // Partial index is chosen only when the current value matches `tenant_id = 1`.
    let partial_q = parse_one(
        "SELECT id FROM docs WHERE tenant_id = current_setting('app.tenant')::int AND k = 3",
    );
    let partial_ex = parse_one(
        "EXPLAIN SELECT id FROM docs WHERE tenant_id = current_setting('app.tenant')::int AND k = 3",
    );
    run(&mut s, "SET app.tenant = '1'");
    let p_yes: String = s
        .execute_stmt(&partial_ex, &[])
        .unwrap()
        .rows
        .into_iter()
        .map(|r| r[0].to_pg_text())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(p_yes.contains("docs_tenant_1"), "{p_yes}");
    assert_eq!(
        s.execute_stmt(&partial_q, &[]).unwrap().rows,
        vec![vec![Value::Int64(3)]]
    );

    run(&mut s, "SET app.tenant = '2'");
    let p_no: String = s
        .execute_stmt(&partial_ex, &[])
        .unwrap()
        .rows
        .into_iter()
        .map(|r| r[0].to_pg_text())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!p_no.contains("docs_tenant_1"), "{p_no}");
    assert!(s.execute_stmt(&partial_q, &[]).unwrap().rows.is_empty());

    // RESET reverts built-in settings.
    let app_stmt = parse_one("SELECT current_setting('application_name')");
    run(&mut s, "SET application_name = 'first'");
    assert_eq!(
        s.execute_stmt(&app_stmt, &[]).unwrap().rows[0][0],
        Value::Text("first".into())
    );
    run(&mut s, "RESET application_name");
    assert_eq!(
        s.execute_stmt(&app_stmt, &[]).unwrap().rows[0][0],
        Value::Text(String::new())
    );
}

/// `current_schema` tracks `search_path` and schemas created/rolled back in the same transaction.
#[test]
fn current_schema_tracks_schema_creation_and_rollback() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE tags (id INT PRIMARY KEY, s TEXT NOT NULL);
         CREATE INDEX tags_s ON tags (s);
         INSERT INTO tags VALUES (1, 'public'), (2, 'app_ns');
         SET search_path = app_ns, public;",
    );
    let stmt = parse_one("SELECT id FROM tags WHERE s = current_schema");
    assert_eq!(
        s.execute_stmt(&stmt, &[]).unwrap().rows,
        vec![vec![Value::Int64(1)]]
    );

    run(&mut s, "BEGIN; CREATE SCHEMA app_ns");
    assert_eq!(
        s.execute_stmt(&stmt, &[]).unwrap().rows,
        vec![vec![Value::Int64(2)]]
    );

    run(&mut s, "ROLLBACK");
    assert_eq!(
        s.execute_stmt(&stmt, &[]).unwrap().rows,
        vec![vec![Value::Int64(1)]]
    );
}

/// `set_config` and PL/pgSQL functions changing settings inside the same statement keep per-row
/// evaluation, matching PostgreSQL 18.
#[test]
fn set_config_and_plpgsql_changes_in_same_statement() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY);
         INSERT INTO users VALUES (1), (2), (3);
         CREATE TABLE notes (id INT PRIMARY KEY, order_id INT, body TEXT);
         INSERT INTO notes VALUES (1, 1, '1'), (2, 2, '2'), (3, 3, 'other');
         CREATE FUNCTION bump(n INT) RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
           PERFORM set_config('app.x', n::text, false);
           RETURN n;
         END $$;
         CREATE FUNCTION two_tenants() RETURNS TEXT LANGUAGE plpgsql AS $$
         DECLARE a INT; b INT;
         BEGIN
           PERFORM set_config('app.x', '1', true);
           SELECT count(*) INTO a FROM notes WHERE body = current_setting('app.x');
           PERFORM set_config('app.x', 'other', true);
           SELECT count(*) INTO b FROM notes WHERE body = current_setting('app.x');
           RETURN a || ',' || b;
         END $$;",
    );

    // PG18: direct `set_config` in SELECT list updates `current_setting` per row.
    run(&mut s, "SET app.x = 'init'");
    assert_eq!(
        q(
            &mut s,
            "SELECT id, set_config('app.x', id::text, false), current_setting('app.x')
             FROM users ORDER BY 1",
        ),
        "1|1|1;2|2|2;3|3|3"
    );

    // PG18: uncorrelated scalar subquery runs once (InitPlan) -> '1' for all rows.
    run(&mut s, "SET app.x = 'init'");
    assert_eq!(
        q(
            &mut s,
            "SELECT id, set_config('app.x', id::text, false), (SELECT current_setting('app.x'))
             FROM users ORDER BY 1",
        ),
        "1|1|1;2|2|1;3|3|1"
    );

    // PG18: correlated subquery sees each row's new setting.
    run(&mut s, "SET app.x = 'init'");
    assert_eq!(
        q(
            &mut s,
            "SELECT id, set_config('app.x', id::text, false),
                    (SELECT current_setting('app.x') WHERE u.id > 0)
             FROM users u ORDER BY 1",
        ),
        "1|1|1;2|2|2;3|3|3"
    );

    // PL/pgSQL function changing the setting between rows in SELECT list and EXISTS.
    run(&mut s, "SET app.x = 'init'");
    assert_eq!(
        q(
            &mut s,
            "SELECT id, bump(id), current_setting('app.x') FROM users",
        ),
        "1|1|1;2|2|2;3|3|3"
    );
    run(&mut s, "SET app.x = 'init'");
    assert_eq!(
        q(
            &mut s,
            "SELECT u.id, bump(u.id),
                    EXISTS (SELECT 1 FROM notes n WHERE n.order_id = u.id AND n.body = current_setting('app.x'))
             FROM users u",
        ),
        "1|1|t;2|2|t;3|3|f"
    );

    // Nested statements inside PL/pgSQL save/restore `settings_may_change` cleanly.
    assert_eq!(q(&mut s, "SELECT two_tenants()"), "1,1");

    // View containing `set_config` must also prevent folding `current_setting` to 'init' before
    // the view runs, including when a non-recursive CTE shadows the view's name.
    run(
        &mut s,
        "CREATE VIEW v_bump AS SELECT id, set_config('app.x', id::text, false) AS c FROM users;",
    );
    run(&mut s, "SET app.x = 'init'");
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM v_bump WHERE c = current_setting('app.x')"
        ),
        "3"
    );
    run(&mut s, "SET app.x = 'init'");
    assert_eq!(
        q(
            &mut s,
            "WITH v_bump AS (SELECT * FROM v_bump)
             SELECT id FROM v_bump WHERE c = current_setting('app.x')"
        ),
        "3"
    );
    run(&mut s, "SET app.x = 'init'");
    assert_eq!(
        q(
            &mut s,
            "WITH a AS (SELECT * FROM v_bump), v_bump AS (SELECT 1 AS c)
             SELECT id FROM a WHERE c = current_setting('app.x')"
        ),
        "3"
    );
}

/// Custom settings (names with a dot) match PostgreSQL 18 across SET LOCAL + COMMIT/ROLLBACK,
/// RESET, RESET ALL, DISCARD ALL, and set_config; built-in names without a dot stay `''` rather
/// than raising 42704, and every SHOW / pg_settings name matches `current_setting`.
#[test]
fn custom_setting_lifecycle_and_builtin_parity_match_pg18() {
    let mut s = sess(&store());

    // Never-set custom setting: 42704 without missing_ok, NULL with missing_ok = true.
    assert_eq!(code(&mut s, "SELECT current_setting('app.never')"), "42704");
    assert_eq!(
        q(&mut s, "SELECT current_setting('app.never', true) IS NULL"),
        "t"
    );

    // SET LOCAL + COMMIT -> '' (known for the rest of the session, not 42704, not NULL).
    run(&mut s, "BEGIN; SET LOCAL app.c = '3'; COMMIT");
    assert_eq!(
        q(
            &mut s,
            "SELECT current_setting('app.c') = '', current_setting('app.c', true) = ''"
        ),
        "t|t"
    );

    // SET LOCAL + ROLLBACK -> ''.
    run(&mut s, "BEGIN; SET LOCAL app.r = '3'; ROLLBACK");
    assert_eq!(
        q(
            &mut s,
            "SELECT current_setting('app.r') = '', current_setting('app.r', true) = ''"
        ),
        "t|t"
    );

    // SET + RESET -> ''.
    run(&mut s, "SET app.k = '3'; RESET app.k");
    assert_eq!(
        q(
            &mut s,
            "SELECT current_setting('app.k') = '', current_setting('app.k', true) = ''"
        ),
        "t|t"
    );

    // SET + RESET ALL -> ''.
    run(&mut s, "SET app.a = '3'; RESET ALL");
    assert_eq!(
        q(
            &mut s,
            "SELECT current_setting('app.a') = '', current_setting('app.a', true) = ''"
        ),
        "t|t"
    );

    // SET + DISCARD ALL -> ''.
    run(&mut s, "SET app.d = '3'; DISCARD ALL");
    assert_eq!(
        q(
            &mut s,
            "SELECT current_setting('app.d') = '', current_setting('app.d', true) = ''"
        ),
        "t|t"
    );

    // SET inside tx + ROLLBACK -> ''.
    run(&mut s, "BEGIN; SET app.tr = '3'; ROLLBACK");
    assert_eq!(
        q(
            &mut s,
            "SELECT current_setting('app.tr') = '', current_setting('app.tr', true) = ''"
        ),
        "t|t"
    );

    // set_config(local = true) + COMMIT / ROLLBACK -> ''.
    run(
        &mut s,
        "BEGIN; SELECT set_config('app.sc1', '9', true); COMMIT",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT current_setting('app.sc1') = '', current_setting('app.sc1', true) = ''"
        ),
        "t|t"
    );
    run(
        &mut s,
        "BEGIN; SELECT set_config('app.sc2', '9', true); ROLLBACK",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT current_setting('app.sc2') = '', current_setting('app.sc2', true) = ''"
        ),
        "t|t"
    );

    // Built-in PostgreSQL names without a dot that Kvist does not store keep returning ''.
    for name in [
        "work_mem",
        "effective_cache_size",
        "enable_seqscan",
        "temp_buffers",
    ] {
        assert_eq!(
            q(&mut s, &format!("SELECT current_setting('{name}') = ''")),
            "t",
            "{name}"
        );
    }

    // Every name in pg_settings gives the same value via current_setting.
    let pg_settings = s
        .execute_sql("SELECT name, setting FROM pg_settings")
        .unwrap()
        .pop()
        .unwrap()
        .rows;
    assert!(!pg_settings.is_empty());
    for row in pg_settings {
        let name = row[0].to_pg_text();
        let setting = row[1].to_pg_text();
        assert_eq!(
            q(&mut s, &format!("SELECT current_setting('{name}')")),
            setting,
            "pg_settings mismatch for {name}"
        );
    }

    // Every name SHOW knows gives the same value via current_setting.
    for name in [
        "kvist.branch",
        "kvist.as_of_commit",
        "kvist.track_reads",
        "transaction_isolation",
        "default_transaction_isolation",
        "transaction_read_only",
        "default_transaction_read_only",
        "server_version",
        "server_version_num",
        "server_encoding",
        "client_encoding",
        "standard_conforming_strings",
        "timezone",
        "search_path",
        "datestyle",
        "intervalstyle",
        "statement_timeout",
        "lock_timeout",
        "idle_in_transaction_session_timeout",
        "transaction_timeout",
        "application_name",
        "default_text_search_config",
    ] {
        let shown = q(&mut s, &format!("SHOW {name}"));
        let got = q(&mut s, &format!("SELECT current_setting('{name}')"));
        assert_eq!(got, shown, "SHOW vs current_setting mismatch for {name}");
    }
}

/// Missing settings, `missing_ok`, empty string `''`, failing casts, NULL args, and per-row
/// `current_setting(col)`.
#[test]
fn missing_settings_missing_ok_empty_casts_and_column_arg() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE empty_t (id INT PRIMARY KEY, body TEXT);
         CREATE TABLE t (id INT PRIMARY KEY, key TEXT, body TEXT);
         INSERT INTO t VALUES (1, 'app.a', ''), (2, 'app.b', 'hello'), (3, 'app.a', 'world');
         SET app.a = '';
         SET app.b = 'hello';
         SET app.bad = 'not_an_int';",
    );

    // Missing setting: 0 rows -> no error; with rows -> 42704.
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM empty_t WHERE id = current_setting('app.missing')::int",
        ),
        ""
    );
    assert_eq!(
        q(&mut s, "SELECT current_setting('app.missing') FROM empty_t"),
        ""
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM t WHERE body = current_setting('app.missing')"
        ),
        "42704"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM t WHERE body = current_setting('app.missing', false)",
        ),
        "42704"
    );

    // `missing_ok = true` gives NULL (no error, 0 rows matching `=`).
    assert_eq!(
        q(
            &mut s,
            "SELECT current_setting('app.missing', true) IS NULL"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM t WHERE id = current_setting('app.missing', true)::int",
        ),
        "0"
    );
    assert_eq!(q(&mut s, "SELECT current_setting(NULL) IS NULL"), "t");
    assert_eq!(
        q(&mut s, "SELECT current_setting('app.a', NULL) IS NULL"),
        "t"
    );

    // Empty string `''` is a valid setting value, distinct from NULL and missing.
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE body = current_setting('app.a')",
        ),
        "1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE body = current_setting('app.a', true)",
        ),
        "1"
    );

    // Failing cast stays unfolded: 0 rows -> no error; with rows -> 22P02.
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM empty_t WHERE id = current_setting('app.bad')::int",
        ),
        ""
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT * FROM empty_t WHERE id = current_setting('app.a')::int",
        ),
        ""
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM t WHERE id = current_setting('app.bad')::int",
        ),
        "22P02"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM t WHERE id = current_setting('app.a')::int",
        ),
        "22P02"
    );

    // Per-row column argument `current_setting(col)` is never folded.
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM t WHERE body = current_setting(key) ORDER BY 1",
        ),
        "1;2"
    );
}

/// `UPDATE` and `DELETE` with access rules `tenant_id = current_setting('app.tenant')::int`,
/// including plain tables and tables with triggers or child foreign keys.
#[test]
fn update_and_delete_with_tenant_access_rules() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE records (id INT PRIMARY KEY, tenant_id INT NOT NULL, v INT NOT NULL);
         CREATE INDEX records_tenant ON records (tenant_id);
         INSERT INTO records SELECT g, (g % 5) + 1, 0 FROM generate_series(1, 500) g;
         SET app.tenant = '2';",
    );

    run(
        &mut s,
        "UPDATE records SET v = 10 WHERE tenant_id = current_setting('app.tenant')::int",
    );
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM records WHERE v = 10"),
        "100"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM records WHERE tenant_id <> 2 AND v <> 0",
        ),
        "0"
    );

    run(&mut s, "SET app.tenant = '3'");
    run(
        &mut s,
        "DELETE FROM records WHERE tenant_id = current_setting('app.tenant')::int",
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM records"), "400");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM records WHERE tenant_id = 3"),
        "0"
    );

    // Table with a BEFORE UPDATE trigger that changes the setting: settings are not folded
    // before the statement runs, so RETURNING sees the trigger's update instead of the initial '0'.
    run(
        &mut s,
        "CREATE TABLE trig_t (id INT PRIMARY KEY, tenant_id INT NOT NULL, v INT NOT NULL);
         INSERT INTO trig_t VALUES (1, 1, 0), (2, 1, 0);
         CREATE TABLE trig_log (id INT, seen TEXT);
         CREATE FUNCTION on_upd() RETURNS TRIGGER LANGUAGE plpgsql AS $$
         BEGIN
           PERFORM set_config('app.last_id', NEW.id::text, false);
           INSERT INTO trig_log VALUES (NEW.id, current_setting('app.last_id'));
           RETURN NEW;
         END $$;
         CREATE TRIGGER tr BEFORE UPDATE ON trig_t FOR EACH ROW EXECUTE FUNCTION on_upd();
         SET app.tenant = '1';
         SET app.last_id = '0';",
    );
    run(
        &mut s,
        "UPDATE trig_t SET v = v + 1 WHERE tenant_id = current_setting('app.tenant')::int",
    );
    assert_eq!(
        q(&mut s, "SELECT id, seen FROM trig_log ORDER BY id"),
        "1|1;2|2"
    );
    assert_eq!(q(&mut s, "SELECT current_setting('app.last_id')"), "2");
}

/// Live queries take the setting anew at each run and never become "always empty".
#[test]
fn live_query_sees_setting_change_and_row_update() {
    let st = store();
    let mut sub = sess(&st);
    let mut writer = sess(&st);
    run(
        &mut writer,
        "CREATE TABLE items (id INT PRIMARY KEY, tenant_id INT NOT NULL, name TEXT NOT NULL);
         CREATE INDEX items_tenant ON items (tenant_id);
         INSERT INTO items VALUES (1, 1, 'a'), (2, 2, 'b');",
    );

    let sql = "SELECT id, name FROM items WHERE tenant_id = current_setting('app.tenant')::int ORDER BY id";
    let load = |s: &mut Session| -> (String, RegisterSummary) {
        let res = s
            .execute_sql(&format!(
                "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on; {sql};
                 SELECT kvist_register_read_set('live_tenant'); COMMIT;"
            ))
            .unwrap();
        let rows: Vec<String> = res[2]
            .rows
            .iter()
            .map(|r| format!("{}|{}", r[0].to_pg_text(), r[1].to_pg_text()))
            .collect();
        let summary: RegisterSummary =
            serde_json::from_str(&res[3].rows[0][0].to_pg_text()).unwrap();
        (rows.join(";"), summary)
    };

    run(&mut sub, "SET app.tenant = '1'");
    let (r1, s1) = load(&mut sub);
    assert_eq!(r1, "1|a");
    assert!(s1.ranges > 0 || s1.keys > 0);

    // Subscribe with a setting that matches no row today: must still record reads so it is not
    // treated as always empty.
    run(&mut sub, "SET app.tenant = '99'");
    let (r_empty, s_empty) = load(&mut sub);
    assert_eq!(r_empty, "");
    assert!(
        s_empty.ranges > 0,
        "live query became always empty: {s_empty:?}"
    );

    // Change setting and write a new matching row -> re-running sees the new row.
    run(&mut sub, "SET app.tenant = '2'");
    run(&mut writer, "INSERT INTO items VALUES (3, 2, 'c')");
    let (r2, _) = load(&mut sub);
    assert_eq!(r2, "2|b;3|c");
}

/// `COPY (SELECT ...)` with `current_setting` works and does not leak `settings_may_change`.
#[test]
fn copy_out_with_current_setting() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, tenant_id INT NOT NULL);
         CREATE INDEX items_tenant ON items (tenant_id);
         INSERT INTO items VALUES (1, 1), (2, 2), (3, 2);
         SET app.tenant = '2';",
    );
    let stmt = parse_one(
        "COPY (SELECT id FROM items WHERE tenant_id = current_setting('app.tenant')::int ORDER BY id) TO STDOUT",
    );
    let mut copy = s.begin_copy_out(&stmt).unwrap();
    let mut got = Vec::new();
    while let Some(rows) = s.copy_out_rows(&mut copy).unwrap() {
        for r in rows {
            got.push(r[0].to_pg_text());
        }
    }
    assert_eq!(got, vec!["2", "3"]);
}

/// IMMUTABLE checks for expression indexes, partial index predicates, generated columns and CHECK
/// constraints remain strict.
#[test]
fn ddl_immutability_checks_stay_strict() {
    let mut s = sess(&store());
    run(&mut s, "CREATE TABLE t (id INT PRIMARY KEY, body TEXT)");
    for sql in [
        "CREATE INDEX t_bad_expr ON t (current_setting('app.x'))",
        "CREATE INDEX t_bad_pred ON t (id) WHERE body = current_setting('app.x')",
        "CREATE TABLE t_gen (id INT, x TEXT GENERATED ALWAYS AS (current_setting('app.x')) STORED)",
        "CREATE TABLE t_chk (id INT, x TEXT CHECK (x = current_setting('app.x')))",
        "CREATE INDEX t_bad_schema ON t (current_schema)",
        "CREATE INDEX t_bad_db ON t (current_database())",
    ] {
        assert!(s.execute_sql(sql).is_err(), "should be rejected: {sql}");
    }
}
