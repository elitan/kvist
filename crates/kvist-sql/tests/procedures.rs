//! `CREATE PROCEDURE`, `CALL` and `DROP PROCEDURE`.

mod common;

use common::{code, rows as q, run, sess, store};
use kvist_sql::Session;
use kvist_store::KvistStore;

fn session(sql: &str) -> (KvistStore, Session) {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, sql);
    (st, s)
}

const LOG: &str = "
    CREATE TABLE log (id serial PRIMARY KEY, line text);
    CREATE PROCEDURE note(line text, times int DEFAULT 1) LANGUAGE plpgsql AS $$
    BEGIN
      FOR i IN 1..times LOOP
        INSERT INTO log (line) VALUES (note.line);
      END LOOP;
    END $$;";

const LINES: &str = "SELECT string_agg(line, ',' ORDER BY id) FROM log";

#[test]
fn calls_at_top_level() {
    let (_d, mut s) = session(LOG);
    let result = s.execute_sql("CALL note('a')").unwrap();
    assert_eq!(result[0].command_tag, "CALL");
    assert!(result[0].columns.is_empty());
    run(
        &mut s,
        "CALL public.note('b', 2); CALL note(times => 1, line => 'c');",
    );
    assert_eq!(q(&mut s, LINES), "a,b,b,c");
    run(
        &mut s,
        "BEGIN; CALL note('d'); ROLLBACK; BEGIN; CALL note('e'); COMMIT;",
    );
    assert_eq!(q(&mut s, LINES), "a,b,b,c,e");
    run(
        &mut s,
        "BEGIN; CALL note('f'); SAVEPOINT x; CALL note('g'); ROLLBACK TO x; CALL note('h'); COMMIT;",
    );
    assert_eq!(q(&mut s, LINES), "a,b,b,c,e,f,h");
    // Arguments may be any expression.
    run(
        &mut s,
        "CALL note((SELECT upper(line) FROM log WHERE id = 1), 1 + 1)",
    );
    assert_eq!(q(&mut s, LINES), "a,b,b,c,e,f,h,A,A");
}

#[test]
fn a_failed_call_leaves_nothing() {
    let (_d, mut s) = session(LOG);
    run(
        &mut s,
        "CREATE PROCEDURE fails() LANGUAGE plpgsql AS $$
         BEGIN CALL note('x'); PERFORM 1 / 0; END $$;
         CREATE PROCEDURE catches() LANGUAGE plpgsql AS $$
         BEGIN
           CALL note('before');
           BEGIN CALL fails(); EXCEPTION WHEN division_by_zero THEN CALL note('caught'); END;
         END $$;",
    );
    assert_eq!(code(&mut s, "CALL fails()"), "22012");
    assert_eq!(q(&mut s, "SELECT count(*) FROM log"), "0");
    run(&mut s, "CALL catches()");
    assert_eq!(q(&mut s, LINES), "before,caught");
}

#[test]
fn output_arguments() {
    let (_d, mut s) = session(
        "CREATE PROCEDURE divide(a int, b int, OUT quotient int, OUT rest int) LANGUAGE plpgsql AS $$
         BEGIN quotient := a / b; rest := a % b; END $$;
         CREATE PROCEDURE double(INOUT n int) LANGUAGE sql AS 'SELECT n * 2';
         CREATE FUNCTION use_them(a int) RETURNS text LANGUAGE plpgsql AS $$
         DECLARE q int; r record; n int := a;
         BEGIN
           SELECT 0 AS rest INTO r;
           CALL divide(a, 3, q, r.rest);
           CALL double(n);
           RETURN q || ' ' || r.rest || ' ' || n;
         END $$;
         CREATE FUNCTION wrong() RETURNS void LANGUAGE plpgsql AS $$
         BEGIN CALL double(1 + 1); END $$;",
    );
    let result = s.execute_sql("CALL divide(17, 5, NULL, NULL)").unwrap();
    let names: Vec<_> = result[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["quotient", "rest"]);
    assert_eq!(q(&mut s, "CALL divide(17, 5, NULL, NULL)"), "3|2");
    assert_eq!(q(&mut s, "CALL double(21)"), "42");
    assert_eq!(q(&mut s, "SELECT use_them(11)"), "3 2 22");
    assert_eq!(code(&mut s, "SELECT wrong()"), "42601");
    assert_eq!(code(&mut s, "CALL divide(17, 5)"), "42883");
}

#[test]
fn search_path_is_set_and_restored() {
    let (_d, mut s) = session(
        "CREATE SCHEMA app; CREATE SCHEMA other;
         CREATE TABLE app.t (n int); CREATE TABLE other.t (n int); CREATE TABLE t (n int);
         CREATE PROCEDURE app.add(n int) LANGUAGE plpgsql SECURITY DEFINER
           SET search_path = app, pg_temp AS $$
         BEGIN
           INSERT INTO t VALUES (n);
           INSERT INTO public.t VALUES (length(current_setting('search_path')));
           CALL other.add(n);
           INSERT INTO t VALUES (n + 1);
         END $$;
         CREATE PROCEDURE other.add(n int) LANGUAGE sql SET search_path TO 'other' AS
           'INSERT INTO t VALUES (n * 100)';
         CREATE PROCEDURE app.breaks() LANGUAGE plpgsql SET search_path = app AS $$
         BEGIN PERFORM n / 0 FROM t; END $$;
         CREATE FUNCTION app.total() RETURNS bigint LANGUAGE sql
           SET search_path = app, public, pg_temp AS 'SELECT sum(n) FROM t';",
    );
    let path = q(&mut s, "SHOW search_path");
    run(&mut s, "CALL app.add(1)");
    assert_eq!(
        q(&mut s, "SELECT array_agg(n ORDER BY n) FROM app.t"),
        "{1,2}"
    );
    assert_eq!(q(&mut s, "SELECT n FROM other.t"), "100");
    assert_eq!(q(&mut s, "SELECT n FROM t"), "12");
    assert_eq!(q(&mut s, "SHOW search_path"), path);
    assert_eq!(code(&mut s, "CALL app.breaks()"), "22012");
    assert_eq!(q(&mut s, "SHOW search_path"), path);
    assert_eq!(q(&mut s, "SELECT app.total()"), "3");
    // In a transaction, too.
    run(
        &mut s,
        "BEGIN; SET LOCAL search_path = other; CALL app.add(5);",
    );
    assert_eq!(q(&mut s, "SHOW search_path"), "other");
    assert_eq!(q(&mut s, "SELECT max(n) FROM t"), "500");
    run(&mut s, "ROLLBACK");
    let config = "SELECT proconfig FROM pg_proc WHERE proname = 'add' ORDER BY oid LIMIT 1";
    assert_eq!(q(&mut s, config), "{\"search_path=app, pg_temp\"}");
}

#[test]
fn settings_from_the_session() {
    let (_d, mut s) = session(
        "CREATE SCHEMA app; CREATE TABLE app.t (n int);
         SET search_path = app, public;
         CREATE PROCEDURE add() LANGUAGE sql SET search_path FROM CURRENT AS
           'INSERT INTO t VALUES (1)';
         SET search_path = public;
         CALL app.add();",
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM app.t"), "1");
    assert_eq!(
        q(
            &mut s,
            "SELECT proconfig FROM pg_proc WHERE proname = 'add'"
        ),
        "{\"search_path=app, public\"}"
    );
}

#[test]
fn procedures_and_functions_are_not_the_same() {
    let (_d, mut s) = session(LOG);
    run(
        &mut s,
        "CREATE FUNCTION one() RETURNS int LANGUAGE sql AS 'SELECT 1'",
    );
    for (sql, expected) in [
        ("SELECT note('a')", "42809"),
        ("SELECT * FROM note('a')", "42809"),
        ("CALL one()", "42809"),
        ("CALL lower('a')", "42809"),
        ("CALL nothing()", "42883"),
        ("CALL note()", "42883"),
        ("CALL 1 + 1", "42601"),
        ("DROP FUNCTION note", "42809"),
        ("DROP PROCEDURE one()", "42809"),
        ("DROP PROCEDURE nothing", "42883"),
        (
            "CREATE PROCEDURE note(line text, times int) LANGUAGE sql AS ''",
            "42723",
        ),
        (
            "CREATE OR REPLACE FUNCTION note(line text, times int) RETURNS int LANGUAGE sql AS 'SELECT 1'",
            "42809",
        ),
        (
            "CREATE PROCEDURE p() RETURNS int LANGUAGE sql AS 'SELECT 1'",
            "42601",
        ),
        (
            "CREATE PROCEDURE p() LANGUAGE sql IMMUTABLE AS 'SELECT 1'",
            "42P13",
        ),
        ("CREATE PROCEDURE p() AS 'SELECT 1'", "42P13"),
    ] {
        let found = code(&mut s, sql);
        let is_syntax = expected == "42601" && matches!(found, "42601" | "42P13");
        assert!(is_syntax || found == expected, "{found:?}: {sql}");
    }
    assert_eq!(q(&mut s, LINES), "~");
}

#[test]
fn replacing_and_dropping() {
    let (_d, mut s) = session(LOG);
    run(
        &mut s,
        "CREATE OR REPLACE PROCEDURE note(line text, times int DEFAULT 1) LANGUAGE sql AS
           $$ INSERT INTO log (line) VALUES ('new ' || line) $$;
         CALL note('a');",
    );
    assert_eq!(q(&mut s, LINES), "new a");
    run(&mut s, "CREATE PROCEDURE note(a int) LANGUAGE sql AS ''");
    assert_eq!(code(&mut s, "DROP PROCEDURE note"), "42725");
    let result = s.execute_sql("DROP PROCEDURE note(int), public.note(text, integer) CASCADE");
    assert_eq!(result.unwrap()[0].command_tag, "DROP PROCEDURE");
    run(
        &mut s,
        "DROP PROCEDURE IF EXISTS note; DROP PROCEDURE IF EXISTS note(int) RESTRICT;",
    );
    assert_eq!(code(&mut s, "CALL note('a')"), "42883");
    run(&mut s, "CREATE PROCEDURE o(a int, OUT b int) LANGUAGE sql AS 'SELECT a'; DROP PROCEDURE o(int, int);
        CREATE PROCEDURE o(a int, OUT b int) LANGUAGE sql AS 'SELECT a'; DROP ROUTINE o(int);");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM pg_proc WHERE prokind = 'p'"),
        "0"
    );
}

#[test]
fn the_catalog_describes_them() {
    let (_d, mut s) = session(LOG);
    let sql = "SELECT proname, prokind, prorettype::regtype, pronargs, provolatile FROM pg_proc
               WHERE prokind = 'p'";
    assert_eq!(q(&mut s, sql), "note|p|void|2|v");
    let text = q(
        &mut s,
        "SELECT pg_get_functiondef(oid) FROM pg_proc WHERE proname = 'note'",
    );
    assert!(text.starts_with("CREATE OR REPLACE PROCEDURE public.note(line text, times integer DEFAULT 1)\n LANGUAGE plpgsql\nAS $procedure$"), "{text}");
    // It can be run as it is.
    run(&mut s, &text);
    assert_eq!(
        q(
            &mut s,
            "SELECT pg_get_function_result(oid) FROM pg_proc WHERE proname = 'note'"
        ),
        "~"
    );
}

#[test]
fn calls_in_triggers_functions_and_dynamic_sql() {
    let (_d, mut s) = session(LOG);
    run(
        &mut s,
        "CREATE TABLE t (id int PRIMARY KEY, n int);
         CREATE FUNCTION on_change() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN CALL note(TG_OP || ' ' || NEW.id); RETURN NEW; END $$;
         CREATE TRIGGER c BEFORE INSERT OR UPDATE ON t FOR EACH ROW EXECUTE FUNCTION on_change();
         INSERT INTO t VALUES (1, 1), (2, 2);
         UPDATE t SET n = 5 WHERE id = 2;
         CREATE FUNCTION dynamic(x text) RETURNS int LANGUAGE plpgsql AS $$
         BEGIN EXECUTE 'CALL note($1)' USING x; EXECUTE format('CALL note(%L)', x); RETURN 1; END $$;
         CREATE FUNCTION in_sql() RETURNS void LANGUAGE sql AS $$ CALL note('sql') $$;",
    );
    assert_eq!(q(&mut s, "SELECT dynamic('d')"), "1");
    run(&mut s, "SELECT in_sql()");
    assert_eq!(q(&mut s, LINES), "INSERT 1,INSERT 2,UPDATE 2,d,d,sql");
    run(
        &mut s,
        "CREATE FUNCTION stable_one() RETURNS int STABLE LANGUAGE plpgsql AS $$
         BEGIN CALL note('x'); RETURN 1; END $$",
    );
    assert_eq!(code(&mut s, "SELECT stable_one()"), "0A000");
}

#[test]
fn a_procedure_sees_what_it_and_others_did() {
    let (_d, mut s) = session(
        "CREATE TABLE t (n int);
         CREATE PROCEDURE grow() LANGUAGE plpgsql AS $$
         DECLARE c int;
         BEGIN
           SELECT count(*) INTO c FROM t;
           INSERT INTO t SELECT i FROM generate_series(1, c + 1) i;
           SELECT count(*) INTO c FROM t;
           INSERT INTO t VALUES (c * 100);
         END $$;
         BEGIN; INSERT INTO t VALUES (0); CALL grow(); CALL grow(); COMMIT;",
    );
    assert_eq!(q(&mut s, "SELECT count(*), max(n) FROM t"), "10|900");
}

#[test]
fn single_composite_out_defaulted_inout_and_search_path_isolation() {
    let (_d, mut s) = session(
        "CREATE TYPE pair AS (a int, b text);
         CREATE PROCEDURE make_pair(n int, OUT p pair) LANGUAGE plpgsql AS $$
         BEGIN
           IF n IS NULL THEN p := NULL; ELSE p := ROW(n, 'x' || n); END IF;
         END $$;
         CREATE PROCEDURE bump_default(INOUT n int DEFAULT 10) LANGUAGE plpgsql AS $$
         BEGIN n := n + 5; END $$;
         CREATE FUNCTION test_plpgsql_calls() RETURNS text LANGUAGE plpgsql AS $$
         DECLARE p pair; n int;
         BEGIN
           CALL make_pair(7, p);
           CALL bump_default();
           CALL bump_default(n);
           RETURN p.a || ':' || p.b || ':' || coalesce(n::text, 'null');
         END $$;",
    );
    // Single composite OUT parameter: non-null and NULL, top-level and PL/pgSQL.
    assert_eq!(q(&mut s, "CALL make_pair(3, NULL)"), "(3,x3)");
    assert_eq!(q(&mut s, "CALL make_pair(NULL, NULL)"), "~");
    assert_eq!(q(&mut s, "CALL bump_default()"), "15");
    assert_eq!(q(&mut s, "SELECT test_plpgsql_calls()"), "7:x7:null");

    // Procedure with SET search_path running SET / SET LOCAL inside its body must not leak
    // its function-level search_path on COMMIT or ROLLBACK.
    run(
        &mut s,
        "CREATE SCHEMA app; CREATE SCHEMA other;
         CREATE PROCEDURE mutate_path() LANGUAGE plpgsql SET search_path = app AS $$
         BEGIN
           SET search_path = other;
           SET LOCAL search_path = other;
         END $$;",
    );
    let before = q(&mut s, "SHOW search_path");
    run(&mut s, "BEGIN; CALL mutate_path(); ROLLBACK;");
    assert_eq!(q(&mut s, "SHOW search_path"), before);
    run(&mut s, "BEGIN; CALL mutate_path(); COMMIT;");
    assert_eq!(q(&mut s, "SHOW search_path"), before);
}
