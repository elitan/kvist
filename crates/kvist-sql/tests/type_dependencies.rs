//! What uses a type when it changes or goes, where the scripts in `pg_parity` can't tell.

mod common;
use common::{code, q, run, sess, store};

/// Whoever is first, nothing is left that needs a type or table that is gone.
#[test]
fn new_objects_conflict_with_changes_of_their_types() {
    let users = [
        ("CREATE TABLE n (x e)", "INSERT INTO n VALUES ('a')"),
        ("CREATE TABLE n (x c)", "INSERT INTO n VALUES (ROW('a'))"),
        ("CREATE TYPE n AS (x e)", "SELECT ROW('a')::n"),
        ("CREATE VIEW n AS SELECT 'a'::e AS x", "SELECT * FROM n"),
        (
            "CREATE FUNCTION n(x e) RETURNS text LANGUAGE sql AS 'SELECT x::text'",
            "SELECT n('a')",
        ),
        (
            "CREATE FUNCTION n(x r) RETURNS int LANGUAGE sql AS 'SELECT x.id'",
            "SELECT n(NULL)",
        ),
    ];
    for change in [
        "DROP TYPE e CASCADE",
        "DROP TYPE c",
        "ALTER TYPE e RENAME TO e2",
        "ALTER TYPE c RENAME TO c2",
        "DROP TABLE r",
        "ALTER TABLE r RENAME TO r2",
    ] {
        for (create, using) in users {
            for change_first in [false, true] {
                let st = store();
                let (mut one, mut two) = (sess(&st), sess(&st));
                run(
                    &mut one,
                    "CREATE TYPE e AS ENUM ('a', 'b'); CREATE TYPE c AS (x e);
                     CREATE TABLE r (id INT)",
                );
                let (first, second) = match change_first {
                    true => (change, create),
                    false => (create, change),
                };
                run(
                    &mut two,
                    "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT * FROM r",
                );
                run(&mut one, first);
                let done = two
                    .execute_sql(second)
                    .and_then(|_| two.execute_sql("COMMIT"));
                if done.is_err() {
                    let _ = two.execute_sql("ROLLBACK");
                }
                let mut s = sess(&st);
                let state = code(&mut s, using);
                // It was never made, or went along with the type.
                let is_missing = ["42P01", "42704", "42883"].contains(&state);
                let has_it = q(
                    &mut s,
                    "SELECT (SELECT count(*) FROM pg_class WHERE relname = 'n')
                          + (SELECT count(*) FROM pg_proc WHERE proname = 'n')",
                ) != "0";
                assert!(
                    if has_it { state == "ok" } else { is_missing },
                    "{first}, {second}: {state}"
                );
            }
        }
    }
}

#[test]
fn a_rollback_brings_everything_back() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE e AS ENUM ('b', 'a');
         CREATE TYPE c AS (k e, n INT);
         CREATE TABLE t (id INT, v c DEFAULT ROW('a', 9)::c, CHECK ((v).k > 'b'));
         CREATE INDEX i ON t (v);
         CREATE FUNCTION f(x e DEFAULT 'a') RETURNS text LANGUAGE sql AS 'SELECT x::text';
         INSERT INTO t VALUES (1, ROW('a', 1)), (2, ROW('a', 2));",
    );
    for change in [
        "DROP TYPE e CASCADE",
        "ALTER TYPE e RENAME VALUE 'a' TO 'z'",
        "ALTER TYPE e RENAME TO e2",
        "ALTER TYPE c RENAME TO c2",
        "DROP TYPE c CASCADE",
    ] {
        run(&mut s, &format!("BEGIN; SAVEPOINT p; {change}"));
        run(&mut s, "ROLLBACK TO p; COMMIT");
        assert_eq!(q(&mut s, "SELECT id FROM t WHERE v = ROW('a', 2)::c"), "2");
        assert_eq!(q(&mut s, "SELECT f()"), "a", "{change}");
        assert_eq!(
            code(&mut s, "INSERT INTO t VALUES (3, ROW('b', 1))"),
            "23514"
        );
    }
}

/// PostgreSQL keeps such rows and only stops new ones. Here every key of a unique index is there once.
#[test]
fn rows_that_only_differ_in_a_dropped_field_keep_their_type() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE e AS ENUM ('a', 'b');
         CREATE TYPE c AS (n INT, k e);
         CREATE TABLE t (v c PRIMARY KEY);
         INSERT INTO t VALUES (ROW(1, 'a')), (ROW(1, 'b'));",
    );
    assert_eq!(code(&mut s, "DROP TYPE e CASCADE"), "0A000");
    assert_eq!(q(&mut s, "SELECT * FROM t ORDER BY v"), "(1,a);(1,b)");
    run(
        &mut s,
        "DELETE FROM t WHERE (v).k = 'a'; DROP TYPE e CASCADE",
    );
    assert_eq!(q(&mut s, "SELECT * FROM t WHERE v = ROW(1)::c"), "(1)");
}

/// A function on the rows of a view that reads what the function returns.
#[test]
fn cycles_of_functions_and_views_can_be_dropped() {
    for drop in ["DROP TABLE t CASCADE", "DROP VIEW v CASCADE"] {
        let st = store();
        let mut s = sess(&st);
        run(
            &mut s,
            "CREATE TABLE t (a INT);
             CREATE VIEW v AS SELECT a FROM t;
             CREATE FUNCTION f(x v) RETURNS SETOF v LANGUAGE sql AS 'SELECT * FROM v';
             CREATE OR REPLACE VIEW v AS SELECT a, (SELECT count(*) FROM f(NULL)) AS n FROM t;",
        );
        assert_eq!(code(&mut s, drop.trim_end_matches(" CASCADE")), "2BP01");
        run(&mut s, drop);
        assert_eq!(
            q(&mut s, "SELECT count(*) FROM pg_proc WHERE proname = 'f'"),
            "0"
        );
        assert_eq!(code(&mut s, "SELECT * FROM v"), "42P01");
    }
}

/// Types that are only in an expression of the new object.
#[test]
fn open_transactions_notice_that_types_in_expressions_change() {
    for create in [
        "ALTER TABLE t ADD CHECK (x <> 'a'::e::text)",
        "ALTER TABLE t ALTER x SET DEFAULT 'a'::e::text",
        "CREATE TABLE n (x TEXT, y TEXT GENERATED ALWAYS AS (coalesce(x, (ROW('a')::c).x::text)) STORED)",
        "CREATE INDEX n ON t (x) WHERE x <> 'a'::e::text",
        "CREATE TRIGGER n BEFORE INSERT ON t FOR EACH ROW WHEN (NEW.x <> 'a'::e::text)
         EXECUTE FUNCTION tr()",
        "CREATE FUNCTION n(x TEXT DEFAULT 'a'::e::text) RETURNS text LANGUAGE sql AS 'SELECT x'",
        "CREATE VIEW n AS SELECT 'a'::e::text AS x",
        "CREATE VIEW n AS SELECT id FROM k WHERE v = 'a'",
        "CREATE VIEW n AS SELECT id FROM kv WHERE v = 'a'",
    ] {
        for change in [
            "DROP TYPE e CASCADE",
            "ALTER TYPE e RENAME TO e2",
            "ALTER TYPE e RENAME VALUE 'a' TO 'z'",
        ] {
            let st = store();
            let (mut one, mut two) = (sess(&st), sess(&st));
            run(
                &mut one,
                "CREATE TYPE e AS ENUM ('a', 'b');
                 CREATE TYPE c AS (x e);
                 CREATE TABLE t (id INT, x TEXT);
                 CREATE TABLE k (id INT, v e);
                 CREATE VIEW kv AS SELECT * FROM k;
                 CREATE FUNCTION tr() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'",
            );
            run(&mut two, "BEGIN");
            run(&mut two, create);
            run(&mut one, change);
            assert_eq!(code(&mut two, "COMMIT"), "40001", "{create}, {change}");
            run(&mut one, "INSERT INTO t VALUES (1, 'a')");
        }
    }
}

/// Older versions did not rename all labels.
#[test]
fn a_label_that_is_gone_does_not_stop_changes_of_other_types() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE e AS ENUM ('gone', 'b');
         CREATE TYPE o AS ENUM ('x', 'y');
         CREATE TYPE c AS (k o);
         CREATE TABLE t (id INT, k e, CHECK (id > 0 OR k > 'gone'));
         CREATE TABLE u (o o, CHECK (o < 'y'));
         INSERT INTO t VALUES (1, 'b')",
    );
    let key = kvist_sql::catalog::table_catalog_key("t");
    let entry = st.get("main", &key).unwrap().unwrap();
    run(&mut s, "ALTER TYPE e RENAME VALUE 'gone' TO 'a'");
    st.put("main", key, entry).unwrap();
    let mut s = sess(&st);
    run(
        &mut s,
        "ALTER TYPE o ADD VALUE 'w' BEFORE 'x';
         ALTER TYPE o RENAME VALUE 'x' TO 'xx';
         ALTER TYPE o RENAME TO o2;
         ALTER TYPE c RENAME TO c2;
         ALTER TYPE e ADD VALUE 'c';
         INSERT INTO u VALUES ('w'), ('xx');
         INSERT INTO t VALUES (2, 'c')",
    );
    assert_eq!(q(&mut s, "SELECT * FROM u ORDER BY o"), "w;xx");
}
