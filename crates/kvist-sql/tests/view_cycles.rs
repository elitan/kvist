//! Views that read themselves. PostgreSQL 18 lets them be made and fails with `42P17` when they
//! are used; here `CREATE VIEW` fails with that error. Older databases can still have some.

mod common;

use common::*;
use kvist_sql::{Session, parse_one};

/// The stack of a server thread.
fn on_a_small_stack(f: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(f)
        .unwrap()
        .join()
        .unwrap();
}

#[track_caller]
fn is_cycle(s: &mut Session, name: &str, sql: &str) {
    let e = s.execute_sql(sql).expect_err(sql);
    let message = format!("infinite recursion detected in rules for relation \"{name}\"");
    assert_eq!((e.sqlstate(), e.to_string()), ("42P17", message), "{sql}");
}

/// What a client gets to know about a query before it runs.
fn describe(s: &Session, sql: &str) -> usize {
    let stmt = parse_one(sql).unwrap();
    let _ = s.parameter_types(&stmt, &[]);
    s.describe(&stmt, &[]).len()
}

/// All that looks up the columns of every view.
const CATALOG: [&str; 7] = [
    "SELECT relname, relnatts FROM pg_class",
    "SELECT attrelid, attname, atttypid FROM pg_attribute",
    "SELECT a.attname FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid",
    "SELECT * FROM information_schema.columns",
    "SELECT * FROM information_schema.tables",
    "SELECT * FROM pg_views",
    "SELECT pg_get_viewdef(oid) FROM pg_class WHERE relkind = 'v'",
];

#[test]
fn a_view_cannot_be_made_to_read_itself() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (a INT); INSERT INTO t VALUES (1);
         CREATE VIEW v AS SELECT 1 AS a;
         CREATE VIEW v1 AS SELECT 1 AS a;
         CREATE VIEW v2 AS SELECT * FROM v1;
         CREATE VIEW v3 AS SELECT a FROM t WHERE a IN (SELECT a FROM v2);",
    );
    for query in [
        "SELECT * FROM v",
        "SELECT * FROM public.V",
        "SELECT a FROM t UNION ALL SELECT a FROM v",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM v)",
        "SELECT (SELECT max(a) FROM v) AS a",
        "SELECT t.a FROM t JOIN v ON v.a = t.a",
        "SELECT t.a FROM t JOIN t u ON u.a = (SELECT max(a) FROM v)",
        "SELECT a FROM (SELECT a FROM v) x",
        "SELECT a FROM t ORDER BY (SELECT max(a) FROM v)",
        "WITH x AS (SELECT * FROM v) SELECT * FROM x",
        "WITH v AS (SELECT * FROM v) SELECT * FROM v",
    ] {
        is_cycle(&mut s, "v", &format!("CREATE OR REPLACE VIEW v AS {query}"));
    }
    is_cycle(
        &mut s,
        "v1",
        "CREATE OR REPLACE VIEW v1 AS SELECT * FROM v2",
    );
    is_cycle(
        &mut s,
        "v1",
        "CREATE OR REPLACE VIEW v1 AS SELECT * FROM v3",
    );
    // Those from before are still there.
    assert_eq!(q(&mut s, "SELECT v.a, v3.a FROM v, v3"), "1|1");

    // Not a cycle if there was nothing with this name.
    assert_eq!(code(&mut s, "CREATE VIEW n AS SELECT * FROM n"), "42P01");
    // Older versions could drop a view that others read.
    store_views(&st, &[("old", "SELECT * FROM gone")]);
    is_cycle(&mut s, "gone", "CREATE VIEW gone AS SELECT * FROM old");

    // Also when all of it happens in a transaction.
    run(&mut s, "BEGIN; CREATE VIEW x AS SELECT 1 AS a");
    run(&mut s, "CREATE VIEW y AS SELECT * FROM x");
    is_cycle(&mut s, "x", "CREATE OR REPLACE VIEW x AS SELECT * FROM y");
    run(&mut s, "ROLLBACK");
}

#[test]
fn the_same_name_can_mean_something_else() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE SCHEMA app; CREATE SEQUENCE s; CREATE TABLE users (id INT); INSERT INTO users VALUES (7);
         CREATE VIEW v AS SELECT 1 AS a;
         CREATE OR REPLACE VIEW v AS WITH v AS (SELECT 2 AS a) SELECT * FROM v;
         CREATE VIEW app.users AS SELECT * FROM public.users;
         CREATE VIEW app.v AS SELECT * FROM v;
         CREATE VIEW r AS WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3)
             SELECT * FROM r;
         CREATE VIEW a AS SELECT * FROM v;
         CREATE VIEW b AS SELECT x.a FROM a x JOIN a y ON x.a = y.a JOIN v ON v.a = x.a;
         CREATE OR REPLACE VIEW a AS SELECT a FROM v;",
    );
    assert_eq!(q(&mut s, "SELECT * FROM app.v"), "2");
    assert_eq!(q(&mut s, "SELECT * FROM app.users"), "7");
    assert_eq!(q(&mut s, "SELECT * FROM r"), "1;2;3");
    assert_eq!(q(&mut s, "SELECT * FROM b"), "2");
    // Here `users` is still the table when the view is made.
    run(
        &mut s,
        "DROP VIEW app.users; SET search_path = app, public;
         CREATE VIEW app.users AS SELECT * FROM users;
         CREATE VIEW app.s AS SELECT last_value FROM s; SET search_path = public",
    );
    assert_eq!(q(&mut s, "SELECT * FROM app.users"), "7");
}

#[test]
fn stored_cycles_do_not_stop_the_server() {
    on_a_small_stack(|| {
        let st = store();
        run(
            &mut sess(&st),
            "CREATE TABLE t (a INT); INSERT INTO t VALUES (1); CREATE VIEW ok AS SELECT a FROM t",
        );
        store_views(
            &st,
            &[
                ("v", "SELECT * FROM v"),
                ("v1", "SELECT * FROM v2"),
                ("v2", "SELECT * FROM v1"),
                ("w", "SELECT x.a FROM w x, w y, v1 z"),
                ("e", "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM e)"),
                ("j", "SELECT * FROM (t JOIN j ON true)"),
                ("c", "WITH x AS (SELECT * FROM c) SELECT * FROM x"),
                ("u", "SELECT a FROM t UNION SELECT a FROM u"),
            ],
        );
        let mut s = sess(&st);
        for sql in CATALOG {
            run(&mut s, sql);
        }
        let sql = "SELECT attname FROM pg_attribute WHERE attrelid = 'ok'::regclass";
        assert_eq!(q(&mut s, sql), "a");
        assert_eq!(q(&mut s, "SELECT count(*) FROM pg_views"), "9");
        for view in ["v", "v1", "v2", "w", "e", "j", "c", "u"] {
            let sql = format!("SELECT * FROM {view}");
            assert_eq!(code(&mut s, &sql), "42P17");
            describe(&s, &format!("{sql} WHERE a = $1"));
            run(
                &mut s,
                &format!("CREATE VIEW on_{view} AS SELECT 1 FROM t, {view}"),
            );
        }
        // They can be repaired.
        run(
            &mut s,
            "CREATE OR REPLACE VIEW v AS SELECT 1 AS a; DROP VIEW w CASCADE",
        );
        assert_eq!(q(&mut s, "SELECT * FROM v"), "1");
    });
}

/// PostgreSQL allows this, as only the type of the rows is used.
#[test]
fn a_view_can_call_a_function_that_returns_its_rows() {
    on_a_small_stack(|| {
        let mut s = sess(&store());
        run(
            &mut s,
            "CREATE VIEW v AS SELECT 1 AS a;
             CREATE FUNCTION f() RETURNS SETOF v LANGUAGE sql AS 'SELECT 2'",
        );
        assert_eq!(
            code(&mut s, "CREATE OR REPLACE VIEW v AS SELECT * FROM f()"),
            "ok"
        );
        assert_eq!(q(&mut s, "SELECT * FROM v"), "2");
        describe(&s, "SELECT * FROM v");
        for sql in CATALOG {
            run(&mut s, sql);
        }
    });
}

#[test]
fn deep_chains_of_views_do_not_stop_the_server() {
    on_a_small_stack(|| {
        let mut s = sess(&store());
        let nested = format!(
            "{}SELECT a FROM v0{}",
            "SELECT a FROM (".repeat(12),
            ") x".repeat(12)
        );
        run(
            &mut s,
            "CREATE TABLE t (a VARCHAR(9)); CREATE VIEW v0 AS SELECT a FROM t",
        );
        for i in 1..=20 {
            let query = match i % 3 {
                0 => format!("SELECT x.a FROM v{} x, v{} y", i - 1, i - 1),
                1 => format!("SELECT * FROM v{}", i - 1),
                _ => nested.replace("v0", &format!("v{}", i - 1)),
            };
            run(&mut s, &format!("CREATE VIEW v{i} AS {query}"));
        }
        for sql in CATALOG {
            run(&mut s, sql);
        }
        let sql = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'v9'::regclass";
        assert_eq!(q(&mut s, sql), "character varying(9)");
        assert_eq!(code(&mut s, "SELECT * FROM v20"), "42P17");
        describe(&s, "SELECT * FROM v20 WHERE a = $1");
        assert_eq!(describe(&s, "SELECT * FROM v9 WHERE a = $1"), 1);

        // Functions between the views do not hide how many there are.
        run(&mut s, "CREATE VIEW w0 AS SELECT a FROM t");
        for i in 1..=20 {
            let (of, query) = (
                i - 1,
                match i % 4 {
                    0 => nested.replace("v0", &format!("f{}()", i - 1)),
                    _ => format!("SELECT a FROM f{}()", i - 1),
                },
            );
            let sql = format!(
                "CREATE FUNCTION f{of}() RETURNS SETOF w{of} LANGUAGE sql AS 'SELECT a FROM t';
                 CREATE VIEW w{i} AS {query}"
            );
            run(&mut s, &sql);
        }
        assert_eq!(describe(&s, "SELECT * FROM w5 WHERE a = $1"), 1);
        describe(&s, "SELECT * FROM w20 WHERE a = $1");
        run(&mut s, "SELECT attname FROM pg_attribute");
    });
}
