//! What views read can't go or change without them. The answers of PostgreSQL to most of this are
//! in `kvist-db/tests/pg_parity/view_dependencies.sql`.

mod common;

use common::*;
use kvist_sql::Session;
use kvist_sql::catalog::{ViewSchema, view_catalog_key};
use kvist_store::KvistStore;

const STILL_NEEDED: &str = "2BP01";

fn view_def(s: &mut Session, view: &str) -> String {
    q(s, &format!("SELECT pg_get_viewdef('{view}')"))
}

fn views(s: &mut Session) -> String {
    q(
        s,
        "SELECT string_agg(viewname, ' ' ORDER BY viewname) FROM pg_views
         WHERE schemaname = 'public'",
    )
}

/// The names of the columns, and the rows.
fn answer(s: &mut Session, sql: &str) -> Result<(Vec<String>, String), String> {
    let result = s.execute_sql(sql).map_err(|e| e.to_string())?;
    let names = result[0].columns.iter().map(|c| c.name.clone()).collect();
    Ok((names, format!("{:?}", result[0].rows)))
}

fn stored(st: &KvistStore, name: &str) -> ViewSchema {
    let snapshot = st.read_branch("main").unwrap();
    let raw = snapshot.get(&view_catalog_key(name)).unwrap().unwrap();
    serde_json::from_slice(&raw).unwrap()
}

#[test]
fn only_the_columns_that_a_view_uses_are_kept() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c INT, d INT, e INT, f INT, unused INT);
         CREATE TABLE u (id INT, x INT, unused INT);
         INSERT INTO t VALUES (1, 2, 3, 4, 5, 6, 7, 8);
         INSERT INTO u VALUES (1, 2, 3);
         CREATE VIEW v AS SELECT a, count(*) OVER (PARTITION BY b) AS n FROM t
           WHERE c > (SELECT max(x) FROM u WHERE u.id = t.id) ORDER BY d;
         CREATE VIEW g AS SELECT sum(CASE WHEN e > 1 THEN 1 END) FROM t GROUP BY f HAVING max(f) > 0",
    );
    for column in ["id", "a", "b", "c", "d", "e", "f"] {
        let sql = format!("ALTER TABLE t DROP COLUMN {column}");
        assert_eq!(code(&mut s, &sql), STILL_NEEDED, "{sql}");
        let sql = format!("ALTER TABLE t ALTER COLUMN {column} TYPE BIGINT");
        assert_eq!(code(&mut s, &sql), "0A000", "{sql}");
    }
    for column in ["id", "x"] {
        let sql = format!("ALTER TABLE u DROP COLUMN {column}");
        assert_eq!(code(&mut s, &sql), STILL_NEEDED, "{sql}");
    }
    run(
        &mut s,
        "ALTER TABLE t ALTER COLUMN unused TYPE TEXT;
         ALTER TABLE t DROP COLUMN unused; ALTER TABLE u DROP COLUMN unused",
    );
    assert_eq!(q(&mut s, "SELECT * FROM v"), "2|1");
    assert_eq!(q(&mut s, "SELECT * FROM g"), "1");
}

#[test]
fn a_new_name_reaches_every_part_of_a_view() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT);
         CREATE TABLE u (id INT, a INT);
         INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y'), (3, 20, 'z');
         INSERT INTO u VALUES (1, 10), (2, 5), (4, 7)",
    );
    let queries = [
        "SELECT a, b FROM t ORDER BY a DESC, b",
        "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b",
        "SELECT a + 1 AS a FROM t ORDER BY a",
        "SELECT a, sum(id) AS n FROM t GROUP BY a HAVING min(a) > 1 ORDER BY 1",
        "SELECT t.a, u.a AS ua FROM t JOIN u ON t.id = u.id ORDER BY t.a",
        "SELECT id, a FROM t JOIN u USING (id, a)",
        "SELECT a, t.id AS t, u.id AS u FROM t LEFT JOIN u USING (a) ORDER BY 2",
        "SELECT a, t.id AS t, u.id AS u FROM t RIGHT JOIN u USING (a) ORDER BY 3",
        "SELECT a, t.id AS t, u.id AS u FROM t FULL JOIN u USING (a) ORDER BY 1, 2, 3",
        "SELECT * FROM t JOIN u USING (a)",
        "SELECT x.a, y.a AS other FROM t x JOIN t y ON x.id = y.id + 1 ORDER BY x.id",
        "SELECT b FROM t WHERE a IN (SELECT a FROM u) ORDER BY b",
        "SELECT b FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.a < t.a AND u.id = t.id)",
        "SELECT (SELECT max(a) FROM u WHERE a < t.a) AS a FROM t ORDER BY id",
        "WITH q AS (SELECT a, id FROM t) SELECT a FROM q WHERE id > 1",
        "WITH t AS (SELECT a FROM u) SELECT a FROM t ORDER BY a",
        "WITH RECURSIVE r AS (SELECT 1 AS a UNION ALL SELECT a + 1 FROM r WHERE a < 3)
         SELECT r.a, b FROM r JOIN t ON t.id = r.a ORDER BY 1",
        "SELECT q.a FROM (SELECT a FROM t) q ORDER BY q.a",
        "SELECT q.z FROM (SELECT a FROM t) AS q (z) ORDER BY z",
        "SELECT y, z FROM t AS q (x, y, z) ORDER BY x",
        "SELECT a FROM t UNION SELECT a FROM u ORDER BY a",
        "SELECT a FROM t EXCEPT SELECT a FROM u",
        "SELECT t.id, l.a FROM t, LATERAL (SELECT u.a FROM u WHERE u.a < t.a) l ORDER BY 1, 2",
        "SELECT (t).a FROM t ORDER BY id",
        "SELECT a, rank() OVER (ORDER BY a) AS r FROM t ORDER BY id",
        "SELECT a, rank() OVER w AS r FROM t WINDOW w AS (PARTITION BY a ORDER BY id) ORDER BY id",
        "SELECT string_agg(b, ',' ORDER BY a DESC, b) FILTER (WHERE a > 0) AS s FROM t",
        "SELECT CASE a WHEN 10 THEN 'ten' ELSE b END AS c FROM t ORDER BY id",
        "SELECT a AS b, b AS a FROM t ORDER BY a",
        "SELECT public.t.a FROM public.t ORDER BY 1",
        "SELECT * FROM t LIMIT (SELECT min(a) / 5 FROM u WHERE a > 5)",
        "SELECT id, (SELECT a FROM u UNION SELECT 3 FROM t t2 ORDER BY a DESC LIMIT 1) AS m FROM t
         ORDER BY id",
        "SELECT (q).* FROM (SELECT id, a FROM t) q ORDER BY 1",
        "WITH q AS (SELECT id, a FROM t) SELECT (q).*, count(q) OVER () AS n FROM q ORDER BY 1",
        "SELECT (x).* FROM t AS x (x1, x2, x3) ORDER BY 1",
        "SELECT 5 AS x, count(*) FROM t GROUP BY x",
        "SELECT ROW(t.*), ROW(t.a, u.*) AS r FROM t JOIN u ON t.id = u.id ORDER BY t.id",
        "SELECT t.id, count(u) AS n, count(u.*) FROM t LEFT JOIN u ON t.id = u.id GROUP BY t.id
         ORDER BY t.id",
        "SELECT t.id, (u).a FROM t LEFT JOIN u ON t.id = u.id ORDER BY t.id",
        "SELECT a FROM t LEFT JOIN (SELECT id AS i, a AS z FROM u) a ON a.i = t.id ORDER BY id",
        "SELECT a IN (SELECT a FROM u) AS known, count(*) FROM t GROUP BY known ORDER BY known",
        "SELECT lower(b) AS lower, count(*) FROM t GROUP BY lower ORDER BY lower",
        "SELECT a + 1 AS next, count(*) FROM t GROUP BY next ORDER BY next",
        "SELECT count(t.*), count(t) AS c FROM t",
        "SELECT a::text FROM t ORDER BY t.a DESC, id",
        "SELECT max(a) FROM (SELECT a FROM t)",
        "SELECT x.id, t.b FROM u x JOIN t ON x.a = t.a JOIN u USING (id)",
        "SELECT id, t.b, x.a FROM t FULL JOIN u USING (id) FULL JOIN u x USING (id) ORDER BY id",
        "SELECT id, count(*) FROM t FULL JOIN u USING (id) GROUP BY id ORDER BY id",
        "SELECT g, a FROM t JOIN generate_series(1, 3) g ON g = id ORDER BY g",
        "SELECT generate_series, unnest FROM generate_series(1, 2), unnest(ARRAY[7, 8]) ORDER BY 1, 2",
        "SELECT interval '1 day', date '2020-01-01' FROM t WHERE id = 1",
    ];
    let mut before = Vec::new();
    for (i, query) in queries.iter().enumerate() {
        run(&mut s, &format!("CREATE VIEW v{i} AS {query}"));
        let view = answer(&mut s, &format!("SELECT * FROM v{i}"));
        assert_eq!(view, answer(&mut s, query), "{query}");
        assert!(view.is_ok(), "{query}");
        before.push(view);
    }
    for change in [
        "ALTER TABLE t RENAME COLUMN a TO \"New a\"",
        "ALTER TABLE t RENAME COLUMN id TO a",
        "ALTER TABLE u RENAME COLUMN id TO key",
        "ALTER TABLE u RENAME TO \"select\"",
        "ALTER TABLE t RENAME TO u",
        "CREATE TABLE t (id TEXT, a TEXT, b TEXT)",
        "ALTER TABLE \"select\" RENAME COLUMN a TO b",
    ] {
        run(&mut s, change);
        for (i, query) in queries.iter().enumerate() {
            let after = answer(&mut s, &format!("SELECT * FROM v{i}"));
            assert_eq!(after, before[i], "{change}\n{query}");
        }
    }
    // The text of a view gives the same rows.
    for (i, query) in queries.iter().enumerate() {
        let def = view_def(&mut s, &format!("v{i}"));
        assert_eq!(answer(&mut s, &def), before[i], "{query}\n{def}");
    }
}

#[test]
fn names_keep_their_meaning_when_tables_get_more_columns() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT, a INT); CREATE TABLE u (id INT, b INT);
         INSERT INTO t VALUES (1, 2); INSERT INTO u VALUES (1, 3);
         CREATE VIEW v AS SELECT * FROM t;
         CREATE VIEW j AS SELECT a, b FROM t JOIN u ON t.id = u.id;
         CREATE VIEW n AS SELECT * FROM t JOIN u USING (id);
         CREATE VIEW e AS SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE a = 2);
         ALTER TABLE t ADD COLUMN b INT DEFAULT 7; ALTER TABLE u ADD COLUMN a INT DEFAULT 8",
    );
    assert_eq!(q(&mut s, "SELECT * FROM v"), "1|2");
    assert_eq!(q(&mut s, "SELECT * FROM j"), "2|3");
    assert_eq!(q(&mut s, "SELECT * FROM n"), "1|2|3");
    assert_eq!(q(&mut s, "SELECT * FROM e"), "2");
}

/// A name that was one thing when the view was made stays that.
#[test]
fn new_columns_do_not_capture_names() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE p (x INT); CREATE TABLE t (id INT, n INT); CREATE TABLE w (id INT, x INT);
         INSERT INTO p VALUES (5); INSERT INTO t VALUES (1, 5); INSERT INTO w VALUES (1, 9)",
    );
    let queries = [
        "SELECT to_jsonb(t) ->> 'n' AS n, count(t.*) AS c FROM t GROUP BY 1",
        "SELECT p.x, w.x AS wx FROM p JOIN t ON p.x = t.n JOIN w USING (id)",
        "SELECT id, p.x FROM t FULL JOIN w USING (id) CROSS JOIN p",
        "SELECT x FROM p WHERE EXISTS (SELECT 1 FROM t WHERE n = x)",
        "SELECT q, p.x FROM (SELECT n AS q FROM t), p",
        "SELECT generate_series AS g, unnest AS u FROM p, generate_series(1, 1), unnest(ARRAY[4])",
        "SELECT n * 2 AS y, count(*) AS c FROM t GROUP BY y",
        "SELECT 3 AS y, count(*) AS c FROM t GROUP BY y",
    ];
    let mut before = Vec::new();
    for (i, query) in queries.iter().enumerate() {
        run(&mut s, &format!("CREATE VIEW v{i} AS {query}"));
        before.push(answer(&mut s, query));
        assert!(before[i].is_ok(), "{query}: {:?}", before[i]);
    }
    run(
        &mut s,
        "ALTER TABLE t ADD COLUMN t INT; ALTER TABLE t ADD COLUMN x INT DEFAULT 1;
         ALTER TABLE t ADD COLUMN y INT DEFAULT 1; ALTER TABLE p ADD COLUMN id INT DEFAULT 77;
         ALTER TABLE p ADD COLUMN q INT; ALTER TABLE p ADD COLUMN unnest INT;
         ALTER TABLE p ADD COLUMN generate_series INT; ALTER TABLE t ADD COLUMN q INT",
    );
    for (i, query) in queries.iter().enumerate() {
        let after = answer(&mut s, &format!("SELECT * FROM v{i}"));
        assert_eq!(after, before[i], "{query}");
    }
}

/// `AS OF` reads the table with the name and the columns that it had.
#[test]
fn views_of_the_past_stay_as_they_were() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT, name TEXT); CREATE TABLE u (id INT, z INT);
         INSERT INTO t VALUES (1, 'a'); INSERT INTO u VALUES (1, 5)",
    );
    let pause = || std::thread::sleep(std::time::Duration::from_millis(20));
    pause();
    let before = q(&mut s, "SELECT clock_timestamp()::text");
    pause();
    run(
        &mut s,
        "ALTER TABLE t ADD COLUMN z INT; UPDATE t SET name = 'b'",
    );
    let queries = [
        ("SELECT * FROM t AS OF '@'", "1|a"),
        ("SELECT name FROM t AS OF '@'", "a"),
        (
            "SELECT o.name, u.z FROM t AS OF '@' o JOIN u USING (id)",
            "a|5",
        ),
        (
            "SELECT id, u.z FROM t AS OF '@' o LEFT JOIN u USING (id)",
            "1|5",
        ),
        (
            "SELECT z FROM u WHERE EXISTS (SELECT 1 FROM t AS OF '@' WHERE name = 'a')",
            "5",
        ),
    ];
    for (i, (query, rows)) in queries.iter().enumerate() {
        let query = query.replace('@', &before);
        assert_eq!(q(&mut s, &query), *rows, "{query}");
        run(&mut s, &format!("CREATE VIEW v{i} AS {query}"));
    }
    for change in [
        "ALTER TABLE t RENAME COLUMN name TO title",
        "ALTER TABLE u RENAME COLUMN id TO key",
        "ALTER TABLE t RENAME TO t2",
        "DROP TABLE t2",
    ] {
        run(&mut s, change);
        for (i, (query, rows)) in queries.iter().enumerate() {
            let sql = format!("SELECT * FROM v{i}");
            assert_eq!(q(&mut s, &sql), *rows, "{change}\n{query}");
        }
    }
}

#[test]
fn a_view_must_name_columns_that_exist() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT, a INT); CREATE TABLE u (id INT)",
    );
    for (query, state) in [
        ("SELECT nope FROM t", "42703"),
        ("SELECT t.nope FROM t", "42703"),
        ("SELECT id FROM t, u", "42702"),
        ("SELECT a FROM t WHERE nope > 1", "42703"),
        ("SELECT a FROM nope", "42P01"),
        ("SELECT nope.a FROM t", "42P01"),
        ("SELECT a FROM t ORDER BY nope", "42703"),
    ] {
        assert_eq!(
            code(&mut s, &format!("CREATE VIEW v AS {query}")),
            state,
            "{query}"
        );
    }
    assert_eq!(views(&mut s), "NULL");
}

#[test]
fn a_replaced_view_needs_what_its_new_query_reads() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT, a INT, b INT); CREATE TABLE u (id INT);
         CREATE VIEW v AS SELECT id FROM t WHERE a > 0;
         CREATE OR REPLACE VIEW v AS SELECT id FROM t WHERE b > 0;
         ALTER TABLE t DROP COLUMN a",
    );
    assert_eq!(code(&mut s, "ALTER TABLE t DROP COLUMN b"), STILL_NEEDED);
    run(
        &mut s,
        "CREATE OR REPLACE VIEW v AS SELECT id FROM u; DROP TABLE t",
    );
    assert_eq!(code(&mut s, "DROP TABLE u"), STILL_NEEDED);
}

#[test]
fn views_of_older_versions_are_kept_too() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT, email TEXT, n INT); INSERT INTO t VALUES (1, 'a', 5)",
    );
    store_views(&st, &[("v", "SELECT id, email FROM t")]);
    store_views(&st, &[("w", "SELECT email FROM v")]);
    store_views(&st, &[("stars", "SELECT * FROM t")]);
    // One that has been broken for long does not stop anything.
    store_views(&st, &[("broken", "SELECT gone FROM t WHERE id > 0")]);
    let mut s = sess(&st);
    assert!(stored(&st, "v").reads.is_none());
    assert_eq!(
        code(&mut s, "ALTER TABLE t DROP COLUMN email"),
        STILL_NEEDED
    );
    assert_eq!(code(&mut s, "ALTER TABLE t DROP COLUMN n"), STILL_NEEDED);
    // They follow it, and an upgrade may take a new type.
    run(&mut s, "ALTER TABLE t ALTER COLUMN email TYPE VARCHAR(9)");
    run(
        &mut s,
        "ALTER TABLE t RENAME COLUMN email TO contact; ALTER TABLE t RENAME TO people",
    );
    assert_eq!(q(&mut s, "SELECT id, email FROM v"), "1|a");
    assert_eq!(q(&mut s, "SELECT email FROM w"), "a");
    assert_eq!(q(&mut s, "SELECT email FROM stars"), "a");
    assert_eq!(code(&mut s, "SELECT * FROM broken"), "42703");
    // The change has bound them.
    assert!(stored(&st, "v").reads.is_some());
    run(&mut s, "ALTER TABLE people DROP COLUMN contact CASCADE");
    assert_eq!(views(&mut s), "broken");
    run(&mut s, "DROP TABLE people CASCADE");
    assert_eq!(views(&mut s), "NULL");
}

#[test]
fn sequences_of_views() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA app; CREATE SEQUENCE s;
         CREATE VIEW v AS SELECT nextval('s') AS n;
         CREATE VIEW w AS SELECT n FROM v;
         ALTER SEQUENCE s RENAME TO s2",
    );
    assert_eq!(q(&mut s, "SELECT * FROM v"), "1");
    run(&mut s, "ALTER SEQUENCE s2 SET SCHEMA app");
    assert_eq!(q(&mut s, "SELECT * FROM w"), "2");
    assert_eq!(code(&mut s, "DROP SEQUENCE app.s2"), STILL_NEEDED);
    assert_eq!(code(&mut s, "DROP SCHEMA app"), STILL_NEEDED);
    run(&mut s, "DROP SCHEMA app CASCADE");
    assert_eq!(views(&mut s), "NULL");

    // The one behind an identity column.
    run(
        &mut s,
        "CREATE TABLE i (id INT GENERATED ALWAYS AS IDENTITY, a INT);
         CREATE VIEW v AS SELECT last_value FROM i_id_seq",
    );
    let drop = "ALTER TABLE i ALTER COLUMN id DROP IDENTITY";
    assert_eq!(code(&mut s, drop), STILL_NEEDED);
    run(&mut s, &format!("DROP VIEW v; {drop}"));
}

#[test]
fn views_with_the_name_of_a_table_as_a_constant() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT); CREATE VIEW v AS SELECT 't'::regclass::text AS t;
         ALTER TABLE t RENAME TO \"T 2\"",
    );
    assert_eq!(q(&mut s, "SELECT t FROM v"), "\"T 2\"");
    assert_eq!(code(&mut s, "DROP TABLE \"T 2\""), STILL_NEEDED);
    run(&mut s, "DROP TABLE \"T 2\" CASCADE");
    assert_eq!(views(&mut s), "NULL");
}

/// A view and a change of what it reads can't both happen at the same time.
#[test]
fn a_new_view_conflicts_with_the_drop_of_what_it_reads() {
    for change in [
        "ALTER TABLE t DROP COLUMN a",
        "ALTER TABLE t DROP COLUMN a CASCADE",
        "ALTER TABLE t RENAME COLUMN a TO b",
        "ALTER TABLE t RENAME TO t2",
        "ALTER TABLE t ALTER COLUMN a TYPE TEXT",
        "DROP TABLE t",
        "DROP TABLE t CASCADE",
    ] {
        for view_first in [false, true] {
            let st = store();
            let (mut one, mut two) = (sess(&st), sess(&st));
            run(&mut one, "CREATE TABLE t (id INT, a INT)");
            let view = "CREATE VIEW v AS SELECT a FROM t";
            let (first, second) = match view_first {
                true => (view, change),
                false => (change, view),
            };
            run(&mut one, "BEGIN");
            run(
                &mut two,
                "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT * FROM t",
            );
            run(&mut one, first);
            run(&mut one, "COMMIT");
            let done = two
                .execute_sql(second)
                .and_then(|_| two.execute_sql("COMMIT"));
            if done.is_err() {
                let _ = two.execute_sql("ROLLBACK");
            }
            // Whatever happened, there is no view that does not work.
            let mut s = sess(&st);
            let state = code(&mut s, "SELECT * FROM v");
            let has_view = views(&mut s) == "v";
            assert_eq!(
                state,
                if has_view { "ok" } else { "42P01" },
                "{first}, {second}"
            );
        }
    }
}

#[test]
fn views_follow_changes_in_their_own_transaction() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "BEGIN; CREATE TABLE t (id INT, a INT); INSERT INTO t VALUES (1, 2);
         CREATE VIEW v AS SELECT a FROM t; ALTER TABLE t RENAME COLUMN a TO b;
         ALTER TABLE t RENAME TO u; CREATE VIEW w AS SELECT a FROM v; COMMIT",
    );
    assert_eq!(q(&mut s, "SELECT a FROM w"), "2");
    assert_eq!(code(&mut s, "ALTER TABLE u DROP COLUMN b"), STILL_NEEDED);
}

/// Each error is about the first table that something else needs, with all that needs it.
#[test]
fn dropping_tables_whose_sequences_are_used() {
    let session = || {
        let mut s = sess(&store());
        s.execute_sql(
            "CREATE SCHEMA app; CREATE TABLE a (id SERIAL PRIMARY KEY);
             CREATE TABLE app.b (id SERIAL PRIMARY KEY); CREATE TABLE plain (id INT);
             CREATE TABLE c (x INT DEFAULT nextval('app.b_id_seq'), y INT DEFAULT nextval('a_id_seq'),
                 z INT DEFAULT nextval('app.b_id_seq'));
             CREATE VIEW v AS SELECT nextval('app.b_id_seq') AS n; CREATE VIEW w AS SELECT n FROM v;
             CREATE VIEW other AS SELECT x FROM c",
        )
        .unwrap();
        s
    };
    let error = |s: &mut Session, sql: &str| match s.execute_sql(sql).unwrap_err() {
        e if e.sqlstate() == STILL_NEEDED => format!("{e:?}"),
        e => panic!("{e:?}"),
    };
    let on_b = "default value for column x of table c depends on sequence app.b_id_seq
default value for column z of table c depends on sequence app.b_id_seq
view v depends on sequence app.b_id_seq
view w depends on view v"
        .replace('\n', "\\n");
    let mut s = session();
    for sql in ["DROP TABLE plain, app.b, a", "DROP TABLE app.b"] {
        let e = error(&mut s, sql);
        assert!(e.contains("cannot drop table app.b because"), "{e}");
        assert!(e.contains(&on_b), "{e}");
    }
    let e = error(&mut s, "DROP TABLE plain, a, app.b");
    assert!(e.contains("cannot drop table a because"), "{e}");
    assert!(
        e.contains("column y of table c depends on sequence a_id_seq"),
        "{e}"
    );
    assert!(!e.contains("b_id_seq"), "{e}");
    s.execute_sql("ALTER TABLE c ALTER x DROP DEFAULT, ALTER y DROP DEFAULT, ALTER z DROP DEFAULT")
        .unwrap();
    let e = error(&mut s, "DROP TABLE a, app.b");
    assert!(e.contains("cannot drop table app.b because"), "{e}");
    assert!(!e.contains("default value"), "{e}");
    assert_eq!(views(&mut s), "other v w");

    for sql in [
        "DROP TABLE a, plain, app.b CASCADE",
        "DROP SCHEMA app CASCADE",
    ] {
        let mut s = session();
        s.execute_sql(sql).unwrap();
        assert_eq!(views(&mut s), "other", "{sql}");
        s.execute_sql("INSERT INTO c (y) VALUES (1)").unwrap();
        assert_eq!(
            q(&mut s, "SELECT x IS NULL AND z IS NULL FROM c"),
            "t",
            "{sql}"
        );
    }
}
