//! Conditions on views and subqueries in `FROM` reach the tables inside, and never change a result.

mod common;

use common::*;
use kvist_sql::{Session, Value};
use kvist_store::KvistStore;

/// Small deterministic random numbers.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % n as u64) as usize
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }
}

/// Column names and types, and the rows as text, or the error.
fn outcome(s: &mut Session, sql: &str) -> Result<(Vec<String>, Vec<String>), String> {
    let done = s.execute_sql(sql);
    let mut done = done.map_err(|e| format!("{} {e}", e.sqlstate()))?;
    let last = done.pop().unwrap();
    let columns = (last.columns.iter()).map(|c| format!("{} {:?}", c.name, c.data_type));
    let rows = last.rows.iter().map(|r| format!("{r:?}"));
    Ok((columns.collect(), rows.collect()))
}

fn value(s: &mut Session, sql: &str) -> String {
    let done = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let rows = &done.last().unwrap().rows;
    let row = |r: &Vec<Value>| {
        r.iter()
            .map(Value::to_pg_text)
            .collect::<Vec<_>>()
            .join("|")
    };
    rows.iter().map(row).collect::<Vec<_>>().join(",")
}

fn explain(s: &mut Session, sql: &str) -> String {
    let done = s.execute_sql(&format!("EXPLAIN {sql}")).unwrap();
    (done[0].rows.iter())
        .map(|r| r[0].to_pg_text() + "\n")
        .collect()
}

/// Pages looked at by a query.
fn pages(s: &mut Session, st: &KvistStore, sql: &str) -> u64 {
    value(s, sql); // the schema is cached from now on
    let before = st.stats();
    value(s, sql);
    let after = st.stats();
    after.cache_hits + after.cache_misses - before.cache_hits - before.cache_misses
}

const TABLES: &str = "
    CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
    CREATE TABLE a (id INT PRIMARY KEY, k INT, num NUMERIC, t TEXT, f FLOAT8, d DATE, m mood, j JSONB);
    CREATE INDEX a_k ON a (k);
    CREATE INDEX a_t ON a (lower(t));
    CREATE INDEX a_num ON a (num);
    CREATE TABLE b (id BIGINT PRIMARY KEY, a_id INT, k INT, t TEXT);
    CREATE INDEX b_a ON b (a_id);
    CREATE TABLE e (id INT PRIMARY KEY, k INT, t TEXT)";

/// Each has the columns `x` (a whole number), `y` (a number) and `s` (a text), and maybe others.
const VIEWS: &[&str] = &[
    "SELECT id AS x, k AS y, t AS s, num, m, d FROM a",
    "SELECT k AS x, id AS y, t AS s, f, j FROM a WHERE k <> 3",
    "SELECT id AS x, num AS y, lower(t) AS s, k + 1 AS id FROM a",
    "SELECT id + 0 AS x, coalesce(k, -1) AS y, 'c' AS s FROM a WHERE num > 0",
    "SELECT id AS x, 1 AS y, CASE WHEN k > 2 THEN 'hi' ELSE t END AS s FROM a",
    "SELECT a.id AS x, b.k AS y, b.t AS s FROM a JOIN b ON b.a_id = a.id",
    "SELECT a.id AS x, b.k AS y, b.t AS s FROM a LEFT JOIN b ON b.a_id = a.id",
    "SELECT b.id AS x, a.k AS y, a.t AS s FROM a RIGHT JOIN b ON b.a_id = a.id",
    "SELECT a.id AS x, b.k AS y, a.t AS s FROM a FULL JOIN b ON b.a_id = a.id",
    "SELECT id AS x, a.k AS y, e.t AS s FROM a FULL JOIN e USING (id)",
    "SELECT a.k AS x, b.k AS y, b.t AS s FROM a, b WHERE a.id = b.a_id AND a.k > 1",
    "SELECT k AS x, count(*) AS y, max(t) AS s FROM a GROUP BY k",
    "SELECT k AS x, sum(num) AS y, lower(t) AS s FROM a GROUP BY k, lower(t)",
    "SELECT count(*) AS x, num AS y, num::text AS s FROM a GROUP BY num",
    "SELECT a.k AS x, count(b.id) AS y, a.t AS s FROM a LEFT JOIN b ON b.a_id = a.id GROUP BY 1, a.t",
    "SELECT k AS x, count(*) AS y, 'g' AS s FROM a GROUP BY 1 HAVING count(*) > 1",
    "SELECT count(*) AS x, sum(k) AS y, 'all' AS s FROM a",
    "SELECT DISTINCT k AS x, num AS y, t AS s FROM a",
    "SELECT DISTINCT ON (k) k AS x, id AS y, t AS s FROM a ORDER BY k, id",
    "SELECT id AS x, row_number() OVER (ORDER BY id) AS y, t AS s FROM a",
    "SELECT id AS x, k AS y, t AS s FROM a ORDER BY k, id LIMIT 7",
    "SELECT id AS x, k AS y, t AS s FROM a ORDER BY id OFFSET 3",
    "SELECT id AS x, k AS y, t AS s FROM a ORDER BY t, id",
    "SELECT id AS x, generate_series(1, 2) AS y, t AS s FROM a",
    "SELECT id AS x, k AS y, t AS s FROM a UNION ALL SELECT id, k, t FROM b",
    "SELECT id AS x, k AS y, t AS s FROM a UNION SELECT id, k, t FROM e",
    "SELECT id AS x, num AS y, t AS s FROM a UNION SELECT id, k, 'lit' FROM a",
    "SELECT k AS x, k AS y, t AS s FROM a EXCEPT SELECT k, k, t FROM b",
    "SELECT k AS x, k AS y, t AS s FROM a EXCEPT ALL SELECT k, k, t FROM b",
    "SELECT k AS x, k AS y, t AS s FROM a INTERSECT SELECT k, k, t FROM b",
    "SELECT id AS x, (SELECT count(*) FROM b WHERE b.a_id = a.id) AS y, t AS s FROM a",
    "SELECT id AS x, k AS y, t AS s FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id)",
    "WITH w AS (SELECT * FROM a WHERE k > 1) SELECT id AS x, k AS y, t AS s FROM w",
    "SELECT x, y, s FROM (SELECT id AS x, k AS y, t AS s FROM a WHERE k < 6) q WHERE y > 0",
    "SELECT q.x, c.k AS y, q.s FROM (SELECT id AS x, t AS s FROM a) q JOIN b c ON c.a_id = q.x",
];

fn fill(s: &mut Session, r: &mut Rng, rows: usize) {
    let mut insert = |table: &str, values: &dyn Fn(&mut Rng, usize) -> String| {
        if rows == 0 {
            return;
        }
        let rows: Vec<String> = (1..=rows).map(|i| format!("({})", values(r, i))).collect();
        run(
            s,
            &format!("INSERT INTO {table} VALUES {}", rows.join(", ")),
        );
    };
    let int = |r: &mut Rng| {
        r.pick(&["NULL", "0", "1", "2", "3", "4", "5", "6", "7"])
            .to_string()
    };
    let text = |r: &mut Rng| {
        r.pick(&["NULL", "''", "'a'", "'A'", "'b'", "'2'", "'hi'"])
            .to_string()
    };
    insert("a", &|r, i| {
        let num = r.pick(&["NULL", "1", "1.0", "1.00", "2.5", "2.50", "-1", "0"]);
        let f = r.pick(&["NULL", "'-0'", "0", "'NaN'", "1.5"]);
        let d = r.pick(&["NULL", "'2024-01-01'", "'2024-01-02'"]);
        let m = r.pick(&["NULL", "'sad'", "'ok'", "'happy'"]);
        let j = r.pick(&["NULL", "'1'", "'1.0'", "'{\"a\": 1}'"]);
        format!("{i}, {}, {num}, {}, {f}, {d}, {m}, {j}", int(r), text(r))
    });
    insert("b", &|r, i| {
        format!("{i}, {}, {}, {}", r.below(rows + 3), int(r), text(r))
    });
    insert("e", &|r, i| format!("{i}, {}, {}", int(r), text(r)));
}

fn condition(r: &mut Rng, q: &str) -> String {
    let n = r.below(9);
    let ints = [
        format!("{q}x = {n}"),
        format!("{q}x IN ({n}, {}, 40)", n + 2),
        format!("{q}x BETWEEN {n} AND {}", n + 3),
        format!("{q}x > {n} AND {q}y < 5"),
        format!("{q}y = {n}"),
        format!("{q}y = {n}.0"),
        format!("{q}y::text = '1.0'"),
        format!("{q}y IS NULL"),
        format!("{q}s = 'a'"),
        format!("{q}s IN ('a', 'hi', 'c', 'lit')"),
        format!("lower({q}s) = 'a'"),
        format!("{q}s IS NOT NULL AND {q}x = {n}"),
        format!("{q}x = {n} OR {q}s = 'b'"),
        format!("{q}x = {n} AND {q}x IN (SELECT k FROM e)"),
        format!("{q}x = (SELECT max(e.k) FROM e WHERE e.id < {q}x)"),
        format!("10 / {q}x > 1"),
        format!("{q}x <> 0 AND 10 / {q}x > 1"),
        format!("{q}s = {n}"),
        format!("{q}x = '{n}'"),
        format!("coalesce({q}y, 0) = {}", n % 3),
        format!("NOT ({q}x = {n})"),
        "false".to_string(),
        "true".to_string(),
    ];
    ints[r.below(ints.len())].clone()
}

/// A statement with `{}` where the view goes, which is called `v` there.
fn statement(r: &mut Rng) -> String {
    let q = r.pick(&["", "v."]);
    let (c, on_view) = (condition(r, q), condition(r, "v."));
    match r.below(16) {
        0 => format!("SELECT * FROM {{}} WHERE {c}"),
        1 => format!("SELECT {q}x, {q}s AS y FROM {{}} WHERE {c} ORDER BY {q}x, {q}s, {q}y"),
        2 => format!("SELECT count(*), sum({q}x) FROM {{}} WHERE {c}"),
        3 => format!("SELECT {q}s, count(*) AS n FROM {{}} WHERE {c} GROUP BY {q}s ORDER BY n, 1"),
        4 => "SELECT v.* FROM {} ORDER BY x, y, s LIMIT 5".to_string(),
        5 => format!("SELECT v.x, e.t FROM {{}} JOIN e ON e.id = v.x WHERE {on_view}"),
        6 => format!(
            "SELECT e.id, v.y, v.s FROM e JOIN {{}} ON v.x = e.id WHERE e.k = 2 AND {on_view}"
        ),
        7 => format!(
            "SELECT e.id, v.y, v.s FROM e LEFT JOIN {{}} ON v.x = e.k AND {on_view} WHERE e.id < 5"
        ),
        8 => format!("SELECT e.id, v.y, v.s FROM e LEFT JOIN {{}} ON v.x = e.k WHERE {on_view}"),
        9 => {
            format!("SELECT e.id, (SELECT count(*) FROM {{}} WHERE v.x = e.k AND {on_view}) FROM e")
        }
        10 => {
            format!("SELECT e.id FROM e WHERE EXISTS (SELECT 1 FROM {{}} WHERE x = e.id AND {c})")
        }
        11 => format!("SELECT DISTINCT {q}s FROM {{}} WHERE {c}"),
        12 => format!(
            "SELECT e.id, w.x, w.s FROM e, LATERAL (SELECT * FROM {{}} WHERE v.x = e.k) w WHERE {}",
            condition(r, "w.")
        ),
        13 => format!("SELECT e.id, v.x FROM {{}} RIGHT JOIN e ON v.x = e.id WHERE {on_view}"),
        // Rows that tie may come in any order, so these are all equal.
        14 => format!(
            "SELECT upper({q}s), {q}x + 1 AS s FROM {{}} WHERE {c} ORDER BY {q}x DESC, {q}y, {q}s, v.s LIMIT 4 OFFSET 1"
        ),
        _ => format!("SELECT {q}x FROM {{}} WHERE {c} UNION ALL SELECT k FROM e WHERE k = 1"),
    }
}

#[test]
fn random_queries_return_the_same_as_when_nothing_can_be_moved_inside() {
    let mut r = Rng(0x1234_5678_9abc_def1);
    let mut different = 0;
    let mut wrong = Vec::new();
    for round in 0..6 {
        let st = store();
        let mut s = sess(&st);
        run(&mut s, "SET statement_timeout = '20s'");
        run(&mut s, TABLES);
        for (i, view) in VIEWS.iter().enumerate() {
            run(&mut s, &format!("CREATE VIEW v{i} AS {view}"));
        }
        fill(&mut s, &mut r, [0, 1, 12, 40, 40, 90][round]);
        // The last ones run in a transaction that has written rows.
        if round > 3 {
            let level = r.pick(&["READ COMMITTED", "SERIALIZABLE"]);
            run(&mut s, &format!("BEGIN ISOLATION LEVEL {level}"));
            run(
                &mut s,
                "INSERT INTO a (id, k, num, t) VALUES (500, 4, 1.0, 'a'), (501, NULL, 2, 'hi')",
            );
            run(
                &mut s,
                "UPDATE a SET k = 2 WHERE id = 5; DELETE FROM b WHERE id = 7",
            );
        }
        for _ in 0..200 {
            let i = r.below(VIEWS.len());
            let sql = statement(&mut r);
            let from = match r.below(3) {
                0 => format!("({}) AS v", VIEWS[i]),
                1 => format!("(SELECT * FROM v{i}) AS v"),
                _ => format!("v{i} AS v"),
            };
            let opaque = format!("(SELECT * FROM v{i} OFFSET 0) AS v");
            let sql_of = |from: &str| sql.replace("{}", from);
            let [mut a, mut b] = [&from, &opaque].map(|from| {
                if round <= 3 {
                    return outcome(&mut s, &sql_of(from));
                }
                run(&mut s, "SAVEPOINT p");
                let found = outcome(&mut s, &sql_of(from));
                run(&mut s, "ROLLBACK TO p");
                found
            });
            if !sql.contains("ORDER BY") {
                for rows in [&mut a, &mut b].into_iter().flatten() {
                    rows.1.sort();
                }
            }
            // Without a value, some types are not known.
            if let (Ok(a), Ok(b)) = (&mut a, &mut b)
                && a.0 != b.0
                && a.1.iter().chain(&b.1).all(|row| row.contains("Null"))
            {
                a.0.clone_from(&b.0);
            }
            if let (Err(_), Err(_)) = (&a, &b) {
                continue;
            }
            different += usize::from(a.as_ref().is_ok_and(|a| !a.1.is_empty()));
            if a != b {
                wrong.push(format!(
                    "{}\n{}\n{a:?}\n{b:?}",
                    sql_of(&from),
                    sql_of(&opaque)
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} are wrong:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(5)].join("\n\n")
    );
    assert!(different > 400, "only {different} queries returned rows");
}

const BIG: &str = "
    CREATE TABLE t (id INT PRIMARY KEY, k INT, n INT, body TEXT);
    CREATE INDEX t_k ON t (k);
    CREATE TABLE c (id INT PRIMARY KEY, t_id INT, name TEXT);
    CREATE INDEX c_t ON c (t_id);
    CREATE TABLE few (id INT PRIMARY KEY, t_id INT);
    INSERT INTO t SELECT i, i / 10, i % 7, repeat('x', 50) FROM generate_series(1, 20000) i;
    INSERT INTO c SELECT i, i, 'n' || i FROM generate_series(1, 20000) i;
    INSERT INTO few VALUES (1, 77), (2, 15000), (3, NULL);
    CREATE VIEW plain AS SELECT id, k, n FROM t;
    CREATE VIEW renamed AS SELECT id AS a, k AS b, n + 1 AS c FROM t WHERE n < 6;
    CREATE VIEW nested AS SELECT a, b AS bb FROM renamed WHERE c > 0;
    CREATE VIEW joined AS SELECT t.id, t.k, c.name FROM t JOIN c ON c.t_id = t.id;
    CREATE VIEW optional AS SELECT t.id, t.k, c.name FROM t LEFT JOIN c ON c.t_id = t.id;
    CREATE VIEW grouped AS SELECT k, count(*) AS n, sum(n) AS total FROM t GROUP BY k;
    CREATE VIEW both_ways AS SELECT id, k FROM t UNION ALL SELECT id, t_id FROM c";

/// A few pages of the catalog, an index and the table, instead of more than 500 for all rows.
#[test]
fn conditions_find_rows_by_key() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, BIG);
    assert!(pages(&mut s, &st, "SELECT sum(n) FROM t") > 400);
    for sql in [
        "SELECT id FROM plain WHERE id = 7",
        "SELECT count(*), few.id FROM few, plain p WHERE p.k = 7 GROUP BY few.id",
        "SELECT id FROM (SELECT * FROM t) x WHERE id = 7",
        "SELECT id FROM (SELECT * FROM t) x WHERE x.id IN (7, 9000)",
        "SELECT * FROM renamed WHERE b = 7",
        "SELECT * FROM nested WHERE bb = 7 AND a > 3",
        "SELECT * FROM plain ORDER BY id DESC LIMIT 5",
        "SELECT * FROM nested LIMIT 5",
        "SELECT * FROM joined WHERE id = 7",
        "SELECT * FROM grouped WHERE k = 7",
        "SELECT * FROM (SELECT * FROM grouped) g WHERE k = 7",
        "SELECT * FROM both_ways WHERE id = 7",
        "SELECT * FROM (SELECT DISTINCT k, n FROM t) x WHERE k = 7",
        "SELECT few.id, p.n FROM few JOIN plain p ON p.id = few.t_id",
        "SELECT few.id, p.a FROM few LEFT JOIN renamed p ON p.a = few.t_id",
        "SELECT few.id, g.n FROM few JOIN grouped g ON g.k = few.t_id",
        "SELECT few.id, j.name FROM few JOIN joined j ON j.id = few.t_id",
        "SELECT few.id, p.n FROM few, nested x, plain p WHERE x.a = few.t_id AND p.id = 3",
        "SELECT p.n, few.id FROM plain p JOIN few ON few.t_id = p.id WHERE p.id = 77",
        "SELECT few.id, (SELECT count(*) FROM plain p WHERE p.k = few.t_id) FROM few",
        "SELECT few.id FROM few WHERE EXISTS (SELECT 1 FROM grouped g WHERE g.k = few.t_id)",
        "SELECT few.id, x.n FROM few, LATERAL (SELECT * FROM plain p WHERE p.id = few.t_id) x",
    ] {
        let n = pages(&mut s, &st, sql);
        assert!(n < 250, "{sql}: {n} pages");
        run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        let n = pages(&mut s, &st, sql);
        assert!(n < 250, "in a transaction, {sql}: {n} pages");
        run(&mut s, "COMMIT");
    }
    // Aggregates take the same way as for the table. The rest is for finding the view.
    for sql in [
        "SELECT count(*) FROM {} WHERE k = 7",
        "SELECT sum(n) FROM {}",
        "SELECT n, count(*) FROM {} WHERE id < 50 GROUP BY n",
        "SELECT x.id, c.name FROM {} x LEFT JOIN c ON c.t_id = x.id WHERE x.k = 7",
    ] {
        let [view, table] = ["plain", "t"].map(|from| pages(&mut s, &st, &sql.replace("{}", from)));
        assert!(
            view <= table + 40,
            "{sql}: {view} pages, {table} for the table"
        );
    }
}

#[test]
fn a_query_that_cannot_change_reads_what_it_read_before() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, BIG);
    let all = pages(
        &mut s,
        &st,
        "SELECT * FROM (SELECT id, k FROM t OFFSET 0) x",
    );
    for sql in [
        "SELECT * FROM (SELECT id, k FROM t OFFSET 0) x WHERE id = 7",
        "SELECT * FROM (SELECT id, k FROM t LIMIT 30000) x WHERE id = 7",
        "SELECT * FROM (SELECT id, row_number() OVER (ORDER BY id) r FROM t) x WHERE id = 7",
        "SELECT * FROM (SELECT id, random() FROM t) x WHERE id = 7",
        "SELECT * FROM (SELECT DISTINCT ON (k) k, id FROM t ORDER BY k, id) x WHERE id = 10",
        "SELECT * FROM (SELECT k, count(*) AS n FROM t GROUP BY k) x WHERE n = 9",
    ] {
        let n = pages(&mut s, &st, sql);
        assert!(
            n >= all / 2 && n <= all + 20,
            "{sql}: {n} pages, {all} for all rows"
        );
    }
}

#[test]
fn functions_with_side_effects_run_as_often_as_before() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SEQUENCE q;
         CREATE TABLE t (id INT PRIMARY KEY, n INT);
         INSERT INTO t SELECT i, i % 3 FROM generate_series(1, 9) i;
         CREATE VIEW calls AS SELECT id, n, nextval('q') AS v FROM t;
         CREATE VIEW over_calls AS SELECT id, n FROM calls;
         CREATE VIEW beside_calls AS SELECT t.id, c.v FROM t JOIN calls c ON c.id = t.id;
         CREATE FUNCTION f(i INT) RETURNS INT LANGUAGE plpgsql AS
             $$ BEGIN PERFORM nextval('q'); RETURN i; END $$",
    );
    for (sql, calls) in [
        ("SELECT * FROM calls WHERE id = 3", 9),
        ("SELECT * FROM over_calls WHERE id = 3", 9),
        ("SELECT * FROM beside_calls WHERE id = 3", 9),
        (
            "SELECT * FROM (SELECT id FROM t WHERE nextval('q') > 0) x WHERE id = 3",
            9,
        ),
        (
            "SELECT * FROM (SELECT f(id) AS id FROM t) x WHERE id = 3",
            9,
        ),
        (
            "SELECT nextval('q') FROM (SELECT * FROM t) x WHERE id < 3",
            2,
        ),
        (
            "SELECT id FROM (SELECT * FROM t WHERE n = 1) x WHERE nextval('q') > 0 AND id = 4",
            3,
        ),
        ("SELECT f(id) FROM (SELECT * FROM t) x WHERE n = 1", 3),
        // This fails first, and then runs again.
        (
            "SELECT * FROM (SELECT id, 1 / (id - 1) AS d, nextval('q') FROM t WHERE id > 1) x WHERE d = 0",
            8,
        ),
    ] {
        run(&mut s, "SELECT setval('q', 1)");
        value(&mut s, sql);
        assert_eq!(
            value(&mut s, "SELECT nextval('q')"),
            (calls + 2).to_string(),
            "{sql}"
        );
    }
}

#[test]
fn errors_of_rows_that_were_left_out_do_not_appear() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, n INT, s TEXT);
         INSERT INTO t VALUES (1, 0, 'x'), (2, 1, '7'), (3, 2, '8');
         CREATE VIEW positive AS SELECT id, n, s FROM t WHERE n > 0;
         CREATE VIEW divided AS SELECT id, n, 10 / n AS d FROM t WHERE n > 0;
         CREATE VIEW groups AS SELECT n, count(*) AS c FROM t WHERE n > 0 GROUP BY n;
         CREATE VIEW pairs AS SELECT a.id, b.n FROM t a JOIN t b ON a.id = b.id WHERE b.n > 0",
    );
    for (sql, expected) in [
        ("SELECT id FROM positive WHERE 10 / n = 5", "3"),
        ("SELECT id FROM positive WHERE s::int = 7", "2"),
        ("SELECT id FROM divided WHERE d = 5", "3"),
        ("SELECT id FROM divided WHERE d = 5 AND id = 3", "3"),
        ("SELECT n FROM groups WHERE 10 / n = 5", "2"),
        ("SELECT id FROM pairs WHERE 10 / n = 5", "3"),
        (
            "SELECT t.id FROM t JOIN positive p ON p.id = t.id AND 10 / p.n = 5",
            "3",
        ),
        ("SELECT sum(10 / n) FROM positive", "15"),
    ] {
        assert_eq!(value(&mut s, sql), expected, "{sql}");
    }
    // Those that did appear still do, with the same text.
    for from in ["divided", "(SELECT * FROM divided OFFSET 0) divided"] {
        for (sql, expected) in [
            ("SELECT 1 / (n - 1) FROM {}", "22012 division by zero"),
            (
                "SELECT id, count(*) FROM {} GROUP BY n",
                "42803 column \"divided.id\" must appear in the GROUP BY clause or be used in an aggregate function",
            ),
            // Only the columns of a table follow from its primary key.
            (
                "SELECT id, n, count(*) FROM {} GROUP BY id",
                "42803 column \"divided.n\" must appear in the GROUP BY clause or be used in an aggregate function",
            ),
            (
                "SELECT id FROM {} WHERE id = 'x'",
                "22P02 invalid input syntax for type integer: \"x\"",
            ),
        ] {
            let sql = sql.replace("{}", from);
            assert_eq!(outcome(&mut s, &sql).unwrap_err(), expected, "{sql}");
        }
        let hidden = format!("SELECT id FROM {from} WHERE s = 'x'");
        assert!(
            outcome(&mut s, &hidden).unwrap_err().starts_with("42703"),
            "{hidden}"
        );
    }
}

#[test]
fn names_keep_their_meaning() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, k INT, secret INT);
         INSERT INTO t VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300);
         CREATE TABLE o (id INT PRIMARY KEY, secret INT, t_id INT, uid INT);
         INSERT INTO o VALUES (2, 7, 1, 3), (3, 8, 2, 1);
         CREATE VIEW open AS SELECT id, k FROM t;
         CREATE VIEW swapped AS SELECT id AS k, k AS id FROM t;
         CREATE VIEW v AS SELECT id AS uid, k FROM t;
         CREATE SCHEMA other;
         CREATE TABLE other.t (id INT PRIMARY KEY, k INT);
         INSERT INTO other.t VALUES (1, -1), (2, -2);
         CREATE VIEW other.open AS SELECT id, k FROM other.t",
    );
    for (sql, expected) in [
        ("SELECT * FROM swapped WHERE id = 20", "2|20"),
        ("SELECT -id AS id FROM swapped ORDER BY id LIMIT 1", "-30"),
        (
            "SELECT -id AS id FROM swapped ORDER BY id + 0 LIMIT 1",
            "-10",
        ),
        (
            "SELECT -k AS id, count(*) FROM swapped GROUP BY k ORDER BY id LIMIT 1",
            "-3|1",
        ),
        ("SELECT swapped.id FROM swapped WHERE swapped.k = 1", "10"),
        // `secret` is that of `o`, as the view does not show its own.
        (
            "SELECT o.id, (SELECT max(k + secret) FROM open) FROM o ORDER BY 1",
            "2|37,3|38",
        ),
        (
            "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM open WHERE secret = 7 AND id = 1)",
            "2",
        ),
        (
            "SELECT o.id, (SELECT k FROM v WHERE uid = o.uid) FROM o ORDER BY 1",
            "2|30,3|10",
        ),
        (
            "SELECT o.id, (SELECT k FROM v WHERE v.uid = o.t_id) FROM o ORDER BY 1",
            "2|10,3|20",
        ),
        (
            "SELECT k FROM open WHERE k IN (SELECT secret + 3 FROM o WHERE o.t_id = open.id)",
            "10",
        ),
        (
            "SELECT k FROM v WHERE k IN (SELECT secret + 3 FROM o WHERE t_id = v.uid)",
            "10",
        ),
        (
            "SELECT x.b FROM (SELECT id, k FROM t) AS x (a, b) WHERE a = 2",
            "20",
        ),
        ("SELECT open.k FROM other.open WHERE id = 2", "-2"),
        (
            "SELECT other.open.k FROM other.open WHERE other.open.id = 2",
            "-2",
        ),
        ("SELECT k FROM public.open WHERE id = 2", "20"),
        (
            "WITH t AS (SELECT 5 AS id, 6 AS k) SELECT * FROM open WHERE id < 2",
            "1|10",
        ),
        (
            "WITH t AS (SELECT 5 AS id, 6 AS k) SELECT * FROM (SELECT * FROM t) x WHERE id = 5",
            "5|6",
        ),
        (
            "WITH open AS (SELECT 5 AS id) SELECT * FROM open WHERE id = 5",
            "5",
        ),
        (
            "SELECT o.id, x.k FROM o, LATERAL (SELECT k FROM open WHERE open.id = o.t_id) x WHERE x.k > 10",
            "3|20",
        ),
        (
            "SELECT id FROM (SELECT t.id, o.secret FROM t JOIN o ON o.t_id = t.id) x WHERE secret = 8",
            "2",
        ),
        (
            "SELECT kind, count(*) FROM (SELECT 'a' AS kind, 1 AS one, id FROM t) x GROUP BY kind, one ORDER BY kind",
            "a|3",
        ),
        ("SELECT count(x) FROM (SELECT id FROM t) x", "3"),
        (
            "SELECT x FROM (SELECT id, k FROM t) x WHERE id = 1",
            "(1,10)",
        ),
    ] {
        assert_eq!(value(&mut s, sql), expected, "{sql}");
    }
}

#[test]
fn explain_shows_the_scan_inside() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, BIG);
    for (sql, expected) in [
        ("SELECT id FROM plain WHERE id = 7", "PkLookup on t"),
        ("SELECT * FROM nested WHERE bb = 7", "t_k"),
        ("SELECT * FROM grouped WHERE k = 7", "t_k"),
        ("SELECT * FROM joined WHERE id = 7", "PkLookup on t"),
        (
            "SELECT * FROM (SELECT id FROM t LIMIT 5) x WHERE id = 7",
            "SeqScan on t",
        ),
    ] {
        let plan = explain(&mut s, sql);
        assert!(plan.contains(expected), "{sql}:\n{plan}");
    }
    assert!(
        explain(&mut s, "SELECT * FROM grouped WHERE k = 7").contains("SubqueryScan (grouped)")
    );
}

#[test]
fn a_serializable_transaction_only_conflicts_on_rows_it_needs() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, BIG);
    let mut other = sess(&st);
    for (read, write, fails) in [
        (
            "SELECT * FROM plain WHERE k = 7",
            "UPDATE t SET n = 1 WHERE id = 9000",
            false,
        ),
        (
            "SELECT * FROM plain WHERE k = 7",
            "UPDATE t SET n = n + 1 WHERE id = 75",
            true,
        ),
        (
            "SELECT * FROM grouped WHERE k = 7",
            "UPDATE t SET k = 7 WHERE id = 9000",
            true,
        ),
        (
            "SELECT * FROM joined WHERE id = 7",
            "UPDATE c SET name = 'z' WHERE t_id = 7",
            true,
        ),
    ] {
        run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        value(&mut s, read);
        run(&mut other, write);
        run(&mut s, "INSERT INTO few SELECT max(id) + 1, 1 FROM few");
        let done = s.execute_sql("COMMIT");
        assert_eq!(done.is_err(), fails, "{read}, {write}: {done:?}");
        let _ = s.execute_sql("ROLLBACK");
    }
}

#[test]
fn time_travel_reads_the_old_rows() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, n INT); CREATE VIEW v AS SELECT id, n FROM t",
    );
    run(&mut s, "INSERT INTO t VALUES (1, 1), (2, 2)");
    let old = s.active_commit_id().unwrap();
    run(&mut s, "UPDATE t SET n = 10 WHERE id = 1");
    run(&mut s, &format!("SET kvist.as_of_commit = {}", old.0));
    assert_eq!(value(&mut s, "SELECT n FROM v WHERE id = 1"), "1");
    assert_eq!(value(&mut s, "SELECT sum(n) FROM v"), "3");
    run(&mut s, "RESET kvist.as_of_commit");
    assert_eq!(value(&mut s, "SELECT n FROM v WHERE id = 1"), "10");
}

/// Asserts that each statement does the same for `{}` as a view and as a query that no condition can
/// get into, also if it fails.
fn assert_same(s: &mut Session, view: &str, statements: &[&str]) {
    for sql in statements {
        let opaque = format!("(SELECT * FROM {view} OFFSET 0) AS {view}");
        let [mut a, mut b] = [view, &opaque].map(|from| outcome(s, &sql.replace("{}", from)));
        for rows in [&mut a, &mut b].into_iter().flatten() {
            rows.1.sort();
        }
        assert_eq!(a, b, "{view}: {sql}");
    }
}

const LOOKS: &str = "
    CREATE TABLE t (id INT PRIMARY KEY, k INT, n NUMERIC, f FLOAT8, s TEXT);
    INSERT INTO t VALUES (1, 10, 1.0, '-0', 'a'), (2, 20, 1.00, 0, 'b'), (3, 30, 2.5, 1, NULL),
        (4, 40, 2.50, 'NaN', '1');
    CREATE TABLE u (id INT PRIMARY KEY, t_id INT);
    INSERT INTO u VALUES (1, 1), (2, 9), (3, NULL)";

#[test]
fn conditions_on_a_union_see_its_type() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LOOKS);
    for (i, both) in [
        "SELECT id AS a, 'x' AS b FROM t UNION ALL SELECT n, s FROM t",
        "SELECT n AS a, s AS b FROM t UNION ALL SELECT id, '1' FROM t",
        "SELECT id AS a, 'x' AS b FROM t UNION SELECT n, s FROM t",
        "SELECT f AS a, s AS b FROM t EXCEPT SELECT id, s FROM t",
        "SELECT n AS a, '1' AS b FROM t INTERSECT SELECT id, s FROM t",
        "SELECT NULL AS a, s AS b FROM t UNION ALL SELECT id, s FROM t",
    ]
    .iter()
    .enumerate()
    {
        run(&mut s, &format!("CREATE VIEW both{i} AS {both}"));
        assert_same(
            &mut s,
            &format!("both{i}"),
            &[
                "SELECT * FROM {}",
                "SELECT a::text FROM {} WHERE a::text = '1'",
                "SELECT a::text FROM {} WHERE a::text = '1.0'",
                "SELECT a / 2 FROM {} WHERE a / 2 > 1",
                "SELECT a / 2 FROM {} WHERE a / 2 = 1",
                "SELECT * FROM {} WHERE a = 1.0",
                "SELECT * FROM {} WHERE a = '1'",
                "SELECT * FROM {} WHERE b = 'x' AND a = 3",
                "SELECT * FROM {} WHERE b = '1'",
                "SELECT * FROM {} WHERE b = 1",
                "SELECT * FROM {} WHERE b || 'y' = 'xy'",
            ],
        );
    }
}

#[test]
fn a_condition_on_a_key_only_moves_if_equal_values_give_the_same_answer() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LOOKS);
    for (i, keys) in [
        "SELECT n, f FROM t GROUP BY n, f",
        "SELECT n, max(f) AS f FROM t GROUP BY n",
        "SELECT max(n) AS n, f FROM t GROUP BY f",
        "SELECT DISTINCT n, 0 AS f FROM t",
        "SELECT DISTINCT f, 1.0 AS n FROM t",
        "SELECT n, 0 AS f FROM t UNION SELECT n, 0 FROM t",
        "SELECT f, 1.0 AS n FROM t INTERSECT SELECT f, 1.0 FROM t",
    ]
    .iter()
    .enumerate()
    {
        run(&mut s, &format!("CREATE VIEW keys{i} AS {keys}"));
        assert_same(
            &mut s,
            &format!("keys{i}"),
            &[
                "SELECT n, f FROM {}",
                "SELECT n, f FROM {} WHERE n::text = '1.0'",
                "SELECT n, f FROM {} WHERE n::text = '1.00'",
                "SELECT n, f FROM {} WHERE n::text LIKE '%0'",
                "SELECT n, f FROM {} WHERE n = 1",
                "SELECT n, f FROM {} WHERE f::text = '-0'",
                "SELECT n, f FROM {} WHERE f::text = '0'",
                "SELECT n, f FROM {} WHERE concat(n, f) = '1.0-0'",
                "SELECT n, f FROM {} WHERE f = 0 AND n > 0",
            ],
        );
    }
}

#[test]
fn a_condition_does_not_go_below_an_outer_join() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LOOKS);
    for join in ["LEFT", "RIGHT", "FULL"] {
        let view = format!("{}_joined", join.to_lowercase());
        run(
            &mut s,
            &format!(
                "CREATE VIEW {view} AS SELECT t.id, t.k, u.id AS uid FROM t {join} JOIN u ON u.t_id = t.id"
            ),
        );
        assert_same(
            &mut s,
            &view,
            &[
                "SELECT * FROM {}",
                "SELECT * FROM {} WHERE uid IS NULL",
                "SELECT * FROM {} WHERE uid IS NULL AND id = 2",
                "SELECT * FROM {} WHERE coalesce(uid, 0) = 0",
                "SELECT * FROM {} WHERE coalesce(id, 0) = 0",
                "SELECT * FROM {} WHERE id IS NULL",
                "SELECT * FROM {} WHERE id = 1",
                "SELECT * FROM {} WHERE uid = 1",
                "SELECT * FROM {} WHERE uid IS DISTINCT FROM 1",
            ],
        );
        let sql = format!("SELECT count(*) FROM {view} WHERE uid IS NULL");
        let expected = if join == "RIGHT" { "0" } else { "3" };
        assert_eq!(value(&mut s, &sql), expected, "{sql}");
    }
}

#[test]
fn a_view_has_no_columns_but_its_own() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LOOKS);
    run(
        &mut s,
        "CREATE VIEW v AS SELECT id, k AS s, n FROM t;
         CREATE SCHEMA other;
         CREATE TABLE other.t (id INT PRIMARY KEY, k INT, n INT);
         INSERT INTO other.t VALUES (1, -10, 0), (5, -50, 0);
         CREATE VIEW pairs AS SELECT t.id, o.k AS s, t.k AS n FROM public.t JOIN other.t o ON o.id = t.id",
    );
    let statements = [
        "SELECT * FROM {} WHERE s = 10",
        "SELECT * FROM {} WHERE s = -10",
        "SELECT v FROM {} WHERE id = 1",
        "SELECT v.* FROM {} WHERE id = 1",
        "SELECT pairs.* FROM {} WHERE id = 1",
        "SELECT row_to_json(v) FROM {} WHERE id = 1",
        "SELECT count(v) FROM {}",
        "SELECT ctid FROM {}",
        "SELECT v.ctid FROM {} WHERE id = 1",
        "SELECT id FROM {} WHERE ctid = '(0,1)'",
        "SELECT id FROM {} ORDER BY ctid",
        "SELECT xmin FROM {}",
        "SELECT tableoid FROM {} WHERE id = 1",
        "SELECT v.tableoid FROM {}",
        "SELECT k FROM {}",
        "SELECT id FROM {} WHERE k = 10",
        "SELECT t.id FROM {}",
        "SELECT id FROM {} WHERE t.id = 1",
        "SELECT o.id FROM t o WHERE EXISTS (SELECT 1 FROM {} WHERE k = 10 AND id = 1)",
        "SELECT t.id, (SELECT max(t.id) FROM {}) FROM t GROUP BY id",
        "SELECT t.id, x.s FROM other.t, LATERAL (SELECT s FROM {} WHERE id = t.id) x",
        "SELECT t.k FROM other.t JOIN {} ON n = t.k + 20 AND t.id = 1",
    ];
    assert_same(&mut s, "v", &statements);
    assert_same(&mut s, "pairs", &statements);
    // Two tables of the same name, one of them in a view.
    for (sql, expected) in [
        (
            "SELECT t.k, v.s FROM other.t JOIN v ON v.id = t.id",
            "-10|10",
        ),
        (
            "SELECT t.k, v.s FROM v JOIN other.t ON v.id = t.id",
            "-10|10",
        ),
        (
            "SELECT t.k, x.k FROM other.t JOIN (SELECT * FROM public.t) x ON x.id = t.id",
            "-10|10",
        ),
    ] {
        assert_eq!(value(&mut s, sql), expected, "{sql}");
    }
}

#[test]
fn a_prepared_statement_follows_its_parameters_and_the_view() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, BIG);
    let all = pages(&mut s, &st, "SELECT sum(n) FROM t");
    let by_id = kvist_sql::parse_one("SELECT * FROM plain WHERE id = $1").unwrap();
    let joined = kvist_sql::parse_one(
        "SELECT j.id, x.k FROM joined j JOIN (SELECT * FROM t) x ON x.id = j.id WHERE j.id = $1",
    )
    .unwrap();
    for id in [7, 9000, 30_000] {
        for (stmt, sql) in [
            (&by_id, format!("SELECT id, k, n FROM t WHERE id = {id}")),
            (&joined, format!("SELECT id, k FROM t WHERE id = {id}")),
        ] {
            let expected = s.execute_sql(&sql).unwrap().remove(0);
            for param in [Value::Int64(id), Value::Text(id.to_string())] {
                let before = st.stats();
                let found = s.execute_stmt(stmt, &[param]).unwrap();
                let after = st.stats();
                assert_eq!(found.rows, expected.rows, "{sql}");
                assert_eq!(found.columns, expected.columns, "{sql}");
                let read =
                    after.cache_hits + after.cache_misses - before.cache_hits - before.cache_misses;
                assert!(read * 2 < all, "{sql}: {read} pages of {all}");
            }
        }
    }
    let mut one = |change: &str| {
        run(&mut s, change);
        let found = s.execute_stmt(&by_id, &[Value::Int64(7)]);
        let found = found.map_err(|e| e.sqlstate().to_string())?;
        let names: Vec<_> = found.columns.iter().map(|c| c.name.clone()).collect();
        Ok::<_, String>(format!("{} {:?}", names.join(" "), found.rows))
    };
    for (change, expected) in [
        (
            "CREATE OR REPLACE VIEW plain AS SELECT id, k + 100 AS k, n FROM t",
            Ok("id k n [[Int64(7), Int64(100), Int64(0)]]"),
        ),
        (
            "CREATE OR REPLACE VIEW plain AS SELECT id, k, n, id AS more FROM t WHERE id > 7",
            Ok("id k n more []"),
        ),
        (
            "CREATE OR REPLACE VIEW plain AS SELECT id, k, n, id AS more FROM t",
            Ok("id k n more [[Int64(7), Int64(0), Int64(0), Int64(7)]]"),
        ),
        (
            "ALTER TABLE t ADD COLUMN z INT DEFAULT 5; ALTER TABLE t RENAME COLUMN n TO nn",
            Ok("id k n more [[Int64(7), Int64(0), Int64(0), Int64(7)]]"),
        ),
        (
            "DROP VIEW plain; CREATE VIEW plain AS SELECT k AS id, id AS k FROM t WHERE id = 75",
            Ok("id k [[Int64(7), Int64(75)]]"),
        ),
        ("DROP VIEW plain", Err("42P01")),
    ] {
        let expected = expected.map(str::to_string).map_err(str::to_string);
        assert_eq!(one(change), expected, "{change}");
    }
}

#[test]
fn a_statement_that_was_stopped_does_not_start_again() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, k INT);
         INSERT INTO t SELECT i, i FROM generate_series(1, 3000) i;
         CREATE VIEW slow AS SELECT a.id, b.k FROM t a JOIN t b ON a.k + b.k > 0;
         SET statement_timeout = '300ms'",
    );
    let started = std::time::Instant::now();
    let done = s.execute_sql("SELECT count(*) FROM slow WHERE k + id > 1");
    assert_eq!(done.unwrap_err().sqlstate(), "57014");
    // The original would take as long again.
    assert!(
        started.elapsed().as_millis() < 5000,
        "{:?}",
        started.elapsed()
    );
    run(&mut s, "RESET statement_timeout");
    // The next one is not affected.
    assert_eq!(
        value(&mut s, "SELECT id FROM slow WHERE id = 7 AND k = 8"),
        "7"
    );
}

#[test]
fn a_failed_first_run_still_tracks_what_was_read() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, n INT, k INT);
         INSERT INTO t VALUES (1, 0, 1), (2, 1, 1), (3, 2, 2);
         CREATE TABLE log (id INT PRIMARY KEY);
         CREATE VIEW positive AS SELECT a.id, a.n, a.k FROM t a JOIN t b ON b.id = a.id WHERE b.n > 0",
    );
    let mut other = sess(&st);
    for i in 0..2 {
        run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        assert_eq!(
            value(&mut s, "SELECT id FROM positive WHERE 10 / n = 5"),
            "3"
        );
        run(
            &mut other,
            &format!("UPDATE t SET n = n + 1 WHERE id = {}", 3 - i),
        );
        run(&mut s, &format!("INSERT INTO log VALUES ({i})"));
        let done = s.execute_sql("COMMIT");
        assert_eq!(done.unwrap_err().sqlstate(), "40001");
        run(&mut other, "UPDATE t SET n = id - 1");
    }
}

/// These work on the view itself.
#[test]
fn writes_and_locks_through_a_view_are_as_before() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LOOKS);
    run(
        &mut s,
        "CREATE VIEW v AS SELECT id, k FROM t;
         CREATE TABLE log (what TEXT);
         CREATE FUNCTION note() RETURNS TRIGGER LANGUAGE plpgsql AS
             $$ BEGIN INSERT INTO log VALUES (TG_OP || OLD.id); RETURN OLD; END $$;
         CREATE TRIGGER instead INSTEAD OF UPDATE OR DELETE ON v FOR EACH ROW EXECUTE FUNCTION note()",
    );
    run(&mut s, "UPDATE v SET k = 1 WHERE id = 2");
    run(&mut s, "DELETE FROM v WHERE k > 25");
    assert_eq!(
        value(&mut s, "SELECT what FROM log ORDER BY 1"),
        "DELETE3,DELETE4,UPDATE2"
    );
    assert_eq!(value(&mut s, "SELECT count(*), sum(k) FROM t"), "4|100");
    for sql in [
        "SELECT * FROM v WHERE id = 1 FOR UPDATE",
        "SELECT * FROM (SELECT * FROM t) x WHERE id = 1 FOR UPDATE",
    ] {
        assert_eq!(s.execute_sql(sql).unwrap_err().sqlstate(), "0A000", "{sql}");
    }
}

/// The labels of an enum have the order of its type, not that of their text.
#[test]
fn conditions_on_enums_keep_their_order() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE t (id INT PRIMARY KEY, m mood, c VARCHAR(5));
         CREATE INDEX t_m ON t (m);
         INSERT INTO t VALUES (1, 'sad', 'a'), (2, 'ok', 'b'), (3, 'happy', 'c'), (4, NULL, 'd'), (5, 'ok', 'e')",
    );
    for (i, view) in [
        "SELECT id, m, c FROM t",
        "SELECT id AS m2, m, c, id FROM t WHERE id < 5",
        "SELECT max(id) AS id, m, max(c) AS c FROM t GROUP BY m",
        "SELECT DISTINCT m, 1 AS id, 'c' AS c FROM t",
        "SELECT id, m, c FROM t UNION ALL SELECT id + 10, m, c FROM t",
        "SELECT a.id, b.m, a.c FROM t a LEFT JOIN t b ON a.id = b.id + 1",
        // In these, `m` is only a text to the query around them.
        "SELECT * FROM t JOIN (SELECT id FROM t) o USING (id)",
        "WITH w AS (SELECT * FROM t) SELECT * FROM w JOIN (SELECT id FROM t) o USING (id)",
        "SELECT id, m, c FROM t UNION ALL SELECT id, c, c FROM t",
    ]
    .iter()
    .enumerate()
    {
        run(&mut s, &format!("CREATE VIEW moods{i} AS {view}"));
        assert_same(
            &mut s,
            &format!("moods{i}"),
            &[
                "SELECT * FROM {} WHERE m > 'sad'",
                "SELECT * FROM {} WHERE m >= 'ok'::mood",
                "SELECT * FROM {} WHERE m BETWEEN 'sad' AND 'ok'",
                "SELECT * FROM {} WHERE m < 'ok'",
                "SELECT * FROM {} WHERE m < ANY (ARRAY['ok', 'happy'])",
                "SELECT * FROM {} WHERE coalesce(m, 'sad') < 'ok'",
                "SELECT * FROM {} WHERE greatest(m, 'ok') = 'ok'",
                "SELECT * FROM {} WHERE CASE WHEN id > 1 THEN m ELSE 'ok' END >= 'ok'",
                "SELECT * FROM {} WHERE m = 'ok'",
                "SELECT * FROM {} WHERE m = 'bad'",
                "SELECT m, id FROM {} WHERE id < 20 ORDER BY m, id LIMIT 2",
                "SELECT max(m), min(m) FROM {} WHERE m < 'happy'",
                "SELECT m, count(*) FROM {} GROUP BY m ORDER BY m DESC LIMIT 2",
                "SELECT c FROM {} WHERE c >= 'b' AND m::text > 'm'",
            ],
        );
    }
}

/// The columns of these views have the names of other columns of the table. No column rises with
/// another one, and each value is there once, so that there is only one right order.
#[test]
fn the_first_rows_are_right_if_names_mean_other_columns() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, k INT, z INT);
         CREATE INDEX t_k ON t (k);
         CREATE INDEX t_z ON t (z);
         INSERT INTO t SELECT i, i * 37 % 101, i * 61 % 101 FROM generate_series(1, 100) i;
         CREATE VIEW v0 AS SELECT id, k, z FROM t;
         CREATE VIEW v1 AS SELECT id AS k, k AS id, z FROM t;
         CREATE VIEW v2 AS SELECT k AS id, z AS k, id AS z FROM t WHERE id > 7;
         CREATE VIEW v3 AS SELECT -k AS id, id AS k, k AS z FROM t;
         CREATE VIEW v4 AS SELECT id AS k, z AS id, k + 0 AS z FROM t;
         CREATE VIEW v5 AS SELECT id AS z, k AS id, z AS k FROM v1;
         CREATE VIEW v6 AS SELECT k AS id, id AS k, z FROM v2 WHERE z < 90;
         CREATE VIEW v7 AS SELECT v1.id, v2.k, v1.z FROM v1 JOIN v2 ON v1.k = v2.z;
         CREATE VIEW v8 AS SELECT id AS other, k AS id, 0 - z AS k, id AS z FROM t",
    );
    run(
        &mut s,
        "CREATE TABLE two (id INT PRIMARY KEY, k INT);
         INSERT INTO two VALUES (1, 30), (2, 10);
         CREATE VIEW swapped AS SELECT id AS k, k AS id FROM two",
    );
    let first = "SELECT id FROM swapped ORDER BY id LIMIT 1";
    assert_eq!(value(&mut s, first), "10");

    let mut r = Rng(0x0dd_ba11);
    for _ in 0..1500 {
        let view = format!("v{}", r.below(9));
        let items = r.pick(&[
            "*",
            "v.*",
            "id",
            "k AS id",
            "id AS k, k AS id",
            "-id AS id, k",
            "z AS k, id AS z",
            "z, k, id",
            "id + k AS z, id",
            "k AS other",
        ]);
        let key = |r: &mut Rng| {
            let key = r.pick(&[
                "id", "k", "z", "v.id", "v.k", "v.z", "1", "-id", "id + 0", "-v.k",
            ]);
            format!("{key}{}", r.pick(&["", " DESC", " NULLS FIRST"]))
        };
        // If the first key is a sum, the others decide.
        let keys = format!("{}, {}, v.id, v.k", key(&mut r), key(&mut r));
        let keys = match r.below(2) {
            0 if !items.contains('+') => key(&mut r),
            _ => keys,
        };
        let filter = match r.below(4) {
            0 => format!("WHERE id > {}", r.below(60)),
            1 => format!("WHERE k < {} AND z <> 5", r.below(100)),
            _ => String::new(),
        };
        let limit = match r.below(5) {
            0 => String::new(),
            1 => format!("LIMIT {} OFFSET {}", r.below(9), r.below(5)),
            _ => format!("LIMIT {}", 1 + r.below(6)),
        };
        let sql = |from: &str| {
            let with = match from {
                "q" => format!("WITH q AS (SELECT * FROM {view}) "),
                _ => String::new(),
            };
            format!("{with}SELECT {items} FROM {from} AS v {filter} ORDER BY {keys} {limit}")
        };
        let from = match r.below(3) {
            0 => view.clone(),
            1 => "q".to_string(),
            _ => format!("(SELECT * FROM {view})"),
        };
        let [a, b] = [&from, &format!("(SELECT * FROM {view} OFFSET 0)")]
            .map(|from| outcome(&mut s, &sql(from)));
        assert!(b.is_ok(), "{}: {b:?}", sql(&from));
        assert_eq!(a, b, "{}", sql(&from));
    }
    // They still read in the order of an index.
    run(&mut s, BIG_SWAPPED);
    let all = pages(&mut s, &st, "SELECT max(z) FROM big");
    for sql in [
        "SELECT * FROM turned ORDER BY id DESC LIMIT 3",
        "SELECT k AS id FROM turned ORDER BY k LIMIT 3",
    ] {
        let n = pages(&mut s, &st, sql);
        assert!(n * 3 < all, "{sql}: {n} pages of {all}");
    }
}

const BIG_SWAPPED: &str = "
    CREATE TABLE big (id INT PRIMARY KEY, k INT, z TEXT);
    CREATE INDEX big_k ON big (k);
    INSERT INTO big SELECT i, 10000 - i, repeat('9', 90) FROM generate_series(1, 10000) i;
    CREATE VIEW turned AS SELECT id AS k, k AS id FROM big";

/// Written out, the sum at the top has 8 ^ 7 terms.
#[test]
fn nested_queries_do_not_multiply_their_expressions() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, x INT);
         INSERT INTO t SELECT i, i FROM generate_series(1, 1000) i;
         SET statement_timeout = '20s'",
    );
    let eight = "x + x + x + x + x + x + x + x";
    let mut nested = "SELECT id, x FROM t".to_string();
    run(&mut s, "CREATE VIEW n0 AS SELECT id, x FROM t");
    for i in 1..=7 {
        nested = format!("SELECT id, {eight} AS x FROM ({nested}) q");
        let below = i - 1;
        run(
            &mut s,
            &format!("CREATE VIEW n{i} AS SELECT id, {eight} AS x FROM n{below}"),
        );
    }
    for from in [format!("({nested}) q"), "n7".to_string()] {
        for (sql, expected) in [
            ("SELECT max(x) FROM {}", "2097152000"),
            ("SELECT id FROM {} WHERE x = 2097152", "1"),
            ("SELECT x FROM {} WHERE id = 3", "6291456"),
            ("SELECT id FROM {} ORDER BY x DESC LIMIT 2", "1000,999"),
            (
                "SELECT id FROM {} WHERE x > 0 AND x < 4194305 ORDER BY x",
                "1,2",
            ),
        ] {
            assert_eq!(value(&mut s, &sql.replace("{}", &from)), expected, "{sql}");
        }
    }
}

#[test]
fn conditions_go_into_all_sides_of_a_long_union() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, BIG);
    let all = pages(&mut s, &st, "SELECT sum(n) FROM t");
    let side = |i: usize| format!("SELECT id + {} AS a, {i} AS side FROM t", i % 2);
    let long: Vec<String> = (0..60)
        .map(|i| match i % 10 {
            0 => format!("SELECT id AS a, {i} AS side FROM t"),
            _ => format!("({} WHERE k = {i})", side(i)),
        })
        .collect();
    let long = long.join(" UNION ALL ");
    let sql = format!("SELECT count(*), min(side), max(side) FROM ({long}) u WHERE a = 50");
    assert_eq!(value(&mut s, &sql), "6|0|50");
    let n = pages(&mut s, &st, &sql);
    assert!(n < 6 * all, "{n} pages, {all} for one table");
}

/// An aggregate without `GROUP BY` has a row even if nothing is left to count.
#[test]
fn a_condition_that_is_never_true_leaves_no_row() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LOOKS);
    for (i, (view, rows)) in [
        ("SELECT count(*) AS c, 1 AS id, max(k) AS k FROM t", "1"),
        (
            "SELECT count(*) AS c, id, max(k) AS k FROM t GROUP BY id",
            "4",
        ),
        ("SELECT 2 AS c, id, k FROM t", "4"),
        (
            "SELECT c, id, k FROM (SELECT count(*) AS c, 1 AS id, min(k) AS k FROM t) x",
            "1",
        ),
        (
            "SELECT 2 AS c, t.id, u.id AS k FROM t LEFT JOIN u ON u.t_id = t.id",
            "4",
        ),
        (
            "SELECT count(*) AS c, 1 AS id, 2 AS k FROM t UNION ALL SELECT 5, id, k FROM t",
            "5",
        ),
        ("SELECT DISTINCT 2 AS c, id, k FROM t", "4"),
    ]
    .into_iter()
    .enumerate()
    {
        run(&mut s, &format!("CREATE VIEW never{i} AS {view}"));
        assert_eq!(
            value(&mut s, &format!("SELECT count(*) FROM never{i}")),
            rows
        );
        for condition in [
            "false",
            "NULL",
            "1 = 2",
            "id = NULL",
            "id = 1 AND false",
            "id = 1 AND id = 2",
            "id > 3 AND id < 2",
            "k > 5 AND k < 2",
            "c = 2 AND c = 3",
            "id IS NULL AND c > 0",
        ] {
            for from in [format!("never{i}"), format!("({view}) s")] {
                let sql = format!("SELECT * FROM {from} WHERE {condition}");
                assert_eq!(value(&mut s, &sql), "", "{sql}");
                let sql = format!("SELECT count(*), max(id) FROM {from} WHERE {condition}");
                assert_eq!(value(&mut s, &sql), "0|", "{sql}");
                let sql = format!(
                    "SELECT count(s.c) FROM t LEFT JOIN (SELECT * FROM {from} WHERE {condition}) s ON s.id = t.id"
                );
                assert_eq!(value(&mut s, &sql), "0", "{sql}");
            }
        }
    }
    let sql = "SELECT * FROM (SELECT count(*) c FROM t) s WHERE false";
    assert_eq!(value(&mut s, sql), "");
    assert!(s.execute_sql(sql).unwrap()[0].rows.is_empty());
}

/// `AS MATERIALIZED` keeps a `WITH` query as it is.
#[test]
fn random_with_queries_return_the_same_as_materialized_ones() {
    let mut r = Rng(0x9e37_79b9_7f4a_7c15);
    let (mut with_rows, mut wrong) = (0, Vec::new());
    for rows in [0, 1, 12, 40] {
        let st = store();
        let mut s = sess(&st);
        run(&mut s, "SET statement_timeout = '20s'");
        run(&mut s, TABLES);
        fill(&mut s, &mut r, rows);
        for _ in 0..300 {
            let (view, sql) = (r.pick(VIEWS), statement(&mut r));
            // Others can have the names of the tables, before the query, after it and around its use.
            let e = "(SELECT id + 1 AS id, k, 'a' AS t FROM b)";
            let a = "(SELECT id + 1 AS id, 2 AS k, t, 1.0 AS num, f, d, m, j FROM a)";
            let (with, from) = match r.below(9) {
                0 => (format!("v AS # ({view})"), "v"),
                1 => (format!("q AS # ({view})"), "q AS v"),
                2 => (format!("q (x, y, s) AS # ({view})"), "q AS v"),
                3 => (
                    format!("q AS # ({view}), p AS # (SELECT * FROM q)"),
                    "p AS v",
                ),
                4 => (
                    format!("q AS # ({view}), p AS # (SELECT x, y, s FROM q WHERE y > 0)"),
                    "p AS v",
                ),
                5 => (format!("q AS # ({view}), e AS # {e}, a AS # {a}"), "q AS v"),
                6 => (format!("e AS # {e}, a AS # {a}, q AS # ({view})"), "q AS v"),
                7 => (format!("a AS # ({view})"), "a AS v"),
                _ => (
                    format!("q AS # ({view})"),
                    "(WITH a AS (SELECT 1 AS id), b AS (SELECT 2 AS k) SELECT * FROM q) AS v",
                ),
            };
            let sql = format!("WITH {with} {}", sql.replace("{}", from));
            let as_written = sql.replace('#', "MATERIALIZED");
            let sql = sql.replace('#', r.pick(&["", "NOT MATERIALIZED"]));
            let mut found = [&sql, &as_written].map(|sql| outcome(&mut s, sql));
            if !sql.contains(" ORDER BY ") {
                (found.iter_mut().flatten()).for_each(|rows| rows.1.sort());
            }
            let [mut a, b] = found;
            // Without a value, some types are not known.
            if let (Ok(a), Ok(b)) = (&mut a, &b)
                && a.0 != b.0
                && a.1.iter().chain(&b.1).all(|row| row.contains("Null"))
            {
                a.0.clone_from(&b.0);
            }
            if let (Err(_), Err(_)) = (&a, &b) {
                continue;
            }
            with_rows += usize::from(a.as_ref().is_ok_and(|a| !a.1.is_empty()));
            if a != b {
                wrong.push(format!("{sql}\n{a:?}\n{b:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} are wrong:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(5)].join("\n\n")
    );
    assert!(with_rows > 300, "only {with_rows} queries returned rows");
}

#[test]
fn conditions_reach_a_with_query_that_is_used_once() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, BIG);
    for (sql, want) in [
        (
            "WITH q AS (SELECT * FROM t) SELECT id, k FROM q WHERE id = 77",
            "77|7",
        ),
        (
            "WITH q AS (SELECT * FROM t) SELECT id FROM q ORDER BY id LIMIT 3",
            "1,2,3",
        ),
        (
            "WITH q AS (SELECT * FROM t) SELECT count(*) FROM q x WHERE x.k = 7",
            "10",
        ),
        (
            "WITH q (a, b) AS (SELECT id, k FROM t) SELECT b FROM q WHERE a = 77",
            "7",
        ),
        (
            "WITH q AS (SELECT * FROM t), p AS (SELECT id, k FROM q WHERE n < 9) SELECT k FROM p WHERE id = 77",
            "7",
        ),
        (
            "WITH q AS (SELECT k, count(*) AS n FROM t GROUP BY k) SELECT n FROM q WHERE k = 7",
            "10",
        ),
        (
            "WITH q AS (SELECT * FROM c) SELECT q.name FROM t JOIN q ON q.t_id = t.id WHERE t.id = 77",
            "n77",
        ),
        (
            "WITH q AS (SELECT * FROM c) SELECT f.id, q.name FROM few f LEFT JOIN q ON q.t_id = f.t_id ORDER BY 1",
            "1|n77,2|n15000,3|NULL",
        ),
        (
            "SELECT * FROM (WITH q AS (SELECT id, k FROM t) SELECT * FROM q WHERE id = 77) x",
            "77|7",
        ),
        (
            "SELECT f.id FROM few f WHERE f.t_id = (WITH q AS (SELECT * FROM t) SELECT id FROM q WHERE id = 77)",
            "1",
        ),
    ] {
        let rows = value(&mut s, sql).replace("|,", "|NULL,");
        let rows = if rows.ends_with('|') {
            rows + "NULL"
        } else {
            rows
        };
        assert_eq!(rows, want, "{sql}");
        let few = pages(&mut s, &st, sql);
        assert!(few < 100, "{sql}: {few} pages");
        let all = pages(
            &mut s,
            &st,
            &sql.replace("AS (SELECT", "AS MATERIALIZED (SELECT"),
        );
        assert!(all > 150, "{sql}: {all} pages");
    }
    let plan = explain(
        &mut s,
        "WITH q AS (SELECT * FROM t) SELECT id FROM q WHERE id = 77",
    );
    assert!(plan.contains("Lookup on t"), "{plan}");
}

/// Inside of the query, around it, and for the table that is joined with it.
#[test]
fn lists_of_pairs_find_the_rows_of_a_with_query_that_is_used_once() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, BIG);
    run(
        &mut s,
        "CREATE TABLE p (a INT, b INT, v INT, PRIMARY KEY (a, b));
         INSERT INTO p SELECT i % 100, i / 100, i FROM generate_series(1, 20000) i",
    );
    for (sql, want) in [
        (
            "WITH q AS (SELECT * FROM p) SELECT v FROM q WHERE (a, b) IN ((1, 2), (3, 4)) ORDER BY v",
            "201,403",
        ),
        (
            "WITH q AS (SELECT * FROM c) SELECT p.v, q.name FROM p JOIN q ON q.t_id = p.v
             WHERE (p.a, p.b) IN ((1, 2), (3, 4)) ORDER BY 1",
            "201|n201,403|n403",
        ),
        (
            "WITH q AS (SELECT * FROM p WHERE (a, b) IN ((77, 0), (3, 4)))
             SELECT f.id, coalesce(q.a, -1) FROM few f LEFT JOIN q ON q.v = f.t_id ORDER BY 1",
            "1|77,2|-1,3|-1",
        ),
    ] {
        assert_eq!(value(&mut s, sql), want, "{sql}");
        let few = pages(&mut s, &st, sql);
        assert!(few < 100, "{sql}: {few} pages");
    }
}

#[test]
fn with_queries_that_must_run_as_written() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, BIG);
    run(
        &mut s,
        "CREATE SEQUENCE seq; CREATE SCHEMA other; CREATE TABLE other.t (id INT, k INT);
         INSERT INTO other.t VALUES (77, 1)",
    );
    // Each number is only taken once, for all rows.
    let sql = "WITH q AS (SELECT id, nextval('seq') AS v FROM few) SELECT id FROM q WHERE id = 1";
    assert_eq!(value(&mut s, sql), "1");
    assert_eq!(value(&mut s, "SELECT nextval('seq')"), "4");
    for (sql, want) in [
        // The table, not the query after it.
        (
            "WITH q AS (SELECT id FROM t WHERE id < 3), t AS (SELECT 9 AS id) SELECT q.id FROM q ORDER BY 1",
            "1,2",
        ),
        (
            "WITH q AS (SELECT id FROM t WHERE id < 3), t AS (SELECT 9 AS id) SELECT q.id, t.id FROM q, t ORDER BY 1",
            "1|9,2|9",
        ),
        (
            "WITH q AS (SELECT id FROM t WHERE id < 2) SELECT * FROM (WITH t AS (SELECT 9 AS id) SELECT q.id FROM q) x",
            "1",
        ),
        // The first query, not the table.
        (
            "WITH t AS (SELECT 9 AS id), q AS (SELECT id FROM t) SELECT * FROM q WHERE id > 0",
            "9",
        ),
        (
            "WITH q AS (SELECT * FROM other.t) SELECT k FROM q WHERE id = 77",
            "1",
        ),
        (
            "SET search_path = other; WITH q AS (SELECT * FROM t) SELECT k FROM q WHERE id = 77",
            "1",
        ),
        (
            "SET search_path = public; WITH q AS (SELECT * FROM t) SELECT k FROM q WHERE id = 77",
            "7",
        ),
        // Used twice.
        (
            "WITH q AS (SELECT * FROM few) SELECT count(*) FROM q x JOIN q y ON x.id = y.id",
            "3",
        ),
        (
            "WITH q AS (SELECT * FROM few) SELECT id FROM q WHERE id = (SELECT max(id) FROM q)",
            "3",
        ),
        // A write next to it does not show.
        (
            "WITH q AS (SELECT * FROM few), d AS (DELETE FROM few WHERE id = 1 RETURNING id) SELECT count(*) FROM q WHERE id = 1",
            "1",
        ),
        (
            "WITH q AS (SELECT * FROM few) INSERT INTO few SELECT id + 10, t_id FROM q WHERE id = 2 RETURNING id",
            "12",
        ),
        (
            "WITH RECURSIVE q AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM q WHERE id < 5) SELECT id FROM q WHERE id > 3",
            "4,5",
        ),
    ] {
        assert_eq!(value(&mut s, sql), want, "{sql}");
    }
    // An error of a row that the condition leaves out is no error with either of the two.
    let sql = "WITH q AS (SELECT id, 1 / (id - 2) AS v FROM t) SELECT v FROM q WHERE id = 3";
    assert_eq!(value(&mut s, sql), "1");
    let failed = outcome(&mut s, &sql.replace("id = 3", "id < 4")).unwrap_err();
    assert!(failed.starts_with("22012"), "{failed}");
}
