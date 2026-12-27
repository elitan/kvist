//! Large results are read in parts. The rows must be those that reading all at once gives.

mod common;

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Mutex, MutexGuard, PoisonError};

use common::{run, sess, store};
use kvist_sql::ast::Statement;
use kvist_sql::{ColumnInfo, PART_BYTES, RowStream, Session, SqlResult, Value, parse_one};
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};

/// The size of a part belongs to all tests, so they run one by one.
fn alone(part_bytes: usize) -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    let guard = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    PART_BYTES.store(part_bytes, Relaxed);
    guard
}

type Result = SqlResult<(Vec<ColumnInfo>, Vec<Vec<Value>>)>;

fn at_once(s: &mut Session, stmt: &Statement, params: &[Value]) -> Result {
    let res = s.execute_typed(stmt, params, vec![None; params.len()])?;
    Ok((res.columns, res.rows))
}

fn all_rows(s: &Session, stream: &mut RowStream) -> SqlResult<Vec<Vec<Value>>> {
    let mut rows = Vec::new();
    while !stream.is_done() {
        rows.extend(s.next_rows(stream)?);
    }
    Ok(rows)
}

/// The result, and whether it took more than one part.
fn in_parts(s: &mut Session, stmt: &Statement, params: &[Value]) -> (Result, bool) {
    match s.can_stream(stmt) {
        true => offered(s, stmt, params),
        false => (at_once(s, stmt, params), false),
    }
}

/// The same for any query, as if `can_stream` had allowed it.
fn offered(s: &mut Session, stmt: &Statement, params: &[Value]) -> (Result, bool) {
    let types = vec![None; params.len()];
    let (first, rest) = match s.execute_in_parts(stmt, params, types, |_| Ok(())) {
        Ok(res) => res,
        Err(e) => return (Err(e), false),
    };
    let (columns, mut rows) = (first.columns, first.rows);
    let Some((mut stream, _running)) = rest else {
        return (Ok((columns, rows)), false);
    };
    let more = all_rows(s, &mut stream);
    let all = more.map(|more| {
        rows.extend(more);
        (columns, rows)
    });
    (all, true)
}

const BAD_ROW: &str = "a row fails";

fn text(result: &Result) -> String {
    match result {
        Ok((columns, rows)) => format!("{columns:?} {rows:?}"),
        // Another row may be the first one to fail, in the WHERE or the select list.
        Err(e) if ["22012", "22P02"].contains(&e.sqlstate()) => BAD_ROW.into(),
        Err(e) => e.sqlstate().to_string(),
    }
}

#[test]
fn the_rows_are_the_same_as_at_once() {
    let _alone = alone(1);
    let mut rng = StdRng::seed_from_u64(7);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE ints (id INT PRIMARY KEY, n INT, v TEXT, big TEXT, d NUMERIC, f FLOAT8,
             ts TIMESTAMPTZ, lt TIMESTAMP, j JSONB, a INT[], m mood, b BYTEA, u UUID, k SMALLINT);
         CREATE INDEX ints_n ON ints (n);
         CREATE TABLE texts (name TEXT, part INT, v INT, PRIMARY KEY (name, part));
         CREATE TABLE floats (id FLOAT8 PRIMARY KEY, v INT);
         CREATE TABLE plain (id INT, v TEXT);
         CREATE TABLE none (id INT PRIMARY KEY, v TEXT);
         CREATE TYPE pair AS (a INT, b TEXT);
         CREATE TABLE pairs (id INT PRIMARY KEY, v TEXT, n INT, p pair);
         CREATE TABLE late (id INT PRIMARY KEY DEFERRABLE, v TEXT, n INT);
         CREATE TABLE nets (id INET PRIMARY KEY, c CIDR, n TIME, v TIMETZ, i INTERVAL);
         CREATE VIEW seen AS SELECT id, v FROM ints WHERE n > 3;
         CREATE TABLE few (id INT PRIMARY KEY, v TEXT, n INT);
         INSERT INTO few SELECT i, 'v' || i, i FROM generate_series(1, 5) i;
         CREATE VIEW held AS SELECT id, v, n FROM few t WHERE id IN (SELECT v FROM texts)",
    );
    for i in 0..120 {
        let id = rng.random_range(-500..500) * 2 + i % 2;
        let value = |rng: &mut StdRng, v: String| match rng.random_bool(0.2) {
            true => "NULL".to_string(),
            false => v,
        };
        let n = rng.random_range(0..10);
        // Some values do not fit in a page.
        let len = *[0, 3, 40, 700, 9_000].choose(&mut rng).unwrap();
        let small = value(&mut rng, format!("'v{n}'"));
        let big = value(&mut rng, format!("'{}'", "x".repeat(len)));
        let rest = [
            format!("{n}.50"),
            format!("{n}.25"),
            format!("'2026-01-0{} 12:00:00+00'", n % 9 + 1),
            format!("'2026-02-0{} 12:00:00'", n % 9 + 1),
            format!("'{{\"a\": {n}}}'"),
            format!("'{{{n},NULL}}'"),
            format!("'{}'", ["sad", "ok", "happy"][n % 3]),
            format!("'\\x0{n}'"),
            format!("'00000000-0000-0000-0000-00000000000{n}'"),
            n.to_string(),
        ]
        .map(|v| value(&mut rng, v))
        .join(", ");
        run(
            &mut s,
            &format!("INSERT INTO ints VALUES ({id}, {n}, {small}, {big}, {rest}) ON CONFLICT DO NOTHING;
                      INSERT INTO texts VALUES ('t{n}', {i}, {n});
                      INSERT INTO floats VALUES ({id}.5, {n}) ON CONFLICT DO NOTHING;
                      INSERT INTO plain VALUES ({n}, {small});
                      INSERT INTO pairs VALUES ({i}, {small}, {n}, ROW({n}, {small}));
                      INSERT INTO late VALUES ({i}, {small}, {n});
                      INSERT INTO nets VALUES ('10.0.{i}.{n}/{}', '10.{i}.0.0/16', '0{n}:30',
                          '0{n}:30+02', '{n} hours')",
                16 + n
            ),
        );
    }
    let outputs = [
        "*",
        "id",
        "v, id",
        "t.*, id",
        "id, id, v AS id",
        "id::text, id, id::text",
        "v::int",
        "big",
        "m, a, j",
        "t",
        "ctid, id",
        "n + 1",
        "lower(v)",
        "count(*)",
        "name, part, v",
        "k, d, f, ts, lt, b, u",
        "id, (SELECT count(*) FROM texts x WHERE x.v = t.n)",
        "CASE WHEN EXISTS (SELECT 1 FROM texts x WHERE x.v = t.id) THEN 1 ELSE 2 END",
        "coalesce((SELECT name FROM texts x WHERE x.part = t.id), 'none')",
        "abs((SELECT part FROM texts ORDER BY name, part LIMIT 1) - n), id",
    ];
    let conditions = [
        "",
        "WHERE id > 0",
        "WHERE id >= -100 AND id < 300",
        "WHERE id BETWEEN -200 AND 200 AND n <> 3",
        "WHERE n > 4",
        "WHERE n = 4",
        "WHERE v LIKE 'v1%' OR v IS NULL",
        "WHERE lower(v) = 'v2'",
        "WHERE big IS NOT NULL AND n < 5",
        "WHERE m > 'sad'",
        "WHERE 10 / (n - 9) < 0",
        "WHERE id > $1",
        "WHERE name > 't3'",
        "WHERE id IN (SELECT id FROM none)",
        "WHERE false",
        "WHERE random() >= 0",
        "WHERE id > 1.5",
        "WHERE id = 'x'",
        "WHERE id IN (SELECT v FROM texts)",
        "WHERE EXISTS (SELECT 1 FROM texts x WHERE x.v = t.n)",
        "WHERE n > (SELECT min(v) FROM texts)",
        "WHERE CASE WHEN n IN (SELECT v FROM texts WHERE part > 60) THEN true ELSE id > 2 END",
    ];
    let orders = [
        "",
        "ORDER BY id",
        "ORDER BY id DESC",
        "ORDER BY 1",
        "ORDER BY t.id",
        "ORDER BY n, id",
        "ORDER BY id, n DESC",
        "ORDER BY name",
        "ORDER BY name DESC",
        "ORDER BY name, part",
        "ORDER BY name DESC, part DESC",
        "ORDER BY name, part DESC",
        "ORDER BY m",
        "ORDER BY (SELECT count(*) FROM texts x WHERE x.v = t.n) DESC, id",
        "ORDER BY (SELECT part FROM texts x WHERE x.part = t.id)",
        "ORDER BY EXISTS (SELECT 1 FROM texts x WHERE x.v = t.id), id DESC",
        "ORDER BY id IN (SELECT v FROM texts)",
        "ORDER BY coalesce((SELECT min(v) FROM texts x WHERE x.part > t.id), 7)",
        "ORDER BY id, (SELECT part FROM texts ORDER BY name, part LIMIT 1)",
        "ORDER BY id, 10 / (n - 9)",
        "ORDER BY id, nothing",
    ];
    let limits = [
        "",
        "LIMIT 5",
        "LIMIT 2000",
        "LIMIT 1000 OFFSET 7",
        "OFFSET 30",
        "OFFSET 5000",
        "LIMIT 0",
        "LIMIT $1",
        "LIMIT NULL",
        "LIMIT (SELECT count(*) FROM texts WHERE v = 3)",
        "OFFSET (SELECT v FROM texts ORDER BY name, part LIMIT 1)",
    ];
    let tables = [
        "ints t",
        "ints t",
        "ints t",
        "texts t",
        "floats t",
        "plain t",
        "none t",
        "seen t",
        "pairs t",
        "late t",
        "nets t",
        "few t",
        "few t",
        "held t",
        "(SELECT * FROM ints) t",
        "ints t JOIN plain p ON p.id = t.n",
    ];
    let commit = st.branch_head("main").unwrap().0;
    let pinned = format!("ROLLBACK; SET kvist.as_of_commit = {commit}");
    let (mut parted, mut worked) = (0, 0);
    for round in 0..6_000 {
        // Most of the time, a query that can work.
        let mut pick = |list: &[&'static str], other: f64| match rng.random_bool(other) {
            true => *list.choose(&mut rng).unwrap(),
            false => list[0],
        };
        let output = pick(&outputs, 0.6);
        let table = pick(&tables, 0.5);
        let rest = [
            pick(&conditions, 0.5),
            pick(&orders, 0.5),
            pick(&limits, 0.4),
        ];
        // Subqueries that run for each row take long, so not for many of those.
        let runs_per_row = |s: &&str| s.contains("(SELECT") && s.contains("t.");
        let table = match runs_per_row(&output) || rest.iter().any(runs_per_row) {
            true => *["few t", "held t"].choose(&mut rng).unwrap(),
            false => table,
        };
        let sql = ["SELECT", output, "FROM", table, rest[0], rest[1], rest[2]].join(" ");
        if round % 1_000 == 0 {
            let setup = [
                "SET TimeZone = 'UTC'",
                "BEGIN; UPDATE plain SET v = 'mine'",
                "COMMIT; BEGIN ISOLATION LEVEL REPEATABLE READ; INSERT INTO ints (id) VALUES (3001)",
                "ROLLBACK; BEGIN ISOLATION LEVEL SERIALIZABLE",
                "ROLLBACK; BEGIN; ALTER TABLE ints ADD COLUMN more INT DEFAULT 5",
                &pinned,
            ][round / 1_000];
            run(&mut s, setup);
        }
        let Ok(stmt) = parse_one(&sql) else {
            panic!("{sql}");
        };
        let params = [Value::Int64(4)];
        let params = &params[..usize::from(sql.contains("$1"))];
        let in_tx = s.tx_status_byte() == b'T';
        if in_tx {
            run(&mut s, "SAVEPOINT a");
        }
        let want = text(&at_once(&mut s, &stmt, params));
        if in_tx {
            run(&mut s, "ROLLBACK TO a");
        }
        let size = *[1, 30, 100, 1_000, 20_000].choose(&mut rng).unwrap();
        PART_BYTES.store(size, Relaxed);
        // A row that is left out may fail or not, which also depends on the plan.
        let may_fail = want == BAD_ROW && (sql.contains("LIMIT") || sql.contains("OFFSET"));
        let mut check = |run_parts: fn(&mut Session, &Statement, &[Value]) -> (Result, bool)| {
            let (got, is_parted) = run_parts(&mut s, &stmt, params);
            if in_tx {
                run(&mut s, "ROLLBACK TO a");
            }
            assert!(
                text(&got) == want || may_fail && got.is_ok(),
                "{sql} in parts of {size}, round {round}: {} instead of {want}",
                text(&got)
            );
            (is_parted, got.is_ok())
        };
        let (is_parted, is_ok) = check(in_parts);
        if sql.matches("SELECT").count() > 1 {
            check(offered);
        }
        parted += usize::from(is_parted);
        worked += usize::from(is_ok);
    }
    assert!(parted > 400 && worked > 2_500, "{parted} {worked}");
}

/// Only the table in the `FROM` of the whole query may be read in parts. The scans of subqueries,
/// which may be the first large ones, have to return all of their rows.
#[test]
fn subqueries_read_all_of_their_rows() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, note TEXT);
         INSERT INTO users SELECT i, 'user ' || i FROM generate_series(1, 12) i;
         INSERT INTO orders SELECT i, i % 40 % 12, 'order ' || i FROM generate_series(1, 400) i;
         CREATE VIEW busy AS SELECT * FROM users u
             WHERE (SELECT count(*) FROM orders o WHERE o.user_id = u.id) > 20;
         CREATE FUNCTION many(n INT) RETURNS BIGINT LANGUAGE sql AS
             'SELECT count(*) FROM orders WHERE user_id = n';
         CREATE FUNCTION last(n INT) RETURNS TEXT LANGUAGE plpgsql AS
             'BEGIN RETURN (SELECT note FROM orders WHERE user_id = n ORDER BY id DESC LIMIT 1); END'",
    );
    // Those with `u.id` are run for each user.
    let subqueries = [
        "(SELECT count(*) FROM orders o WHERE o.user_id = u.id)",
        "(SELECT o.id FROM orders o WHERE o.user_id = u.id ORDER BY o.id DESC LIMIT 1)",
        "(SELECT max(id) FROM orders)",
        "(SELECT id FROM orders ORDER BY id LIMIT 1 OFFSET 7)",
        "(u.id IN (SELECT user_id FROM orders WHERE id > 380))::int",
        "(EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id AND o.id > 380))::int",
        "(u.id = ANY (SELECT user_id FROM orders WHERE id > 390))::int",
        "many(u.id)",
        "length(last(u.id))",
    ];
    let expressions = [
        "#",
        "CASE WHEN # > 9 THEN 1 ELSE 2 END",
        "COALESCE(#, 0)",
        "abs(#)",
    ];
    let queries = [
        "SELECT # FROM users u",
        "SELECT *, # AS n FROM users u ORDER BY n DESC, id LIMIT 5",
        "SELECT * FROM users u WHERE # > 1",
        "SELECT id FROM users u WHERE # > 1 ORDER BY id DESC",
        "SELECT * FROM users u ORDER BY # DESC LIMIT 10",
        "SELECT id FROM users u ORDER BY #, id",
        "SELECT id FROM users u ORDER BY id, #",
        "SELECT id::text FROM users u ORDER BY 1, #",
        "SELECT * FROM busy u ORDER BY #",
        "WITH c AS (SELECT * FROM orders) SELECT id FROM users u
             ORDER BY # + (SELECT count(*) FROM c WHERE c.user_id = u.id)",
        "SELECT * FROM (SELECT * FROM users ORDER BY id LIMIT 9) u ORDER BY #",
        "SELECT id FROM users u WHERE # > 1 UNION ALL SELECT id FROM orders",
        // Only without `u.id`.
        "SELECT * FROM users LIMIT #",
        "SELECT * FROM users ORDER BY id OFFSET #",
    ];
    for query in queries {
        for subquery in subqueries {
            let is_constant = query.contains("LIMIT #") || query.contains("OFFSET #");
            if is_constant && subquery.contains("u.id") {
                continue;
            }
            for expression in expressions {
                let sql = query.replace('#', &expression.replace('#', subquery));
                let stmt = parse_one(&sql).unwrap();
                PART_BYTES.store(usize::MAX, Relaxed);
                let want = at_once(&mut s, &stmt, &[]);
                assert!(want.is_ok(), "{sql}: {want:?}");
                let want = text(&want);
                // The users fit in one part, or only their first row does.
                for size in [2_000, 1] {
                    PART_BYTES.store(size, Relaxed);
                    let real = text(&in_parts(&mut s, &stmt, &[]).0);
                    assert!(real == want, "{sql} in parts of {size}: {real}");
                    // Whatever `can_stream` thinks.
                    let got = text(&offered(&mut s, &stmt, &[]).0);
                    assert!(got == want, "{sql} offered in parts of {size}: {got}");
                }
            }
        }
    }
}

#[test]
fn which_statements_run_in_parts() {
    let _alone = alone(256 * 1024);
    let st = store();
    let mut s = sess(&st);
    let v = "x".repeat(2_000);
    run(
        &mut s,
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY, v TEXT, n INT);
                  CREATE INDEX t_n ON t (n);
                  CREATE TABLE plain (id INT, v TEXT);
                  INSERT INTO t SELECT i, '{v}', i FROM generate_series(1, 2000) i;
                  INSERT INTO plain SELECT id, v FROM t;
                  CREATE TYPE pair AS (a INT, b TEXT);
                  CREATE TABLE late (id INT PRIMARY KEY DEFERRABLE, v TEXT);
                  CREATE TABLE nets (id INET PRIMARY KEY, n CIDR, v TEXT);
                  CREATE TABLE pairs (id INT PRIMARY KEY, v TEXT, p pair);
                  INSERT INTO late SELECT id, v FROM t;
                  INSERT INTO nets SELECT ('10.0.' || id / 250 || '.' || id % 250)::inet,
                      '10.0.0.0/8', v FROM t;
                  INSERT INTO pairs SELECT id, v, ROW(id, v)::pair FROM t"
        ),
    );
    for (sql, want) in [
        ("SELECT * FROM t", true),
        ("SELECT * FROM t ORDER BY id DESC", true),
        (
            "SELECT id, v FROM t WHERE id % 2 = 0 OR true ORDER BY id DESC",
            true,
        ),
        (
            "SELECT v FROM t WHERE id > 100 ORDER BY id LIMIT 1500",
            true,
        ),
        ("SELECT v FROM t ORDER BY id LIMIT 500", true),
        ("SELECT * FROM plain", true),
        ("SELECT * FROM late", true),
        ("SELECT id, n, v FROM nets ORDER BY id", true),
        // It is no key of the rows.
        ("SELECT * FROM late ORDER BY id", false),
        // Its values have types of their own.
        ("SELECT * FROM pairs", false),
        ("SELECT id, v FROM pairs", true),
        ("SELECT id FROM pairs WHERE (p).a > 0", false),
        ("SELECT * FROM t LIMIT 5", false),
        ("SELECT * FROM t WHERE n > 100 ORDER BY id LIMIT 500", false),
        ("SELECT * FROM t WHERE id > 1990", false),
        ("SELECT * FROM t WHERE id % 100 = 0", false),
        ("SELECT * FROM t ORDER BY n", false),
        ("SELECT * FROM t ORDER BY v", false),
    ] {
        let stmt = parse_one(sql).unwrap();
        assert_eq!(in_parts(&mut s, &stmt, &[]).1, want, "{sql}");
    }
}

#[test]
fn all_sort_keys_are_computed() {
    let _alone = alone(1);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT); CREATE SEQUENCE q;
         INSERT INTO t SELECT i, i FROM generate_series(1, 50) i",
    );
    let stmt = parse_one("SELECT id FROM t ORDER BY id, nextval('q')").unwrap();
    let (got, is_parted) = in_parts(&mut s, &stmt, &[]);
    assert_eq!((got.unwrap().1.len(), is_parted), (50, false));
    let stmt = parse_one("SELECT nextval('q')").unwrap();
    let next = at_once(&mut s, &stmt, &[]).unwrap().1;
    assert_eq!(format!("{next:?}"), "[[Int64(51)]]");
    for (sql, want) in [
        ("SELECT id FROM t ORDER BY id, 1 / (v - 7)", "22012"),
        ("SELECT id FROM t ORDER BY id, nothing", "42703"),
        ("SELECT id FROM t ORDER BY id, 2", "42P10"),
    ] {
        let stmt = parse_one(sql).unwrap();
        for run_parts in [in_parts, offered] {
            let res = run_parts(&mut s, &stmt, &[]).0;
            assert_eq!(res.unwrap_err().sqlstate(), want, "{sql}");
        }
    }
}

#[test]
fn statements_that_cannot_run_in_parts() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT); CREATE SEQUENCE q;
         CREATE FUNCTION f(n INT) RETURNS INT LANGUAGE sql AS 'SELECT n';
         CREATE FUNCTION g(n INT) RETURNS INT LANGUAGE plpgsql AS 'BEGIN RETURN n; END'",
    );
    let can = |s: &Session, sql: &str| s.can_stream(&parse_one(sql).unwrap());
    for sql in [
        "SELECT * FROM t",
        "SELECT id, v::text FROM t WHERE abs(v) > 3 ORDER BY id LIMIT 10 OFFSET 5",
        "SELECT * FROM t WHERE v < extract(epoch FROM now())",
        "SELECT id AS x, v FROM t ORDER BY 1, t.v DESC, x",
    ] {
        assert!(can(&s, sql), "{sql}");
    }
    for sql in [
        "SELECT * FROM t FOR UPDATE",
        "SELECT * FROM t WHERE f(v) > 0",
        "SELECT * FROM t WHERE g(v) > 0",
        "SELECT f(v) FROM t",
        "SELECT nextval('q') FROM t",
        "SELECT * FROM t WHERE nextval('q') > v",
        "SELECT * FROM t WHERE setval('q', 5) > v",
        "SELECT * FROM t WHERE currval('q') > v",
        "SELECT * FROM t WHERE random() > v",
        "SELECT * FROM t WHERE current_setting('a.b') = 'x'",
        "SELECT * FROM t WHERE pg_advisory_lock(v) IS NULL",
        "SELECT * FROM t LIMIT nextval('q')",
        "SELECT * FROM t LIMIT (SELECT 1)",
        "SELECT * FROM t OFFSET (SELECT 1)",
        "SELECT * FROM t ORDER BY (SELECT 1)",
        "SELECT * FROM t ORDER BY (SELECT count(*) FROM t o WHERE o.v = t.id) DESC LIMIT 10",
        "SELECT * FROM t ORDER BY id, nextval('q')",
        "SELECT * FROM t ORDER BY id, f(id)",
        "SELECT * FROM t ORDER BY id, random()",
        "SELECT * FROM t ORDER BY id, CASE WHEN EXISTS (SELECT 1 FROM t) THEN 1 END",
        "SELECT * FROM t ORDER BY abs(id)",
        "SELECT (SELECT 1) FROM t",
        "SELECT v IN (SELECT 1) FROM t",
        "SELECT coalesce(v, (SELECT 1)) FROM t",
        "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM t)",
        "SELECT * FROM t WHERE CASE WHEN v = (SELECT 1) THEN true ELSE false END",
        "SELECT * FROM t WHERE v IN (SELECT 1)",
        "SELECT DISTINCT v FROM t",
        "SELECT v FROM t GROUP BY v",
        "SELECT max(v) FROM t",
        "SELECT row_number() OVER () FROM t",
        "SELECT generate_series(1, v) FROM t",
        "SELECT * FROM t UNION ALL SELECT * FROM t",
        "WITH x AS (SELECT 1) SELECT * FROM t",
        "SELECT * FROM t a JOIN t b ON a.id = b.id",
        "SELECT * FROM t a, t b",
        "SELECT * FROM (SELECT * FROM t) x",
        "SELECT * FROM generate_series(1, 3)",
        "VALUES (1)",
        "INSERT INTO t VALUES (1, 1) RETURNING *",
    ] {
        assert!(!can(&s, sql), "{sql}");
    }
    run(&mut s, "SET kvist.track_reads = on");
    assert!(!can(&s, "SELECT * FROM t"));
    run(
        &mut s,
        "SET kvist.track_reads = off; BEGIN ISOLATION LEVEL SERIALIZABLE",
    );
    assert!(!can(&s, "SELECT * FROM t"));
}
