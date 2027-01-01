//! Queries give the same rows with inner joins in place of outer ones, and never fail because of it.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};

use super::outer_joins::{JOIN_SEARCHES, STRICT_FUNCTIONS};
use super::*;
use crate::parser::parse_one;

fn session() -> Session {
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let clock = Arc::new(SystemClock);
    let store = KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap();
    Session::new(store, "main")
}

fn rows(s: &mut Session, sql: &str) -> SqlResult<Vec<String>> {
    let result = s.execute_sql(sql)?.pop().unwrap();
    Ok(result.rows.iter().map(|r| format!("{r:?}")).collect())
}

fn as_written(s: &mut Session, sql: &str) -> SqlResult<Vec<String>> {
    s.as_written.set(true);
    let rows = rows(s, sql);
    s.as_written.set(false);
    rows
}

fn sorted(mut rows: Vec<String>) -> Vec<String> {
    rows.sort();
    rows
}

/// The joins that a query runs with, such as `LI` for `LEFT JOIN` and `JOIN`.
fn joins(s: &mut Session, sql: &str) -> String {
    let plan = (s.execute_sql(&format!("EXPLAIN {sql}"))).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let lines = plan[0].rows.iter().map(|r| r[0].to_pg_text());
    lines
        .filter(|l| l.contains("Join"))
        .map(|l| l[l.rfind('(').unwrap() + 1..].chars().next().unwrap())
        .collect()
}

/// Note a query that does not run with the `expected` joins, so that one run shows all of them.
fn check(s: &mut Session, wrong: &mut Vec<String>, sql: &str, expected: &str) {
    match s.execute_sql(&format!("EXPLAIN {sql}")) {
        Err(e) => wrong.push(format!("{sql}: {e}")),
        Ok(_) => match joins(s, sql) {
            found if found == expected => {}
            found => wrong.push(format!("{sql}: {found}, not {expected}")),
        },
    }
}

const TABLES: &str = "
    CREATE TABLE a (id INT PRIMARY KEY, x INT, b_id INT, v INT, s TEXT, ok BOOL);
    CREATE TABLE b (id INT PRIMARY KEY, y INT, a_id INT, v INT, s TEXT, tags INT[]);
    CREATE TABLE c (id INT PRIMARY KEY, z INT, b_id INT, v INT, s TEXT);
    CREATE INDEX ON a (b_id); CREATE INDEX ON b (y); CREATE INDEX ON b (a_id);
    CREATE INDEX ON c (z, b_id); CREATE INDEX ON c (s);
    CREATE VIEW ab AS SELECT a.id, b.y FROM a LEFT JOIN b ON b.id = a.b_id;";

#[test]
fn only_strict_conditions_count() {
    let mut s = session();
    s.execute_sql(TABLES).unwrap();
    s.execute_sql(
        "CREATE FUNCTION own(INT) RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT 1'; CREATE SEQUENCE q",
    )
    .unwrap();
    let mut wrong = Vec::new();
    let ab = "SELECT a.id FROM a LEFT JOIN b ON b.id = a.b_id WHERE";
    for condition in [
        "b.y = 1",
        "y = 1",
        "1 <> b.y",
        "b.y > a.x",
        "b.s LIKE 'a%'",
        "b.s NOT LIKE 'a%'",
        "b.s ILIKE 'a%'",
        "b.s ~ 'a'",
        "b.y IN (1, NULL)",
        "b.y NOT IN (1, 2)",
        "b.y BETWEEN 1 AND 2",
        "b.y NOT BETWEEN 1 AND 2",
        "b.y BETWEEN SYMMETRIC 2 AND 1",
        "a.x BETWEEN b.y AND 3",
        "b.id IS NOT NULL",
        "NOT b.y = 1",
        "NOT (b.y = 1 OR b.y = 2)",
        "NOT (b.y = 1 AND b.v = 2)",
        "(b.y = 1) IS TRUE",
        "(b.y = 1) IS FALSE",
        "(b.y = 1) IS NOT UNKNOWN",
        "a.x = 1 AND b.y = 1",
        "(b.y = 1 OR b.v = 2)",
        "(b.y = 1 OR b.v = 2 AND a.x = 1)",
        "b.y + 1 = 3",
        "-b.y = 3",
        "b.y::text = '1'",
        "lower(b.s) = 'a'",
        "length(trim(b.s)) > 1",
        "b.y = ANY(ARRAY[1, 2])",
        "1 = ANY(b.tags)",
        "b.tags[1] = 1",
        "b.y IN (SELECT z FROM c)",
        "public.b.y = 1",
        "b.y = (SELECT 1)",
        "b.y = NULL",
        "(b.y, a.x) = (1, 2)",
    ] {
        // An element of an array is left as it is, to be safe.
        let expected = if condition.contains('[') && !condition.contains("ANY") {
            "L"
        } else {
            "I"
        };
        check(&mut s, &mut wrong, &format!("{ab} {condition}"), expected);
    }
    for condition in [
        "b.id IS NULL",
        "a.x = 1",
        "(b.y = 1 OR a.x = 1)",
        "(b.y = 1 OR b.y IS NULL)",
        "b.y IS DISTINCT FROM 1",
        "b.y IS NOT DISTINCT FROM NULL",
        "b.y IS NOT DISTINCT FROM a.x",
        "(b.y = 1) IS NOT TRUE",
        "(b.y = 1) IS NOT FALSE",
        "(b.y = 1) IS UNKNOWN",
        "coalesce(b.y, 1) = 1",
        "CASE WHEN b.y = 1 THEN false ELSE true END",
        "NOT (b.y = 1 AND a.x = 1)",
        "NOT (a.x BETWEEN b.y AND 3)",
        "b.y NOT IN (SELECT z FROM c)",
        "b.y > ALL(ARRAY[1, 2])",
        "b.y > ALL(SELECT z FROM c)",
        "own(b.y) = 1",
        "greatest(b.y, 1) = 1",
        "concat(b.s, 'a') = 'a'",
        "num_nulls(b.y) = 1",
        "b.tags || 1 = ARRAY[1]",
        "EXISTS (SELECT FROM c WHERE c.b_id = b.id)",
        "a.x = (SELECT count(*) FROM c WHERE c.z = b.y)",
        "b IS NULL",
        "to_jsonb(b) IS NULL",
        // These may have an effect each time that they run.
        "b.y = nextval('q')",
        "b.y = own(1)",
    ] {
        check(&mut s, &mut wrong, &format!("{ab} {condition}"), "L");
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn joins_that_change_and_those_that_stay() {
    let mut s = session();
    s.execute_sql(TABLES).unwrap();
    let mut wrong = Vec::new();
    for (from, expected) in [
        ("a RIGHT JOIN b ON b.id = a.b_id WHERE a.x = 1", "I"),
        ("a RIGHT JOIN b ON b.id = a.b_id WHERE b.y = 1", "L"),
        ("a FULL JOIN b ON b.id = a.b_id WHERE a.x = 1", "L"),
        ("a FULL JOIN b ON b.id = a.b_id WHERE b.y = 1", "L"),
        ("a FULL JOIN b ON b.id = a.b_id WHERE b.y = a.x", "I"),
        ("a FULL JOIN b ON b.id = a.b_id", "F"),
        // The condition on `c` also needs a row of `b`, to join with.
        (
            "a LEFT JOIN b ON b.id = a.b_id LEFT JOIN c ON c.b_id = b.id WHERE c.z = 1",
            "II",
        ),
        (
            "a LEFT JOIN b ON b.id = a.b_id LEFT JOIN c ON c.b_id = a.id WHERE c.z = 1",
            "LI",
        ),
        (
            "a LEFT JOIN b ON b.id = a.b_id LEFT JOIN c ON c.b_id = b.id WHERE b.y = 1",
            "IL",
        ),
        (
            "a LEFT JOIN b ON b.id = a.b_id JOIN c ON c.b_id = b.id",
            "II",
        ),
        (
            "a LEFT JOIN b ON b.id = a.b_id LEFT JOIN c ON c.b_id = b.id",
            "LL",
        ),
        (
            "a LEFT JOIN b ON b.id = a.b_id RIGHT JOIN c ON c.b_id = b.id",
            "L",
        ),
        (
            "a LEFT JOIN b ON b.id = a.b_id FULL JOIN c ON c.b_id = b.id",
            "LF",
        ),
        (
            "a LEFT JOIN b ON b.id = a.b_id FULL JOIN c ON c.b_id = b.id WHERE c.z = 1",
            "L",
        ),
        (
            "a LEFT JOIN b ON b.id = a.b_id FULL JOIN c ON c.b_id = b.id WHERE a.x = 1",
            "LL",
        ),
        (
            "a LEFT JOIN (b JOIN c ON c.b_id = b.id) ON b.id = a.b_id WHERE c.z = 1",
            "I",
        ),
        ("a, b LEFT JOIN c ON c.b_id = b.id WHERE c.z = a.x", "CI"),
        // `a` has no columns with these names, see `open_groups`.
        ("a, b LEFT JOIN c ON z = y WHERE c.v = a.x", "CI"),
        // A merged column is that of the left table.
        ("a LEFT JOIN b USING (id) WHERE id = 1", "L"),
        ("a LEFT JOIN b USING (id) WHERE b.id = 1", "I"),
        ("a LEFT JOIN b USING (id) WHERE b.y = 1", "I"),
        // Its value could be another one that is equal.
        ("a FULL JOIN b USING (id) WHERE id = 1", "F"),
        ("a FULL JOIN b USING (id) WHERE a.x = 1", "F"),
        ("a RIGHT JOIN b USING (id) WHERE a.x = 1", "L"),
        // Tables that are not plain.
        (
            "a LEFT JOIN (SELECT id AS k, y FROM b) u ON u.k = a.b_id WHERE u.y = 1",
            "I",
        ),
        (
            "a LEFT JOIN (SELECT id AS k, y FROM b) u ON u.k = a.b_id WHERE k = 1",
            "I",
        ),
        // The condition goes into the view.
        ("ab WHERE y = 1", "I"),
        ("ab WHERE ab.id = 1", "L"),
        (
            "(SELECT a.id, b.y FROM a LEFT JOIN b ON b.id = a.b_id) u WHERE u.y = 1",
            "I",
        ),
        ("a LEFT JOIN ab ON ab.id = a.id WHERE ab.y = 1", "I"),
        (
            "a LEFT JOIN LATERAL (SELECT b.* FROM b WHERE b.a_id = a.id) l ON true WHERE l.y = 1",
            "I",
        ),
        (
            "a LEFT JOIN LATERAL (SELECT a.x) l ON true WHERE l.x = 1",
            "I",
        ),
        (
            "a LEFT JOIN generate_series(1, 3) g ON g = a.x WHERE g > 1",
            "I",
        ),
        (
            "a LEFT JOIN unnest(ARRAY[1, 2]) AS u(n) ON u.n = a.x WHERE u.n = 1",
            "I",
        ),
        ("a LEFT JOIN a b ON b.id = a.b_id WHERE b.x = 1", "I"),
        ("a LEFT JOIN a b ON b.id = a.b_id WHERE a.x = 1", "L"),
    ] {
        check(
            &mut s,
            &mut wrong,
            &format!("SELECT count(*) FROM {from}"),
            expected,
        );
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    for (sql, code) in [
        (
            "SELECT count(*) FROM a LEFT JOIN b ON b.id = a.b_id WHERE v = 1",
            "42702",
        ),
        (
            "SELECT count(*) FROM a LEFT JOIN b ON b.id = a.b_id WHERE b.nope = 1",
            "42703",
        ),
        (
            "SELECT count(*) FROM a LEFT JOIN b ON b.id = a.b_id WHERE b.y = 1 AND nope",
            "42703",
        ),
    ] {
        assert_eq!(rows(&mut s, sql).unwrap_err().sqlstate(), code, "{sql}");
    }
}

#[test]
fn strict_functions_return_null_for_any_null() {
    let mut s = session();
    let calls = [
        "abs(1)",
        "btrim('a')",
        "btrim('a', 'b')",
        "ceil(1.5)",
        "ceiling(1.5)",
        "char_length('a')",
        "character_length('a')",
        "date_part('day', now())",
        "date_trunc('day', now())",
        "date_trunc('day', now(), 'UTC')",
        "extract(day FROM now())",
        "floor(1.5)",
        "left('a', 1)",
        "length('a')",
        "lower('a')",
        "ltrim('a')",
        "ltrim('a', 'b')",
        "md5('a')",
        "octet_length('a')",
        "position('a' IN 'b')",
        "power(2, 3)",
        "replace('a', 'b', 'c')",
        "right('a', 1)",
        "round(1.5)",
        "round(1.5, 1)",
        "rtrim('a')",
        "rtrim('a', 'b')",
        "sha224('a'::bytea)",
        "sha256('a'::bytea)",
        "sha384('a'::bytea)",
        "sha512('a'::bytea)",
        "split_part('a', 'b', 1)",
        "sqrt(4)",
        "starts_with('a', 'b')",
        "strpos('a', 'b')",
        "substr('a', 1)",
        "substr('a', 1, 1)",
        "substring('a' FROM 1 FOR 1)",
        "substring('a' FROM 'b')",
        "trim('a')",
        "trunc(1.5)",
        "trunc(1.5, 1)",
        "upper('a')",
    ];
    let mut seen = HashSet::new();
    for call in calls {
        let Statement::Query(query) = crate::parser::parse_one(&format!("SELECT {call}")).unwrap()
        else {
            panic!("{call}")
        };
        let SetExpr::Select(sel) = &query.body else {
            panic!("{call}")
        };
        let SelectItem::Expr { expr, .. } = &sel.projection[0] else {
            panic!("{call}")
        };
        let Expr::Function { name, args, .. } = expr else {
            panic!("{call}")
        };
        seen.insert(name.to_ascii_lowercase());
        for i in 0..args.len() {
            let mut sel = sel.clone();
            if let SelectItem::Expr {
                expr: Expr::Function { args, .. },
                ..
            } = &mut sel.projection[0]
            {
                args[i] = Expr::Literal(Value::Null);
            }
            let body = SetExpr::Select(sel);
            let query = Query {
                body,
                ..query.clone()
            };
            let result = s
                .exec_query(&query, &[], None)
                .unwrap_or_else(|e| panic!("{call} {i}: {e}"));
            assert_eq!(result.rows, [[Value::Null]], "{call}, argument {i}");
        }
    }
    let missing: Vec<_> = STRICT_FUNCTIONS
        .iter()
        .filter(|f| !seen.contains(**f))
        .collect();
    // `trim` is parsed as `btrim`.
    assert!(
        missing.iter().all(|f| **f == "trim"),
        "not tested: {missing:?}"
    );
}

/// A name that no table of the query has belongs to a query around it.
#[test]
fn names_of_outer_queries_say_nothing() {
    let mut s = session();
    s.execute_sql(TABLES).unwrap();
    s.execute_sql(
        "INSERT INTO a (id, b_id, x) VALUES (1, 1, 5), (2, NULL, 6);
         INSERT INTO b (id, y) VALUES (1, 1), (2, 2);
         INSERT INTO c (id, z, b_id) VALUES (1, 1, 1), (2, 2, 9)",
    )
    .unwrap();
    for (from, counts) in [
        ("a LEFT JOIN c ON c.b_id = a.id WHERE y = 1", [2, 0]),
        ("a LEFT JOIN c ON c.b_id = a.id WHERE b.y = 1", [2, 0]),
        ("a LEFT JOIN c ON c.b_id = a.id WHERE c.z = b.y", [1, 0]),
        (
            "a LEFT JOIN c ON c.b_id = a.id WHERE c.z IS NULL AND b.y = 1",
            [1, 0],
        ),
        // This `b` is another one.
        ("a LEFT JOIN b ON b.id = a.b_id WHERE b.y = 1", [1, 1]),
    ] {
        let sql = format!("SELECT (SELECT count(*) FROM {from}) FROM b ORDER BY id");
        let expected = counts.map(|n| format!("[Int64({n})]"));
        assert_eq!(as_written(&mut s, &sql).unwrap(), expected, "{sql}");
        assert_eq!(rows(&mut s, &sql).unwrap(), expected, "{sql}");
    }
}

/// As inner joins, they can start with the table that has the filter, wherever it is in `FROM`.
#[test]
fn a_filter_on_the_joined_table_leaves_few_rows_to_read() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE);
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, at INT);
         CREATE TABLE items (id INT PRIMARY KEY, order_id INT);
         CREATE VIEW list AS
             SELECT o.id, u.email FROM orders o LEFT JOIN users u ON u.id = o.user_id;
         INSERT INTO users SELECT i, 'u' || i FROM generate_series(1, 500) i;
         INSERT INTO orders SELECT i, nullif(i % 501, 0), i % 100 FROM generate_series(1, 5000) i;
         INSERT INTO items SELECT i, 1 + i % 5000 FROM generate_series(1, 10000) i;
         CREATE INDEX ON orders (user_id); CREATE INDEX ON items (order_id)",
    )
    .unwrap();
    // The user, 10 orders and 20 items. Each may be looked up once more by the join.
    for (sql, count, most) in [
        (
            "SELECT o.*, u.email FROM orders o LEFT JOIN users u ON u.id = o.user_id
             WHERE u.email = 'u5'",
            10,
            22,
        ),
        (
            "SELECT o.*, u.email FROM orders o LEFT JOIN users u ON u.id = o.user_id
             WHERE u.id = 5",
            10,
            22,
        ),
        (
            "SELECT o.*, u.email FROM orders o LEFT JOIN users u ON u.id = o.user_id
             WHERE u.email = 'none'",
            0,
            0,
        ),
        (
            "SELECT o.*, u.email FROM orders o LEFT JOIN users u ON u.id = o.user_id
             WHERE u.email = 'u5' ORDER BY o.at DESC, o.id LIMIT 3",
            3,
            22,
        ),
        (
            "SELECT o.id FROM orders o FULL JOIN users u ON u.id = o.user_id
             WHERE u.email = 'u5' AND o.at >= 0",
            10,
            22,
        ),
        (
            "SELECT i.id FROM items i LEFT JOIN orders o ON o.id = i.order_id
             LEFT JOIN users u ON u.id = o.user_id WHERE u.email = 'u5'",
            20,
            62,
        ),
        ("SELECT * FROM list WHERE email = 'u5'", 10, 22),
        (
            "SELECT p.id, l.id FROM users p CROSS JOIN LATERAL (
                 SELECT o.id FROM orders o LEFT JOIN users u ON u.id = o.user_id
                 WHERE u.email = p.email) l WHERE p.id = 5",
            10,
            24,
        ),
        // Without the name of a table after a comma
        (
            "SELECT p.id, o.id FROM users p, orders o LEFT JOIN items i ON order_id = o.id
             WHERE i.id = 7 AND p.id = o.user_id",
            1,
            6,
        ),
        (
            "SELECT g.id, (SELECT max(o.id) FROM users p, orders o
                 LEFT JOIN items i ON order_id = o.id WHERE i.id = g.id AND p.id = o.user_id)
             FROM users g WHERE g.id = 7",
            1,
            7,
        ),
    ] {
        let expected = sorted(as_written(&mut s, sql).unwrap());
        assert_eq!(expected.len(), count, "{sql}");
        subquery::READS.take();
        assert_eq!(sorted(rows(&mut s, sql).unwrap()), expected, "{sql}");
        let (found, scanned) = subquery::READS.take();
        assert!(scanned.is_empty(), "{sql}: reads all of {scanned:?}");
        assert!(found <= most, "{sql}: found {found} rows");
        // This is what it saves.
        as_written(&mut s, sql).unwrap();
        assert!(!subquery::READS.take().1.is_empty(), "{sql}");
    }
}

/// An inner join may apply a condition to rows that have no match.
#[test]
fn queries_do_not_start_to_fail() {
    let mut s = session();
    s.execute_sql(TABLES).unwrap();
    s.execute_sql(
        "INSERT INTO a (id, b_id, x) VALUES (1, 1, 5), (2, NULL, 6);
         INSERT INTO b (id, v, s, y) VALUES (1, 2, '7', 2), (2, 0, 'x', 0)",
    )
    .unwrap();
    for sql in [
        "SELECT a.id FROM a LEFT JOIN b ON b.id = a.b_id WHERE 10 / b.v = 5",
        "SELECT a.id FROM a LEFT JOIN b ON b.id = a.b_id WHERE b.s::int = 7",
        "SELECT a.id FROM b RIGHT JOIN a ON b.id = a.b_id WHERE b.s::int = 7",
        "SELECT id FROM ab WHERE 10 / y = 5",
    ] {
        assert_eq!(joins(&mut s, sql), "I", "{sql}");
        assert_eq!(as_written(&mut s, sql).unwrap(), ["[Int64(1)]"], "{sql}");
        assert_eq!(rows(&mut s, sql).unwrap(), ["[Int64(1)]"], "{sql}");
    }
    let sql = "SELECT a.id FROM a LEFT JOIN b ON b.id = a.b_id WHERE 10 / (b.v - 2) = 5";
    assert_eq!(rows(&mut s, sql).unwrap_err().sqlstate(), "22012");
}

#[test]
fn subqueries_find_their_joins_once() {
    let mut s = session();
    s.execute_sql(TABLES).unwrap();
    s.execute_sql(
        "INSERT INTO a (id, b_id, x) VALUES (1, 1, 5), (2, NULL, 6), (3, 2, 7), (4, 1, 8);
         INSERT INTO b (id, v, s, y) VALUES (1, 2, '7', 2), (2, 3, '8', 1), (3, 0, 'x', 0)",
    )
    .unwrap();
    let from = "FROM a LEFT JOIN b ON b.id = a.b_id WHERE a.id >= o.id AND";
    for sql in [
        format!("(SELECT count(*) {from} b.v = 2)"),
        format!("o.x IN (SELECT a.x {from} b.v = 2)"),
        format!("ARRAY(SELECT a.x {from} b.v = 2 ORDER BY b.v + a.x)"),
        format!("(SELECT count(*) {from} b.v IS NULL)"),
        // As an inner join, these fail for a row of `b` that no row of `a` has.
        format!("(SELECT count(*) {from} 10 / b.y = 5)"),
        format!("(SELECT max(a.id) {from} b.s::int = 7)"),
    ] {
        let sql = format!("SELECT o.id, {sql} FROM a o ORDER BY 1");
        let expected = as_written(&mut s, &sql).unwrap();
        let before = JOIN_SEARCHES.get();
        assert_eq!(rows(&mut s, &sql).unwrap(), expected, "{sql}");
        assert_eq!(JOIN_SEARCHES.get() - before, 1, "{sql}");
    }
}

#[test]
fn joins_of_subqueries_do_not_depend_on_values() {
    let mut s = session();
    s.execute_sql(TABLES).unwrap();
    s.execute_sql(
        "INSERT INTO a (id, b_id, x) VALUES (1, 1, NULL), (2, 1, 2), (3, 2, NULL), (4, NULL, 2);
         INSERT INTO b (id, v) VALUES (1, 2), (2, NULL)",
    )
    .unwrap();
    for order in ["", " DESC"] {
        let sql = format!(
            "SELECT o.id, (SELECT count(*) FROM a LEFT JOIN b ON b.id = a.b_id
                           WHERE b.v = o.x OR b.v = $1 AND a.id = o.id)
             FROM a o ORDER BY 1{order}"
        );
        let stmt = parse_one(&sql).unwrap();
        for param in [Value::Null, Value::Int64(2)] {
            let mut run = |as_written| {
                s.as_written.set(as_written);
                let result = s.execute_stmt(&stmt, std::slice::from_ref(&param));
                s.as_written.set(false);
                result.unwrap().rows
            };
            assert_eq!(run(false), run(true), "{sql} {param:?}");
        }
    }
}

/// A subquery keeps its joins, but afterwards `v` is in another table. No statement sees that between
/// two runs of a subquery.
#[test]
fn joins_of_subqueries_follow_the_schema() {
    let count =
        "(SELECT count(*) FROM t LEFT JOIN u ON u.id = t.u_id WHERE v = 2 AND t.id >= o.id)";
    let changes = [
        "PERFORM set_config('search_path', 'later', false);",
        "ALTER TABLE u DROP COLUMN v; ALTER TABLE t ADD COLUMN v INT DEFAULT 2;",
    ];
    for change in changes {
        for sql in [
            format!("SELECT id FROM o WHERE {count} + CASE id WHEN 1 THEN change() ELSE 0 END > 0"),
            format!("UPDATE o SET n = {count} RETURNING id, n"),
            format!("UPDATE o SET n = 0 RETURNING id, {count}"),
            format!("DELETE FROM o WHERE id > 0 RETURNING id, {count}"),
        ] {
            let results = [true, false].map(|as_written| {
                let mut s = session();
                s.execute_sql(&format!(
                    "CREATE TABLE t (id INT, u_id INT); CREATE TABLE u (id INT, v INT);
                     CREATE TABLE o (id INT PRIMARY KEY, n INT);
                     INSERT INTO t VALUES (1, 1), (2, 1), (3, NULL); INSERT INTO u VALUES (1, 2);
                     INSERT INTO o VALUES (1, 0), (2, 0), (3, 0);
                     CREATE SCHEMA later;
                     CREATE TABLE later.t (id INT, u_id INT, v INT);
                     CREATE TABLE later.u (id INT);
                     INSERT INTO later.t VALUES (1, 1, 2), (2, 1, 2), (3, NULL, 2);
                     CREATE FUNCTION change() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN
                         {change}
                         RETURN 0;
                     END $$;
                     CREATE FUNCTION of_row() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN
                         IF old.id = 1 THEN PERFORM public.change(); END IF;
                         RETURN coalesce(new, old);
                     END $$;
                     CREATE TRIGGER r BEFORE UPDATE OR DELETE ON o
                         FOR EACH ROW EXECUTE FUNCTION of_row()"
                ))
                .unwrap();
                s.as_written.set(as_written);
                rows(&mut s, &sql).map_err(|e| e.to_string())
            });
            assert_eq!(results[0], results[1], "{change} {sql}");
        }
    }
}

struct Gen(StdRng);

impl Gen {
    fn pick<'a>(&mut self, from: &[&'a str]) -> &'a str {
        from.choose(&mut self.0).unwrap()
    }

    fn value(&mut self) -> String {
        match self.0.random_range(0..5) {
            0 => "NULL".into(),
            _ => self.0.random_range(0..5).to_string(),
        }
    }

    fn fill(&mut self, s: &mut Session) {
        let (id, text) = (["1", "2", "3", "4", "5", "6"], ["NULL", "'a'", "'B'", "''"]);
        for table in ["a", "b", "c"] {
            for id in &id[..self.0.random_range(0..=id.len())] {
                let [x, other, v] = [(); 3].map(|()| self.value());
                let text = self.pick(&text);
                let last = match table {
                    "a" => format!(", {}", self.pick(&["NULL", "true", "false"])),
                    "b" => format!(
                        ", {}",
                        self.pick(&["NULL", "'{}'", "'{1,NULL}'", "'{2,3}'"])
                    ),
                    _ => String::new(),
                };
                let sql =
                    format!("INSERT INTO {table} VALUES ({id}, {x}, {other}, {v}, {text}{last})");
                s.execute_sql(&sql).unwrap();
            }
        }
    }

    /// A column with a number of one of the first `n` tables.
    fn column(&mut self, n: usize) -> String {
        let table = self.0.random_range(0..n);
        let own = [
            ["id", "x", "b_id", "v"],
            ["id", "y", "a_id", "v"],
            ["id", "z", "b_id", "v"],
        ];
        format!("t{table}.{}", self.pick(&own[table % 3]))
    }

    fn condition(&mut self, n: usize, depth: usize) -> String {
        if depth > 0 && self.0.random_ratio(1, 2) {
            let [l, r] = [(); 2].map(|()| self.condition(n, depth - 1));
            return match self.0.random_range(0..6) {
                0..3 => format!("({l} AND {r})"),
                3..5 => format!("({l} OR {r})"),
                _ => format!("NOT ({l})"),
            };
        }
        let (c, d) = (self.column(n), self.column(n));
        let (v, w) = (self.value(), self.value());
        let op = self.pick(&["=", "=", "=", "<>", "<", ">="]);
        let text = format!("t{}.s", self.0.random_range(0..n));
        match self.0.random_range(0..24) {
            0..5 => format!("{c} {op} {v}"),
            5..7 => format!("{c} {op} {d}"),
            7 => format!("{c} IS NULL"),
            8 => format!("{c} IS NOT NULL"),
            9 => format!("{c} IN ({v}, {w})"),
            10 => format!("{c} NOT IN ({v}, {w})"),
            11 => format!("{c} BETWEEN {v} AND {d}"),
            12 => format!("{c} NOT BETWEEN {v} AND {d}"),
            13 => format!(
                "({c} {op} {v}) IS {}",
                self.pick(&["TRUE", "FALSE", "NOT TRUE", "UNKNOWN"])
            ),
            14 => format!("coalesce({c}, {d}) {op} {v}"),
            15 => format!("{c} IS DISTINCT FROM {d}"),
            16 => format!("{c} + {d} {op} {v}"),
            17 => format!("6 / {c} {op} 2"),
            18 => format!("lower({text}) = 'b'"),
            19 => format!("{text} LIKE 'a%'"),
            20 => format!("{c} IN (SELECT z FROM c)"),
            21 => format!("{c} NOT IN (SELECT y FROM b)"),
            22 => format!("{c} = ANY(ARRAY[{v}, {w}]::int[])"),
            _ => format!("abs({c}) > ALL(SELECT x FROM a WHERE a.id < {d})"),
        }
    }

    /// The query, and the same with conditions that no join can use.
    fn query(&mut self) -> [String; 2] {
        let n = self.0.random_range(2..=4);
        let mut from = "a t0".to_string();
        let mut hidden = from.clone();
        for i in 1..n {
            let join = self.pick(&["LEFT", "LEFT", "LEFT", "RIGHT", "FULL", "INNER"]);
            let table = ["a", "b", "c"][i % 3];
            // The same column in two joins would be ambiguous.
            if i == 1 && self.0.random_ratio(1, 6) {
                let sql = format!(" {join} JOIN {table} t{i} USING (id)");
                from += &sql;
                hidden += &sql;
                continue;
            }
            let mine = format!(
                "t{i}.{}",
                self.pick(&["id", "b_id", "v"])
                    .replace("b_id", if i % 3 == 1 { "a_id" } else { "b_id" })
            );
            let mut on = format!("{mine} = {}", self.column(i));
            if self.0.random_ratio(1, 3) {
                on = format!("{on} AND {}", self.condition(i + 1, 1));
            }
            from += &format!(" {join} JOIN {table} t{i} ON {on}");
            hidden += &format!(" {join} JOIN {table} t{i} ON coalesce({on}, false)");
        }
        let condition = self.condition(n, 2);
        let items: Vec<String> = (0..n).map(|i| format!("t{i}.*")).collect();
        let end = match self.0.random_range(0..4) {
            0 => {
                let keys: Vec<String> = (0..n).map(|i| format!("t{i}.id")).collect();
                format!(" ORDER BY t0.v, {} LIMIT 3", keys.join(", "))
            }
            _ => String::new(),
        };
        let sql = |from: &str, condition: &str| {
            format!(
                "SELECT {} FROM {from} WHERE {condition}{end}",
                items.join(", ")
            )
        };
        [
            sql(&from, &condition),
            sql(&hidden, &format!("coalesce({condition}, false)")),
        ]
    }
}

#[test]
fn random_queries_give_the_same_rows() {
    let (mut changed, mut found, mut failed) = (0, 0, 0);
    for seed in 0..40 {
        let mut rng = Gen(StdRng::seed_from_u64(seed));
        let mut s = session();
        s.execute_sql(TABLES).unwrap();
        rng.fill(&mut s);
        for _ in 0..60 {
            let [sql, hidden] = rng.query();
            let Ok(expected) = as_written(&mut s, &sql) else {
                failed += 1;
                continue;
            };
            let expected = sorted(expected);
            let got = rows(&mut s, &sql).unwrap_or_else(|e| panic!("seed {seed}: {sql}: {e}"));
            assert_eq!(sorted(got), expected, "seed {seed}: {sql}");
            if let Ok(rows) = as_written(&mut s, &hidden) {
                assert_eq!(sorted(rows), expected, "seed {seed}: {hidden}");
            }
            let from = &sql[..sql.find(" ORDER BY").unwrap_or(sql.len())];
            // The same for each row of another table.
            let body = &from[from.find(" FROM ").unwrap()..];
            let nested = format!(
                "SELECT o.id, (SELECT count(*){body} AND o.id <> 2), \
                 EXISTS (SELECT 1{body} AND t0.v >= o.id) FROM a o ORDER BY 1"
            );
            if let Ok(expected) = as_written(&mut s, &nested) {
                let got = rows(&mut s, &nested);
                let got = got.unwrap_or_else(|e| panic!("seed {seed}: {nested}: {e}"));
                assert_eq!(got, expected, "seed {seed}: {nested}");
            }
            s.as_written.set(true);
            let written = joins(&mut s, from);
            s.as_written.set(false);
            if joins(&mut s, from) != written {
                changed += 1;
                found += usize::from(!expected.is_empty());
            }
        }
    }
    // Most of them have to say something.
    assert!(
        changed > 600 && found > 200 && failed < 1200,
        "{changed} {found} {failed}"
    );
}

#[test]
fn joins_are_known_resets_when_open_groups_bails_inline() {
    let mut s = session();
    s.execute_sql(
        "CREATE TABLE ja (id INT PRIMARY KEY, x INT, y INT);
         CREATE TABLE jb (id INT PRIMARY KEY, y INT);
         CREATE TABLE jc (id INT PRIMARY KEY, z INT, v INT);
         CREATE VIEW v_ja AS SELECT id, x, y FROM ja;
         INSERT INTO ja VALUES (1, 10, 1);
         INSERT INTO jb VALUES (1, 1);
         INSERT INTO jc VALUES (1, 1, 10);",
    )
    .unwrap();
    // Comma join with an unopenable group (`v_ja` is a view that also has column `y`, so
    // `can_open` reads the view catalog entry on every call and leaves the group closed) plus a
    // LEFT JOIN reduced to INNER JOIN (`WHERE jb.y = 1`): `exec_inner_joins` sets
    // `joins_are_known = true` and recurses into `exec_set_expr`, where `open_groups` reads the
    // view again. Injecting `NeedsOffload` on that read must NOT leave `joins_are_known == true`.
    let sql = "SELECT v_ja.id FROM v_ja LEFT JOIN jb ON jb.id = v_ja.id, jb AS jb2 JOIN jc ON y = z \
               WHERE jb.y = 1 AND jc.v = v_ja.x";
    let stmt = crate::parse_sql(sql).unwrap().pop().unwrap();
    // Sanity check: query runs cleanly and actually triggers outer-join reduction.
    let res_ok = s.execute_stmt(&stmt, &[]).unwrap();
    assert_eq!(res_ok.rows.len(), 1);
    let mut bailed = false;
    for every in 1..=60u64 {
        let _fault = kvist_store::enter_thread_inline_fault_inject(every);
        let _guard = kvist_store::enter_inline_guard();
        let res = s.execute_stmt(&stmt, &[]);
        drop(_guard);
        drop(_fault);
        if res.as_ref().is_err_and(SqlError::is_needs_offload) {
            bailed = true;
            assert!(
                !s.joins_are_known.get(),
                "joins_are_known leaked as true after inline NeedsOffload bail (every={every})"
            );
        }
    }
    assert!(bailed, "expected at least one inline NeedsOffload bail");
}
