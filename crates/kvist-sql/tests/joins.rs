//! Joins look up equal values instead of trying all pairs of rows. The result must be the same.
//!
//! Keep the tables tiny: without the lookups, these queries build the product of all tables.

mod common;

use common::*;
use kvist_sql::{Session, Value};

/// A session that gives up instead of filling the memory.
fn session() -> Session {
    let mut s = sess(&store());
    run(&mut s, "SET statement_timeout = '5s'");
    s
}

/// Small deterministic random numbers.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 20) as usize % n
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len())]
    }
}

const COLUMNS: [(&str, &str, &[&str]); 10] = [
    ("i4", "INT", &["0", "1", "2", "3"]),
    ("i8", "BIGINT", &["0", "1", "2", "9007199254740993"]),
    (
        "n",
        "NUMERIC",
        &["0", "1.0", "1.5", "2.00", "'NaN'", "9007199254740993"],
    ),
    (
        "f",
        "FLOAT8",
        &["0", "'-0'", "1", "1.5", "'NaN'", "9007199254740992"],
    ),
    ("t", "TEXT", &["'0'", "'1'", "'1.0'", "'a'", "''"]),
    ("v", "VARCHAR(5)", &["'0'", "'1'", "'a'", "'A'", "''"]),
    ("d", "DATE", &["'2024-01-01'", "'2024-01-02'"]),
    (
        "ts",
        "TIMESTAMPTZ",
        &["'2024-01-01'", "'2024-01-02'", "'2024-01-02 12:00'"],
    ),
    ("b", "BOOL", &["true", "false"]),
    (
        "iv",
        "INTERVAL",
        &["'1 day'", "'24 hours'", "'1 month'", "'30 days'"],
    ),
];

fn random_tables(s: &mut Session, rng: &mut Rng) {
    for (table, rows) in [("a", 9), ("b", 11), ("c", 5)] {
        let columns: Vec<String> = COLUMNS.iter().map(|(n, t, _)| format!("{n} {t}")).collect();
        run(
            s,
            &format!(
                "CREATE TABLE {table} (id INT PRIMARY KEY, {})",
                columns.join(", ")
            ),
        );
        for id in 0..rows {
            let values: Vec<&str> = (COLUMNS.iter())
                .map(|(_, _, values)| match rng.below(5) {
                    0 => "NULL",
                    _ => rng.pick(values),
                })
                .collect();
            run(
                s,
                &format!("INSERT INTO {table} VALUES ({id}, {})", values.join(", ")),
            );
        }
    }
}

/// A condition on any of `tables`; most are the equalities that joins look up.
fn condition(rng: &mut Rng, tables: &[&str]) -> String {
    let column = rng.below(COLUMNS.len());
    let (name, _, values) = COLUMNS[column];
    let x = format!("{}.{name}", rng.pick(tables));
    // Another type that has a `=` with the first: all numbers, texts, or dates and times.
    let alike = [0..4, 4..6, 6..8].into_iter().find(|c| c.contains(&column));
    let alike = alike.unwrap_or(column..column + 1);
    let y = COLUMNS[alike.start + rng.below(alike.len())].0;
    let other = rng.pick(tables);
    let value = rng.pick(values);
    match rng.below(17) {
        0..=6 => format!("{x} = {other}.{name}"),
        7 | 15 => format!("{x} = {other}.{y}"),
        8 => format!("{x} = {other}.{name} OR {x} IS NULL"),
        9 => format!("{x} <= {other}.{name}"),
        10 => format!("{x} = {value}"),
        11 => format!("{x} IS NULL"),
        12 => format!("NOT ({x} BETWEEN {value} AND {other}.{name})"),
        13 => format!("{x} IN ({value}, NULL)"),
        14 => format!("CASE WHEN {x} = {value} THEN {other}.b ELSE true END"),
        _ => format!("{x} <> {other}.{name}"),
    }
}

fn conditions(rng: &mut Rng, n: usize, tables: &[&str]) -> String {
    let all: Vec<String> = (0..n)
        .map(|_| format!("({})", condition(rng, tables)))
        .collect();
    all.join(" AND ")
}

/// The rows, sorted: a join on one integer column does not keep the order.
fn sorted_rows(s: &mut Session, sql: &str) -> Vec<String> {
    let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let row = |r: &Vec<Value>| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|");
    let mut rows: Vec<String> = res.last().unwrap().rows.iter().map(row).collect();
    rows.sort();
    rows
}

/// `COALESCE` hides the condition from the join, which then tries all pairs.
fn hidden(cond: &str) -> String {
    format!("COALESCE({cond}, false)")
}

#[test]
fn random_joins_equal_the_plain_nested_loop() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let mut with_rows = 0;
    for round in 0..6 {
        let mut s = session();
        random_tables(&mut s, &mut rng);
        // Tables are read in another way inside a transaction.
        if round % 2 == 1 {
            run(&mut s, "BEGIN");
        }
        for _ in 0..100 {
            let mut fast = "SELECT a.id, b.id, c.id FROM a".to_string();
            let mut slow = fast.clone();
            // `ON` does not see the tables before a comma.
            let mut visible = vec!["a"];
            for table in ["b", "c"] {
                match rng.pick(&[
                    ",",
                    ",",
                    "CROSS JOIN",
                    "JOIN",
                    "LEFT JOIN",
                    "RIGHT JOIN",
                    "FULL JOIN",
                ]) {
                    kind @ ("," | "CROSS JOIN") => {
                        if kind == "," {
                            visible.clear();
                        }
                        visible.push(table);
                        for sql in [&mut fast, &mut slow] {
                            *sql += &format!(" {kind} {table}");
                        }
                    }
                    kind => {
                        visible.push(table);
                        let n = 1 + rng.below(3);
                        let on = conditions(&mut rng, n, &visible);
                        fast += &format!(" {kind} {table} ON {on}");
                        slow += &format!(" {kind} {table} ON {}", hidden(&on));
                    }
                }
            }
            let n = rng.below(5);
            if n > 0 {
                let cond = conditions(&mut rng, n, &["a", "b", "c"]);
                fast += &format!(" WHERE {cond}");
                slow += &format!(" WHERE {}", hidden(&cond));
            }
            let got = sorted_rows(&mut s, &fast);
            let want = sorted_rows(&mut s, &slow);
            assert_eq!(got, want, "{fast}");
            with_rows += usize::from(!want.is_empty());
        }
    }
    assert!(with_rows > 150, "only {with_rows} queries had rows");
}

/// The division fails for every pair with different values of `x`.
#[test]
fn joins_only_try_pairs_with_equal_values() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (x INT, y INT); CREATE TABLE b (x INT, y INT);
         INSERT INTO a SELECT i, i FROM generate_series(1, 150) i;
         INSERT INTO b SELECT i, i FROM generate_series(1, 150) i;",
    );
    let cond = "1 / (CASE WHEN a.x = b.x THEN 1 ELSE 0 END) = 1 AND a.x = b.x AND b.y = a.y";
    for from in [
        "JOIN b ON",
        "LEFT JOIN b ON",
        "RIGHT JOIN b ON",
        "FULL JOIN b ON",
        ", b WHERE",
    ] {
        let sql = format!("SELECT count(*) FROM a {from} {cond}");
        assert_eq!(q(&mut s, &sql), "150", "{sql}");
    }
    let hidden = format!("SELECT 1 FROM a, b WHERE {}", hidden(cond));
    assert_eq!(code(&mut s, &hidden), "22012");
}

/// `=` parses the text, so other texts than that of the vector can be equal to it.
#[test]
fn a_vector_equals_a_text_by_its_numbers() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (v VECTOR(2)); CREATE TABLE b (t TEXT);
         INSERT INTO a VALUES ('[1,2]'), ('[3,4]');
         INSERT INTO b VALUES ('[1,2]'), ('[1.0, 2]'), ('[1,3]');",
    );
    for from in ["JOIN b ON", "LEFT JOIN b ON", ", b WHERE"] {
        let sql = format!("SELECT count(b.t) FROM a {from} a.v = b.t");
        assert_eq!(q(&mut s, &sql), "2", "{sql}");
    }
}

/// The division fails if a row that the other conditions leave out gets into the join.
#[test]
fn conditions_on_one_table_run_before_the_join() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE t (x INT); INSERT INTO t SELECT i FROM generate_series(1, 30) i;",
    );
    let one = "1 / (CASE WHEN a.x = 7 AND b.x < 3 AND c.x > 20 THEN 1 ELSE 0 END) = 1";
    let sql = format!(
        "SELECT count(*) FROM t a, t b, t c
         WHERE {one} AND a.x = '7'::int AND b.x < 3 AND c.x > 20"
    );
    assert_eq!(q(&mut s, &sql), "20");
}

#[test]
fn outer_joins_keep_unmatched_rows() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (id INT, x INT, y INT); CREATE TABLE b (id INT, x INT, y INT);
         INSERT INTO a VALUES (1, 1, 1), (2, 1, NULL), (3, 2, 2);
         INSERT INTO b VALUES (1, 1, 1), (2, NULL, 1), (3, 2, 9);",
    );
    let on = "ON a.x = b.x AND a.y = b.y AND a.id < 9";
    let mut ids = |rest: &str| q(&mut s, &format!("SELECT a.id, b.id FROM a {rest}"));
    assert_eq!(ids(&format!("LEFT JOIN b {on}")), "1|1;2|NULL;3|NULL");
    assert_eq!(ids(&format!("RIGHT JOIN b {on}")), "1|1;NULL|2;NULL|3");
    assert_eq!(
        ids(&format!("FULL JOIN b {on}")),
        "1|1;2|NULL;3|NULL;NULL|2;NULL|3"
    );
    // A condition in ON only decides about matches, one in WHERE about rows.
    assert_eq!(
        ids("LEFT JOIN b ON a.x = b.x AND a.y = 2"),
        "1|NULL;2|NULL;3|3"
    );
    assert_eq!(
        ids("LEFT JOIN b ON a.x = b.x AND a.y = b.y WHERE b.id IS NULL"),
        "2|NULL;3|NULL"
    );
    assert_eq!(
        ids("RIGHT JOIN b ON a.x = b.x AND a.y = b.y WHERE a.id IS NULL"),
        "NULL|2;NULL|3"
    );
    assert_eq!(
        ids(", a c RIGHT JOIN b ON b.id = 9 AND b.x = c.x WHERE c.x IS NULL AND a.id < 3"),
        "1|1;1|2;1|3;2|1;2|2;2|3"
    );
    // `WHERE` also checks the rows that a later join makes up.
    let made_up =
        "SELECT a.id, b.id FROM a c JOIN a ON c.id = a.id RIGHT JOIN b ON a.id = b.x AND b.id = 9";
    assert_eq!(q(&mut s, made_up), "NULL|1;NULL|2;NULL|3");
    assert_eq!(q(&mut s, &format!("{made_up} WHERE a.x = 1")), "");
}

#[test]
fn using_several_columns() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (x INT, y TEXT, p INT); CREATE TABLE b (x BIGINT, y VARCHAR(9), q INT);
         INSERT INTO a VALUES (1, 'a', 1), (1, 'b', 2), (2, NULL, 3);
         INSERT INTO b VALUES (1, 'b', 4), (2, NULL, 5), (1, 'c', 6);",
    );
    assert_eq!(q(&mut s, "SELECT * FROM a JOIN b USING (x, y)"), "1|b|2|4");
    assert_eq!(
        q(&mut s, "SELECT * FROM a FULL JOIN b USING (x, y)"),
        "1|a|1|NULL;1|b|2|4;2|NULL|3|NULL;2|NULL|NULL|5;1|c|NULL|6"
    );
    // `x` is the merged column.
    run(
        &mut s,
        "CREATE TABLE c (z INT); INSERT INTO c VALUES (1), (3)",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT p, z FROM a JOIN b USING (x, y), c WHERE x = z"
        ),
        "2|1"
    );
}

/// As in PostgreSQL, also without rows.
#[test]
fn using_needs_types_that_can_be_compared() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE t (id TEXT); CREATE TABLE i (id INT); CREATE TABLE u (id UUID);
         CREATE TABLE d (id DATE); CREATE TABLE l (id INT[]); CREATE TABLE n (id NUMERIC);
         CREATE TABLE v (id VARCHAR(3));",
    );
    let check = |s: &mut Session, from: &str, want: &str| {
        for join in ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"] {
            let sql = format!("SELECT * FROM {} USING (id)", from.replace("JOIN", join));
            assert_eq!(code(s, &sql), want, "{sql}");
        }
    };
    for rows in ["", "INSERT INTO t VALUES ('1'); INSERT INTO i VALUES (1);"] {
        if !rows.is_empty() {
            run(&mut s, rows);
        }
        for from in ["t JOIN i", "i JOIN t", "t JOIN u", "i JOIN d", "l JOIN i"] {
            check(&mut s, from, "42883");
        }
        for from in ["i JOIN n", "t JOIN v", "i JOIN (SELECT 1 AS id) x"] {
            check(&mut s, from, "ok");
        }
    }
    let err = s.execute_sql("SELECT * FROM t JOIN i USING (id)");
    let err = err.unwrap_err().to_string();
    assert!(err.contains("text = integer"), "{err}");
}

#[test]
fn errors_in_join_conditions_are_reported() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (id INT, x INT); CREATE TABLE b (id INT, x INT);
         INSERT INTO a VALUES (1, 0), (2, 5); INSERT INTO b VALUES (3, 0), (4, 5);",
    );
    // No pair has equal ids.
    for (sql, want) in [
        (
            "SELECT 1 FROM a, b WHERE a.nope = 1 AND a.id = b.id",
            "42703",
        ),
        ("SELECT 1 FROM a, b WHERE id = 1 AND a.x = b.x", "42702"),
        (
            "SELECT 1 FROM a LEFT JOIN b ON a.nope = 1 AND a.id = b.id",
            "42703",
        ),
        (
            "SELECT 1 FROM a, b WHERE a.id = 'nope'::regclass AND a.x = b.x",
            "42P01",
        ),
        // Pairs that the equality leaves out do not fail, as before.
        ("SELECT 1 FROM a, b WHERE a.id = b.id AND 1 / a.x > 0", "ok"),
        (
            "SELECT 1 FROM a JOIN b ON a.id = b.id AND 1 / a.x > 0",
            "ok",
        ),
        (
            "SELECT 1 FROM a, b WHERE a.x = b.x AND 1 / a.x > 0",
            "22012",
        ),
        (
            "SELECT 1 FROM a JOIN b ON a.x = b.x AND 1 / a.x >= 0",
            "22012",
        ),
    ] {
        assert_eq!(code(&mut s, sql), want, "{sql}");
    }
}

/// No pair has equal ids, so nothing else may be computed for one, not even to look for errors.
#[test]
fn pairs_that_do_not_match_cause_no_errors() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (id INT, x INT); CREATE TABLE b (id INT, x INT);
         INSERT INTO a VALUES (1, 0), (2, 5); INSERT INTO b VALUES (3, 0), (4, 5);",
    );
    for sql in [
        "SELECT 1 FROM a, b WHERE 1 / (a.x - b.x) > 0 AND a.id = b.id",
        "SELECT 1 FROM a, b WHERE 1 / COALESCE(a.x, 0) > 0 AND a.id = b.id",
        "SELECT 1 FROM a, b WHERE set_config('application_name', 'x', false) = 'x' AND a.id = b.id",
        "SELECT 1 FROM a, b, LATERAL generate_series(1, 1 / a.x) n WHERE a.id = b.id",
    ] {
        assert_eq!(q(&mut s, sql), "", "{sql}");
    }
    let name = q(&mut s, "SELECT current_setting('application_name')");
    assert_ne!(name, "x");
    let left = "SELECT count(*) FROM a LEFT JOIN b ON a.id = b.id AND 1 / (a.x - b.x) > 0";
    assert_eq!(q(&mut s, left), "2");
}

#[test]
fn comma_joins_with_subqueries_and_lateral() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (id INT, x INT); CREATE TABLE b (id INT, x INT);
         INSERT INTO a VALUES (1, 1), (2, 2), (3, 3); INSERT INTO b VALUES (1, 2), (2, 3), (3, 3);",
    );
    // `x` and `a.id` inside the subquery: its own tables come before those outside.
    assert_eq!(
        q(
            &mut s,
            "SELECT id, (SELECT count(*) FROM b, a c WHERE b.x = c.x AND c.id = a.id) FROM a"
        ),
        "1|0;2|1;3|2"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT a.id, n FROM a, LATERAL generate_series(1, a.x) n, b WHERE b.id = n AND a.id = b.x"
        ),
        "2|1;3|2;3|3"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT a.id, b.id FROM a, b WHERE a.x = b.x AND EXISTS (SELECT 1 FROM b z WHERE z.id = a.id AND z.x = 3)"
        ),
        "2|1;3|2;3|3"
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM a, b"), "9");
    assert_eq!(q(&mut s, "SELECT count(*) FROM a, b WHERE false"), "0");
    run(&mut s, "DELETE FROM b");
    assert_eq!(q(&mut s, "SELECT count(*) FROM a, b WHERE a.x = b.x"), "0");
}

#[test]
fn random_comma_joins_equal_the_plain_nested_loop() {
    let mut rng = Rng(0x2545_F491_4F6C_DD1D);
    let mut with_rows = 0;
    for round in 0..4 {
        let mut s = session();
        random_tables(&mut s, &mut rng);
        if round % 2 == 1 {
            run(&mut s, "BEGIN");
        }
        for _ in 0..25 {
            let mut from = "SELECT * FROM a, b, c, (SELECT * FROM c WHERE id < 3) d".to_string();
            let mut tail = "";
            if rng.below(3) == 0 {
                // After a comma, `ON` would not see `b` and `c`.
                from = from.replace(", ", " CROSS JOIN ");
                tail = " LEFT JOIN a e ON e.i4 = c.i4 AND e.id = b.id";
            }
            let n = 2 + rng.below(4);
            let cond = conditions(&mut rng, n, &["a", "b", "c", "d"]);
            let fast = format!("{from}{tail} WHERE {cond}");
            let slow = format!("{from}{tail} WHERE {}", hidden(&cond));
            let got = sorted_rows(&mut s, &fast);
            let want = sorted_rows(&mut s, &slow);
            assert_eq!(got, want, "{fast}");
            with_rows += usize::from(!want.is_empty());
        }
    }
    assert!(with_rows > 25, "only {with_rows} queries had rows");
}

/// `c` connects `a` and `b`, so it is joined before `b`. The output must not show that.
#[test]
fn comma_joins_keep_the_order_of_rows_and_columns() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (x INT, p INT); CREATE TABLE b (y INT, q INT); CREATE TABLE c (x INT, y INT);
         INSERT INTO a SELECT i, i FROM generate_series(1, 20) i;
         INSERT INTO b SELECT i, -i FROM generate_series(1, 20) i;
         INSERT INTO c SELECT i, 21 - i FROM generate_series(1, 20) i;",
    );
    let sql = "SELECT * FROM a, b, c WHERE a.x = c.x AND c.y = b.y LIMIT 2";
    assert_eq!(q(&mut s, sql), "1|1|20|-20|1|20;2|2|19|-19|2|19");
    // Two connected pairs that only a product can combine.
    let sql = "SELECT count(*), min(a.p) FROM a, b, c, a d
               WHERE a.x = c.x AND b.y = d.x AND c.y < 5 AND b.q > -4";
    assert_eq!(q(&mut s, sql), "12|17");
    // The second `c` has no name of its own: the first one counts.
    let sql = "SELECT count(*) FROM a, c, b, c WHERE c.x = 1 AND b.y = c.y AND a.x = c.x";
    assert_eq!(q(&mut s, sql), "20");
}

/// Queries on tables that are read in several parts, against the plan for `ctid`, which reads all
/// rows of both sides. Most rows of `r` have no match.
#[test]
fn large_joins_equal_those_that_read_all_rows() {
    let mut s = session();
    run(&mut s, "SET statement_timeout = '60s'");
    run(
        &mut s,
        "CREATE TABLE l (id INT PRIMARY KEY, k INT, n NUMERIC, f FLOAT8, t TEXT, x INT);
         CREATE TABLE r (id INT PRIMARY KEY, k BIGINT, n NUMERIC, f FLOAT8, t TEXT, x INT);
         CREATE TABLE m (id INT PRIMARY KEY, x INT);
         INSERT INTO l SELECT i, nullif(i * 37 % 9000, 0), i * 37 % 9000, i * 37 % 9000,
             't' || i * 37 % 9000, i % 10 FROM generate_series(1, 400) i;
         INSERT INTO l SELECT i, i % 7, i % 7 + 0.5, 'NaN', NULL, NULL
             FROM generate_series(401, 450) i;
         INSERT INTO r SELECT i, nullif(i % 6000, 5), i % 6000 + 0.0, i % 6000, 't' || i % 6000, i % 10
             FROM generate_series(1, 12000) i;
         INSERT INTO r SELECT i, NULL, i % 7 + 0.5, 'NaN', NULL, 1 FROM generate_series(12001, 12020) i;
         INSERT INTO m SELECT i, i % 10 FROM generate_series(1, 300) i;
         CREATE SCHEMA o;
         CREATE TABLE o.r (id INT, j INT, k BIGINT, n NUMERIC, f FLOAT8, t TEXT, x INT);
         INSERT INTO o.r SELECT i, i % 1500, i + 5000, i + 5000, i + 5000, 't' || i + 5000, i % 3
             FROM generate_series(1, 3000) i;",
    );
    let keys = [
        "r.k = l.k",
        "r.n = l.n",
        "r.f = l.f",
        "r.t = l.t",
        "r.f = l.k",
        "l.n = r.k",
        "r.n = l.f",
        "r.k = l.k AND r.x = l.x",
        "r.t = l.t AND r.id > l.id",
        "r.k = l.k AND l.x > 3",
        "r.k = l.k + 1",
        "r.t = 't' || l.k AND r.x < l.x",
        "r.t = l.t AND r.x < 5",
    ];
    let check = |s: &mut Session, begin: &str| {
        run(s, begin);
        let mut with_rows = 0;
        for key in keys {
            for from in [
                format!("l JOIN r ON {key}"),
                format!("l LEFT JOIN r ON {key}"),
                format!("l RIGHT JOIN r ON {key}"),
                format!("l FULL JOIN r ON {key}"),
                format!("l, r WHERE {key}"),
                format!("l JOIN r ON true WHERE {key} AND r.x <> 4"),
                format!("l LEFT JOIN r ON {key} WHERE r.id IS NULL"),
                format!("l LEFT JOIN r ON {key} WHERE NOT (r.x = 3)"),
                format!("l LEFT JOIN r ON {key} LEFT JOIN m ON m.id = r.id"),
                format!("l LEFT JOIN r ON {key} JOIN m ON m.x = r.x AND m.id < 20"),
                format!("m JOIN l ON l.id = m.id LEFT JOIN r ON {key}"),
                format!("l LEFT JOIN r ON {key} FULL JOIN m ON m.id = l.id"),
                format!("m, l LEFT JOIN r ON {key} WHERE m.id = l.id"),
                // Here `r` is the first table with that name, and `o.r.j` is only in the other.
                format!("l JOIN r ON r.id < 20 JOIN o.r ON o.r.j = l.id WHERE {key}"),
                format!("l LEFT JOIN r ON {key} JOIN o.r ON o.r.j = l.id WHERE r.x < 5"),
                format!("l, r, o.r WHERE {key} AND o.r.j = l.id"),
                format!("r, o.r, l WHERE {key} AND o.r.j = l.id"),
            ] {
                // An expression with a name that two tables have is not a key: too slow here.
                if key.contains(['+', '|']) && from.contains(", o.r") {
                    continue;
                }
                let sql = |ctid: &str| {
                    format!(
                        "SELECT count(*), sum(l.id), sum(r.id), count(l.id), max(r.t){ctid} FROM {from}"
                    )
                };
                let got = q(s, &sql(""));
                // The plan for `ctid` does not depend on where it is used.
                let want = q(s, &sql(", count(l.ctid)"));
                let want = want.rsplit_once('|').unwrap().0;
                assert_eq!(got, want, "{begin}: {from}");
                with_rows += usize::from(!got.starts_with("0|"));
            }
        }
        assert!(with_rows > 100, "only {with_rows} joins had rows");
    };
    check(&mut s, "");
    let changes = "UPDATE r SET k = 74, t = 't74' WHERE id % 1000 = 1;
                   DELETE FROM r WHERE id % 37 = 0; UPDATE l SET k = 3 WHERE id < 20;
                   INSERT INTO r SELECT i, 37, 37, 37, 't37', 2 FROM generate_series(20001, 20040) i";
    check(&mut s, &format!("BEGIN; {changes}"));
    run(&mut s, "ROLLBACK");
    let begin = "BEGIN ISOLATION LEVEL SERIALIZABLE";
    check(&mut s, &format!("{begin}; {changes}"));
}

/// A condition on a table does not leave out rows of another one that has the same name in another
/// schema.
#[test]
fn tables_with_the_same_name_in_two_schemas() {
    let mut s = session();
    run(
        &mut s,
        "CREATE SCHEMA x; CREATE SCHEMA y;
         CREATE TABLE l (k INT, j INT, v INT);
         CREATE TABLE x.r (k INT, v INT); CREATE TABLE y.r (j INT, v INT);
         INSERT INTO l VALUES (1, 1, 1); INSERT INTO x.r VALUES (1, 1);
         INSERT INTO y.r SELECT i, 1000 + i FROM generate_series(1, 100) i;",
    );
    for index in ["", "CREATE INDEX y_v ON y.r (v); CREATE INDEX l_v ON l (v)"] {
        run(&mut s, index);
        for from in [
            "l JOIN x.r ON x.r.k = l.k JOIN y.r ON y.r.j = l.j WHERE x.r.v = l.v",
            "l JOIN x.r ON x.r.k = l.k JOIN y.r ON y.r.j = l.j WHERE l.v = x.r.v AND x.r.v = 1",
            "l JOIN x.r ON x.r.k = l.k LEFT JOIN y.r ON y.r.j = l.j WHERE x.r.v = l.v",
            "l LEFT JOIN x.r ON x.r.k = l.k JOIN y.r ON y.r.j = l.j WHERE x.r.v = 1",
            "l LEFT JOIN x.r ON x.r.k = l.k JOIN y.r ON y.r.j = l.j WHERE y.r.v = 1001",
            "l, x.r, y.r WHERE x.r.k = l.k AND y.r.j = l.j AND x.r.v = l.v",
            "x.r, l, y.r WHERE x.r.k = l.k AND y.r.j = l.j AND x.r.v = l.v",
            "x.r, y.r, l WHERE x.r.k = l.k AND y.r.j = l.j AND x.r.v = l.v",
        ] {
            let sql = format!("SELECT count(*), count(y.r.j) FROM {from}");
            assert_eq!(q(&mut s, &sql), "1|1", "{sql} {index}");
        }
    }
}

/// Like a row that `WHERE` leaves out before a join, a row without a match causes no errors. One
/// with a match still does.
#[test]
fn rows_that_are_left_out_while_reading_cause_no_errors() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE l (k INT); CREATE TABLE r (k INT, v INT, t TEXT);
         INSERT INTO l SELECT i FROM generate_series(1, 5) i;
         INSERT INTO r SELECT i, i - 9, 'x' FROM generate_series(1, 200) i;
         UPDATE r SET t = '1' WHERE k < 6",
    );
    for from in [
        "l JOIN r ON r.k = l.k",
        "l LEFT JOIN r ON r.k = l.k",
        "l, r",
    ] {
        let key = if from == "l, r" { "r.k = l.k AND" } else { "" };
        for cond in ["10 / r.v < 0", "r.t::int = 1"] {
            let sql = format!("SELECT count(*) FROM {from} WHERE {key} {cond}");
            assert_eq!(q(&mut s, &sql), "5", "{sql}");
        }
        run(&mut s, "BEGIN; UPDATE r SET v = 0, t = 'x' WHERE k = 2");
        for (cond, error) in [("10 / r.v < 0", "22012"), ("r.t::int = 1", "22P02")] {
            let sql = format!("SELECT count(*) FROM {from} WHERE {key} {cond}");
            run(&mut s, "SAVEPOINT a");
            assert_eq!(code(&mut s, &sql), error, "{sql}");
            run(&mut s, "ROLLBACK TO a");
        }
        run(&mut s, "ROLLBACK");
    }
}

/// All `l` and `r` have the same name, as columns with the name `id` in the catalog. That makes 25
/// million pairs, of which the next table leaves 5000.
#[test]
fn a_join_that_the_next_one_makes_small_is_fast() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE l (id INT, name TEXT); CREATE TABLE r (id INT, name TEXT);
         INSERT INTO l SELECT i, 'id' FROM generate_series(1, 5000) i;
         INSERT INTO r SELECT * FROM l;
         CREATE TABLE t (l INT, r INT); INSERT INTO t SELECT id, id FROM l",
    );
    for order in ["l JOIN r", "r JOIN l"] {
        let sql = format!(
            "SELECT count(*), sum(l.id - r.id) FROM {order} ON r.name = l.name
             JOIN t ON t.r = r.id AND t.l = l.id"
        );
        assert_eq!(q(&mut s, &sql), "5000|0", "{order}");
    }
}

/// Which rows are left out depends on both tables, so all of them count as read.
#[test]
fn rows_that_are_left_out_while_reading_still_conflict() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE l (id INT PRIMARY KEY, k INT); CREATE TABLE r (id INT PRIMARY KEY, k INT);
         INSERT INTO l SELECT i, i FROM generate_series(1, 5) i;
         INSERT INTO r SELECT i, i FROM generate_series(100, 9000) i",
    );
    for join in ["JOIN", "LEFT JOIN"] {
        let (mut a, mut b) = (sess(&st), sess(&st));
        run(&mut a, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        let sql = format!("SELECT count(r.id) FROM l {join} r ON r.k = l.k");
        assert_eq!(q(&mut a, &sql), "0");
        run(&mut a, "INSERT INTO l VALUES (50, 50)");
        run(&mut b, "UPDATE r SET k = 3 WHERE id = 5000");
        assert_eq!(code(&mut a, "COMMIT"), "40001", "{sql}");
        run(&mut b, "UPDATE r SET k = id WHERE id = 5000");
    }
}

#[test]
fn a_join_that_leaves_out_rows_can_be_cancelled() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE l (k INT); CREATE TABLE r (k INT);
         INSERT INTO l SELECT i FROM generate_series(1, 50) i;
         INSERT INTO r SELECT i FROM generate_series(1, 60000) i",
    );
    let sql = "SELECT count(r.k) FROM l LEFT JOIN r ON r.k = l.k";
    let handle = s.interrupt();
    let cancelled = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|sc| {
        sc.spawn(|| {
            while !cancelled.load(std::sync::atomic::Ordering::Relaxed) {
                handle.cancel();
                std::thread::yield_now();
            }
        });
        let codes: Vec<_> = (0..20).map(|_| code(&mut s, sql)).collect();
        cancelled.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(codes.contains(&"57014"), "{codes:?}");
    });
    assert_eq!(q(&mut s, sql), "50");
}

/// `=` between what two rows compute, or another condition that is not an `=` of two columns.
fn condition_on_expressions(rng: &mut Rng, tables: &[&str]) -> String {
    const NUMBERS: [&str; 12] = [
        "{}.i4 + 1",
        "{}.i8 * 1",
        "{}.i4::numeric",
        "{}.i4::float8",
        "{}.n + 0.0",
        "{}.f + 0",
        "-{}.f",
        "abs({}.n)",
        "COALESCE({}.i4, 0)",
        "{}.i4 + {}.i8",
        "length({}.t)",
        "{}.n",
    ];
    const TEXTS: [&str; 6] = [
        "lower({}.v)",
        "{}.t || ''",
        "{}.i4::text",
        "{}.b::text",
        "NULLIF({}.t, '')",
        "{}.v",
    ];
    const TIMES: [&str; 5] = [
        "{}.d + 1",
        "{}.d::timestamptz",
        "{}.ts + {}.iv",
        "{}.ts::date",
        "{}.ts",
    ];
    const INTERVALS: [&str; 3] = ["{}.iv + '1 day'", "{}.iv * 2", "{}.iv"];
    let (a, b) = (rng.pick(tables), rng.pick(tables));
    let kinds: [&[&str]; 4] = [&NUMBERS, &TEXTS, &TIMES, &INTERVALS];
    let kind = kinds[[0, 0, 1, 1, 2, 3][rng.below(6)]];
    let x = rng.pick(kind).replace("{}", a);
    let y = rng.pick(kind).replace("{}", b);
    match rng.below(12) {
        0..=6 => format!("{x} = {y}"),
        7 => format!("{x} < {y}"),
        8 => format!("{x} = {y} OR {a}.i4 = {b}.i8"),
        9 => format!("{x} BETWEEN {y} AND {y}"),
        10 => format!("{a}.b = {b}.b AND {x} = {y}"),
        _ => format!("{x} IS NOT DISTINCT FROM {y}"),
    }
}

#[test]
fn random_joins_on_expressions_equal_the_plain_nested_loop() {
    let mut rng = Rng(0xD1B5_4A32_D192_ED03);
    let mut with_rows = 0;
    for round in 0..6 {
        let mut s = session();
        random_tables(&mut s, &mut rng);
        match round % 3 {
            1 => run(&mut s, "BEGIN; UPDATE a SET i4 = 2 WHERE id < 3"),
            2 => run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE"),
            _ => {}
        }
        for _ in 0..120 {
            let on = condition_on_expressions(&mut rng, &["a", "b"]);
            let on = match rng.below(3) {
                0 => format!("({on}) AND ({})", condition(&mut rng, &["a", "b"])),
                _ => format!("({on})"),
            };
            let on_c = condition_on_expressions(&mut rng, &["a", "b", "c"]);
            let filter = condition(&mut rng, &["a", "b"]);
            let sql = |hide: &dyn Fn(&str) -> String, from: usize| {
                let (on, on_c) = (hide(&on), hide(&on_c));
                let from = match from {
                    0 => format!("a JOIN b ON {on} WHERE {filter}"),
                    1 => format!("a LEFT JOIN b ON {on} WHERE {filter}"),
                    2 => format!("a RIGHT JOIN b ON {on}"),
                    3 => format!("a FULL JOIN b ON {on}"),
                    4 => format!("a, b WHERE {on} AND {filter}"),
                    5 => format!("a JOIN b ON true WHERE {on}"),
                    6 => format!("a, b, c WHERE {on} AND ({on_c})"),
                    7 => format!("c, a, b WHERE {on} AND ({on_c})"),
                    8 => format!("a LEFT JOIN b ON {on} JOIN c ON {on_c}"),
                    _ => format!("a JOIN b USING (i4) LEFT JOIN c ON {on_c}"),
                };
                format!("SELECT * FROM {from}")
            };
            let from = rng.below(10);
            let (sql, plain) = (sql(&|c| c.to_string(), from), sql(&hidden, from));
            let rows = sorted_rows(&mut s, &sql);
            assert_eq!(rows, sorted_rows(&mut s, &plain), "{sql}");
            with_rows += usize::from(!rows.is_empty());
        }
    }
    assert!(with_rows > 300, "only {with_rows} queries had rows");
}

/// The division fails for every pair with different values of `x`.
#[test]
fn joins_on_expressions_only_try_pairs_with_equal_values() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (x INT, t TEXT); CREATE TABLE b (x INT, t TEXT); CREATE TABLE c (x INT);
         INSERT INTO a SELECT i, 'T' || i FROM generate_series(1, 150) i;
         INSERT INTO b SELECT i + 1, 't' || i FROM generate_series(1, 150) i;
         INSERT INTO c SELECT 1 FROM generate_series(1, 3) i;",
    );
    let equal = "1 / (CASE WHEN a.x + 1 = b.x THEN 1 ELSE 0 END) = 1";
    for key in [
        "a.x + 1 = b.x",
        "b.t = lower(a.t)",
        "b.x::text = (a.x + 1)::text",
    ] {
        for from in [
            "a JOIN b ON",
            "a LEFT JOIN b ON",
            "a RIGHT JOIN b ON",
            "a FULL JOIN b ON",
            "a JOIN b ON true WHERE",
            "a, b WHERE",
        ] {
            let sql = format!("SELECT count(*) FROM {from} {equal} AND {key}");
            assert_eq!(q(&mut s, &sql), "150", "{sql}");
        }
        for from in ["a, b, c", "c, a, b", "a, c, b"] {
            let sql = format!("SELECT count(*) FROM {from} WHERE {equal} AND {key}");
            assert_eq!(q(&mut s, &sql), "450", "{sql}");
        }
        // The extra columns are gone.
        let sql = format!("SELECT * FROM a LEFT JOIN b ON {key} WHERE a.x = 7");
        assert_eq!(q(&mut s, &sql), "7|T7|8|t7", "{sql}");
        let sql = format!("SELECT * FROM c JOIN a ON true JOIN b ON {key} AND a.x = 7 LIMIT 1");
        assert_eq!(q(&mut s, &sql), "1|7|T7|8|t7", "{sql}");
        let sql = format!("SELECT * FROM a, c, b WHERE {key} AND a.x = 7 LIMIT 1");
        assert_eq!(q(&mut s, &sql), "7|T7|1|8|t7", "{sql}");
    }
    // The first condition alone leaves a third of all pairs.
    let sql = format!(
        "SELECT count(*) FROM (SELECT x, x % 3 AS k FROM a) a
         JOIN (SELECT x, (x - 1) % 3 AS k FROM b) b ON a.k = b.k AND a.x + 1 = b.x AND {equal}"
    );
    assert_eq!(q(&mut s, &sql), "150");
}

/// As in PostgreSQL, a row that a condition on its table leaves out may have any text.
#[test]
fn errors_in_joined_expressions() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (id INT, t TEXT, kind INT); CREATE TABLE b (id INT, t TEXT, kind INT);
         CREATE TABLE e (id INT, t TEXT); INSERT INTO a SELECT i, i, 1 FROM generate_series(1, 20) i;
         INSERT INTO a VALUES (21, 'bad', 2); INSERT INTO b SELECT * FROM a;",
    );
    let on = ["b.id = a.t::int", "b.t::int = a.id"];
    for on in on {
        for from in [
            "JOIN b ON",
            "LEFT JOIN b ON",
            "RIGHT JOIN b ON",
            "FULL JOIN b ON",
            ", b WHERE",
        ] {
            let sql = format!("SELECT count(*) FROM a {from} {on}");
            assert_eq!(code(&mut s, &sql), "22P02", "{sql}");
        }
    }
    let (a, b) = (on[0], on[1]);
    for (sql, rows) in [
        (format!("a JOIN b ON {a} AND a.kind = 1"), 20),
        (format!("a, b WHERE {a} AND lower(a.t) <> 'bad'"), 20),
        (format!("a, b WHERE {b} AND b.kind = 1"), 20),
        (format!("a JOIN b ON {a} WHERE a.kind = 1"), 20),
        (format!("a JOIN b ON {a} WHERE lower(a.t) <> 'bad'"), 20),
        (format!("a JOIN b ON {b} WHERE lower(b.t) <> 'bad'"), 20),
        (
            format!("a LEFT JOIN b ON {a} WHERE lower(a.t) <> 'bad'"),
            20,
        ),
        (format!("a LEFT JOIN b ON {b} AND b.kind = 1"), 21),
        (format!("a RIGHT JOIN b ON {a} AND a.kind = 1"), 21),
        // No pair of rows.
        (format!("a JOIN e b ON {a}"), 0),
        (format!("a LEFT JOIN e b ON {a}"), 21),
        (format!("e b LEFT JOIN a ON {a}"), 0),
        (format!("a, e b WHERE {a}"), 0),
    ] {
        let sql = format!("SELECT count(*) FROM {sql}");
        assert_eq!(q(&mut s, &sql), rows.to_string(), "{sql}");
    }
}

/// A row for which a key fails does not matter if nothing needs that key.
#[test]
fn keys_that_fail_for_rows_that_are_not_needed() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (id INT, t TEXT, kind INT); CREATE TABLE b (id INT, kind INT);
         CREATE TABLE c (aid INT); INSERT INTO a SELECT i, i, 1 FROM generate_series(1, 20) i;
         INSERT INTO a VALUES (21, 'bad', 9); INSERT INTO b SELECT i, 2 FROM generate_series(1, 21) i;
         INSERT INTO c SELECT i FROM generate_series(1, 20) i;",
    );
    for (from, rows) in [
        (
            "a JOIN b ON true WHERE a.kind < b.kind AND a.t::int = b.id",
            20,
        ),
        ("a JOIN b ON a.kind < b.kind WHERE a.t::int = b.id", 20),
        ("a, b WHERE a.kind < b.kind AND a.t::int = b.id", 20),
        ("a, b, c WHERE c.aid = a.id AND a.t::int = b.id", 20),
        (
            "a JOIN b ON true JOIN c ON c.aid = a.id WHERE a.t::int = b.id",
            20,
        ),
        (
            "a JOIN b ON a.id = b.id JOIN c ON c.aid = a.id WHERE a.t::int = b.id",
            20,
        ),
        (
            "(SELECT * FROM a JOIN b ON b.id = a.t::int LIMIT 1) q(id, t, kind, x, y)",
            1,
        ),
    ] {
        let sql = format!("SELECT count(*) FROM {from}");
        assert_eq!(q(&mut s, &sql), rows.to_string(), "{sql}");
    }
}

#[test]
fn joined_expressions_that_do_not_become_keys() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (id INT, x INT); CREATE TABLE b (id INT, x INT); CREATE SEQUENCE seq;
         INSERT INTO a VALUES (1, 1), (2, 2), (3, 3); INSERT INTO b SELECT * FROM a;
         CREATE FUNCTION twice(i INT) RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN i * 2; END $$;
         CREATE SCHEMA o; CREATE TABLE o.a (j INT, x INT); INSERT INTO o.a VALUES (1, 3), (5, 5);",
    );
    // Once for each pair of rows.
    let volatile = "SELECT count(*) FROM a JOIN b ON b.x = a.x + nextval('seq') * 0";
    assert_eq!(q(&mut s, volatile), "3");
    assert_eq!(q(&mut s, "SELECT nextval('seq')"), "10");
    for (sql, want) in [
        ("a JOIN b ON b.x = twice(a.x)", "1"),
        ("a JOIN b ON b.x = a.x + (SELECT 1)", "2"),
        (
            "a JOIN b ON b.x = (SELECT max(c.x) FROM a c WHERE c.x < a.x) + 1",
            "2",
        ),
        // Both sides, one side or none.
        ("a JOIN b ON b.x + a.x = a.x + 1", "3"),
        ("a JOIN b ON b.x + 0 = 1 + 1", "3"),
        ("a JOIN b ON 1 + 1 = 2", "9"),
        // `j` is only in the second table with that name.
        ("a JOIN b ON b.id = a.id JOIN o.a ON o.a.j + 0 = b.id", "1"),
    ] {
        assert_eq!(
            q(&mut s, &format!("SELECT count(*) FROM {sql}")),
            want,
            "{sql}"
        );
    }
    let outer = "SELECT id, (SELECT count(*) FROM b JOIN o.a c ON c.x = b.x + a.x - a.x) FROM a";
    assert_eq!(q(&mut s, outer), "1|1;2|1;3|1");
}

/// The values of expressions are extra columns while a join runs.
#[test]
fn computed_columns_are_only_seen_by_the_join() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE a (id INT, t TEXT); CREATE TABLE b (id INT, u TEXT); CREATE TABLE c (id INT, v INT);
         INSERT INTO a VALUES (1, '2'), (2, '3'), (3, '9'); INSERT INTO b VALUES (2, 'x'), (3, 'y'), (4, 'z');
         INSERT INTO c VALUES (1, 10), (2, 20), (3, 30);",
    );
    let inner = "a JOIN b ON b.id = a.t::int";
    let left = "a LEFT JOIN b ON b.id = a.t::int AND b.id + 0 = a.id + 1 AND b.u < 'z' || a.t";
    for (sql, want) in [
        (format!("SELECT * FROM {inner}"), "1|2|2|x;2|3|3|y"),
        (
            format!("SELECT * FROM {left}"),
            "1|2|2|x;2|3|3|y;3|9|NULL|NULL",
        ),
        (format!("SELECT a.* FROM {inner}"), "1|2;2|3"),
        (format!("SELECT b.*, a.* FROM {inner}"), "2|x|1|2;3|y|2|3"),
        (
            format!("SELECT a, b FROM {inner}"),
            "(1,2)|(2,x);(2,3)|(3,y)",
        ),
        (
            format!("SELECT to_jsonb(b) FROM {inner} WHERE a.id = 1"),
            r#"{"u": "x", "id": 2}"#,
        ),
        (
            format!("SELECT * FROM (SELECT * FROM {inner}) q"),
            "1|2|2|x;2|3|3|y",
        ),
        (
            format!("SELECT count(DISTINCT q) FROM (SELECT * FROM {inner}) q"),
            "2",
        ),
        // A join after it.
        (
            format!("SELECT * FROM {inner} JOIN c ON c.id = b.id"),
            "1|2|2|x|2|20;2|3|3|y|3|30",
        ),
        (
            format!("SELECT * FROM {inner} LEFT JOIN c ON c.v = b.id * 10 AND c.v > a.id"),
            "1|2|2|x|2|20;2|3|3|y|3|30",
        ),
        (
            format!("SELECT c.* FROM {left} JOIN c ON c.v = a.id * 10"),
            "1|10;2|20;3|30",
        ),
        (
            format!("SELECT * FROM {inner}, c WHERE c.id = a.id"),
            "1|2|2|x|1|10;2|3|3|y|2|20",
        ),
        (
            format!("SELECT * FROM {inner} CROSS JOIN LATERAL (SELECT a.id + b.id AS n) q"),
            "1|2|2|x|3;2|3|3|y|5",
        ),
        // The table in the middle gets a column, and a condition needs one of the last table.
        (
            "SELECT * FROM a, b, c WHERE b.id + 0 = a.t::int AND c.id + 0 = b.id + 0
             AND a.id + c.v > 22"
                .into(),
            "2|3|3|y|3|30",
        ),
        (
            "SELECT * FROM a, b, c WHERE b.id + 0 = a.t::int AND a.id + c.v > 22 AND b.id < c.id + 1"
                .into(),
            "1|2|2|x|3|30;2|3|3|y|3|30",
        ),
        // `USING` puts its columns first.
        (
            "SELECT * FROM a JOIN c USING (id) JOIN b ON b.id = a.t::int".into(),
            "1|2|10|2|x;2|3|20|3|y",
        ),
        (
            "SELECT * FROM a JOIN b ON b.id = a.t::int AND b.id > a.id JOIN c ON c.id = a.id + 0"
                .into(),
            "1|2|2|x|1|10;2|3|3|y|2|20",
        ),
        (
            "SELECT * FROM (SELECT b.id, a.t FROM a JOIN b ON b.id = a.t::int) q JOIN c USING (id)"
                .into(),
            "2|2|20;3|3|30",
        ),
    ] {
        assert_eq!(q(&mut s, &sql), want, "{sql}");
    }
    let columns = s.execute_sql(&format!("SELECT * FROM {inner}")).unwrap();
    let names: Vec<_> = columns[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "t", "id", "u"]);
}

/// Few values are looked up, if their type is one that a column could have for that.
#[test]
fn few_computed_values_take_few_pages() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE l (id INT PRIMARY KEY, i INT, n NUMERIC, f FLOAT8, t TEXT);
         CREATE TABLE r (id INT PRIMARY KEY, n NUMERIC, u UUID, t TEXT, pad TEXT);
         INSERT INTO l SELECT i, i * 1000, i * 1000 + 0.5, i * 1000, md5((i * 1000)::text)
             FROM generate_series(1, 10) i;
         INSERT INTO l VALUES (11, NULL, NULL, NULL, NULL), (12, 1000, 1000.5, 1000, md5('1000'));
         INSERT INTO r SELECT i, i, md5(i::text)::uuid, 'T' || i, repeat('x', 50)
             FROM generate_series(1, 20000) i;
         CREATE INDEX r_n ON r (n); CREATE INDEX r_u ON r (u); CREATE INDEX r_t ON r (t)",
    );
    let mut pages = |sql: &str| {
        let visited = || st.stats().cache_hits + st.stats().cache_misses;
        let before = visited();
        let found = q(&mut s, sql);
        (found, visited() - before)
    };
    let (_, all) = pages("SELECT count(pad) FROM r");
    for (on, is_lookup) in [
        ("r.id = l.i + 0", true),
        ("r.id = l.n - 0.5", true),
        ("l.t::uuid = r.u", true),
        ("r.t = 'T' || l.i", true),
        ("r.n = l.i + 0", true),
        ("r.n = l.n - 0.5", true),
        ("r.id = l.f::int", true),
        // A float can equal an integer that has another key.
        ("r.id = l.f + 0", false),
        ("r.n = l.f + 0", false),
    ] {
        for (join, want) in [("JOIN", "11|11|56000"), ("LEFT JOIN", "12|11|56000")] {
            let sql = format!("SELECT count(*), count(r.pad), sum(r.id) FROM l {join} r ON {on}");
            let (found, read) = pages(&sql);
            assert_eq!(found, want, "{sql}");
            assert_eq!(read < all / 3, is_lookup, "{sql}: {read} of {all} pages");
        }
    }
    for on in ["r.u = l.t", "r.u = lower(l.t)", "r.id = lower(l.t)"] {
        let sql = format!("SELECT count(*) FROM l JOIN r ON {on}");
        assert_eq!(code(&mut s, &sql), "42883", "{sql}");
    }
}

#[test]
fn a_join_on_expressions_can_be_cancelled() {
    let mut s = session();
    run(
        &mut s,
        "CREATE TABLE l (k INT); CREATE TABLE r (k INT);
         INSERT INTO l SELECT i FROM generate_series(1, 60000) i;
         INSERT INTO r SELECT i FROM generate_series(1, 60000) i;
         SET statement_timeout = '3ms'",
    );
    for on in ["l.k + 0 = r.k + 0", "l.k < r.k"] {
        let sql = format!("SELECT count(*) FROM l JOIN r ON {on}");
        assert_eq!(code(&mut s, &sql), "57014", "{sql}");
    }
}

/// `ON` only sees the tables of its join up to there. Other names in it are those of the query around
/// it, or an error.
#[test]
fn on_does_not_see_other_tables() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE a (id INT PRIMARY KEY, x INT); CREATE TABLE b (id INT PRIMARY KEY, y INT);
         CREATE TABLE c (id INT PRIMARY KEY, z INT); CREATE TABLE names (id INT, relname TEXT);
         INSERT INTO a VALUES (1, 1), (2, 2), (3, 3); INSERT INTO b VALUES (1, 1), (2, 2);
         INSERT INTO c VALUES (1, 1), (2, 2), (3, 3); INSERT INTO names VALUES (1, 'a'), (2, 'b')",
    );
    // As in PostgreSQL 18.
    for (outer, from, want) in [
        // Tables before a comma
        ("a", "a, b JOIN c ON c.id = b.id AND a.x = 2 WHERE a.id = 1", "1|0;2|2;3|0"),
        ("a", "a, b JOIN c ON c.id = a.x WHERE a.id = 1", "1|2;2|2;3|2"),
        ("a", "a, b LEFT JOIN c ON c.id = b.id AND a.x = 2 WHERE a.id = 1 AND c.id = 1", "1|0;2|1;3|0"),
        ("a", "c JOIN a ON a.id = c.id, b JOIN c d ON d.id = b.id AND a.x = 2 WHERE a.id = 1", "1|0;2|2;3|0"),
        ("a", "a, b JOIN c ON c.id = b.id WHERE a.x = 2", "1|2;2|2;3|2"),
        // Tables of the catalog that come later
        ("names o", "b JOIN c ON c.id = b.id AND o.relname = 'a' JOIN pg_class o ON o.relname = 'b'", "1|2;2|0"),
        ("names o", "b JOIN c ON c.id = b.id AND relname = 'a' JOIN pg_class o ON o.relname = 'b'", "1|2;2|0"),
        (
            "names o",
            "pg_namespace n JOIN pg_namespace m ON m.oid = n.oid AND n.nspname = 'public' AND relname = 'a'
             JOIN pg_class o ON o.relname = 'b'",
            "1|1;2|0",
        ),
        (
            "names o",
            "pg_namespace n LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = o.relname
             JOIN pg_class o ON o.relname = 'c' WHERE c.relname IS NOT NULL",
            "1|1;2|1",
        ),
    ] {
        let id = outer.split(' ').next_back().unwrap();
        let sql = format!("SELECT {id}.id, (SELECT count(*) FROM {from}) FROM {outer} ORDER BY 1");
        assert_eq!(q(&mut s, &sql), want, "{sql}");
    }
    let on_first = "JOIN c ON c.id = b.id AND a.x = 2";
    assert_eq!(
        code(&mut s, &format!("SELECT 1 FROM a, b {on_first}")),
        "42P01"
    );
    let crossed = format!("SELECT c.id FROM a CROSS JOIN b {on_first} ORDER BY 1");
    assert_eq!(q(&mut s, &crossed), "1;2");
    // Views of older versions keep `a, b JOIN c` like this.
    store_views(&st, &[("old", &crossed)]);
    assert_eq!(q(&mut sess(&st), "SELECT count(*) FROM old"), "2");
}

/// A `LEFT JOIN` that runs as an inner join has read the rows that could have been in its result.
#[test]
fn left_joins_with_a_filter_notice_new_rows() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE u (id INT PRIMARY KEY, city TEXT); CREATE TABLE log (id INT PRIMARY KEY);
         CREATE TABLE o (id INT PRIMARY KEY, u_id INT); CREATE INDEX ON o (u_id);
         INSERT INTO u SELECT i, 'c' || i FROM generate_series(1, 50) i;
         INSERT INTO o SELECT i, i FROM generate_series(1, 40) i",
    );
    let sql = "SELECT o.id FROM o LEFT JOIN u ON u.id = o.u_id WHERE";
    for (filter, write, conflict) in [
        ("u.city = 'c5'", "INSERT INTO o VALUES (99, 5)", true),
        (
            "u.city = 'c5'",
            "UPDATE u SET city = 'c5' WHERE id = 7",
            true,
        ),
        ("u.city = 'c77'", "INSERT INTO u VALUES (77, 'c77')", true),
        ("u.id = 5", "INSERT INTO o VALUES (99, 5)", true),
        ("u.id = 5", "DELETE FROM u WHERE id = 5", true),
        ("u.id = 5", "INSERT INTO log VALUES (2)", false),
    ] {
        let mut other = sess(&st);
        run(
            &mut s,
            &format!(
                "BEGIN ISOLATION LEVEL SERIALIZABLE; {sql} {filter}; INSERT INTO log VALUES (1)"
            ),
        );
        run(&mut other, write);
        let want = if conflict { "40001" } else { "ok" };
        assert_eq!(code(&mut s, "COMMIT"), want, "{filter} and {write}");
        run(
            &mut other,
            "DELETE FROM o WHERE id = 99; DELETE FROM u WHERE id = 77; DELETE FROM log;
             INSERT INTO u VALUES (5, 'c5') ON CONFLICT DO NOTHING; UPDATE u SET city = 'c' || id",
        );
    }
}

/// A column without a table in `ON` is not one of a table before the comma either.
#[test]
fn on_does_not_see_columns_of_tables_before_a_comma() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE a (id INT PRIMARY KEY, x INT); CREATE TABLE b (id INT PRIMARY KEY, y INT);
         CREATE TABLE c (id INT PRIMARY KEY, z INT);
         CREATE TABLE d (id INT PRIMARY KEY, x INT, z INT, arr INT[]);
         INSERT INTO a VALUES (1, 1), (2, 2), (3, 3); INSERT INTO b VALUES (1, 1), (2, 2);
         INSERT INTO c VALUES (1, 1), (2, 2), (3, 3);
         INSERT INTO d VALUES (1, 7, 2, '{1,2}'), (2, 8, 1, '{2}'), (3, 9, 2, '{}');
         CREATE VIEW v AS SELECT id, x FROM d",
    );
    // As in PostgreSQL 18, here and below.
    let on = "b JOIN c ON c.id = b.id AND x = 2";
    for (from, want) in [
        (format!("d, {on} WHERE d.id = 1"), "1|0;2|2;3|0"),
        (
            "d, b JOIN c ON c.id = x WHERE d.id = 1".into(),
            "1|2;2|2;3|2",
        ),
        (
            "d, b LEFT JOIN c ON c.id = b.id AND x = 2 WHERE d.id = 1 AND c.id IS NULL".into(),
            "1|2;2|0;3|2",
        ),
        (
            "d, b JOIN c ON c.id = b.id AND z = 2 WHERE d.id = 1".into(),
            "1|1;2|1;3|1",
        ),
        (format!("v, {on} WHERE v.id = 1"), "1|0;2|2;3|0"),
        (format!("(SELECT 7 AS x) q, {on}"), "1|0;2|2;3|0"),
        (format!("generate_series(7, 7) x, {on}"), "1|0;2|2;3|0"),
        (format!("d JOIN b e ON e.id = d.id, {on}"), "1|0;2|4;3|0"),
        (
            "b, d, c JOIN b e ON e.id = c.id AND x = 2 WHERE b.id = 1".into(),
            "1|0;2|6;3|0",
        ),
    ] {
        let sql = format!("SELECT a.id, (SELECT count(*) FROM {from}) FROM a ORDER BY 1");
        assert_eq!(q(&mut s, &sql), want, "{sql}");
    }
    for (sql, want) in [
        (
            format!("SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM d, {on})"),
            "2",
        ),
        (
            format!(
                "SELECT a.id, (WITH w AS (SELECT 7 AS x) SELECT count(*) FROM w, {on}) FROM a ORDER BY 1"
            ),
            "1|0;2|2;3|0",
        ),
        (
            "SELECT * FROM a, b JOIN c ON c.id = b.id AND y = 2 ORDER BY 1".into(),
            "1|1|2|2|2|2;2|2|2|2|2|2;3|3|2|2|2|2",
        ),
        ("SELECT count(*) FROM d, b JOIN c ON y = z".into(), "6"),
        (
            "SELECT count(*) FROM a, d JOIN b ON d IS NOT NULL AND b.id = d.id".into(),
            "6",
        ),
        // Those can use the tables before the comma.
        (
            "SELECT count(*) FROM d, b JOIN LATERAL (SELECT d.x AS q) l ON q = 7".into(),
            "2",
        ),
        (
            "SELECT count(*) FROM d, b JOIN LATERAL unnest(d.arr) u ON u = y".into(),
            "3",
        ),
        (
            "SELECT count(*) FROM d, unnest(d.arr) u JOIN b ON y = u".into(),
            "3",
        ),
    ] {
        assert_eq!(q(&mut s, &sql), want, "{sql}");
    }
    for (from, want) in [
        ("d, b JOIN c ON c.id = b.id AND x = 7", "42703"),
        ("d, b JOIN c ON d IS NOT NULL", "42703"),
        ("a, b JOIN c ON nope = 1", "42703"),
        ("d CROSS JOIN b JOIN c ON c.id = b.id AND z = 7", "42702"),
    ] {
        assert_eq!(
            code(&mut s, &format!("SELECT 1 FROM {from}")),
            want,
            "{from}"
        );
    }
    let crossed = "SELECT c.id FROM d CROSS JOIN b JOIN c ON c.id = b.id AND x = 7 ORDER BY 1";
    assert_eq!(q(&mut s, crossed), "1;2");
    // Views of older versions keep `d, b JOIN c` like this. They have the same rows as before.
    store_views(&st, &[("old", crossed)]);
    assert_eq!(q(&mut sess(&st), "SELECT count(*) FROM old"), "2");
    // New ones keep what they mean.
    run(
        &mut s,
        "CREATE VIEW new AS SELECT b.id FROM d, b JOIN c ON y = c.id WHERE d.id = 1",
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM new"), "2");
    assert_eq!(
        code(
            &mut s,
            "CREATE VIEW bad AS SELECT b.id FROM d, b JOIN c ON x = c.id"
        ),
        "42703"
    );
}
