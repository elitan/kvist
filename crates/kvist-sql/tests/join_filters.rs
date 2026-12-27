//! Conditions on one table of a join are checked while that table is read. The result must be the same
//! as if they were checked after the join: `CASE WHEN (SELECT true) THEN .. END` keeps them there, as
//! the threads that read a table must not run a subquery.

mod common;

use common::*;
use kvist_sql::{Session, Value};

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % n
    }

    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }
}

fn with_tables() -> Session {
    let mut s = sess(&store());
    run(
        &mut s,
        "SET statement_timeout = '30s';
         CREATE TABLE a (id INT PRIMARY KEY, k INT, n INT, t TEXT, j JSONB, d TIMESTAMP);
         INSERT INTO a SELECT i, CASE WHEN i % 5 > 0 THEN i % 170 END, i % 20, 'T' || i % 90,
             jsonb_build_object('v', i % 9), '2024-01-01'::timestamp + i * interval '1 hour'
         FROM generate_series(1, 400) i;
         CREATE TABLE b (id INT PRIMARY KEY, a_id INT, n INT, t TEXT, num TEXT);
         INSERT INTO b SELECT i, CASE WHEN i % 6 > 0 THEN (i * 13) % 450 END,
             CASE WHEN i % 11 > 0 THEN i % 8 END, CASE WHEN i % 13 > 0 THEN 'B' || i % 40 END,
             CASE WHEN i % 100 = 77 THEN 'x' ELSE (i % 10)::text END
         FROM generate_series(1, 300) i;
         CREATE INDEX ON b (a_id);
         CREATE TABLE c (id INT PRIMARY KEY, b_id INT, x INT, t TEXT);
         INSERT INTO c SELECT i, CASE WHEN i % 7 > 0 THEN (i * 17) % 320 END,
             CASE WHEN i % 5 > 0 THEN i % 10 END, 'C' || i % 30
         FROM generate_series(1, 120) i",
    );
    s
}

/// Conditions on `a`, `b` and `c`.
const OWN: [&[&str]; 3] = [
    &[
        "a.n = 5",
        "a.n < 9",
        "a.k IS NULL",
        "a.t ILIKE '%t7%'",
        "lower(a.t) = 't78'",
        "a.j->>'v' = '3'",
        "a.id % 7 = 1",
        "coalesce(a.k, -1) = -1",
        "date_trunc('day', a.d) = '2024-01-05'",
        "a.id = 77",
        "a.k IS DISTINCT FROM 5",
        "length(a.t) > 2",
    ],
    &[
        "b.n = 3",
        "b.a_id IS NULL",
        "b.t ILIKE 'b7%'",
        "upper(b.t) = 'B8'",
        "b.id % 5 = 2",
        "coalesce(b.n, 0) = 0",
        "b.a_id = 77",
        "b.n + 1 = 4",
        "NOT (b.n = 3)",
        "b.t || 'x' = 'B8x'",
        "b.t IS NOT DISTINCT FROM NULL",
    ],
    &[
        "c.x = 4",
        "c.x IS NULL",
        "c.t ILIKE '%c1%'",
        "c.id % 3 = 0",
        "coalesce(c.x, 9) = 9",
        "lower(c.t) < 'c2'",
    ],
];

/// Conditions on two tables.
const PAIRS: &[(&[usize], &str)] = &[
    (&[0, 1], "a.n > b.n"),
    (&[0, 1], "(a.t ILIKE '%1' OR b.n = 3)"),
    (&[0, 1], "coalesce(b.n, a.n) = 3"),
    (&[1, 2], "coalesce(c.x, b.n) > 2"),
    (&[0, 2], "(lower(a.t) = 't1' OR c.x = 2)"),
];

fn condition(rng: &mut Rng, tables: &[usize]) -> String {
    let pairs: Vec<&str> = (PAIRS.iter())
        .filter(|(of, _)| of.iter().all(|t| tables.contains(t)))
        .map(|(_, c)| *c)
        .collect();
    if !pairs.is_empty() && rng.below(6) == 0 {
        return rng.pick(&pairs).into();
    }
    let one = |rng: &mut Rng| {
        let table = tables[rng.below(tables.len())];
        rng.pick(OWN[table])
    };
    match rng.below(6) {
        0 => format!("({} OR {})", one(rng), one(rng)),
        _ => one(rng).into(),
    }
}

/// `FROM` with its conditions, and those of `WHERE` that join tables and that do not.
fn join(rng: &mut Rng) -> (Vec<usize>, String, Vec<&'static str>, Vec<String>) {
    const NAMES: [&str; 3] = ["a", "b", "c"];
    let orders: [&[usize]; 7] = [
        &[0, 1],
        &[1, 0],
        &[0, 1, 2],
        &[1, 0, 2],
        &[1, 2, 0],
        &[2, 1, 0],
        &[1, 2],
    ];
    let tables = orders[rng.below(orders.len())];
    let mut from = NAMES[tables[0]].to_string();
    let mut links = Vec::new();
    let is_comma = rng.below(5) == 0;
    for i in 1..tables.len() {
        let before = &tables[..i];
        let link = match tables[i] {
            0 => "b.a_id = a.id",
            1 if before.contains(&0) => rng.pick(&["b.a_id = a.id", "b.id = a.k"]),
            _ => "c.b_id = b.id",
        };
        let name = NAMES[tables[i]];
        // `ON` cannot name a table before the last comma.
        let after_commas = is_comma && i == 2 && tables[1] == 1 && rng.below(2) == 0;
        if is_comma && !after_commas {
            from += &format!(", {name}");
            links.push(link);
            continue;
        }
        let kinds = [
            "LEFT JOIN",
            "LEFT JOIN",
            "RIGHT JOIN",
            "FULL JOIN",
            "JOIN",
            "JOIN",
            "JOIN",
        ];
        let kinds = &kinds[..if is_comma { 4 } else { 7 }];
        let kind = rng.pick(kinds);
        from += &format!(" {kind} {name} ON {link}");
        if rng.below(4) == 0 && kind != "FULL JOIN" && !is_comma {
            from += &format!(" AND {}", condition(rng, &tables[..=i]));
        }
    }
    let filters = (0..1 + rng.below(3))
        .map(|_| condition(rng, tables))
        .collect();
    (tables.to_vec(), from, links, filters)
}

/// The rows, or the error. Sorted if the query does not say in which order they come.
fn outcome(s: &mut Session, sql: &str) -> Vec<String> {
    let res = match s.execute_sql(sql) {
        Ok(res) => res,
        Err(e) => return vec![e.sqlstate().to_string()],
    };
    let row = |r: &Vec<Value>| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|");
    let mut rows: Vec<String> = res.last().unwrap().rows.iter().map(row).collect();
    if !sql.contains("ORDER BY") {
        rows.sort();
    }
    rows
}

#[test]
fn random_joins_have_the_same_rows() {
    let mut s = with_tables();
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let mut with_rows = 0;
    for _ in 0..700 {
        let (tables, from, links, filters) = join(&mut rng);
        let ids: Vec<&str> = tables
            .iter()
            .map(|t| ["a.id", "b.id", "c.id"][*t])
            .collect();
        let ids = ids.join(", ");
        let shape = rng.below(8);
        let query = |is_hidden: bool| {
            let filters = filters.iter().map(|f| match is_hidden {
                true => format!("CASE WHEN (SELECT true) THEN {f} END"),
                false => f.clone(),
            });
            let all: Vec<String> = links.iter().map(|l| l.to_string()).chain(filters).collect();
            let from = format!("FROM {from} WHERE {}", all.join(" AND "));
            match shape {
                0 | 1 => format!("SELECT {ids} {from} ORDER BY {ids} LIMIT 7 OFFSET 1"),
                2 => format!("SELECT count(*), max(b.t) {from}"),
                // Once for each row of the query around it.
                3 => format!(
                    "SELECT g, (SELECT count(*) {from} AND b.n = g) FROM generate_series(0, 3) g"
                ),
                4 => format!(
                    "SELECT g FROM generate_series(0, 9) g WHERE EXISTS (SELECT 1 {from} AND b.n = g)"
                ),
                5 => format!(
                    "SELECT g FROM generate_series(0, 300) g WHERE g IN (SELECT b.id {from})"
                ),
                _ => format!("SELECT {ids} {from}"),
            }
        };
        let (sql, hidden) = (query(false), query(true));
        let rows = outcome(&mut s, &sql);
        assert_eq!(rows, outcome(&mut s, &hidden), "{sql}");
        with_rows += usize::from(!rows.is_empty());
    }
    assert!(with_rows > 300, "only {with_rows} had rows");
}

/// Without a match, the columns of `b` are NULL. A condition for which that is fine must see those rows.
#[test]
fn a_condition_on_an_optional_table_runs_after_the_join() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE a (id INT PRIMARY KEY, t TEXT); CREATE TABLE b (id INT PRIMARY KEY, a_id INT, t TEXT);
         INSERT INTO a SELECT i, 'T' || i FROM generate_series(1, 300) i;
         INSERT INTO b SELECT i, i, CASE WHEN i % 2 = 0 THEN 'B' ELSE 'other' END FROM generate_series(1, 200) i",
    );
    let left = "SELECT count(*), count(b.id) FROM a LEFT JOIN b ON b.a_id = a.id";
    for (sql, want) in [
        (format!("{left} WHERE coalesce(b.t, 'B') = 'B'"), "200|100"),
        (format!("{left} WHERE lower(b.t) IS DISTINCT FROM 'other'"), "200|100"),
        (format!("{left} WHERE b.t ILIKE 'b'"), "100|100"),
        (format!("{left} WHERE a.t ILIKE 't1%'"), "111|111"),
        // `ON` decides which rows match, and not which rows of `a` there are.
        (format!("{left} AND a.t ILIKE 't1%'"), "300|111"),
        (format!("{left} AND b.t ILIKE 'b'"), "300|100"),
        (format!("{left} AND lower(b.t) = 'b' WHERE coalesce(b.id, 0) = 0"), "200|0"),
        // Rows of `b` that match none are made up again by the next join.
        (
            "SELECT count(*), count(a.id) FROM a RIGHT JOIN b ON b.a_id = a.id AND a.t ILIKE 't1%'".into(),
            "200|111",
        ),
        (
            "SELECT count(*), count(a.id) FROM a JOIN b ON b.a_id = a.id RIGHT JOIN b c ON c.id = a.id
             WHERE coalesce(a.t, 'T1') ILIKE 't1%'"
                .into(),
            "111|111",
        ),
        (
            "SELECT count(*), count(a.id) FROM a FULL JOIN b ON b.a_id = a.id + 100 WHERE coalesce(a.t, 'T1') ILIKE 't1%'"
                .into(),
            "211|111",
        ),
    ] {
        assert_eq!(q(&mut s, &sql), want, "{sql}");
    }
}

/// The tables before the last comma are joined first, with the conditions of `WHERE` on them. A later
/// outer join must not make up rows for those that were left out.
#[test]
fn an_outer_join_after_a_comma_keeps_its_rows() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE a (id INT, t TEXT); CREATE TABLE b (id INT, t TEXT); CREATE TABLE c (id INT);
         INSERT INTO a VALUES (1, 'X'), (2, 'Y'), (3, NULL);
         INSERT INTO b SELECT i, CASE i % 3 WHEN 0 THEN 'X' WHEN 1 THEN 'Y' END FROM generate_series(1, 9) i;
         INSERT INTO c SELECT i FROM generate_series(5, 12) i",
    );
    for (kind, on_a, on_b) in [
        ("LEFT", "18|9|18|10", "18|12|18|12"),
        ("RIGHT", "16|8|10|16", "21|14|12|21"),
        ("FULL", "24|12|18|16", "27|18|18|21"),
    ] {
        let from = format!("FROM a, b {kind} JOIN c ON c.id = b.id");
        for (table, want) in [("a", on_a), ("b", on_b)] {
            for condition in [
                format!("coalesce(lower({table}.t), 'x') = 'x'"),
                format!("{table}.t ILIKE 'x' IS NOT FALSE"),
            ] {
                let sql = format!(
                    "SELECT count(*), count(a.t), count(b.id), count(c.id) {from} WHERE {condition}"
                );
                assert_eq!(q(&mut s, &sql), want, "{sql}");
            }
        }
    }
}

/// A condition may fail for a row that is not in the join. That is no error, however many there are.
#[test]
fn a_row_without_a_match_cannot_fail() {
    let mut s = with_tables();
    run(
        &mut s,
        "CREATE TABLE bad (id INT PRIMARY KEY, a_id INT, num TEXT);
         INSERT INTO bad SELECT i, 1000 + i, 'x' FROM generate_series(1, 2000) i;
         INSERT INTO bad SELECT 3000 + i, i, i::text FROM generate_series(1, 5) i",
    );
    for from in [
        "bad JOIN a ON a.id = bad.a_id",
        "a JOIN bad ON a.id = bad.a_id",
        "a, bad WHERE a.id = bad.a_id AND true",
    ] {
        let and = if from.contains("WHERE") {
            "AND"
        } else {
            "WHERE"
        };
        for (condition, want) in [
            ("abs(bad.num::int) >= 3", "3"),
            ("abs(bad.num::int) >= 3 AND lower(bad.num) = '4'", "1"),
            ("lower(bad.num) = '4' AND abs(bad.num::int) >= 3", "1"),
        ] {
            let sql = format!("SELECT count(*) FROM {from} {and} {condition}");
            assert_eq!(q(&mut s, &sql), want, "{sql}");
        }
        // One of them is in the join now.
        run(&mut s, "UPDATE bad SET a_id = 7 WHERE id = 1500");
        for condition in [
            "abs(bad.num::int) >= 3",
            // The next condition would leave out that row.
            "abs(bad.num::int) >= 3 AND lower(bad.num) = '4'",
        ] {
            let sql = format!("SELECT count(*) FROM {from} {and} {condition}");
            assert_eq!(code(&mut s, &sql), "22P02", "{sql}");
        }
        let sql = format!(
            "SELECT count(*) FROM {from} {and} lower(bad.num) = '4' AND abs(bad.num::int) >= 3"
        );
        assert_eq!(q(&mut s, &sql), "1", "{sql}");
        run(&mut s, "UPDATE bad SET a_id = 2500 WHERE id = 1500");
    }
}

#[test]
fn a_transaction_sees_its_own_changes() {
    let mut s = with_tables();
    let sql = "SELECT count(*) FROM a JOIN b ON b.a_id = a.id WHERE a.t ILIKE 'new%' AND lower(b.t) = 'mine'";
    for isolation in ["READ COMMITTED", "SERIALIZABLE"] {
        run(
            &mut s,
            &format!(
                "BEGIN ISOLATION LEVEL {isolation}; UPDATE a SET t = 'New' WHERE id < 50;
                 INSERT INTO b VALUES (1001, 7, 1, 'Mine', '1'), (1002, 60, 1, 'Mine', '1');
                 DELETE FROM a WHERE id = 8"
            ),
        );
        assert_eq!(q(&mut s, sql), "1");
        run(&mut s, "ROLLBACK");
        assert_eq!(q(&mut s, sql), "0");
    }
}

/// Two transactions that read what the other one writes cannot both commit.
#[test]
fn serializable_transactions_note_what_they_read() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT); CREATE TABLE u (id INT PRIMARY KEY);
         INSERT INTO t SELECT i, 'Name ' || i FROM generate_series(1, 1000) i; INSERT INTO u SELECT id FROM t",
    );
    for s in [&mut a, &mut b] {
        run(s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        let sql = "SELECT count(*) FROM u JOIN t ON t.id = u.id WHERE t.name ILIKE '%x%'";
        assert_eq!(q(s, sql), "0");
    }
    run(&mut a, "INSERT INTO t VALUES (2000, 'x of a'); COMMIT");
    run(&mut b, "INSERT INTO t VALUES (3000, 'x of b')");
    assert_eq!(code(&mut b, "COMMIT"), "40001");
}

#[test]
fn wrong_names_and_types_are_errors() {
    let mut s = with_tables();
    let from = "FROM a JOIN b ON b.a_id = a.id WHERE";
    for (condition, want) in [
        ("lower(a.nope) = 'x'", "42703"),
        ("lower(t) = 'x'", "42702"),
        ("lower(a.t)", "42804"),
        ("no_such_function(a.t) = 1", "42883"),
        ("a.id = -1 AND lower(b.nope) = 'x'", "42703"),
    ] {
        for from in [from, &from.replace("JOIN", "LEFT JOIN")] {
            let sql = format!("SELECT a.id {from} {condition}");
            assert_eq!(code(&mut s, &sql), want, "{sql}");
        }
    }
}
