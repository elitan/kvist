//! Conditions that are checked while a table is read, on several threads, keep the same rows and fail
//! for the same rows as those that are checked after that. `(SELECT true) AND ..` comes first where
//! the threads must not check a condition: they stop at a subquery.

mod common;

use common::*;
use kvist_sql::Session;

const ROWS: usize = 800;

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

/// A few rows have a `num` that is no number, and `n` is 5 for some.
fn with_table() -> Session {
    let mut s = sess(&store());
    run(
        &mut s,
        &format!(
            "SET statement_timeout = '60s';
             CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
             CREATE TABLE t (id INT PRIMARY KEY, n INT, name TEXT, num TEXT, data JSONB,
                             at TIMESTAMPTZ, tags TEXT[], m mood, body TEXT);
             INSERT INTO t SELECT i, CASE WHEN i % 11 > 0 THEN i % 13 END,
                 CASE WHEN i % 7 > 0 THEN (ARRAY['Anna', 'BOB', 'Marianna', '', 'a_b%'])[1 + i % 5] || i % 20 END,
                 CASE WHEN i % 500 = 77 THEN 'x' ELSE (i % 40)::text END,
                 jsonb_build_object('a', i % 9, 'b', 'v' || i % 30, 'c', CASE WHEN i % 600 = 9 THEN 'z' ELSE '1' END),
                 '2024-01-01 00:00+00'::timestamptz + i * interval '1 hour',
                 ARRAY['t' || i % 4, 'u' || i % 3], (ARRAY['sad', 'ok', 'happy'])[1 + i % 3]::mood,
                 repeat('b' || i, 10)
             FROM generate_series(1, {ROWS}) i;
             UPDATE t SET body = repeat('large ' || id, 3000) WHERE id % 300 = 1;
             CREATE TABLE o (oid INT PRIMARY KEY, k INT);
             INSERT INTO o SELECT i, i % 200 FROM generate_series(1, {ROWS}) i"
        ),
    );
    s
}

/// These are all left to the interpreter.
const INTERPRETED: &[&str] = &[
    "name ILIKE '%anna%'",
    "t.name LIKE 'A%'",
    "name NOT ILIKE '%b%'",
    "name ~* '^mari'",
    "lower(name) = 'bob1'",
    "upper(t.name) > 'B'",
    "data->>'b' = 'v7'",
    "(data->>'a')::int < 3",
    "data @> '{\"a\": 2}'",
    "data ? 'b'",
    "id % 10 = 3",
    "coalesce(name, 'none') = 'none'",
    "date_trunc('day', at) = '2024-01-05'",
    "extract(hour FROM at) = 5",
    "at AT TIME ZONE 'Europe/Stockholm' < '2024-01-15'",
    "name IS DISTINCT FROM 'BOB1'",
    "n IS NOT DISTINCT FROM NULL",
    "name || '!' = 'BOB1!'",
    "'t1' = ANY(tags)",
    "tags && ARRAY['u2']",
    "tags[1] = 't2'",
    "length(body) > 100",
    "concat(name, n) LIKE '%5'",
    "to_char(at, 'YYYY-MM') = '2024-02'",
    "(n, id % 2) = (4, 1)",
    "name = ANY(ARRAY['Anna1', 'BOB1'])",
    "m::text LIKE 's%'",
    "to_tsvector('english', name) @@ to_tsquery('english', 'bob1')",
    "NOT lower(name) = 'anna5'",
];

const COMPILED: &[&str] = &[
    "n = 5",
    "id < 400",
    "n IS NULL",
    "name = 'BOB1'",
    "m > 'sad'",
    "n IN (1, 2, NULL)",
    "at < '2024-02-01'",
];

/// These fail for some rows.
const FAILING: &[&str] = &[
    "num::int = 7",
    "10 / (n - 5) > 1",
    "(data->>'c')::int = 1",
    "mod(id, n) = 1",
    "left(num, 1)::int > 2",
    "sqrt(n - 3) > 1",
];

/// These cannot be checked by a thread without the session.
const REFUSED: &[&str] = &[
    "id IN (SELECT n FROM t)",
    "at < now()",
    "EXISTS (SELECT 1 FROM t x WHERE x.id = t.n)",
    "current_setting('statement_timeout') <> ''",
    "random() >= 0",
];

fn condition(rng: &mut Rng, may_fail: bool) -> String {
    let mut parts = Vec::new();
    for _ in 0..1 + rng.below(3) {
        let one = |rng: &mut Rng| match rng.below(10) {
            0 | 1 => rng.pick(COMPILED),
            2 | 3 if may_fail => rng.pick(FAILING),
            4 => rng.pick(REFUSED),
            _ => rng.pick(INTERPRETED),
        };
        let first = one(rng);
        parts.push(match rng.below(4) {
            0 => format!("({first} OR {})", one(rng)),
            1 => format!("({first} AND {})", one(rng)),
            _ => format!("({first})"),
        });
    }
    parts.join(" AND ")
}

/// The rows, or the error.
fn outcome(s: &mut Session, sql: &str) -> String {
    match s.execute_sql(sql) {
        Ok(res) => {
            let res = res.last().unwrap();
            let row = |r: &Vec<kvist_sql::Value>| {
                (r.iter().map(|v| v.to_pg_text()).collect::<Vec<_>>()).join("|")
            };
            let rows: Vec<String> = res.rows.iter().map(row).collect();
            format!("{}: {}", res.command_tag, rows.join(";"))
        }
        Err(e) => format!("{} {e}", e.sqlstate()),
    }
}

fn compare(s: &mut Session, template: &str, condition: &str) {
    let new = template.replace("COND", condition);
    let old = template.replace("COND", &format!("(SELECT true) AND {condition}"));
    let (new, mut old, sql) = (outcome(s, &new), outcome(s, &old), new);
    if new != old && !old.starts_with("SELECT") {
        // Without a subquery, comparisons with constants are checked first, so a row may be left out
        // before it fails. One thread does the same, which reads the table for a live query.
        run(s, "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on");
        old = outcome(s, &sql);
        run(s, "ROLLBACK");
    }
    assert_eq!(new, old, "{sql}");
}

/// The condition outside has to be checked, whatever the tables inside have checked.
const JOINS: &[&str] = &[
    "SELECT * FROM (SELECT t.id AS i, count(*) FROM o JOIN t ON t.id = o.oid WHERE COND GROUP BY t.id) q
     WHERE q.i % 3 = 1 ORDER BY i",
    "SELECT * FROM (SELECT t.id AS i FROM t JOIN o ON o.k = t.id WHERE COND OFFSET 0) q WHERE q.i % 3 = 1 ORDER BY i",
    "SELECT * FROM (SELECT t.id AS i FROM o, t WHERE t.id = o.k AND COND OFFSET 0) q WHERE q.i % 3 = 1 ORDER BY i",
    "SELECT * FROM (SELECT o.oid, t.id AS i FROM o LEFT JOIN t ON t.id = o.oid AND COND OFFSET 0) q
     WHERE q.i % 3 = 1 ORDER BY oid",
    "SELECT * FROM (SELECT 1 AS i UNION ALL (SELECT t.id FROM o JOIN t ON t.id = o.oid WHERE COND)) q
     WHERE q.i % 3 = 1 ORDER BY i",
    "WITH q AS MATERIALIZED (SELECT t.id AS i FROM o JOIN t ON t.id = o.oid WHERE COND)
     SELECT * FROM q WHERE q.i % 3 = 1 ORDER BY i",
    "SELECT * FROM (SELECT 1 AS m) l, LATERAL (SELECT * FROM (SELECT t.id AS i FROM o JOIN t ON t.id = o.oid
     WHERE COND OFFSET 0) q WHERE q.i % 3 = l.m) z ORDER BY i",
];

const QUERIES: &[&str] = &[
    // These may stop before a row that fails, each way before another one.
    "SELECT id, length(body) FROM t WHERE COND ORDER BY id DESC LIMIT 5",
    "SELECT id FROM t WHERE COND LIMIT 3",
    // These read all rows.
    "SELECT * FROM t WHERE COND",
    "SELECT id, name FROM t WHERE COND",
    "SELECT t.id FROM t WHERE COND ORDER BY name DESC, id LIMIT 7",
    "SELECT id FROM t WHERE COND ORDER BY n NULLS FIRST, id OFFSET 4",
    "SELECT count(*), max(name) FROM t WHERE lower(name) <> 'q' AND COND",
    "SELECT n, count(*), min(id) FROM t WHERE lower(name) <> 'q' AND COND GROUP BY n ORDER BY n",
    "SELECT DISTINCT n FROM t WHERE COND ORDER BY n",
    "SELECT id, row_number() OVER (ORDER BY id) FROM t WHERE COND ORDER BY id",
    "SELECT x.id FROM (SELECT * FROM t WHERE COND) x WHERE x.n = 3",
    "SELECT g, (SELECT count(*) FROM t WHERE COND AND n = g) FROM generate_series(1, 2) g",
];

#[test]
fn the_same_rows_match_and_the_same_rows_fail() {
    let mut s = with_table();
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    // Each of them once alone, so that none is always hidden by an error of another.
    for c in [INTERPRETED, COMPILED, FAILING, REFUSED].concat() {
        compare(&mut s, "SELECT id, name FROM t WHERE COND", c);
    }
    for i in 0..250 {
        let may_fail = i % 2 == 0;
        let c = condition(&mut rng, may_fail);
        compare(
            &mut s,
            rng.pick(&QUERIES[if may_fail { 2 } else { 0 }..]),
            &c,
        );
    }
}

#[test]
fn a_condition_on_a_join_in_from_is_checked() {
    let mut s = with_table();
    let mut rng = Rng(0x0dd_ba11_5eed_1234);
    for sql in JOINS {
        for _ in 0..25 {
            let c = condition(&mut rng, false);
            compare(&mut s, sql, &c);
        }
    }
}

/// The threads work in the time zone of the session, also those of an aggregate that is computed while
/// the table is read.
#[test]
fn threads_use_the_time_zone_of_the_session() {
    let mut s = with_table();
    for zone in [
        "America/New_York",
        "Asia/Kolkata",
        "Europe/Stockholm",
        "UTC",
    ] {
        run(&mut s, &format!("SET timezone = '{zone}'"));
        for condition in [
            "at::date = '2024-01-05'",
            "at::time < '02:00'",
            "at::text LIKE '% 05:%'",
            "at::timestamp = '2024-01-05 04:00'",
            "at < DATE '2024-01-20'",
            "at::time = '05:30+01'::timetz",
            "date_trunc('day', at) = '2024-01-05'",
            "extract(hour FROM at) = 5",
            "at + interval '1 month' < '2024-02-20'",
            "to_char(at, 'YYYY-MM-DD') = '2024-01-05'",
            "to_jsonb(at)::text LIKE '%T05:%'",
        ] {
            for query in [
                "SELECT count(*), max(id) FROM t WHERE COND",
                "SELECT id FROM t WHERE COND",
                "SELECT n, count(*) FROM t WHERE COND GROUP BY n ORDER BY n",
            ] {
                compare(&mut s, query, condition);
            }
        }
    }
}

#[test]
fn a_transaction_sees_its_own_changes() {
    let mut s = with_table();
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for isolation in ["READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"] {
        run(&mut s, &format!("BEGIN ISOLATION LEVEL {isolation}"));
        run(
            &mut s,
            "UPDATE t SET name = 'Anna new' WHERE id % 100 = 3;
             DELETE FROM t WHERE id % 50 = 4;
             INSERT INTO t (id, name, num) VALUES (-1, 'anna first', '1'), (9999, 'ANNA last', '2')",
        );
        assert_eq!(
            q(&mut s, "SELECT count(*) FROM t WHERE name ILIKE 'anna new'"),
            (ROWS / 100).to_string()
        );
        let sql = "SELECT id FROM t WHERE name ILIKE 'anna first' OR name ILIKE 'anna last'";
        assert_eq!(q(&mut s, sql), "-1;9999");
        for _ in 0..40 {
            // An error would end the transaction.
            let c = condition(&mut rng, false);
            compare(&mut s, rng.pick(QUERIES), &c);
        }
        run(&mut s, "ROLLBACK");
    }
}

#[test]
fn update_and_delete_find_the_same_rows() {
    let mut s = with_table();
    let mut rng = Rng(0x1234_5678_9abc_def1);
    let writes = [
        "BEGIN; UPDATE t SET n = n + 1, name = 'new' WHERE COND RETURNING id, n; ROLLBACK",
        "BEGIN; DELETE FROM t WHERE COND RETURNING id; ROLLBACK",
        "BEGIN; UPDATE t x SET n = 0 WHERE COND; SELECT id FROM t WHERE n = 0; ROLLBACK",
    ];
    for i in 0..60 {
        // `ROLLBACK` has no rows, so look at the results before it.
        let c = condition(&mut rng, i % 3 == 0);
        for sql in writes {
            let c = match sql.contains("t x") {
                true => c.replace("t.", "x."),
                false => c.clone(),
            };
            let mut run_one = |c: &str| {
                let steps: Vec<String> = (sql.split("; ")).map(|p| p.replace("COND", c)).collect();
                steps.iter().map(|p| outcome(&mut s, p)).collect::<Vec<_>>()
            };
            assert_eq!(
                run_one(&c),
                run_one(&format!("(SELECT true) AND {c}")),
                "{c}"
            );
        }
    }
}

#[test]
fn an_old_version_of_the_table_is_read() {
    let mut s = with_table();
    let commit = q(&mut s, "SELECT kvist_current_commit()");
    run(&mut s, "UPDATE t SET name = 'gone'");
    let sql = "SELECT count(*) FROM t WHERE name ILIKE '%anna%'";
    assert_eq!(q(&mut s, sql), "0");
    run(&mut s, &format!("SET kvist.as_of_commit = {commit}"));
    let old = q(
        &mut s,
        "SELECT count(*) FROM t WHERE (SELECT true) AND name ILIKE '%anna%'",
    );
    assert_ne!(old, "0");
    assert_eq!(q(&mut s, sql), old);
}

/// An error in a condition that another one hides stays hidden, and the first row that fails decides.
#[test]
fn errors_are_those_of_the_usual_way() {
    let mut s = with_table();
    let ok = "SELECT count(*) FROM t WHERE num <> 'x' AND lower(name) <> '' AND num::int >= 0";
    assert_ne!(q(&mut s, ok), "0");
    for (sql, want) in [
        (
            "SELECT id FROM t WHERE lower(name) <> '' AND num::int >= 0",
            "22P02",
        ),
        (
            "SELECT id FROM t WHERE lower(num) = 'x' AND 1 / (id - id) = 1",
            "22012",
        ),
        // Row 5 comes before row 77.
        (
            "SELECT id FROM t WHERE mod(1, n - 5) = 0 AND num::int < 0",
            "22012",
        ),
        ("SELECT id FROM t WHERE no_such_function(name) = 1", "42883"),
        ("SELECT id FROM t WHERE lower(nope) = 'x'", "42703"),
        ("SELECT id FROM t WHERE lower(name)", "42804"),
    ] {
        assert_eq!(code(&mut s, sql), want, "{sql}");
    }
    // The limit is reached before the row that fails.
    let sql = "SELECT id FROM t WHERE length(name) >= 0 AND num::int >= 0 LIMIT 5";
    assert_eq!(q(&mut s, sql), "1;2;3;4;5");
}

#[test]
fn functions_with_effects_run_once_for_the_same_rows() {
    let mut s = with_table();
    run(&mut s, "CREATE SEQUENCE seq");
    let sql = "SELECT count(*) FROM t WHERE name ILIKE 'anna%' AND nextval('seq') > 0";
    let n = q(&mut s, sql);
    assert_eq!(q(&mut s, "SELECT last_value FROM seq"), n);
    run(&mut s, "SELECT setval('seq', 1, false)");
    let sql = "SELECT count(*) FROM t WHERE nextval('seq') > 0 AND name ILIKE 'anna%'";
    assert_eq!(q(&mut s, sql), n);
    assert_eq!(q(&mut s, "SELECT last_value FROM seq"), ROWS.to_string());
}

#[test]
fn a_scan_can_be_stopped() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT, body TEXT);
         INSERT INTO t SELECT i, repeat('ab', 5000) FROM generate_series(1, 3000) i;
         SET statement_timeout = '50ms'",
    );
    let sql = "SELECT id FROM t WHERE replace(repeat(body, 40), 'ab', 'xyz') = ''";
    assert_eq!(code(&mut s, sql), "57014");
}

/// Also while it is busy with a single row, which takes minutes here.
#[test]
fn a_long_calculation_for_one_row_can_be_stopped() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT, a JSONB);
         INSERT INTO t SELECT i, '[1]' FROM generate_series(1, 3000) i;
         UPDATE t SET a = (SELECT jsonb_agg(i) FROM generate_series(1, 60000) i) WHERE id = 1500;
         SET statement_timeout = '200ms'",
    );
    let start = std::time::Instant::now();
    let sql = "SELECT id FROM t WHERE jsonb_path_exists(a, '$ ? (@[*] == $x[*])',
               jsonb_build_object('x', replace(a::text, ',', '.5,')::jsonb))";
    assert_eq!(code(&mut s, sql), "57014");
    assert!(start.elapsed().as_secs() < 20, "{:?}", start.elapsed());
}

/// Two transactions that read what the other one writes cannot both commit.
#[test]
fn serializable_transactions_note_what_they_read() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT);
         INSERT INTO t SELECT i, 'Name ' || i FROM generate_series(1, 1000) i",
    );
    for s in [&mut a, &mut b] {
        run(s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        assert_eq!(q(s, "SELECT count(*) FROM t WHERE name ILIKE '%x%'"), "0");
    }
    run(&mut a, "INSERT INTO t VALUES (2000, 'x of a'); COMMIT");
    run(&mut b, "INSERT INTO t VALUES (3000, 'x of b')");
    assert_eq!(code(&mut b, "COMMIT"), "40001");
}
