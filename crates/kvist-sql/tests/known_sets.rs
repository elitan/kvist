//! `IN` and `EXISTS` that are checked while a table is read, on several threads, keep the same rows,
//! have the same effects and note the same reads as those that are checked for one row after the
//! other. That is so after `random() >= 0`, where the threads stop.

mod common;

use common::*;
use kvist_sql::Session;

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

/// Of `s`, group 0 is empty, 1 and 2 have no NULL, and 3 has some.
fn with_tables() -> Session {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, i INT, b BIGINT, n NUMERIC, f FLOAT8, x TEXT, v VARCHAR(20));
         INSERT INTO t SELECT g, CASE WHEN g % 11 > 0 THEN g % 90 - 5 END,
             CASE WHEN g % 13 > 0 THEN g % 80 END, CASE WHEN g % 17 > 0 THEN (g % 60)::numeric / 2 END,
             CASE g % 19 WHEN 0 THEN NULL WHEN 1 THEN 'NaN' WHEN 2 THEN '-0' WHEN 3 THEN 0 ELSE g % 40 / 2.0 END,
             CASE WHEN g % 7 > 0 THEN (ARRAY['a', 'A', 'é', 'a ', ''])[1 + g % 5] || g % 9 END, 'v' || g % 30
         FROM generate_series(1, 2100) g;
         CREATE TABLE s (id INT PRIMARY KEY, g INT, i INT, b BIGINT, n NUMERIC, f FLOAT8, x TEXT, v VARCHAR(20));
         INSERT INTO s SELECT id, 1 + id % 3, i, b, n, f, x, v FROM t WHERE id > 1980 AND id % 3 = 2;
         INSERT INTO s SELECT id, 1 + id % 3, i, b, n, f, x, v FROM t WHERE id > 2000 AND id % 3 < 2
             AND i IS NOT NULL AND b IS NOT NULL AND n IS NOT NULL AND f IS NOT NULL AND x IS NOT NULL;
         CREATE INDEX ON s (g)",
    );
    s
}

const NUMBERS: &[&str] = &["i", "b", "n", "f"];
const TEXTS: &[&str] = &["x", "v"];

/// A condition, and one that means the same and compares with each row of `s`.
fn atom(rng: &mut Rng) -> (String, String) {
    let group = rng.below(4);
    let columns = match rng.below(4) {
        0 => TEXTS,
        _ => NUMBERS,
    };
    let mut pairs = vec![(rng.pick(columns), rng.pick(columns))];
    if rng.below(4) == 0 {
        pairs.push((rng.pick(TEXTS), rng.pick(TEXTS)));
    }
    let equal: Vec<_> = pairs
        .iter()
        .map(|(a, b)| format!("s.{b} = t.{a}"))
        .collect();
    let equal = equal.join(" AND ");
    let not = rng.pick(&["", "NOT "]);
    if rng.below(3) == 0 {
        let more = rng.pick(&["", " AND t.i > 20", " AND s.b > 9"]);
        return (
            format!("{not}EXISTS (SELECT 1 FROM s WHERE {equal} AND s.g = {group}{more})"),
            format!(
                "{not}coalesce((SELECT bool_or({equal}{more}) FROM s WHERE s.g = {group}), false)"
            ),
        );
    }
    let list = |side: Vec<String>| side.join(", ");
    let left = list(pairs.iter().map(|(a, _)| format!("t.{a}")).collect());
    let right = list(pairs.iter().map(|(_, b)| format!("s.{b}")).collect());
    (
        format!("({left}) {not}IN (SELECT {right} FROM s WHERE s.g = {group})"),
        format!(
            "{not}(SELECT CASE WHEN bool_or({equal}) THEN true WHEN bool_or(({equal}) IS NULL) THEN NULL
                          ELSE false END FROM s WHERE s.g = {group})"
        ),
    )
}

fn condition(rng: &mut Rng) -> (String, String) {
    let (a, a_slow) = atom(rng);
    let (b, b_slow) = atom(rng);
    let plain = rng.pick(&[
        "t.i < 60",
        "length(t.x) = 2",
        "t.id % 2 = 0",
        "t.f > 3",
        "t.v LIKE 'v1%'",
    ]);
    match rng.below(7) {
        0 | 1 => (a, a_slow),
        2 => (format!("{plain} AND {a}"), format!("{plain} AND {a_slow}")),
        3 => (format!("{a} AND {b}"), format!("{a_slow} AND {b_slow}")),
        4 => (
            format!("({plain} OR {a})"),
            format!("({plain} OR {a_slow})"),
        ),
        5 => (
            format!("({a} AND {plain} OR {b}) AND t.id > 9"),
            format!("({a_slow} AND {plain} OR {b_slow}) AND t.id > 9"),
        ),
        _ => (format!("NOT ({a})"), format!("NOT ({a_slow})")),
    }
}

fn outcome(s: &mut Session, sql: &str) -> String {
    match s.execute_sql(sql) {
        Ok(_) if !sql.contains("SELECT") => String::new(),
        Ok(res) => format!("{:?}", res.last().unwrap().rows),
        Err(e) => format!("{} {e}", e.sqlstate()),
    }
}

fn compare_random(seed: u64, rounds: usize) {
    let mut s = with_tables();
    let mut rng = Rng(seed);
    for round in 0..rounds {
        // Also with rows that this transaction wrote.
        let in_transaction = round % 4 == 3;
        if in_transaction {
            run(
                &mut s,
                "BEGIN; DELETE FROM s WHERE id % 5 = 0; DELETE FROM t WHERE id % 50 = 0;
                 INSERT INTO s SELECT id + 5000, 1 + id % 3, i, b, n, f, x, v FROM t WHERE id < 40
                     AND i > 0 AND b > 0 AND n > 0 AND f > 0 AND x > '';
                 UPDATE t SET i = 7, f = '-0' WHERE id % 40 = 1",
            );
        }
        let (new, slow) = condition(&mut rng);
        let template = rng.pick(&[
            "SELECT id FROM t WHERE COND ORDER BY id",
            "SELECT * FROM t WHERE COND ORDER BY f, id LIMIT 9",
            "SELECT count(*), sum(id) FROM t WHERE COND",
            "WITH u AS (UPDATE t SET v = v WHERE COND RETURNING id) SELECT count(*), sum(id) FROM u",
            "SELECT t.id, o.id FROM t JOIN t o ON o.id = t.id + 1 WHERE COND ORDER BY 1",
        ]);
        let sql = template.replace("COND", &new);
        let want = outcome(&mut s, &template.replace("COND", &slow));
        assert_eq!(outcome(&mut s, &sql), want, "{sql}");
        if in_transaction {
            run(&mut s, "ROLLBACK");
        }
    }
}

/// `condition` in the usual way. After `;` is what needs a subquery.
fn both_ways(condition: &str) -> [String; 2] {
    let (before, after) = condition.split_once("; ").unwrap_or(("", condition));
    let before = match before {
        "" => String::new(),
        c => format!("{c} AND "),
    };
    [
        format!("{before}{after}"),
        format!("{before}random() >= 0 AND {after}"),
    ]
}

// Parts of one test, which run next to each other.
#[test]
fn the_same_rows_match_1() {
    compare_random(0x2545_f491_4f6c_dd1d, 30);
}

#[test]
fn the_same_rows_match_2() {
    compare_random(0x9e37_79b9_7f4a_7c15, 30);
}

#[test]
fn the_same_rows_match_3() {
    compare_random(0xd1b5_4a32_d192_ed03, 30);
}

/// Subqueries that do something, or are not the same each time, run as often as before.
#[test]
fn effects_stay_the_same() {
    let mut s = with_tables();
    run(
        &mut s,
        "CREATE SEQUENCE calls; CREATE TABLE log (x INT);
         CREATE FUNCTION logged(x INT) RETURNS INT AS $$ INSERT INTO log VALUES (x) RETURNING x $$ LANGUAGE SQL;
         CREATE FUNCTION noted(x INT) RETURNS INT AS $$ BEGIN PERFORM nextval('calls'); RETURN x; END $$ LANGUAGE plpgsql",
    );
    let mut effects = |condition: &str| {
        run(&mut s, "ALTER SEQUENCE calls RESTART; TRUNCATE log");
        let rows = q(&mut s, &format!("SELECT count(*) FROM t WHERE {condition}"));
        let calls = q(&mut s, "SELECT nextval('calls')");
        (rows, calls, q(&mut s, "SELECT count(*) FROM log"))
    };
    for condition in [
        "id IN (SELECT nextval('calls') FROM s WHERE g = 1)",
        "id NOT IN (SELECT nextval('calls')::int + t.id FROM s WHERE s.id = 2001)",
        "id IN (SELECT logged(id) FROM s WHERE g = 1)",
        "i IN (SELECT noted(i) FROM s WHERE g = 1)",
        "EXISTS (SELECT nextval('calls') FROM s WHERE s.i = t.i AND g = 1)",
        "EXISTS (SELECT 1 FROM s WHERE s.i = t.i AND noted(g) = 1)",
        "NOT EXISTS (SELECT 1 FROM s WHERE s.i = t.i AND logged(g) = 1)",
        "noted(i) IN (SELECT i FROM s WHERE g = 1)",
        // No row gets there.
        "abs(id) < 0; id IN (SELECT logged(id) FROM s WHERE g = 1)",
    ] {
        let [new, usual] = both_ways(condition);
        let want = effects(&usual);
        assert_eq!(effects(&new), want, "{condition}");
    }
    // Each row has its own random number, so about half of them match.
    for condition in [
        "round(random()) IN (SELECT 1 FROM s)",
        "EXISTS (SELECT 1 FROM s WHERE random() * t.id < 0.5 * t.id AND s.id = 2001)",
    ] {
        let sql = format!("SELECT count(*) FROM t WHERE {condition}");
        let rows: i32 = q(&mut s, &sql).parse().unwrap();
        assert!((800..1300).contains(&rows), "{condition}: {rows}");
    }
}

/// The rows of a subquery with `FOR UPDATE` are locked, once a row needs it.
#[test]
fn rows_are_locked_as_before() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE t (id INT PRIMARY KEY, i INT); INSERT INTO t SELECT g, g FROM generate_series(1, 2100) g;
         CREATE TABLE s (id INT PRIMARY KEY); INSERT INTO s SELECT generate_series(1, 9)",
    );
    for (condition, is_locked) in [
        ("i IN (SELECT id FROM s FOR UPDATE)", true),
        ("abs(i) < 0 AND i IN (SELECT id FROM s FOR UPDATE)", false),
    ] {
        run(&mut a, "BEGIN");
        q(&mut a, &format!("SELECT count(*) FROM t WHERE {condition}"));
        let got = b.execute_sql("SELECT id FROM s WHERE id = 1 FOR UPDATE NOWAIT");
        assert_eq!(got.is_err(), is_locked, "{condition}");
        run(&mut a, "ROLLBACK");
    }
}

/// What a transaction has read decides if it can commit after another one wrote.
/// A list from a table that is large enough for the threads. The locks get the keys of their rows from
/// columns that are selected in addition, or without a primary key from `ctid`.
#[test]
fn rows_of_a_large_list_are_locked() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t SELECT generate_series(1, 2100);
         CREATE TABLE l (id INT PRIMARY KEY, n INT); INSERT INTO l SELECT g, g FROM generate_series(1, 2500) g;
         CREATE TABLE no_key (id INT, n INT); INSERT INTO no_key SELECT id, n FROM l",
    );
    for (list, unlocked) in [
        ("SELECT n FROM l", None),
        ("SELECT id FROM l", None),
        ("SELECT n FROM l WHERE abs(n) <> 7", Some(7)),
        ("SELECT n FROM no_key WHERE abs(n) <> 7", Some(7)),
    ] {
        // Both lock a row for one transaction alone.
        for lock in ["UPDATE", "SHARE"] {
            run(&mut a, "BEGIN");
            let sql = format!("SELECT count(*) FROM t WHERE id IN ({list} FOR {lock})");
            let want = 2100 - unlocked.iter().len();
            assert_eq!(q(&mut a, &sql), want.to_string(), "{sql}");
            let table = list.split(' ').nth(3).unwrap();
            for id in [1, 7, 1250, 2500] {
                let row = format!("SELECT id FROM {table} WHERE id = {id} FOR UPDATE NOWAIT");
                let is_free = b.execute_sql(&row).is_ok();
                assert_eq!(is_free, unlocked == Some(id), "{sql}: {id}");
            }
            run(&mut a, "ROLLBACK");
        }
    }
}

#[test]
fn serializable_transactions_depend_on_the_same_rows() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE t (id INT PRIMARY KEY, i INT); INSERT INTO t SELECT g, g % 100 FROM generate_series(1, 2100) g;
         CREATE TABLE s (id INT PRIMARY KEY, i INT, g INT); INSERT INTO s SELECT g, g, g % 2 FROM generate_series(1, 50) g;
         CREATE INDEX ON s (i); CREATE TABLE other (id INT)",
    );
    let mut can_commit = |condition: &str, write: &str| {
        run(&mut a, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        q(&mut a, &format!("SELECT count(*) FROM t WHERE {condition}"));
        run(
            &mut b,
            &format!(
                "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM other; {write}; COMMIT"
            ),
        );
        run(&mut a, "INSERT INTO other VALUES (1)");
        let ok = a.execute_sql("COMMIT").is_ok();
        if !ok {
            let _ = a.execute_sql("ROLLBACK");
        }
        ok
    };
    let mut conflicts = 0;
    for condition in [
        "i IN (SELECT i FROM s WHERE g = 1)",
        "i NOT IN (SELECT i FROM s)",
        "EXISTS (SELECT 1 FROM s WHERE s.i = t.i AND s.g = 1)",
        "(abs(i) = 7 OR i IN (SELECT i FROM s))",
        // No row gets there.
        "abs(i) < 0; i IN (SELECT i FROM s)",
        "abs(i) < 0; EXISTS (SELECT 1 FROM s WHERE s.i = t.i)",
    ] {
        for write in [
            // Twice is as before.
            "UPDATE s SET g = 1 - g WHERE id = 5",
            "UPDATE s SET g = 1 - g WHERE id = 6",
            "INSERT INTO s SELECT max(id) + 1, 500, 1 FROM s",
            "UPDATE t SET i = 100 - i WHERE id = 2030",
        ] {
            let [new, usual] = both_ways(condition);
            let want = can_commit(&usual, write);
            assert_eq!(can_commit(&new, write), want, "{condition}: {write}");
            conflicts += usize::from(!want);
        }
    }
    assert!((8..24).contains(&conflicts), "{conflicts}");
}

/// A live query depends on the same rows as before.
#[test]
fn live_queries_note_the_same_reads() {
    let mut s = with_tables();
    let mut read_set = |condition: &str| {
        let res = s
            .execute_sql(&format!(
                "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on; SELECT id FROM t WHERE {condition};
                 SELECT kvist_register_read_set('x'); COMMIT"
            ))
            .unwrap();
        (res[2].rows.len(), res[3].rows[0][0].to_pg_text())
    };
    for condition in [
        "i IN (SELECT i FROM s WHERE g = 1)",
        "EXISTS (SELECT 1 FROM s WHERE s.i = t.i AND s.g = 1)",
        "abs(i) < 0; i IN (SELECT i FROM s)",
    ] {
        let [new, usual] = both_ways(condition);
        let want = read_set(&usual);
        assert_eq!(read_set(&new), want, "{condition}");
    }
}

/// An error is reported for the same rows, and not if no row needs the subquery.
#[test]
fn errors_stay_the_same() {
    let mut s = with_tables();
    for condition in [
        "i IN (SELECT 1 / (id - 2001) FROM s)",
        "abs(i) < 0; i IN (SELECT 1 / 0 FROM s)",
        "EXISTS (SELECT 1 FROM s WHERE s.i = t.i AND 1 / (s.id - 2001) = 0)",
        "10 / (i - 5) IN (SELECT i FROM s)",
        "x IN (SELECT i::text FROM s WHERE x::int > 0)",
        "(i, b) IN (SELECT i FROM s)",
        "i IN (SELECT nope FROM s)",
        "i IN (SELECT x FROM s)",
    ] {
        let sql = |c: &str| format!("SELECT count(*) FROM t WHERE {c}");
        let [new, usual] = both_ways(condition);
        let want = outcome(&mut s, &sql(&usual));
        assert_eq!(outcome(&mut s, &sql(&new)), want, "{condition}");
    }
}

/// Wherever a timeout hits: in the subquery, while the set is made, or in the scan. Each of these takes
/// a good part of the time here.
/// The threads take the columns out of the rows of a large table. That gives the same values in the
/// same order as reading the rows first, which `OFFSET 0` does.
#[test]
fn lists_from_large_tables_stay_the_same() {
    let mut s = with_tables();
    run(
        &mut s,
        "CREATE TABLE l (id INT PRIMARY KEY, i INT, n NUMERIC, f FLOAT8, x TEXT, ts TIMESTAMP, a INT[], gone TEXT, j JSONB);
         INSERT INTO l SELECT id, i, n, f, x, TIMESTAMP '2026-01-01' + id * INTERVAL '1 hour', ARRAY[coalesce(i, 0), id], repeat('x', id % 3), jsonb_build_object('id', id) FROM t;
         ALTER TABLE l DROP COLUMN gone;
         ALTER TABLE l ADD COLUMN late INT DEFAULT 7;
         INSERT INTO l SELECT id + 5000, i, n, f, x, NULL, ARRAY[id, 0], NULL, id FROM t;
         CREATE TABLE no_key (i INT, x TEXT);
         INSERT INTO no_key SELECT i, x FROM l;
         CREATE VIEW v AS SELECT id, i AS renamed, x FROM l WHERE f > 3;
         CREATE INDEX ON l (i)",
    );
    let columns = ["i", "n", "f", "x", "ts", "a", "j", "late", "l.id", "L.X"];
    let conditions = [
        "",
        "WHERE x IS NOT NULL",
        "WHERE f > 3 AND length(x) = 2",
        "WHERE late IS NULL",
        "WHERE i = 7",
        "WHERE n < 10 AND random() >= 0",
        "WHERE id < 0",
        "WHERE 1 / (id - 2000) = 0 OR id = 1",
    ];
    // Once with rows that this transaction has written.
    for step in [
        "",
        "BEGIN; UPDATE l SET x = 'new' WHERE id % 50 = 0; DELETE FROM l WHERE id % 70 = 0; INSERT INTO l (id, x, a) VALUES (4000, 'own', '{1,2}')",
    ] {
        if !step.is_empty() {
            run(&mut s, step);
        }
        for condition in conditions {
            // One that fails would end the transaction.
            if !step.is_empty() && condition.contains('/') {
                continue;
            }
            for column in columns {
                let list = format!("SELECT {column} FROM l {condition}");
                let bare = column.to_lowercase().replace("l.", "");
                let usual = format!("SELECT {bare} FROM (SELECT * FROM l {condition} OFFSET 0) l");
                let [got, want] = [list, usual].map(|list| {
                    outcome(
                        &mut s,
                        &format!("SELECT ARRAY({list})::text, pg_typeof(ARRAY({list}))::text"),
                    )
                });
                assert_eq!(got, want, "{column} {condition}");
            }
        }
        for (list, usual) in [
            (
                "SELECT DISTINCT i FROM l",
                "SELECT DISTINCT i FROM (SELECT * FROM l OFFSET 0) l",
            ),
            (
                "SELECT DISTINCT ON (i) id FROM l",
                "SELECT DISTINCT ON (i) id FROM (SELECT * FROM l OFFSET 0) l",
            ),
            (
                "SELECT i FROM l LIMIT 5",
                "SELECT i FROM (SELECT * FROM l OFFSET 0) l LIMIT 5",
            ),
            (
                "SELECT id FROM l OFFSET 9",
                "SELECT id FROM (SELECT * FROM l OFFSET 0) l OFFSET 9",
            ),
            (
                "SELECT id FROM l ORDER BY x, id",
                "SELECT id FROM (SELECT * FROM l OFFSET 0) l ORDER BY x, id",
            ),
            (
                "SELECT max(i) FROM l",
                "SELECT max(i) FROM (SELECT * FROM l OFFSET 0) l",
            ),
            (
                "SELECT i FROM l UNION SELECT id FROM l",
                "SELECT i FROM (SELECT * FROM l OFFSET 0) l UNION SELECT id FROM (SELECT * FROM l OFFSET 0) l",
            ),
            (
                "WITH c AS (SELECT x, i FROM l) SELECT i FROM c",
                "SELECT i FROM (SELECT * FROM l OFFSET 0) l",
            ),
            (
                "SELECT o.i FROM l AS o",
                "SELECT i FROM (SELECT * FROM l OFFSET 0) l",
            ),
            (
                "SELECT renamed FROM v",
                "SELECT i FROM (SELECT * FROM l WHERE f > 3 OFFSET 0) l",
            ),
            (
                "SELECT x FROM no_key",
                "SELECT x FROM (SELECT * FROM no_key OFFSET 0) l",
            ),
            (
                "SELECT i FROM no_key WHERE ctid IS NOT NULL",
                "SELECT i FROM (SELECT * FROM no_key OFFSET 0) l",
            ),
        ] {
            let [got, want] =
                [list, usual].map(|list| outcome(&mut s, &format!("SELECT ARRAY({list})::text")));
            assert_eq!(got, want, "{list}");
        }
        for (condition, usual) in [
            (
                "i IN (SELECT i FROM l)",
                "i IN (SELECT i FROM (SELECT * FROM l OFFSET 0) l)",
            ),
            (
                "i NOT IN (SELECT i FROM l)",
                "i NOT IN (SELECT i FROM (SELECT * FROM l OFFSET 0) l)",
            ),
            (
                "n NOT IN (SELECT f FROM l WHERE f IS NOT NULL)",
                "n NOT IN (SELECT f FROM (SELECT * FROM l OFFSET 0) l WHERE f IS NOT NULL)",
            ),
            (
                "(x, i) IN (SELECT x, i FROM l WHERE id % 3 = 0)",
                "(x, i) IN (SELECT x, i FROM (SELECT * FROM l OFFSET 0) l WHERE id % 3 = 0)",
            ),
            (
                "(i, i) IN (SELECT i, i FROM l)",
                "(i, i) IN (SELECT i, i FROM (SELECT * FROM l OFFSET 0) l)",
            ),
            (
                "i = ANY (ARRAY(SELECT id FROM l))",
                "i IN (SELECT id FROM (SELECT * FROM l OFFSET 0) l)",
            ),
            (
                "EXISTS (SELECT 1 FROM l WHERE l.id = t.i * 30)",
                "i * 30 IN (SELECT id FROM (SELECT * FROM l OFFSET 0) l)",
            ),
            (
                "EXISTS (SELECT 1 FROM l WHERE l.f = t.n AND l.x = t.x)",
                "(n, x) IN (SELECT f, x FROM (SELECT * FROM l OFFSET 0) l)",
            ),
            (
                "NOT EXISTS (SELECT 1 FROM l WHERE l.i = t.b AND l.x > 'b')",
                "b IS NULL OR b NOT IN (SELECT i FROM (SELECT * FROM l OFFSET 0) l WHERE i IS NOT NULL AND x > 'b')",
            ),
        ] {
            let [got, want] = [condition, usual].map(|c| {
                outcome(
                    &mut s,
                    &format!("SELECT array_agg(id ORDER BY id)::text FROM t WHERE {c}"),
                )
            });
            assert_eq!(got, want, "{condition}");
        }
    }
    run(&mut s, "ROLLBACK");
    let sql = "SELECT id FROM t WHERE i IN (SELECT i, x FROM l)";
    assert_eq!(code(&mut s, sql), "42601");
}

#[test]
fn it_can_be_stopped_at_any_time() {
    let mut s = with_tables();
    let sql = "SELECT count(*) FROM t WHERE id NOT IN (SELECT 2000 + g FROM generate_series(1, 150000) g)";
    let start = std::time::Instant::now();
    assert_eq!(q(&mut s, sql), "2000");
    let all = start.elapsed().as_millis() as usize;
    let mut stopped = 0;
    // The first run can be much slower than the others, so the last ones have a very short time.
    let short = std::iter::successors(Some(all / 20), |t| (*t > 1).then_some(t / 2));
    for timeout in (1..=20).map(|part| all * part / 20).chain(short) {
        let timeout = timeout.max(1);
        run(&mut s, &format!("SET statement_timeout = '{timeout}ms'"));
        let got = outcome(&mut s, sql);
        run(&mut s, "RESET statement_timeout");
        if got.starts_with("57014") {
            stopped += 1;
        } else {
            assert_eq!(got, "[[Int64(2000)]]");
        }
    }
    assert!(stopped > 0);
    assert_eq!(q(&mut s, sql), "2000");
}

/// Also if the subquery takes very long.
#[test]
fn it_can_be_stopped() {
    let mut s = with_tables();
    run(&mut s, "SET statement_timeout = '150ms'");
    for condition in [
        "id IN (SELECT a.id * 100000 + b.id * 1000 + c.id FROM t a, t b, t c)",
        "id NOT IN (SELECT a.id * 3000 + b.id FROM t a, t b)",
        "EXISTS (SELECT 1 FROM t a, t b WHERE a.id * 3000 + b.id = t.i)",
    ] {
        let start = std::time::Instant::now();
        let sql = format!("SELECT count(*) FROM t WHERE {condition}");
        assert_eq!(code(&mut s, &sql), "57014", "{condition}");
        assert!(start.elapsed().as_secs() < 10, "{:?}", start.elapsed());
    }
    run(&mut s, "RESET statement_timeout");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM t WHERE id IN (SELECT id FROM s WHERE g = 0)"
        ),
        "0"
    );
}
