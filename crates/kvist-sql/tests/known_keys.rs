//! `UPDATE ... FROM`, `DELETE ... USING`, `IN (SELECT ...)` and `EXISTS` find rows by key. They must change
//! and return the same as when they read the whole table.

mod common;

use std::sync::mpsc::channel;
use std::time::Duration;

use common::{code, q, run, sess, store};
use kvist_sql::Session;
use kvist_store::{KvistStore, RegisterSummary};

/// xorshift64*
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n
    }

    fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.below(items.len() as u64) as usize]
    }
}

/// SQL for a value of a column of `t` or `s`.
fn value(rng: &mut Rng, column: &str, range: u64) -> String {
    let i = rng.below(range);
    if rng.below(12) == 0 {
        return "NULL".into();
    }
    match (column, rng.below(10)) {
        ("n", 0) => rng.pick(&["'NaN'", "0.00", "1.0", "1e20"]).into(),
        ("n", _) => format!("{}.{}", i / 4, i % 4),
        ("f", 0) => rng.pick(&["'NaN'", "'-0'", "0", "1e300"]).into(),
        ("f", _) => format!("{}", i as f64 / 2.0),
        ("x", 0) => rng.pick(&["''", "'K1'", "'k1 '"]).into(),
        ("x", _) => format!("'k{i}'"),
        ("b", _) => (i % 6).to_string(),
        ("c", _) => format!("ROW({}, 'k{}')::pair", i % 20, i % 3),
        // Equal lists that are written differently have different keys.
        ("l", _) => format!(
            "ROW({}, '{{{}}}')::list",
            i % 20,
            rng.pick(&["1", "1.0", "2"])
        ),
        _ => i.to_string(),
    }
}

/// `t` has 300 rows and an index on every column but `v`, `s` has 30 rows.
fn random_tables(rng: &mut Rng) -> KvistStore {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE pair AS (i INT, x TEXT);
         CREATE TYPE list AS (i INT, n NUMERIC[]);
         CREATE TABLE t (id INT PRIMARY KEY, n NUMERIC, f FLOAT8, x TEXT, a INT, b INT, c pair,
                         l list, v INT);
         CREATE INDEX t_n ON t (n); CREATE INDEX t_f ON t (f); CREATE INDEX t_x ON t (x);
         CREATE INDEX t_ab ON t (a, b); CREATE INDEX t_c ON t (c); CREATE INDEX t_l ON t (l);
         CREATE TABLE s (k INT, id BIGINT, n NUMERIC, f FLOAT8, x TEXT, a SMALLINT, b INT, c pair,
                         l list, v INT);
         CREATE INDEX s_bv ON s (b, v)",
    );
    let mut rows = |table: &str, first: &dyn Fn(u64) -> String, columns: &[&str], n: u64| {
        let rows: Vec<String> = (1..=n)
            .map(|i| {
                let values = columns.iter().map(|c| value(rng, c, 250));
                format!("({}, {})", first(i), values.collect::<Vec<_>>().join(", "))
            })
            .collect();
        run(
            &mut s,
            &format!("INSERT INTO {table} VALUES {}", rows.join(", ")),
        );
    };
    rows(
        "t",
        &|i| i.to_string(),
        &["n", "f", "x", "a", "b", "c", "l", "v"],
        300,
    );
    rows(
        "s",
        &|i| i.to_string(),
        &["id", "n", "f", "x", "a", "b", "c", "l", "v"],
        30,
    );
    st
}

/// A condition that needs rows of `s`.
fn joined(rng: &mut Rng) -> String {
    let c = rng.pick(&["id", "n", "f", "x", "a", "a", "b", "c", "l"]);
    match rng.below(12) {
        0 => format!("t.{c} < s.{c}"),
        1 => format!(
            "t.{} = s.{}",
            rng.pick(&["id", "n", "f"]),
            rng.pick(&["id", "n", "f"])
        ),
        2 => (rng.pick(&[
            "t.a = s.a AND t.b = s.b",
            "s.b = t.b AND s.k = t.a",
            "t.a = s.a AND t.b = s.b AND t.n = s.n",
        ]))
        .into(),
        3 => format!("s.{c} = t.{c}"),
        _ => format!("t.{c} = s.{c}"),
    }
}

/// A condition on `t` with a subquery.
fn listed(rng: &mut Rng) -> String {
    let c = rng.pick(&["id", "n", "f", "x", "a", "c", "l"]);
    let not = if rng.below(6) == 0 { "NOT " } else { "" };
    let filter = match rng.below(5) {
        0 => "false".into(),
        1 => "o.v = t.v".into(),
        2 => format!("o.{c} IS NOT NULL"),
        _ => format!("o.k <= {}", rng.below(30)),
    };
    let item = match rng.below(12) {
        0 => "o.k".into(),
        1 => "1 / (o.k - 7)".into(),
        _ => format!("o.{c}"),
    };
    if rng.below(2) == 0 {
        return exists(rng, not);
    }
    let more = rng.pick(&["", "", "", " ORDER BY o.k LIMIT 3"]);
    if rng.below(4) == 0 {
        let (row, items) = [
            ("t.a, t.b", "o.a, o.b"),
            ("t.b, t.a", "o.b, o.k"),
            ("t.n, t.b + 0, t.a", "o.n, o.b, o.a"),
            ("t.x, t.id", "o.x, o.id"),
        ][rng.below(4) as usize];
        return format!("({row}) {not}IN (SELECT {items} FROM s o WHERE {filter}{more})");
    }
    if not.is_empty() && rng.below(3) == 0 {
        let list = rng.pick(&["", "ARRAY"]);
        return format!("t.{c} = ANY ({list}(SELECT {item} FROM s o WHERE {filter}{more}))")
            .replace("ANY ((", "ANY (")
            .replace("))", if list.is_empty() { ")" } else { "))" });
    }
    format!("t.{c} {not}IN (SELECT {item} FROM s o WHERE {filter}{more})")
}

/// The same with a subquery that needs the row of `t`.
fn exists(rng: &mut Rng, not: &str) -> String {
    let pair = |rng: &mut Rng| {
        let (a, b) = match rng.below(6) {
            0 => (rng.pick(&["id", "n", "f"]), rng.pick(&["id", "n", "f"])),
            _ => {
                let c = rng.pick(&["id", "n", "f", "x", "a", "a", "b", "c", "l"]);
                (c, c)
            }
        };
        match rng.below(4) {
            0 => format!("t.{a} = o.{b}"),
            1 => format!("o.{b} = t.{a} + 0").replace(" + 0", if a == "id" { " + 0" } else { "" }),
            _ => format!("o.{b} = t.{a}"),
        }
    };
    let mut conditions = vec![pair(rng)];
    if rng.below(4) == 0 {
        conditions.push(pair(rng));
    }
    if rng.below(3) > 0 {
        conditions.push(match rng.below(8) {
            0 => "1 / (o.k - 7) < 1".into(),
            1 => "t.v > 50".into(),
            2 => "o.v < t.v".into(),
            3 => format!("o.b = {}", rng.below(6)),
            _ => format!("o.k <= {}", rng.below(30)),
        });
    }
    let from = rng.pick(&[
        "s o",
        "s o",
        "s o",
        "s o JOIN s p ON p.k = o.k",
        "(SELECT * FROM s WHERE k < 20) o",
    ]);
    let more = rng.pick(&["", "", "", "", " LIMIT 1", " OFFSET 1"]);
    let conditions = conditions.join(" AND ");
    format!("{not}EXISTS (SELECT 1 FROM {from} WHERE {conditions}{more})")
}

fn own(rng: &mut Rng) -> String {
    let c = rng.pick(&["id", "a", "b", "v"]);
    let i = value(rng, c, 250);
    let op = rng.pick(&["<", ">", "<>", "="]);
    match rng.below(6) {
        0 => "10 / (t.v - 5) < 3".into(),
        _ => format!("t.{c} {op} {i}"),
    }
}

/// A condition on `s`. Several rows can have the same `b`.
fn of_source(rng: &mut Rng) -> String {
    match rng.below(4) {
        0 => format!("s.k <= {}", rng.below(30)),
        1 => format!("k <= {}", rng.below(30)),
        // In both tables.
        2 if rng.below(3) == 0 => format!("b = {}", rng.below(6)),
        _ => format!("s.b = {}", rng.below(6)),
    }
}

/// What the last statement gives, or its error.
fn outcome(s: &mut Session, sql: &str) -> Result<String, &'static str> {
    match s.execute_sql(sql) {
        Ok(res) => {
            let rows = res.last().unwrap().rows.iter();
            Ok(rows.map(|r| format!("{r:?}\n")).collect())
        }
        Err(e) => Err(e.sqlstate()),
    }
}

/// How many keys and ranges were read since `BEGIN`, if the reads are tracked. Reading a table in
/// full is one range.
fn reads(s: &mut Session) -> usize {
    let summary = q(s, "SELECT kvist_register_read_set('known_keys')");
    let summary: RegisterSummary = serde_json::from_str(&summary).unwrap();
    summary.keys + summary.ranges
}

/// `COALESCE` hides the condition, so that every pair of rows is tried.
#[test]
fn rows_found_by_key_are_the_same_as_with_a_full_scan() {
    let (mut by_key, mut with_rows, mut failed) = (0, 0, 0);
    for seed in 1..=6 {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ seed);
        let st = random_tables(&mut rng);
        let mut s = sess(&st);
        // What `AS OF` reads has other keys than now.
        std::thread::sleep(Duration::from_millis(10));
        let before = q(&mut s, "SELECT now()");
        std::thread::sleep(Duration::from_millis(10));
        run(
            &mut s,
            "UPDATE t SET a = a + 1, n = n + 1, c = NULL WHERE b < 3",
        );
        for i in 0..60 {
            let kind = rng.below(5);
            let mut conditions = vec![match kind {
                0 | 1 => joined(&mut rng),
                _ => listed(&mut rng),
            }];
            if kind == 1 && rng.below(3) == 0 {
                conditions.push(listed(&mut rng));
            }
            if rng.below(3) == 0 {
                conditions.push(own(&mut rng));
            }
            if kind < 2 && rng.below(2) == 0 {
                conditions.push(of_source(&mut rng));
            }
            let wc = conditions.join(" AND ");
            // Changes the columns that it looks for.
            let set = rng.pick(&["v = 1", "a = t.a + 1, x = 'new'", "id = t.id + 10000"]);
            let source = rng.pick(&["s", "(SELECT * FROM s ORDER BY k DESC) s"]);
            let sql = |wc: &str| match (kind, i % 2) {
                (0 | 1, 0) => format!(
                    "UPDATE t SET {set}, v = s.v FROM {source} WHERE {wc} RETURNING t.*, s.k"
                )
                .replace("v = 1, ", ""),
                (0 | 1, _) => format!("DELETE FROM t USING {source} WHERE {wc} RETURNING t.*, s.k"),
                (2, _) => format!("UPDATE t SET {set} WHERE {wc} RETURNING *"),
                (3, _) => format!("DELETE FROM t WHERE {wc} RETURNING *"),
                (_, 0) => format!("SELECT * FROM t AS OF '{before}' WHERE {wc}"),
                _ => format!("SELECT * FROM t WHERE {wc}"),
            };
            // Rows that this transaction has changed before.
            let change = format!(
                "BEGIN; SET LOCAL kvist.track_reads = on;
                 UPDATE t SET a = {}, x = 'k3' WHERE id = {}; DELETE FROM t WHERE id = {};
                 INSERT INTO t (id, a, b, x) VALUES (9000, 3, 3, 'k5')",
                rng.below(250),
                1 + rng.below(300),
                1 + rng.below(300),
            );
            let mut results = Vec::new();
            for sql in [sql(&wc), sql(&format!("COALESCE({wc}, false)"))] {
                run(&mut s, &change);
                let got = outcome(&mut s, &sql);
                let reads = got.is_ok().then(|| reads(&mut s));
                let after = got.is_ok().then(|| q(&mut s, "SELECT * FROM t"));
                run(&mut s, "ROLLBACK");
                results.push((sql, got, after, reads));
            }
            let (fast, slow) = (&results[0], &results[1]);
            // Rows that are not read cause no errors.
            if slow.1.is_ok() || fast.1.is_err() || slow.1 == Err("42702") {
                assert_eq!((&fast.1, &fast.2), (&slow.1, &slow.2), "{}", fast.0);
            }
            failed += usize::from(slow.1.is_err());
            if slow.3.is_some() && fast.3 > slow.3 {
                by_key += 1;
                with_rows += usize::from(fast.1.as_ref().is_ok_and(|r| !r.is_empty()));
            }
        }
    }
    assert!(
        by_key > 125 && with_rows > 75 && failed < 75,
        "{by_key} by key, {with_rows} of them with rows, {failed} failed"
    );
}

/// `t` with the ids 1 to 2000, and `s` with every id twice.
fn numbers() -> KvistStore {
    let st = store();
    run(
        &mut sess(&st),
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, v INT);
         CREATE INDEX t_a ON t (a);
         INSERT INTO t SELECT i, i, 0 FROM generate_series(1, 2000) i;
         CREATE TABLE s (k INT PRIMARY KEY, id INT, v INT);
         INSERT INTO s SELECT i, 1 + (i - 1) % 1000, i FROM generate_series(1, 2000) i",
    );
    st
}

const STATEMENTS: [&str; 9] = [
    "UPDATE t SET v = s.v FROM s WHERE t.id = s.id AND s.k <= 3",
    "UPDATE t SET v = 7 WHERE a IN (SELECT id FROM s WHERE k <= 3)",
    "DELETE FROM t USING s WHERE t.a = s.id AND s.k <= 3",
    "DELETE FROM t WHERE id IN (SELECT id FROM s WHERE k <= 3)",
    "SELECT * FROM t WHERE id IN (SELECT id FROM s WHERE k <= 3)",
    "SELECT * FROM t WHERE id = ANY (SELECT id FROM s WHERE k <= 3)",
    "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id AND k <= 3)",
    "UPDATE t SET v = 7 WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.a AND k <= 3)",
    "DELETE FROM t WHERE EXISTS (SELECT 1 FROM s o JOIN s ON s.k = o.k WHERE o.id = t.id AND o.k <= 3)",
];

/// Only a transaction that read the whole table depends on other rows of it.
#[test]
fn serializable_transactions_only_depend_on_the_keys() {
    for sql in STATEMENTS {
        for (other, want) in [
            ("UPDATE t SET v = 1 WHERE id = 900", "ok"),
            ("INSERT INTO t VALUES (5000, 5000, 1)", "ok"),
            ("UPDATE t SET v = 1 WHERE id = 2", "40001"),
            // This is what a key was looked up for.
            ("UPDATE s SET id = 900 WHERE k = 3", "40001"),
        ] {
            let st = numbers();
            let mut s = sess(&st);
            run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
            run(&mut s, sql);
            run(&mut sess(&st), other);
            let got = code(&mut s, "INSERT INTO s VALUES (9000, 1, 1); COMMIT");
            assert_eq!(got, want, "{sql}; {other}");
        }
    }
    // A key that is not there yet.
    let st = numbers();
    let mut s = sess(&st);
    run(&mut s, "UPDATE s SET id = 7777 WHERE k = 3");
    run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    run(&mut s, STATEMENTS[0]);
    run(&mut sess(&st), "INSERT INTO t VALUES (7777, 7777, 1)");
    let got = code(&mut s, "INSERT INTO s VALUES (9000, 1, 1); COMMIT");
    assert_eq!(got, "40001");
}

/// Another session changes a row, and commits while the statement waits for it.
#[test]
fn rows_changed_by_others_are_checked_again() {
    for (level, sql, change, want) in [
        ("READ COMMITTED", STATEMENTS[0], "v = v + 100", "3"),
        ("READ COMMITTED", STATEMENTS[1], "a = 5000", "2"),
        ("READ COMMITTED", STATEMENTS[2], "a = 5000", "2"),
        ("READ COMMITTED", STATEMENTS[3], "v = 9", "3"),
        ("READ COMMITTED", STATEMENTS[7], "a = 5000", "2"),
        ("READ COMMITTED", STATEMENTS[8], "v = 9", "3"),
        ("REPEATABLE READ", STATEMENTS[0], "v = v + 100", "40001"),
        ("REPEATABLE READ", STATEMENTS[3], "v = 9", "40001"),
    ] {
        let st = numbers();
        let mut first = sess(&st);
        run(
            &mut first,
            &format!("BEGIN; UPDATE t SET {change} WHERE id = 2"),
        );
        let (tx, started) = channel();
        std::thread::scope(|scope| {
            let st = &st;
            let second = scope.spawn(move || {
                let mut s = sess(st);
                run(&mut s, "SET lock_timeout = '20s'");
                run(
                    &mut s,
                    &format!("BEGIN ISOLATION LEVEL {level}; SELECT 1 FROM t WHERE id = 1"),
                );
                tx.send(()).unwrap();
                let res = s.execute_sql(sql);
                let done = res.map(|r| r.last().unwrap().rows_affected.to_string());
                let done = done.unwrap_or_else(|e| e.sqlstate().into());
                match code(&mut s, "COMMIT") {
                    "ok" => done,
                    e => e.into(),
                }
            });
            started.recv().unwrap();
            std::thread::sleep(Duration::from_millis(100));
            run(&mut first, "COMMIT");
            assert_eq!(second.join().unwrap(), want, "{level}: {sql}");
        });
    }
}

#[test]
fn the_first_matching_row_wins() {
    let st = numbers();
    let mut s = sess(&st);
    // Rows 3 and 1003 of `s` both have the id 3.
    for (order, v) in [("k", 3), ("k DESC", 1003)] {
        let sql = format!(
            "UPDATE t SET v = o.v FROM (SELECT * FROM s WHERE id <= 3 ORDER BY {order}) o
             WHERE o.id = t.id RETURNING t.id, t.v"
        );
        assert_eq!(q(&mut s, &sql).split(';').nth(2).unwrap(), format!("3|{v}"));
    }
}

#[test]
fn the_target_can_be_a_source_too() {
    let st = numbers();
    let mut s = sess(&st);
    // Each row gets the value that the one before had at first.
    run(&mut s, "UPDATE t SET v = id");
    let sql = "UPDATE t SET v = o.v FROM t o WHERE t.id = o.id + 0 AND o.id <= 3 AND t.a = o.a";
    run(&mut s, sql);
    let sql = "UPDATE t x SET a = o.v FROM t o WHERE x.a = o.id AND o.id IN (4, 5)
               RETURNING x.id, x.a";
    assert_eq!(q(&mut s, sql), "4|4;5|5");
    let sql = "DELETE FROM t WHERE id IN (SELECT max(id) FROM t) RETURNING id";
    assert_eq!(q(&mut s, sql), "2000");
    assert_eq!(q(&mut s, sql), "1999");
    // Its own earlier changes count, and those of the same statement do not.
    run(&mut s, "BEGIN; UPDATE t SET a = 9999 WHERE id = 10");
    let sql = "WITH w AS (UPDATE t SET a = 8888 WHERE id = 11 RETURNING id)
               UPDATE t SET v = -1 WHERE a IN (SELECT 9999 UNION SELECT 8888) RETURNING id";
    assert_eq!(q(&mut s, sql), "10");
    run(&mut s, "ROLLBACK");
}

/// A subquery only runs before the table is read if nobody can notice that.
#[test]
fn subqueries_that_no_row_needs_change_nothing() {
    let st = numbers();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SEQUENCE seq; CREATE TABLE e (id INT PRIMARY KEY)",
    );
    run(
        &mut s,
        "DELETE FROM e WHERE id IN (SELECT nextval('seq')::int)",
    );
    assert_eq!(q(&mut s, "SELECT nextval('seq')"), "1");
    for (sql, want) in [
        ("DELETE FROM e WHERE id IN (SELECT 1 / 0)", "ok"),
        ("SELECT * FROM e WHERE id IN (SELECT 1 / 0)", "ok"),
        ("DELETE FROM t WHERE id IN (SELECT 1 / 0)", "22012"),
        ("SELECT * FROM t WHERE id IN (SELECT 1 / 0)", "22012"),
        ("SELECT * FROM t WHERE id IN (SELECT id, k FROM s)", "42601"),
        // It fails for a row of `s` that no row of `t` gets to.
        (
            "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.k = t.id + 0 AND s.id = t.a AND 1 / (s.k - 1500) < 1)",
            "ok",
        ),
        (
            "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id AND 1 / (s.k - 7) < 1)",
            "22012",
        ),
        (
            "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.id AND s.id < 0 AND 1 / (s.k - 7) < 1)",
            "ok",
        ),
        (
            "DELETE FROM e WHERE EXISTS (SELECT 1 FROM s WHERE s.id = e.id AND 1 / (s.k - 7) < 1)",
            "ok",
        ),
        (
            "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.id = t.nothing)",
            "42703",
        ),
        (
            "SELECT * FROM e WHERE EXISTS (SELECT 1 FROM s WHERE s.id = e.nothing)",
            "42703",
        ),
    ] {
        assert_eq!(code(&mut s, sql), want, "{sql}");
    }
    // `NOT IN` and NULL.
    let sql = "SELECT count(*) FROM t WHERE id NOT IN (SELECT NULL::int)";
    assert_eq!(q(&mut s, sql), "0");
    let sql = "SELECT count(*) FROM t WHERE id IN (SELECT NULL::int UNION SELECT 4)";
    assert_eq!(q(&mut s, sql), "1");
}

#[test]
fn triggers_foreign_keys_and_generated_columns_still_work() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE p (id INT PRIMARY KEY, u INT UNIQUE, twice INT GENERATED ALWAYS AS (u * 2) STORED);
         CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES p ON DELETE CASCADE);
         CREATE TABLE log (id INT);
         CREATE TABLE s (id INT, u INT);
         INSERT INTO p (id, u) SELECT i, i FROM generate_series(1, 500) i;
         INSERT INTO c SELECT i, 1 + i % 500 FROM generate_series(1, 1000) i;
         INSERT INTO s VALUES (3, 1003), (4, 1004), (4, 1), (NULL, 5);
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS
           $$ BEGIN INSERT INTO log VALUES (OLD.id); RETURN OLD; END $$;
         CREATE TRIGGER gone AFTER DELETE ON p FOR EACH ROW EXECUTE FUNCTION note()",
    );
    let sql = "UPDATE p SET u = s.u FROM s WHERE p.id = s.id RETURNING p.id, p.u, p.twice";
    assert_eq!(q(&mut s, sql), "3|1003|2006;4|1004|2008");
    let sql = "UPDATE p SET u = 1 FROM s WHERE p.id = s.id";
    assert_eq!(code(&mut s, sql), "23505");
    run(&mut s, "DELETE FROM p USING s WHERE p.id = s.id");
    assert_eq!(q(&mut s, "SELECT id FROM log ORDER BY id"), "3;4");
    assert_eq!(q(&mut s, "SELECT count(*) FROM c"), "996");
}

/// The place in the table is only known after reading all of it.
#[test]
fn ctid_is_still_the_position() {
    let st = numbers();
    let mut s = sess(&st);
    for sql in [
        "UPDATE t SET v = 1 FROM s WHERE t.id = s.id AND s.k = 3 RETURNING t.ctid",
        "UPDATE t SET v = 1 WHERE id IN (SELECT id FROM s WHERE k = 3) RETURNING ctid",
        "SELECT ctid FROM t WHERE id IN (SELECT id FROM s WHERE k = 3)",
    ] {
        let want = q(&mut s, "SELECT ctid FROM t WHERE id + 0 = 3");
        assert_eq!(q(&mut s, sql), want, "{sql}");
    }
    run(
        &mut s,
        "CREATE TABLE r (a INT); CREATE INDEX r_a ON r (a);
         INSERT INTO r SELECT i FROM generate_series(1, 500) i",
    );
    let sql = "UPDATE r SET a = a FROM s WHERE r.ctid = (SELECT ctid FROM r WHERE a = 7)
               AND r.a = s.id AND s.k < 20 RETURNING r.a";
    assert_eq!(q(&mut s, sql), "7");
}

/// PostgreSQL does not guess either.
#[test]
fn names_that_several_tables_have_are_ambiguous() {
    let st = numbers();
    let mut s = sess(&st);
    let all = "SELECT count(*), sum(a), sum(v) FROM t";
    let before = q(&mut s, all);
    for sql in [
        "DELETE FROM t USING s WHERE t.id = s.id AND v = 5",
        "DELETE FROM t USING s WHERE t.id = s.id AND id = 5",
        "DELETE FROM t USING s WHERE t.id = s.id AND s.k < 0 AND v = 5",
        "DELETE FROM t USING (SELECT * FROM s) o WHERE t.id = o.id AND v = 5",
        "DELETE FROM t USING s, s o WHERE t.id = s.id AND k = 5",
        "DELETE FROM t USING s WHERE t.id = s.id RETURNING id + 1",
        "UPDATE t SET v = 1 FROM s WHERE t.id = s.id AND s.k + v > 5",
        "UPDATE t SET v = v + 1 FROM s WHERE t.id = s.id",
        "UPDATE t SET v = 1 FROM s WHERE t.id = s.id RETURNING k, v",
    ] {
        assert_eq!(code(&mut s, sql), "42702", "{sql}");
        assert_eq!(q(&mut s, all), before, "{sql}");
    }
    for (sql, want) in [
        (
            "UPDATE t SET v = k, a = a + 1 FROM s WHERE t.id = s.id AND k = 5 RETURNING a, k, t.v",
            "6|5|5",
        ),
        (
            "UPDATE t SET v = s.v FROM s JOIN s o USING (k) WHERE t.id = s.id AND k = 6
             RETURNING k, t.v",
            "6|6",
        ),
        (
            "UPDATE t SET v = 9 FROM s WHERE t.id = s.id AND s.k = 7
             AND EXISTS (SELECT 1 FROM s WHERE v = 3 AND id = 3) RETURNING *",
            "7|7|9|7|7|7",
        ),
        (
            "DELETE FROM t USING s WHERE t.id = s.id AND s.k = 8 RETURNING t.v, a",
            "0|8",
        ),
        ("UPDATE t SET v = v + 1 WHERE id = 9 RETURNING v", "1"),
    ] {
        assert_eq!(q(&mut s, sql), want, "{sql}");
    }
}

/// The names of columns do not tell the schema of their table.
#[test]
fn tables_with_the_same_name_are_not_mixed_up() {
    for index in ["", "CREATE INDEX ON y.r (v); CREATE INDEX ON x.r (v)"] {
        let st = store();
        let mut s = sess(&st);
        run(
            &mut s,
            &format!(
                "CREATE SCHEMA x; CREATE SCHEMA y;
                 CREATE TABLE x.r (k INT PRIMARY KEY, v INT, w INT);
                 CREATE TABLE y.r (k INT PRIMARY KEY, v INT, u INT);
                 CREATE TABLE o (id INT PRIMARY KEY);
                 INSERT INTO x.r SELECT i, i % 100, 0 FROM generate_series(1, 1000) i;
                 INSERT INTO y.r SELECT i, 1000 + i, i FROM generate_series(1, 500) i;
                 INSERT INTO o SELECT i FROM generate_series(1, 500) i;
                 {index}"
            ),
        );
        for sql in [
            "DELETE FROM x.r USING y.r WHERE x.r.k = y.r.k AND x.r.v = 5 RETURNING x.r.k",
            "DELETE FROM x.r USING y.r WHERE x.r.k = y.r.k AND x.r.v IN (5, 1000) RETURNING x.r.k",
            "UPDATE x.r SET w = u FROM y.r WHERE x.r.k = y.r.k AND x.r.v = 5 RETURNING x.r.k",
            "UPDATE x.r SET w = 1 FROM y.r JOIN o ON o.id = u WHERE x.r.k = y.r.k AND x.r.v = 5
             RETURNING x.r.k",
            "UPDATE x.r SET w = 1 FROM o, y.r WHERE o.id = u AND x.r.k = o.id AND x.r.v = 5
             RETURNING x.r.k",
            "UPDATE x.r SET w = 1 FROM (SELECT * FROM y.r) r WHERE x.r.k = u AND x.r.v = 5
             RETURNING x.r.k",
        ] {
            run(&mut s, "BEGIN");
            assert_eq!(q(&mut s, sql), "5;105;205;305;405", "{index}: {sql}");
            run(&mut s, "ROLLBACK");
        }
    }
}

/// An index of the source can have them in another order.
#[test]
fn the_first_matching_row_is_the_first_of_the_table() {
    for key in ["PRIMARY KEY", ""] {
        let st = numbers();
        let mut s = sess(&st);
        run(
            &mut s,
            &format!(
                "CREATE TABLE o (k INT {key}, id INT, g INT, h INT);
                 CREATE INDEX o_gh ON o (g, h);
                 INSERT INTO o SELECT i, i % 10, i % 100, -i FROM generate_series(1, 2000) i"
            ),
        );
        for (condition, want) in [
            ("o.g = 1", "1|1"),
            ("o.g IN (1, 12)", "1|1;2|12"),
            ("o.g = 1 AND o.h < -500", "1|501"),
        ] {
            let sql = format!(
                "UPDATE t SET v = o.k FROM o WHERE t.id = o.id AND {condition} RETURNING t.id, t.v"
            );
            assert_eq!(q(&mut s, &sql), want, "{key}: {sql}");
        }
    }
}

/// `{1.0}` equals `{1.00}`, but has another key. The same goes for a row with it.
#[test]
fn equal_rows_can_have_several_keys() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE list AS (i INT, n NUMERIC[]);
         CREATE TYPE outer_list AS (l list);
         CREATE TYPE doc AS (j JSONB);
         CREATE TABLE o (id INT PRIMARY KEY, l list, ol outer_list, d doc);
         INSERT INTO o VALUES (1, ROW(1, '{1.0}'), ROW(ROW(1, '{1.0}')::list), ROW('{\"a\": 1.0}'));
         CREATE TABLE p (id INT PRIMARY KEY, l list, ol outer_list, d doc, v INT);
         CREATE INDEX p_l ON p (l); CREATE INDEX p_ol ON p (ol); CREATE INDEX p_d ON p (d);
         INSERT INTO p (id, l) SELECT i, ROW(i, '{1.00}')::list FROM generate_series(1, 500) i;
         UPDATE p SET ol = ROW(l)::outer_list;
         UPDATE p SET d = ROW('{\"a\": 1}')::doc WHERE id = 1",
    );
    let mut wrong = Vec::new();
    for c in ["l", "ol", "d"] {
        for sql in [
            format!("SELECT id FROM p WHERE {c} = (SELECT {c} FROM o)"),
            format!("SELECT id FROM p WHERE {c} IN (SELECT {c} FROM o)"),
            format!("SELECT p.id FROM o JOIN p ON p.{c} = o.{c}"),
            format!("UPDATE p SET v = 1 WHERE {c} IN (SELECT {c} FROM o) RETURNING id"),
            format!("UPDATE p SET v = 1 FROM o WHERE p.{c} = o.{c} RETURNING p.id"),
        ] {
            if q(&mut s, &sql) != "1" {
                wrong.push(sql);
            }
        }
    }
    for (c, value) in [
        ("l", "ROW(1, '{1.0}')::list"),
        ("ol", "ROW(ROW(1, '{1.0}')::list)::outer_list"),
        ("d", "ROW('{\"a\": 1.0}')::doc"),
    ] {
        for sql in [
            format!("SELECT id FROM p WHERE {c} = {value}"),
            format!("SELECT id FROM p WHERE {c} IN ({value}, {value})"),
            format!("SELECT id FROM p WHERE {c} = {value} OR {c} = {value}"),
            format!("SELECT id FROM p WHERE {c} = ANY(ARRAY[{value}])"),
            format!("UPDATE p SET v = 1 WHERE {c} IN ({value}) RETURNING id"),
        ] {
            if q(&mut s, &sql) != "1" {
                wrong.push(sql);
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Does the statement depend on a new row of `table`?
fn reads_all(st: &KvistStore, sql: &str, table: &str) -> bool {
    let mut s = sess(st);
    run(&mut s, "CREATE TABLE IF NOT EXISTS written (id INT)");
    run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    run(&mut s, sql);
    let mut other = sess(st);
    run(
        &mut other,
        &format!("INSERT INTO {table} VALUES (7777, 7777, 1)"),
    );
    let res = code(&mut s, "INSERT INTO written VALUES (1); COMMIT");
    run(&mut other, &format!("DELETE FROM {table} WHERE id = 7777"));
    assert!(["ok", "40001"].contains(&res), "{res}: {sql}");
    res != "ok"
}

#[test]
fn views_are_only_read_early_if_nobody_can_notice() {
    let st = numbers();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SEQUENCE seq; CREATE TABLE e (id INT PRIMARY KEY);
         CREATE VIEW ids AS SELECT nextval('seq')::int AS id;
         CREATE VIEW more_ids AS SELECT * FROM ids;
         CREATE VIEW few AS SELECT id FROM s WHERE k <= 3;
         CREATE VIEW fewer AS SELECT id FROM few WHERE id < 3",
    );
    for view in ["ids", "more_ids"] {
        for sql in [
            format!("DELETE FROM e WHERE id IN (SELECT id FROM {view})"),
            format!("UPDATE e SET id = 1 WHERE id IN (SELECT id FROM {view})"),
            format!("SELECT * FROM e WHERE id IN (SELECT id FROM {view})"),
            format!(
                "SELECT * FROM e WHERE id IN (WITH w AS (SELECT * FROM {view}) SELECT id FROM w)"
            ),
            format!("SELECT * FROM e WHERE EXISTS (SELECT 1 FROM {view} o WHERE o.id = e.id)"),
            format!("DELETE FROM e WHERE EXISTS (SELECT 1 FROM {view} o WHERE o.id = e.id)"),
        ] {
            run(&mut s, &sql);
            assert_eq!(
                q(&mut s, "SELECT last_value, is_called FROM seq"),
                "1|f",
                "{sql}"
            );
        }
    }
    for view in ["few", "fewer"] {
        for sql in [
            format!("UPDATE t SET v = 1 WHERE id IN (SELECT id FROM {view})"),
            format!("SELECT * FROM t WHERE id IN (SELECT id FROM {view})"),
            format!("SELECT * FROM t WHERE EXISTS (SELECT 1 FROM {view} o WHERE o.id = t.id)"),
        ] {
            assert!(!reads_all(&st, &sql, "t"), "{sql}");
        }
    }
}

/// It can take long.
#[test]
fn subqueries_do_not_run_if_other_keys_find_the_rows() {
    let st = numbers();
    run(
        &mut sess(&st),
        "CREATE TABLE e (id INT PRIMARY KEY);
         CREATE TABLE o (id INT PRIMARY KEY, a INT, v INT);
         INSERT INTO o VALUES (1, 6000, 0), (2, 6001, 0)",
    );
    for sql in [
        "SELECT * FROM t WHERE id = 5000 AND a IN (SELECT id FROM s)",
        "UPDATE t SET v = 1 WHERE id = 5000 AND a IN (SELECT id FROM s)",
        "DELETE FROM t WHERE id = 5000 AND a IN (SELECT id FROM s)",
        "DELETE FROM t WHERE a IN (5000, 5001) AND id IN (SELECT id FROM s)",
        "UPDATE t SET v = 1 FROM o WHERE t.id = 5000 AND t.v = o.v AND t.a IN (SELECT id FROM s)",
        "UPDATE t SET v = 1 FROM o WHERE t.id = o.a AND t.a IN (SELECT id FROM s)",
        "DELETE FROM t USING e WHERE t.v = e.id AND t.a IN (SELECT id FROM s)",
        "DELETE FROM t USING o WHERE t.v = o.v AND o.id > 5 AND t.a IN (SELECT id FROM s)",
        "DELETE FROM e WHERE id IN (SELECT id FROM s)",
        "SELECT * FROM e WHERE id IN (SELECT id FROM s)",
        "SELECT * FROM e WHERE EXISTS (SELECT 1 FROM s WHERE s.id = e.id)",
        "SELECT * FROM t WHERE id = 5000 AND EXISTS (SELECT 1 FROM s WHERE s.id = t.a)",
        "DELETE FROM t WHERE id = 5000 AND EXISTS (SELECT 1 FROM s WHERE s.id = t.a)",
    ] {
        assert!(!reads_all(&st, sql, "s"), "{sql}");
    }
}

/// Reading most of the table one by one would be slower.
#[test]
fn many_keys_still_scan() {
    for sql in STATEMENTS {
        for (limit, want) in [(100, "ok"), (900, "40001")] {
            let sql = sql.replace("k <= 3", &format!("k <= {limit}"));
            let st = numbers();
            let mut s = sess(&st);
            run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
            run(&mut s, &sql);
            // Only a scan can have seen that this row was not there.
            run(&mut sess(&st), "INSERT INTO t VALUES (7777, 7777, 1)");
            let got = code(&mut s, "INSERT INTO s VALUES (9000, 1, 1); COMMIT");
            assert_eq!(got, want, "{sql}");
        }
    }
}

/// `jobs` with 1,000 rows for each of four states and 20 more for another one, and `picks` with the
/// ids of jobs. `n` has ties.
fn jobs() -> KvistStore {
    let st = store();
    run(
        &mut sess(&st),
        "CREATE TABLE jobs (id INT PRIMARY KEY, state INT, n INT);
         INSERT INTO jobs SELECT i, i % 4, i % 3 FROM generate_series(1, 4000) i;
         INSERT INTO jobs SELECT i, 9, i % 3 FROM generate_series(4001, 4020) i;
         CREATE INDEX ON jobs (state);
         CREATE TABLE picks (k INT PRIMARY KEY, job INT, v INT);
         INSERT INTO picks SELECT i, i, 0 FROM generate_series(1, 4020) i",
    );
    st
}

/// Does `sql` depend on a new row of `jobs` with that `state`, so did it read them all?
fn reads_state(st: &KvistStore, sql: &str, state: u32) -> bool {
    let mut s = sess(st);
    run(&mut s, "CREATE TABLE IF NOT EXISTS written (id INT)");
    run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    run(&mut s, sql);
    let mut other = sess(st);
    run(
        &mut other,
        &format!("INSERT INTO jobs VALUES (7777, {state}, 1)"),
    );
    let res = code(&mut s, "INSERT INTO written VALUES (1); COMMIT");
    run(&mut other, "DELETE FROM jobs WHERE id = 7777");
    assert!(["ok", "40001"].contains(&res), "{res}: {sql}");
    res != "ok"
}

/// An index on another column finds the rows as well, but far more of them.
#[test]
fn the_shorter_of_a_list_and_an_index_is_used() {
    let st = jobs();
    for subquery in [
        "id IN (SELECT job FROM picks WHERE LIMITS)",
        "id = ANY (SELECT job FROM picks WHERE LIMITS)",
        "EXISTS (SELECT 1 FROM picks p WHERE p.job = jobs.id AND LIMITS)",
    ] {
        for (state, limits, reads_index) in [
            ("state = 1", "k <= 9", false),
            ("state IN (1, 2)", "k <= 9", false),
            ("state < 2", "k <= 9", false),
            // The list has about as many rows.
            ("state = 1", "k <= 900", true),
            // The index finds only a few.
            ("state = 9", "k <= 9", true),
        ] {
            let wc = format!("{state} AND {}", subquery.replace("LIMITS", limits));
            let new_state = if state == "state = 9" { 9 } else { 1 };
            for sql in [
                format!("SELECT * FROM jobs WHERE {wc}"),
                format!("SELECT * FROM jobs WHERE {wc} ORDER BY n, id LIMIT 5"),
                format!("UPDATE jobs SET n = 5 WHERE {wc}"),
                format!("DELETE FROM jobs WHERE {wc}"),
            ] {
                assert_eq!(reads_state(&st, &sql, new_state), reads_index, "{sql}");
            }
        }
    }
}

/// The index finds rows, but the other conditions leave none of them.
#[test]
fn a_subquery_that_costs_more_than_the_index_waits_for_a_row() {
    let st = jobs();
    let reads_picks = |sql: &str| {
        let mut s = sess(&st);
        run(&mut s, "CREATE TABLE IF NOT EXISTS written (id INT)");
        run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        run(&mut s, sql);
        let change = "UPDATE picks SET v = v + 1 WHERE k = 4000";
        run(&mut sess(&st), change);
        code(&mut s, "INSERT INTO written VALUES (1); COMMIT") != "ok"
    };
    for subquery in [
        "id IN (SELECT job FROM picks)",
        "EXISTS (SELECT 1 FROM picks p WHERE p.job = jobs.id AND v = 0)",
    ] {
        let sql = |n: u32| format!("SELECT * FROM jobs WHERE state = 1 AND n = {n} AND {subquery}");
        assert!(!reads_picks(&sql(7)), "{}", sql(7));
        assert!(reads_picks(&sql(1)), "{}", sql(1));
    }
}

/// Whichever way finds the rows of a page, rows that tie have the same order on all pages.
#[test]
fn pages_of_a_list_and_an_index_fit_together() {
    let st = jobs();
    let mut s = sess(&st);
    let ids = |s: &mut Session, sql: &str| outcome(s, sql).unwrap();
    for state in ["state = 1", "state < 3", "state IN (0, 2)", "state >= 0"] {
        for limits in ["k <= 9", "k <= 200", "k > 3900", "k > 0"] {
            for subquery in [
                format!("id IN (SELECT job FROM picks WHERE {limits})"),
                format!("EXISTS (SELECT 1 FROM picks p WHERE p.job = jobs.id AND {limits})"),
            ] {
                for order in ["n", "n DESC", "n, id DESC"] {
                    let sql = |state: &str, page: &str| {
                        format!(
                            "SELECT id, n FROM jobs WHERE {state} AND {subquery} ORDER BY {order} {page}"
                        )
                    };
                    let all = ids(&mut s, &sql(state, ""));
                    let slow = ids(&mut s, &sql(&format!("COALESCE({state}, false)"), ""));
                    let sorted = |rows: &str| {
                        let mut rows: Vec<String> = rows.lines().map(Into::into).collect();
                        rows.sort();
                        rows
                    };
                    assert_eq!(sorted(&all), sorted(&slow), "{}", sql(state, ""));
                    let pages: String = (0..4)
                        .map(|i| ids(&mut s, &sql(state, &format!("LIMIT 7 OFFSET {}", i * 7))))
                        .collect();
                    let first = ids(&mut s, &sql(state, "LIMIT 28"));
                    assert_eq!(pages, first, "{}", sql(state, "LIMIT 7"));
                }
            }
        }
    }
}

/// The index that finds the rows also has them in the order of the page. The keys do not.
#[test]
fn keys_keep_the_order_that_an_index_gives() {
    let st = jobs();
    let mut s = sess(&st);
    // Not in the order of the ids, and each value about ten times for a state.
    run(
        &mut s,
        "ALTER TABLE jobs ADD COLUMN at INT; UPDATE jobs SET at = id * 7919 % 101;
         CREATE INDEX ON jobs (state, at)",
    );
    for limits in ["k <= 9", "k <= 200", "k > 3700", "k % 5 = 0", "k > 0"] {
        for subquery in [
            format!("EXISTS (SELECT 1 FROM picks p WHERE p.job = jobs.id AND {limits})"),
            format!("id IN (SELECT job FROM picks WHERE {limits})"),
        ] {
            for order in ["at DESC", "at", "at DESC, id", "at, id DESC"] {
                let sql = |state: &str, page: &str| {
                    format!(
                        "SELECT id, at FROM jobs WHERE {state} AND {subquery} ORDER BY {order} {page}"
                    )
                };
                let all = outcome(&mut s, &sql("state = 1", "")).unwrap();
                // Without the index. Rows that tie are in the order of the table.
                let slow = outcome(&mut s, &sql("state + 0 = 1", "")).unwrap();
                assert_eq!(all, slow, "{}", sql("state = 1", ""));
                for (limit, offset) in [(20, 0), (20, 20), (7, 3)] {
                    let page = format!("LIMIT {limit} OFFSET {offset}");
                    let got = outcome(&mut s, &sql("state = 1", &page)).unwrap();
                    let want: String = (all.lines().skip(offset).take(limit))
                        .map(|r| format!("{r}\n"))
                        .collect();
                    assert_eq!(got, want, "{}", sql("state = 1", &page));
                }
            }
        }
    }
    let page = "SELECT id FROM jobs WHERE state = 1 AND EXISTS (SELECT 1 FROM picks p
                WHERE p.job = jobs.id AND k <= 9) ORDER BY at DESC LIMIT 20";
    drop(s);
    run(&mut sess(&st), "ALTER TABLE jobs DROP COLUMN n");
    assert!(!reads_state(&st, page, 1), "the keys are not used");
}

/// With several key columns, only the pairs that the other table has are looked up, not every first
/// value with every second one.
#[test]
fn several_columns_are_looked_up_together() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE p (a INT, b INT, v INT, PRIMARY KEY (a, b));
         INSERT INTO p SELECT i / 200, i % 200, i FROM generate_series(0, 19999) i;
         CREATE TABLE e (id INT PRIMARY KEY, a INT, b INT, v INT);
         CREATE INDEX e_b_a_v ON e (b, a, v);
         INSERT INTO e SELECT i, i / 200, i % 200, i FROM generate_series(0, 19999) i;
         CREATE TABLE s (a INT, b INT);
         INSERT INTO s SELECT i, i * 7 % 200 FROM generate_series(1, 50) i;
         INSERT INTO s VALUES (NULL, 3), (4, NULL), (3, 21), (999, 1)",
    );
    for table in ["p", "e"] {
        for sql in [
            "UPDATE t SET v = -1 FROM s WHERE t.a = s.a AND t.b = s.b RETURNING t.v",
            "DELETE FROM t USING s WHERE s.b = t.b AND s.a = t.a RETURNING t.v",
            "UPDATE t SET v = -1 WHERE (b, a) IN (SELECT b, a FROM s) RETURNING t.v",
            "SELECT v FROM t WHERE (a, b) IN (SELECT a, b FROM s)",
            "SELECT v FROM t WHERE EXISTS (SELECT 1 FROM s WHERE s.b = t.b AND s.a = t.a)",
        ] {
            let sql = (sql.replace("UPDATE t", &format!("UPDATE {table} t")))
                .replace("FROM t", &format!("FROM {table} t"));
            run(&mut s, "BEGIN; SET LOCAL kvist.track_reads = on");
            assert_eq!(q(&mut s, &sql).split(';').count(), 50, "{sql}");
            let reads = reads(&mut s);
            // Reading all of the table would be one.
            assert!((50..400).contains(&reads), "{sql}: {reads}");
            run(&mut s, "ROLLBACK");
        }
    }
}

/// No row has these keys, so none is left that would report it.
#[test]
fn a_subquery_with_the_wrong_number_of_columns_is_an_error() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b));
         INSERT INTO p SELECT i / 100, i % 100 FROM generate_series(0, 9999) i;
         CREATE TABLE s (a INT, b INT); INSERT INTO s VALUES (500, 500)",
    );
    for condition in [
        "a IN (SELECT a, b FROM s)",
        "(a, b) IN (SELECT a FROM s)",
        "(a, b) IN (SELECT a, b, b FROM s)",
    ] {
        for sql in ["SELECT * FROM p", "DELETE FROM p"] {
            let sql = format!("{sql} WHERE {condition}");
            assert_eq!(code(&mut s, &sql), "42601", "{sql}");
        }
    }
}

/// Many rows can have the same first value, like that of a tenant. Only those that are equal in all
/// columns are tried.
#[test]
fn rows_are_matched_by_all_equal_columns() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (tenant INT, id INT, v INT);
         INSERT INTO t SELECT i % 2, i / 2, 0 FROM generate_series(0, 1999) i;
         CREATE TABLE s (tenant INT, id INT, v INT);
         INSERT INTO s SELECT * FROM t; UPDATE s SET v = id;
         INSERT INTO s VALUES (NULL, 1, 7), (1, NULL, 7), (1, 5000, 7);
         CREATE SEQUENCE tried",
    );
    let equal = "nextval('tried') > 0 AND t.tenant = s.tenant AND t.id = s.id";
    for sql in [
        format!("UPDATE t SET v = s.v FROM s WHERE {equal}"),
        format!("DELETE FROM t USING s WHERE {equal}"),
        "DELETE FROM t USING (SELECT tenant, ctid AS c FROM t) s
         WHERE nextval('tried') > 0 AND s.tenant = t.tenant AND t.ctid = s.c"
            .into(),
    ] {
        run(&mut s, "BEGIN; SELECT setval('tried', 1, false)");
        assert_eq!(s.execute_sql(&sql).unwrap()[0].rows_affected, 2000, "{sql}");
        assert_eq!(q(&mut s, "SELECT nextval('tried')"), "2001", "{sql}");
        if sql.starts_with("UPDATE") {
            assert_eq!(q(&mut s, "SELECT count(*) FROM t WHERE v = id"), "2000");
        }
        run(&mut s, "ROLLBACK");
    }
}

/// The rest of `WHERE` decides which of the equal rows is the first. Types may differ.
#[test]
fn the_first_row_that_is_equal_in_all_columns_wins() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT, a INT, n NUMERIC, f FLOAT8, x TEXT, e VECTOR(2), v INT);
         INSERT INTO t VALUES (1, 1, 1.50, 1.5, 'a', '[1,2]', 0), (2, 1, 2, 2, 'b', '[1,3]', 0),
                              (3, 1, 0, '-0', 'c', '[0,0]', 0), (4, 1, NULL, NULL, NULL, NULL, 0);
         CREATE TABLE s (k INT, a INT, n NUMERIC, f FLOAT8, x TEXT, e TEXT);
         INSERT INTO s VALUES (1, 2, 1.5, 1.5, 'a', '[1,2]'), (2, 1, 1.5, 1.5, 'a', '[1.0, 2]'),
                              (3, 1, 1.500, 1.5, 'a', '[1,2]'), (4, 1, 2.0, 2, 'b', '[1,3]'),
                              (5, 1, 0.0, 0, 'c', '[0,0]'), (6, 1, NULL, NULL, NULL, NULL)",
    );
    for columns in [
        "t.n = s.n",
        "t.f = s.f",
        "t.f = s.n",
        "t.n = s.f",
        "t.x = s.x",
        "t.e = s.e::vector",
        "t.n = s.n AND t.f = s.n AND t.x = s.x",
    ] {
        for (more, want) in [("", "1|2;2|4;3|5"), (" AND s.k <> 2", "1|3;2|4;3|5")] {
            for equal in [
                format!("t.a = s.a AND {columns}"),
                format!("{columns} AND t.a = s.a"),
            ] {
                let sql =
                    format!("UPDATE t SET v = s.k FROM s WHERE {equal}{more} RETURNING t.id, t.v");
                run(&mut s, "BEGIN");
                assert_eq!(q(&mut s, &sql), want, "{sql}");
                run(&mut s, "ROLLBACK");
            }
        }
    }
}
