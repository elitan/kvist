//! Aggregates over a part of one table read that part, and find what a full scan finds.

mod common;

use common::{q, rows, run, sess, store};
use kvist_sql::Session;
use kvist_store::KvistStore;

/// The same rows in `x`, which has keys, and in `y`, which can only be scanned.
fn tables(st: &KvistStore, key: &str, rows: u64) -> Session {
    let mut s = sess(st);
    let columns = format!(
        "id {key}, a INT NOT NULL, b INT, f FLOAT8 NOT NULL, d DATE NOT NULL, t TEXT NOT NULL, j JSONB"
    );
    run(
        &mut s,
        &format!(
            "CREATE TABLE x ({columns}, PRIMARY KEY (id));
             CREATE TABLE y ({columns});
             INSERT INTO y SELECT i, i % 2500, CASE WHEN i % 7 > 0 THEN i % 3 END, i / 2.0,
                 DATE '2020-01-01' + i * 7 % 5000, 't' || i % 400,
                 jsonb_build_object('n', i % 9) FROM generate_series(1, {rows}) i;
             INSERT INTO x SELECT * FROM y;
             CREATE INDEX x_a ON x (a);
             CREATE INDEX x_b ON x (b);
             CREATE INDEX x_f ON x (f);
             CREATE INDEX x_d ON x (d);
             CREATE INDEX x_t ON x (lower(t));
             CREATE INDEX x_j ON x (j)"
        ),
    );
    s
}

/// The pages of tables and indexes that a query visits.
fn pages(st: &KvistStore, s: &mut Session, sql: &str) -> u64 {
    let visited = || st.stats().cache_hits + st.stats().cache_misses;
    let before = visited();
    run(s, sql);
    visited() - before
}

#[test]
fn few_rows_take_few_pages() {
    let st = store();
    let mut s = tables(&st, "INT", 20_000);
    let all = pages(&st, &mut s, "SELECT count(*) FROM x");
    assert!(all > 300, "{all} pages");
    // How the rows are found, and the largest part of the table that this may read.
    for (sql, plan, part) in [
        (
            "SELECT count(*) FROM x WHERE id = 77",
            "IndexOnlyCount on x using PRIMARY KEY",
            0.1,
        ),
        ("SELECT sum(f) FROM public.x WHERE id = 77", "PkLookup", 0.1),
        (
            "SELECT count(DISTINCT b), min(id), max(t) FROM x AS o WHERE o.a = 5",
            "IndexScan on x using x_a",
            0.2,
        ),
        (
            "SELECT b, count(*) FROM x WHERE a = 5 GROUP BY b ORDER BY b",
            "IndexScan on x using x_a",
            0.2,
        ),
        (
            "SELECT b, count(*) FROM x WHERE a = 5 GROUP BY b HAVING count(*) > 1",
            "IndexScan on x using x_a",
            0.2,
        ),
        // The other condition has an index that finds too many rows.
        (
            "SELECT count(*) FROM x WHERE b = 1 AND id = 6",
            "PkLookup",
            0.1,
        ),
        (
            "SELECT count(*) FROM x WHERE b = 1 AND id BETWEEN 100 AND 200",
            "IndexRangeScan on x using PRIMARY KEY",
            0.1,
        ),
        (
            "SELECT count(*) FROM x WHERE id > 100 AND a = 7",
            "IndexScan on x using x_a",
            0.2,
        ),
        (
            "SELECT count(*) FROM x WHERE lower(t) = 't7'",
            "IndexScan on x using x_t",
            0.5,
        ),
        (
            "SELECT count(*) FROM x WHERE a IN (3, 4)",
            "IndexOnlyCount on x using x_a",
            0.3,
        ),
        (
            "SELECT sum(f) FROM x WHERE f BETWEEN 50 AND 60",
            "IndexRangeScan on x using x_f",
            0.3,
        ),
        (
            "SELECT count(*) FROM x WHERE d >= '2020-01-05' AND d < '2020-01-07'",
            "IndexOnlyCount on x using x_d",
            0.2,
        ),
        // Nothing equals NULL.
        (
            "SELECT count(*) FROM x WHERE b = NULL",
            "IndexOnlyCount on x using x_b",
            0.1,
        ),
        (
            "SELECT count(*) FROM x WHERE id > 5 AND id < 2",
            "PRIMARY KEY",
            0.1,
        ),
        // A part of the table.
        (
            "SELECT count(*) FROM x WHERE id <= 5000",
            "IndexOnlyCount on x using PRIMARY KEY",
            0.3,
        ),
        (
            "SELECT b, sum(f) FROM x WHERE id > 15000 GROUP BY b",
            "IndexRangeScan on x using PRIMARY KEY",
            0.3,
        ),
        // Counting index entries alone beats a full scan even for a large fraction of the table.
        (
            "SELECT count(*) FROM x WHERE b = 1",
            "IndexOnlyCount on x using x_b",
            0.3,
        ),
        // Reading each row by its key would take longer.
        ("SELECT sum(f) FROM x WHERE b = 1", "SeqScan", 1.2),
        ("SELECT count(*) FROM x WHERE f > 50", "SeqScan", 1.2),
        ("SELECT count(*) FROM x WHERE id > 0", "PRIMARY KEY", 1.2),
        // An equal value can have another key.
        (
            "SELECT count(*) FROM x WHERE j = '{\"n\": 3}'",
            "SeqScan",
            1.2,
        ),
        ("SELECT count(*) FROM x", "SeqScan", 1.2),
    ] {
        let explained = rows(&mut s, &format!("EXPLAIN {sql}"));
        assert!(explained.contains(plan), "{sql}\n{explained}");
        let read = pages(&st, &mut s, sql) as f64 / all as f64;
        assert!(read <= part, "{sql}: {read} of the table");
        let [got, want] = [sql.to_string(), sql.replace(" x", " y").replace(".x", ".y")]
            .map(|sql| rows(&mut s, &sql));
        assert_eq!(got, want, "{sql}");
    }
}

#[test]
fn prepared_statements_find_rows_by_their_parameters() {
    let st = store();
    let mut s = tables(&st, "INT", 20_000);
    let all = pages(&st, &mut s, "SELECT count(*) FROM x");
    for (condition, params) in [
        ("id = $1", &["77", "0"][..]),
        ("a = $1", &["5", "9999"]),
        ("a = $1::int8 AND id > 40", &["5", "9999"]),
        ("id BETWEEN $1 AND $1 + 50", &["7", "19990"]),
        ("d = $1", &["'2020-01-05'", "NULL"]),
    ] {
        let query =
            |t: &str| format!("SELECT count(*), sum(id), max(t) FROM {t} WHERE {condition}");
        let [x, y] = ["x", "y"].map(|t| kvist_sql::parse_one(&query(t)).unwrap());
        for param in params {
            let param = s.execute_sql(&format!("SELECT {param}")).unwrap()[0].rows[0].clone();
            let before = st.stats();
            let got = s.execute_stmt(&x, &param).unwrap().rows;
            let after = st.stats();
            let read =
                after.cache_hits + after.cache_misses - before.cache_hits - before.cache_misses;
            assert!(read * 5 < all, "{condition}: {read} pages of {all}");
            assert_eq!(got, s.execute_stmt(&y, &param).unwrap().rows, "{condition}");
        }
    }
}

/// In the random test.
const ROWS: u64 = 5_000;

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

fn condition(rng: &mut Rng) -> String {
    // From one row to all of them.
    let width = [1, 5, 100, 2_000, ROWS / 4, ROWS][rng.below(6) as usize];
    let from = rng.below(ROWS);
    let to = from + width;
    let op = rng.pick(&["<", "<=", ">", ">=", "="]);
    match rng.below(14) {
        0 => format!("id = {from}"),
        1 => format!("id BETWEEN {from} AND {to}"),
        2 => format!("id > {from}.5 AND id < {to}::float8"),
        3 => format!("{from} <= id AND id < {to} AND id <> {}", from + 1),
        4 => format!("a {op} {}", from % 2600),
        5 => format!("b {op} {}", from % 4),
        6 => format!("f BETWEEN {from} AND {to} / 2.0"),
        7 => format!("d {op} DATE '2020-01-01' + {}", from % 5100),
        8 => format!("lower(t) = 't{}'", from % 420),
        9 => format!("a IN ({}, {}, NULL)", from % 2600, to % 2500),
        10 => format!("j = '{{\"n\": {}}}'", from % 10),
        11 => format!("f > {from} OR id = {width}"),
        12 => format!("id > {to} AND id < {from}"),
        _ => format!("id > {from} AND 100 / (id - {from}) >= 0"),
    }
}

/// Compares aggregates of `x` with those of `y`.
fn compare(s: &mut Session, rng: &mut Rng, times: usize, state: &str) {
    for _ in 0..times {
        let mut wanted = condition(rng);
        if rng.below(3) == 0 {
            wanted = format!("({wanted}) AND {}", condition(rng));
        }
        let select = rng.pick(&[
            "count(*), sum(f), min(t), max(d), avg(a)",
            "count(DISTINCT b), string_agg(t, ',')",
            "b, count(*), array_agg(id)",
            "a % 40, sum(f), min(id)",
            "a, count(b)",
        ]);
        let groups = match select.split_once(", ") {
            Some((group @ ("b" | "a % 40" | "a"), _)) => format!("GROUP BY {group}"),
            _ => String::new(),
        };
        // Outside a transaction, the rows always come in the order of the table. Groups can come in
        // any order.
        let ordered = select
            .split_once(", array_agg")
            .or(select.split_once(", string_agg"));
        let select = match ordered.filter(|_| state != "alone") {
            Some((others, _)) => others,
            None => select,
        };
        let [got, want] = ["x", "y"].map(|t| {
            let sql = format!("SELECT {select} FROM {t} WHERE {wanted} {groups}");
            let res = s
                .execute_sql(&sql)
                .unwrap_or_else(|e| panic!("{state}: {sql}: {e}"));
            let mut rows: Vec<String> = res[0].rows.iter().map(|r| format!("{r:?}")).collect();
            rows.sort();
            (sql, rows)
        });
        assert!(
            got.1 == want.1,
            "{state}: {}\n{:?}\n{:?}",
            got.0,
            got.1,
            want.1
        );
    }
}

#[test]
fn parts_of_a_table_have_the_same_aggregates_as_in_a_scan() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    for key in ["INT", "NUMERIC", "FLOAT8"] {
        let st = store();
        let mut s = tables(&st, key, ROWS);
        compare(&mut s, &mut rng, 60, "alone");
        let then = s.active_commit_id().unwrap().0;
        for level in ["READ COMMITTED", "SERIALIZABLE"] {
            run(&mut s, &format!("BEGIN ISOLATION LEVEL {level}"));
            for t in ["x", "y"] {
                run(
                    &mut s,
                    &format!(
                        "DELETE FROM {t} WHERE id % 11 = 3;
                         UPDATE {t} SET a = 5, b = 1 WHERE id % 101 = 0;
                         INSERT INTO {t} SELECT -i, 5, 1, 1, '2020-01-02', 't7', '{{\"n\": 3}}'
                             FROM generate_series(0, 300) i"
                    ),
                );
            }
            compare(&mut s, &mut rng, 15, level);
            run(&mut s, "ROLLBACK");
        }
        for t in ["x", "y"] {
            run(&mut s, &format!("DELETE FROM {t} WHERE id % 3 = 1"));
        }
        compare(&mut s, &mut rng, 15, "after a commit");
        run(&mut s, &format!("SET kvist.as_of_commit = '{then}'"));
        assert_eq!(q(&mut s, "SELECT count(*) FROM x"), ROWS.to_string());
        compare(&mut s, &mut rng, 15, "at an older commit");
    }
}

/// Like [`tables`], with more indexes, NULLs at both ends, and large groups of equal values.
fn tables_with_ends(st: &KvistStore, rows: u64) -> Session {
    let mut s = tables(st, "INT", rows);
    run(
        &mut s,
        "CREATE INDEX x_ad ON x (a, d); CREATE INDEX x_bf ON x (b, f); CREATE INDEX x_text ON x (t);
         INSERT INTO x VALUES (-1, 5, NULL, 'NaN', '1999-01-01', 'zz', NULL);
         INSERT INTO y VALUES (-1, 5, NULL, 'NaN', '1999-01-01', 'zz', NULL)",
    );
    s
}

#[test]
fn the_lowest_and_highest_values_are_at_the_ends_of_an_index() {
    let st = store();
    let mut s = tables_with_ends(&st, 20_000);
    for (sql, plan) in [
        (
            "SELECT max(id) FROM x",
            "PRIMARY KEY (LIMIT pushdown=1, backward)",
        ),
        ("SELECT min(id), max(id), min(b) FROM x", "x using x_b"),
        ("SELECT COALESCE(max(id), 0) + 1 FROM x", "PRIMARY KEY"),
        ("SELECT max(b), min(b) FROM x", "x using x_b"),
        ("SELECT max(f), min(f) FROM x", "x using x_f"),
        ("SELECT max(DISTINCT d) FROM x AS o", "x using x_d"),
        ("SELECT max(t) FROM x", "x using x_text"),
        ("SELECT max(d) FROM x WHERE a = 5", "x using x_ad"),
        (
            "SELECT min(d) FROM x WHERE a = 5 AND d > '2001-01-01'",
            "x using x_ad",
        ),
        ("SELECT max(id) FROM x WHERE a = 5", "x using x_a"),
        ("SELECT max(id) FROM x WHERE id < 700.5", "PRIMARY KEY"),
        ("SELECT max(f) FROM x WHERE b = 2", "x using x_bf"),
        ("SELECT max(d) FROM x WHERE a = 99999", "x using x_ad"),
        ("SELECT max(b) FROM x WHERE b > 77", "x using x_b"),
        ("SELECT min(a) FROM x WHERE a > 5 AND a > 70", "x using x_a"),
    ] {
        let want = rows(&mut s, &sql.replace(" x", " y"));
        for start in ["BEGIN", "BEGIN ISOLATION LEVEL SERIALIZABLE", "SELECT 1"] {
            run(&mut s, start);
            let explained = rows(&mut s, &format!("EXPLAIN {sql}"));
            assert!(explained.contains(plan), "{sql}\n{explained}");
            assert_eq!(rows(&mut s, sql), want, "{sql}");
            let read = pages(&st, &mut s, sql);
            assert!(read < 45, "{sql}: {read} pages after {start}");
            run(&mut s, "COMMIT");
        }
    }
    // Finding the few rows is better than looking through many for the first one.
    for (sql, plan) in [
        ("SELECT max(d) FROM x WHERE id = 7 AND b = 1", "PkLookup"),
        (
            "SELECT max(f) FROM x WHERE a = 5",
            "IndexScan on x using x_a",
        ),
        ("SELECT max(id), count(*) FROM x", "SeqScan"),
        ("SELECT max(id) FROM x GROUP BY b", "SeqScan"),
        ("SELECT max(id + 1) FROM x", "SeqScan"),
        ("SELECT max(id) FROM x WHERE random() < 2", "SeqScan"),
        ("SELECT max(f) FROM x WHERE b IS NULL AND b = 1", "x using"),
    ] {
        let explained = rows(&mut s, &format!("EXPLAIN {sql}"));
        assert!(explained.contains(plan), "{sql}\n{explained}");
        let mut got: Vec<String> = rows(&mut s, sql).lines().map(String::from).collect();
        let mut want: Vec<String> = (rows(&mut s, &sql.replace(" x", " y")).lines())
            .map(String::from)
            .collect();
        got.sort();
        want.sort();
        assert_eq!(got, want, "{sql}");
    }
    // One row is read, whether by its key or by an index that also has the key.
    for start in ["BEGIN", "SELECT 1"] {
        run(&mut s, start);
        let read = pages(&st, &mut s, "SELECT max(d) FROM x WHERE id = 7 AND b = 1");
        assert!(read < 40, "{read} pages after {start}");
        run(&mut s, "COMMIT");
    }
    // Nothing matches, and nothing is there.
    run(&mut s, "CREATE TABLE nobody (id INT PRIMARY KEY)");
    assert_eq!(rows(&mut s, "SELECT max(id), min(id) FROM nobody"), "~|~");
    // A label comes where its type has it, not by its name.
    run(
        &mut s,
        "CREATE TYPE size AS ENUM ('small', 'medium', 'large');
         CREATE TABLE shirts (id INT PRIMARY KEY, size size); CREATE INDEX ON shirts (size);
         INSERT INTO shirts VALUES (1, 'large'), (2, 'small'), (3, 'medium')",
    );
    assert_eq!(
        rows(&mut s, "SELECT max(size), min(size) FROM shirts"),
        "large|small"
    );
}

#[test]
fn random_ends_are_those_of_a_scan() {
    let mut rng = Rng(0xD1CE);
    let compare = |s: &mut Session, rng: &mut Rng, times: usize, state: &str| {
        for _ in 0..times {
            let column = |rng: &mut Rng| rng.pick(&["id", "a", "b", "f", "d", "t"]);
            let (one, other) = (column(rng), column(rng));
            let select = match rng.below(3) {
                0 => format!("min({one})"),
                1 => format!("max({one})"),
                _ => format!("max({one}), min({other})"),
            };
            let mut filter = match rng.below(4) {
                0 => String::new(),
                1 => format!("WHERE a = {}", rng.below(2600)),
                _ => format!("WHERE {}", condition(rng)),
            };
            if !filter.is_empty() && rng.below(2) == 0 {
                filter = format!("{filter} AND {}", condition(rng));
            }
            let [x, y] = ["x", "y"].map(|t| format!("SELECT {select} FROM {t} {filter}"));
            assert_eq!(rows(s, &x), rows(s, &y), "{state}: {x}");
        }
    };
    let st = store();
    let mut s = tables_with_ends(&st, ROWS);
    compare(&mut s, &mut rng, 150, "alone");
    let then = s.active_commit_id().unwrap().0;
    for level in ["READ COMMITTED", "SERIALIZABLE"] {
        run(&mut s, &format!("BEGIN ISOLATION LEVEL {level}"));
        for t in ["x", "y"] {
            run(
                &mut s,
                &format!(
                    "DELETE FROM {t} WHERE id > {ROWS} - 40 OR id < 30 OR d > '2033-01-01';
                     UPDATE {t} SET a = 9999, b = NULL, f = -7 WHERE id % 101 = 0;
                     SAVEPOINT a; DELETE FROM {t} WHERE a > 2000; ROLLBACK TO a;
                     INSERT INTO {t} SELECT 100000 + i, 5, 7, 1e9, '2050-01-02', '', NULL
                         FROM generate_series(0, 30) i"
                ),
            );
        }
        compare(&mut s, &mut rng, 60, level);
        run(&mut s, "ROLLBACK");
    }
    for t in ["x", "y"] {
        run(
            &mut s,
            &format!("DELETE FROM {t} WHERE id % 3 = 1 OR id > 4000"),
        );
    }
    compare(&mut s, &mut rng, 60, "after a commit");
    run(&mut s, &format!("SET kvist.as_of_commit = '{then}'"));
    compare(&mut s, &mut rng, 60, "at an older commit");
}

/// Two transactions that each take the next number must not both commit.
#[test]
fn a_new_highest_value_is_a_conflict() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, org INT NOT NULL, n INT); CREATE INDEX ON t (org, n);
         INSERT INTO t SELECT i, i % 3, i FROM generate_series(1, 300) i;
         CREATE TABLE log (id INT)",
    );
    for (sql, row, conflict) in [
        ("SELECT max(id) FROM t", "(999, 1, 1)", true),
        ("SELECT max(id) FROM t", "(-5, 1, 1)", false),
        ("SELECT min(id) FROM t", "(-5, 1, 1)", true),
        ("SELECT max(n) FROM t WHERE org = 2", "(999, 2, 999)", true),
        ("SELECT max(n) FROM t WHERE org = 2", "(999, 1, 999)", false),
        ("SELECT max(n) FROM t WHERE org = 77", "(999, 77, 1)", true),
        (
            "SELECT min(n) FROM t WHERE org = 2 AND n > 400",
            "(999, 2, 500)",
            true,
        ),
    ] {
        let mut other = sess(&st);
        run(
            &mut s,
            &format!("BEGIN ISOLATION LEVEL SERIALIZABLE; {sql}"),
        );
        run(&mut s, "INSERT INTO log VALUES (1)");
        run(&mut other, &format!("INSERT INTO t VALUES {row}"));
        let want = if conflict { "40001" } else { "ok" };
        assert_eq!(common::code(&mut s, "COMMIT"), want, "{sql} and {row}");
        run(&mut other, "DELETE FROM t WHERE id = 999 OR id < 0");
    }
}
