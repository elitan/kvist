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
        ("SELECT count(*) FROM x WHERE id = 77", "PkLookup", 0.1),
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
            "KeyLookup on x using x_a",
            0.3,
        ),
        (
            "SELECT sum(f) FROM x WHERE f BETWEEN 50 AND 60",
            "IndexRangeScan on x using x_f",
            0.3,
        ),
        (
            "SELECT count(*) FROM x WHERE d >= '2020-01-05' AND d < '2020-01-07'",
            "IndexRangeScan on x using x_d",
            0.2,
        ),
        // Nothing equals NULL.
        ("SELECT count(*) FROM x WHERE b = NULL", "IndexScan", 0.1),
        (
            "SELECT count(*) FROM x WHERE id > 5 AND id < 2",
            "PRIMARY KEY",
            0.1,
        ),
        // A part of the table.
        (
            "SELECT count(*) FROM x WHERE id <= 5000",
            "IndexRangeScan on x using PRIMARY KEY",
            0.3,
        ),
        (
            "SELECT b, sum(f) FROM x WHERE id > 15000 GROUP BY b",
            "IndexRangeScan on x using PRIMARY KEY",
            0.3,
        ),
        // Reading each row by its key would take longer.
        ("SELECT count(*) FROM x WHERE b = 1", "SeqScan", 1.2),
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
