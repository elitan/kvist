//! `a = 1 AND b > 2` through one range of an index or of the primary key must find what a scan
//! finds, and must not read more than that.

mod common;

use std::time::Duration;

use common::{code, q, run, sess, store};
use kvist_sql::{Session, Value};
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

/// Copies of the same table: with a simple primary key, with a composite one, and without any key.
const TABLES: [&str; 3] = ["x", "z", "y"];
const COLUMNS: [&str; 9] = ["id", "g", "s", "a", "n", "f", "t", "ts", "d"];

/// Rows for the numbers that `source` has as `i`.
fn insert(s: &mut Session, source: &str) {
    for t in TABLES {
        run(
            s,
            &format!(
                "INSERT INTO {t} SELECT i, i % 6, CASE WHEN i % 10 < 8 THEN 'common' ELSE 's' || i % 7 END,
                 CASE WHEN i % 11 > 0 THEN i % 200 END,
                 CASE WHEN i % 13 > 0 THEN (i % 300) / 4.0 END,
                 CASE i % 17 WHEN 0 THEN NULL WHEN 1 THEN 'NaN' WHEN 2 THEN '-0' WHEN 3 THEN '-Infinity'
                     ELSE (i % 100 - 50) / 2.0 END,
                 CASE WHEN i % 19 > 0 THEN substr('abcdefghijklmnopqrstuvwxyz', 1 + i % 26, 1) || i % 50 END,
                 CASE WHEN i % 23 > 0 THEN TIMESTAMPTZ '2024-01-01 00:00:00+00' + i * INTERVAL '1 minute' END,
                 DATE '2024-01-01' + i % 90
                 FROM {source}"
            ),
        );
    }
}

fn tables(st: &KvistStore, rows: u64) -> Session {
    let mut s = sess(st);
    let columns =
        "id INT NOT NULL, g INT NOT NULL, s TEXT NOT NULL, a INT, n NUMERIC, f FLOAT8, t TEXT,
        ts TIMESTAMPTZ, d DATE NOT NULL";
    run(
        &mut s,
        &format!(
            "CREATE TABLE x ({columns}, PRIMARY KEY (id));
             CREATE TABLE z ({columns}, PRIMARY KEY (g, d, id));
             CREATE TABLE y ({columns})"
        ),
    );
    insert(&mut s, &format!("generate_series(1, {rows}) i"));
    run(
        &mut s,
        "CREATE INDEX x_s_ts ON x (s, ts DESC);
         CREATE INDEX x_g_a ON x (g, a);
         CREATE INDEX x_a_n ON x (a, n DESC NULLS LAST);
         CREATE INDEX x_n_f ON x (n, f);
         CREATE INDEX x_f_t ON x (f, t);
         CREATE INDEX x_t ON x (t);
         CREATE INDEX x_ts ON x (ts);
         CREATE INDEX x_d_part ON x (d, id) WHERE a > 20;
         CREATE INDEX z_s_g_t ON z (s, g, t);
         CREATE INDEX z_ts_a ON z (ts, a);
         CREATE INDEX z_d_f ON z (d, f);
         CREATE INDEX z_n ON z (n)",
    );
    s
}

/// Something to compare `col` with. Sometimes of another type.
fn value(rng: &mut Rng, col: &str) -> String {
    let i = rng.below(3200);
    if rng.below(40) == 0 {
        return "NULL".into();
    }
    let special = rng.below(6) == 0;
    match col {
        "s" => rng
            .pick(&["'common'", "'common'", "'s3'", "'s6'", "'d'", "''"])
            .into(),
        "t" => match special {
            true => rng.pick(&["''", "'z'", "'A'", "'é'"]).into(),
            false => format!("'{}{}'", char::from(97 + (i % 26) as u8), i % 50),
        },
        "ts" => match special {
            true => rng
                .pick(&[
                    "'2024-01-02'::date",
                    "'2024-01-02 10:00:00'::timestamp",
                    "'infinity'",
                ])
                .into(),
            false => format!("'2024-01-0{} {:02}:{:02}:00+00'", 1 + i % 3, i % 24, i % 60),
        },
        "d" => match special {
            true => "'2024-02-01 10:00:00'::timestamp".into(),
            false => format!("'2024-0{}-{:02}'", 1 + i % 3, 1 + i % 28),
        },
        _ if special => rng
            .pick(&[
                "1.5",
                "2.0",
                "3.5::float8",
                "0::float8",
                "-0.0::float8",
                "'NaN'::float8",
                "1e30",
                "99999999999",
                "'7'",
                "-1",
                "'Infinity'::float8",
            ])
            .into(),
        "id" => i.to_string(),
        "g" => (i % 7).to_string(),
        "a" => (i % 210).to_string(),
        "n" => format!("{}", (i % 310) as f64 / 4.0),
        _ => format!("{}", (i % 100) as f64 / 2.0 - 25.0),
    }
}

fn range(rng: &mut Rng, col: &str) -> String {
    let op = rng.pick(&["<", "<=", ">", ">="]);
    match rng.below(5) {
        0 => format!("{col} BETWEEN {} AND {}", value(rng, col), value(rng, col)),
        1 => format!("{} {op} {col}", value(rng, col)),
        // Several bounds, in any order.
        2 => {
            let bounds = (0..3).map(|_| {
                let op = rng.pick(&["<", "<=", ">", ">="]);
                format!("{col} {op} {}", value(rng, col))
            });
            bounds.collect::<Vec<_>>().join(" AND ")
        }
        _ => format!("{col} {op} {}", value(rng, col)),
    }
}

/// `IS NULL` or `IS NOT NULL` in one of the ways to write it.
fn null_test(rng: &mut Rng, col: &str) -> String {
    let test = rng.pick(&[
        "@ IS NULL",
        "@ IS NULL",
        "@ IS NOT DISTINCT FROM NULL",
        "NOT (@ IS NOT NULL)",
        "(@ IS NULL OR @ = #)",
        "@ IS NOT DISTINCT FROM #",
        "@ IN (#, NULL)",
        "(@ IN (#, NULL, #) OR @ IS NULL)",
        "@ IS NOT NULL",
        "@ IS NOT NULL",
        "NOT (@ IS NULL)",
        "@ IS DISTINCT FROM NULL",
        "@ IS DISTINCT FROM #",
    ]);
    test.replace('@', col).replace('#', &value(rng, col))
}

/// With `nulls`, some of the columns are compared with NULL.
fn condition(rng: &mut Rng, nulls: bool) -> String {
    let mut parts = Vec::new();
    // Mostly columns that are next to each other in an index.
    let (eq, next): (&[&str], &str) = match rng.below(12) {
        0 | 1 => (&["s"], "ts"),
        2 => (&["g"], "a"),
        3 => (&["a"], "n"),
        4 => (&["n"], "f"),
        5 => (&["f"], "t"),
        6 => (&["s", "g"], "t"),
        7 => (&["g"], "d"),
        8 => (&["g", "d"], "id"),
        9 => (&["d"], "f"),
        10 => (&["ts"], "a"),
        _ => (&[], "id"),
    };
    let few = rng.below(5) == 0;
    for col in eq.iter().take(if few { 0 } else { eq.len() }) {
        parts.push(match nulls && rng.below(2) == 0 {
            true => null_test(rng, col),
            false => format!("{col} = {}", value(rng, col)),
        });
    }
    parts.push(match nulls && rng.below(2) == 0 {
        true => null_test(rng, next),
        false => range(rng, next),
    });
    if rng.below(3) == 0 {
        let col = COLUMNS[rng.below(COLUMNS.len() as u64) as usize];
        parts.push(range(rng, col));
    }
    match rng.below(8) {
        0 => parts.push("lower(s) <> 's3'".into()),
        1 => parts.push("(a IS NULL OR a % 3 > 0)".into()),
        2 => parts.push("g IN (1, 2, 5)".into()),
        _ => {}
    }
    let at = rng.below(parts.len() as u64) as usize;
    parts.rotate_left(at);
    parts.join(" AND ")
}

fn outcome(s: &mut Session, sql: &str) -> Result<Vec<String>, &'static str> {
    // An error must not end the transaction.
    let in_tx = s.tx_status_byte() != b'I';
    if in_tx {
        run(s, "SAVEPOINT before");
    }
    let res = s.execute_sql(sql).map_err(|e| e.sqlstate());
    if in_tx && res.is_err() {
        run(s, "ROLLBACK TO before");
    }
    let res = res?;
    let rows = res.last().unwrap().rows.iter();
    Ok(rows
        .map(|r| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|"))
        .collect())
}

/// Run `sql` on all copies of the table and compare with the one that can only be scanned.
fn same(s: &mut Session, sql: &str, ordered: bool) {
    let [x, z, scanned] = TABLES.map(|table| {
        let mut out = outcome(s, &sql.replace("TBL", table));
        if !ordered && let Ok(rows) = &mut out {
            rows.sort();
        }
        out
    });
    assert_ne!(scanned, Err("42601"), "syntax: {sql}");
    if scanned.is_ok() {
        assert_eq!(x, scanned, "{sql}");
        assert_eq!(z, scanned, "composite primary key: {sql}");
    }
}

fn find_what_a_scan_finds(seed: u64, nulls: bool) {
    let st = store();
    let mut s = tables(&st, 3_000);
    let mut rng = Rng(seed);
    let (mut ranges, mut scans, mut lookups) = (0, 0, 0);
    for round in 0..160 {
        // Every other block of statements sees rows that are staged in an open transaction.
        if round % 40 == 0 {
            let level = rng.pick(&["READ COMMITTED", "SERIALIZABLE"]);
            run(&mut s, &format!("BEGIN ISOLATION LEVEL {level}"));
            insert(&mut s, "generate_series(3001, 3100) i");
            for t in TABLES {
                run(&mut s, &format!("DELETE FROM {t} WHERE id % 50 = 3"));
                let change = "SET a = 7, ts = ts + INTERVAL '1 day', s = 's3'";
                run(&mut s, &format!("UPDATE {t} {change} WHERE id % 50 = 1"));
            }
        }
        let cond = condition(&mut rng, nulls);
        same(&mut s, &format!("SELECT * FROM TBL WHERE {cond}"), false);
        for t in ["x", "z"] {
            let plan = outcome(&mut s, &format!("EXPLAIN SELECT * FROM {t} WHERE {cond}"));
            let plan = plan.unwrap_or_default().join("\n");
            ranges += usize::from(plan.contains("with one value of"));
            scans += usize::from(plan.contains("SeqScan"));
            lookups += usize::from(plan.contains("KeyLookup"));
        }
        let order = rng.pick(&["id", "a, id DESC", "ts DESC, id", "s, ts, id", "n DESC, id"]);
        let limit = rng.pick(&["LIMIT 5", "LIMIT 20 OFFSET 3", "LIMIT 2000"]);
        let sql = format!("SELECT id, t FROM TBL WHERE {cond} ORDER BY {order} {limit}");
        same(&mut s, &sql, true);
        let sql = format!("SELECT count(*) FROM (SELECT id FROM TBL WHERE {cond} LIMIT 7) l");
        same(&mut s, &sql, false);
        let sql = format!("SELECT g, count(*), sum(a), min(ts) FROM TBL WHERE {cond} GROUP BY g");
        same(&mut s, &sql, false);
        if round % 40 >= 20 {
            run(&mut s, "BEGIN");
        }
        if round % 40 > 14 {
            for change in ["UPDATE TBL SET f = f + 1, ts = now()", "DELETE FROM TBL"] {
                run(&mut s, "SAVEPOINT p");
                let sql = format!("{change} WHERE {cond} RETURNING id");
                same(&mut s, &sql, false);
                run(&mut s, "ROLLBACK TO p");
            }
        }
        if round % 40 >= 19 {
            run(&mut s, "ROLLBACK");
        }
    }
    let min = if nulls { 30 } else { 60 };
    assert!(ranges > min, "{ranges} plans had an equality and a range");
    assert!(!nulls || lookups > 40, "{lookups} plans looked up keys");
    assert!(scans > 10, "{scans} plans were scans");
}

#[test]
fn ranges_find_what_a_scan_finds() {
    find_what_a_scan_finds(0x9E37_79B9_7F4A_7C15, false);
}

#[test]
fn other_ranges_find_what_a_scan_finds() {
    find_what_a_scan_finds(0xD1B5_4A32_D192_ED03, false);
}

#[test]
fn null_tests_find_what_a_scan_finds() {
    find_what_a_scan_finds(0x2545_F491_4F6C_DD1D, true);
}

#[test]
fn other_null_tests_find_what_a_scan_finds() {
    find_what_a_scan_finds(0x853C_49E6_748F_EA9B, true);
}

/// 90 % of the rows are `paid`, and they are in the order of their time.
fn orders(st: &KvistStore, rows: u64) -> Session {
    let mut s = sess(st);
    run(
        &mut s,
        &format!(
            "CREATE TABLE o (id INT PRIMARY KEY, org INT NOT NULL, status TEXT NOT NULL, at INT, gone INT, note TEXT);
             INSERT INTO o SELECT i, i % 100, CASE i % 20 WHEN 0 THEN 'refunded' WHEN 1 THEN 'pending' ELSE 'paid' END,
                 i, CASE WHEN i % 100 = 0 THEN i END, 'note ' || i
                 FROM generate_series(1, {rows}) i;
             CREATE INDEX o_org_at ON o (org, at);
             CREATE INDEX o_status_at ON o (status, at DESC);
             CREATE INDEX o_at ON o (at);
             CREATE INDEX o_gone ON o (gone);
             CREATE TABLE tags (o INT, tag INT, PRIMARY KEY (o, tag));
             INSERT INTO tags SELECT i, i % 50 FROM generate_series(1, {rows}) i"
        ),
    );
    s
}

/// The pages of tables and indexes that a query visits.
fn pages(st: &KvistStore, s: &mut Session, sql: &str) -> u64 {
    let visited = || st.stats().cache_hits + st.stats().cache_misses;
    // The first time also reads the catalog.
    run(s, sql);
    let before = visited();
    run(s, sql);
    visited() - before
}

#[test]
fn few_rows_take_few_pages() {
    let st = store();
    let mut s = orders(&st, 20_000);
    let scan = pages(&st, &mut s, "SELECT * FROM o");
    let tags = pages(&st, &mut s, "SELECT * FROM tags");
    assert!(scan > 150 && tags > 60, "{scan} {tags}");
    for begin in ["", "BEGIN", "BEGIN ISOLATION LEVEL SERIALIZABLE"] {
        run(&mut s, begin);
        for (from, max) in [
            ("o WHERE status = 'paid' AND at > 19980", scan / 2),
            ("o WHERE at > 19980 AND status = 'paid'", scan / 2),
            (
                "o WHERE status = 'paid' AND at BETWEEN 5000 AND 5010",
                scan / 2,
            ),
            ("o WHERE org = 7 AND at >= 19000", scan / 2),
            // The index on `at` or the primary key finds fewer rows than the other one.
            ("o WHERE id > 0 AND at > 19990", scan / 2),
            ("o WHERE status = 'paid' AND id > 19990", scan / 2),
            ("o WHERE org = 7 AND id BETWEEN 5000 AND 5020", scan / 2),
            // The tightest bounds count, wherever they are.
            ("o WHERE id > 5000 AND id < 5010 AND id > 5", scan / 2),
            ("o WHERE at < 19000 AND at > 18990 AND at < 19999", scan / 2),
            // Rows without a value are not read.
            ("o WHERE gone > 19000", scan / 2),
            ("tags WHERE o > 5000 AND o < 5010", tags / 2),
            ("tags WHERE o = 5000 AND tag > 3", tags / 2),
        ] {
            for what in ["*", "count(*)"] {
                let sql = format!("SELECT {what} FROM {from}");
                let n = pages(&st, &mut s, &sql);
                assert!(n < max, "{begin} {sql}: {n} pages, not {max}");
            }
        }
        // With a limit, a walk in the order of the index stops early.
        for query in [
            "o WHERE status = 'paid' AND at < 15000 ORDER BY at DESC LIMIT 20",
            "o WHERE status = 'paid' ORDER BY at DESC LIMIT 20",
            "o WHERE status = 'paid' AND note <> '' ORDER BY at LIMIT 20",
            "o WHERE id > 5000 AND at > 100 ORDER BY id LIMIT 20",
            "o WHERE status = 'paid' LIMIT 20",
            "o WHERE status = 'paid' AND at > 100 LIMIT 20",
        ] {
            let sql = format!("SELECT * FROM {query}");
            let n = pages(&st, &mut s, &sql);
            assert!(n < scan / 2, "{begin} {sql}: {n} pages, not {scan}");
        }
        if !begin.is_empty() {
            run(&mut s, "ROLLBACK");
        }
    }
    // Most rows have this value, so the index is no help.
    for begin in ["", "BEGIN"] {
        run(&mut s, begin);
        for query in [
            "o WHERE status = 'paid'",
            "o WHERE status = 'paid' AND at > 100",
            "o WHERE status = 'paid' AND note LIKE '%77'",
            "o WHERE status = 'paid' ORDER BY id LIMIT 20",
            "o WHERE status = 'paid' ORDER BY note LIMIT 20",
        ] {
            let sql = format!("SELECT * FROM {query}");
            let n = pages(&st, &mut s, &sql);
            assert!(n <= scan + 30, "{begin} {sql}: {n} pages, not {scan}");
        }
        if !begin.is_empty() {
            run(&mut s, "ROLLBACK");
        }
    }
}

/// A scan that only keeps the first rows is cheaper than one that returns all it finds.
#[test]
fn a_sort_with_a_limit_reads_the_table_sooner() {
    let mut s = orders(&store(), 20_000);
    for (condition, all, first) in [
        ("at < 500", "using o_at", "using o_at"),
        // Rows that tie would come in another order than without a limit.
        ("at < 3000", "using o_at", "using o_at"),
        ("org < 20 AND org > 17", "using o_org_at", "using o_org_at"),
        ("id > 5 AND at < 500", "using o_at", "using o_at"),
        ("id > 5 AND at < 1200", "using o_at", "using PRIMARY KEY"),
        (
            "status = 'pending'",
            "using o_status_at",
            "using o_status_at",
        ),
    ] {
        let sql = format!("SELECT * FROM o WHERE {condition}");
        let limited = format!("{sql} ORDER BY note DESC LIMIT 5");
        for (sql, plan) in [(&sql, all), (&limited, first)] {
            let shown = q(&mut s, &format!("EXPLAIN {sql}"));
            assert!(shown.contains(plan), "{sql}: {shown}");
        }
        let hidden =
            format!("SELECT * FROM o WHERE ({condition}) IS TRUE ORDER BY note DESC LIMIT 5");
        assert_eq!(q(&mut s, &limited), q(&mut s, &hidden), "{limited}");
    }
}

#[test]
fn changes_find_their_rows_by_a_range() {
    let st = store();
    let mut s = orders(&st, 20_000);
    let scan = pages(&st, &mut s, "SELECT * FROM o");
    for change in ["UPDATE o SET note = 'x'", "DELETE FROM o"] {
        let sql = format!("BEGIN; {change} WHERE status = 'pending' AND at > 19990; ROLLBACK");
        let n = pages(&st, &mut s, &sql);
        assert!(n < scan, "{sql}: {n} pages, not {scan}");
    }
}

#[test]
fn joins_find_few_rows_by_a_range() {
    let st = store();
    let mut s = orders(&st, 20_000);
    let scan = pages(&st, &mut s, "SELECT * FROM o");
    for sql in [
        "SELECT * FROM o JOIN tags ON tags.o = o.id WHERE o.at > 19990",
        "SELECT * FROM o JOIN tags ON tags.o = o.id WHERE o.status = 'paid' AND o.at > 19990",
        "SELECT * FROM o LEFT JOIN tags ON tags.o = o.id WHERE o.id > 19990 AND o.org > 3",
    ] {
        let n = pages(&st, &mut s, sql);
        assert!(n < scan, "{sql}: {n} pages, not {scan}");
    }
}

/// Many rows that are not committed yet do not make all indexes look bad.
#[test]
fn many_staged_rows_are_counted_if_needed() {
    let st = store();
    let mut s = orders(&st, 100);
    run(
        &mut s,
        "BEGIN; INSERT INTO o SELECT i, i % 100, CASE WHEN i % 20 > 0 THEN 'paid' ELSE 'new' END, i, NULL, ''
         FROM generate_series(101, 20000) i",
    );
    for (cond, plan) in [
        (
            "status = 'paid' AND at > 19500",
            "using o_status_at with one value of status",
        ),
        (
            "status = 'new' AND at > 0",
            "using o_status_at with one value of status",
        ),
        ("at > 19000 AND id > 0", "using o_at"),
        ("status = 'paid' AND at > 0", "SeqScan"),
        ("status = 'paid'", "SeqScan"),
    ] {
        let explained = q(&mut s, &format!("EXPLAIN SELECT * FROM o WHERE {cond}"));
        assert!(explained.contains(plan), "{cond}: {explained}");
    }
}

/// All cores share the scan of an aggregate, so an index has to leave out more rows than for a query
/// that returns them.
#[test]
fn aggregates_use_an_index_for_few_rows() {
    let st = store();
    let mut s = sess(&st);
    // `few` has 1 % of the rows, `some` 4 %.
    run(
        &mut s,
        "CREATE TABLE a (id INT PRIMARY KEY, kind TEXT, at INT, done INT, note TEXT);
         INSERT INTO a SELECT i, CASE WHEN i % 100 = 7 THEN 'few' WHEN i % 25 = 3 THEN 'some' ELSE 'most' END,
             i * 7919 % 20000, CASE WHEN i % 100 <> 9 THEN 1 END, 'note' FROM generate_series(1, 20000) i;
         CREATE INDEX a_kind ON a (kind);
         CREATE INDEX a_at ON a (at);
         CREATE INDEX a_open ON a (at) WHERE done IS NULL;
         CREATE TABLE copy AS SELECT * FROM a",
    );
    let check = |s: &mut Session, cases: &[(&str, &str)]| {
        for (cond, plan) in cases {
            for what in ["count(*)", "count(note)", "sum(at)"] {
                let explained = q(s, &format!("EXPLAIN SELECT {what} FROM a WHERE {cond}"));
                assert!(explained.contains(plan), "{what}, {cond}: {explained}");
                let result = |s: &mut Session, table| {
                    q(s, &format!("SELECT {what} FROM {table} WHERE {cond}"))
                };
                assert_eq!(result(s, "a"), result(s, "copy"), "{what}, {cond}");
            }
        }
    };
    check(
        &mut s,
        &[
            ("kind = 'few'", "a_kind"),
            ("kind = 'some'", "SeqScan"),
            ("done IS NULL", "a_open"),
            // Its rows are read in the order of the index, which takes longer.
            ("at < 200", "SeqScan"),
            ("at < 40", "a_at"),
        ],
    );
    // The sizes are those of now, not of an earlier time.
    for table in ["a", "copy"] {
        run(
            &mut s,
            &format!(
                "INSERT INTO {table} SELECT i, 'few', i, 1, 'note' FROM generate_series(20001, 24000) i"
            ),
        );
    }
    check(
        &mut s,
        &[("kind = 'few'", "SeqScan"), ("done IS NULL", "a_open")],
    );
}

/// A scan reads rows that an index leaves out. The other conditions do not see them.
#[test]
fn other_conditions_do_not_fail_for_rows_that_an_index_leaves_out() {
    let st = store();
    let mut s = orders(&st, 5_000);
    // `at - 1000` is only zero for a `refunded` row.
    for cond in [
        "10 / (at - 1000) >= 0 AND status = 'paid'",
        "10 / (at - 1000) >= 0 AND status = 'paid' AND at > 5",
    ] {
        for begin in ["", "BEGIN"] {
            run(&mut s, begin);
            let plan = q(&mut s, &format!("EXPLAIN SELECT * FROM o WHERE {cond}"));
            assert!(plan.contains("SeqScan"), "{plan}");
            for sql in [
                format!("SELECT count(*) > 1000 FROM (SELECT * FROM o WHERE {cond}) x"),
                format!("SELECT count(*) > 1000 FROM o WHERE {cond}"),
                format!(
                    "WITH u AS (UPDATE o SET note = '' WHERE {cond} RETURNING id) SELECT count(*) > 1000 FROM u"
                ),
            ] {
                assert_eq!(q(&mut s, &sql), "t", "{sql}");
            }
            if !begin.is_empty() {
                run(&mut s, "ROLLBACK");
            }
        }
    }
}

/// Two transactions that each read a range and write into the one of the other.
#[test]
fn write_skew_at_the_ends_of_a_range_fails() {
    for (range, new, conflict) in [
        ("org = 7 AND at > 4000", "7, 4001", true),
        ("org = 7 AND at > 4000", "7, 4000", false),
        ("org = 7 AND at >= 4000", "7, 4000", true),
        ("org = 7 AND at < 100", "7, 99", true),
        ("org = 7 AND at < 100", "7, 100", false),
        ("org = 7 AND at < 100", "7, NULL", false),
        ("org = 7 AND at BETWEEN 90 AND 100", "7, 100", true),
        ("org = 7 AND at BETWEEN 90 AND 100", "8, 95", false),
        // No row is there yet.
        ("org = 777 AND at > 5", "777, 6", true),
        ("org = 777 AND at > 5", "777, 5", false),
    ] {
        for what in ["*", "count(*)"] {
            let st = store();
            let mut a = orders(&st, 5_000);
            let mut b = sess(&st);
            let plan = q(&mut a, &format!("EXPLAIN SELECT * FROM o WHERE {range}"));
            assert!(
                plan.contains("using o_org_at with one value of org"),
                "{plan}"
            );
            for s in [&mut a, &mut b] {
                run(s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
                run(s, &format!("SELECT {what} FROM o WHERE {range}"));
            }
            for (s, id) in [(&mut a, 9001), (&mut b, 9002)] {
                run(
                    s,
                    &format!("INSERT INTO o (id, status, org, at) VALUES ({id}, 'new', {new})"),
                );
            }
            run(&mut a, "COMMIT");
            let state = b
                .execute_sql("COMMIT")
                .map_or_else(|e| e.sqlstate(), |_| "ok");
            assert_eq!(
                state,
                if conflict { "40001" } else { "ok" },
                "{range}: {new}"
            );
        }
    }
}

/// A scan would be faster for a common value. But then every change of the table would matter.
#[test]
fn tracked_reads_stay_with_the_index() {
    let st = store();
    let mut s = orders(&st, 5_000);
    let mut reads = |sql: &str| {
        let res = s.execute_sql(&format!(
            "BEGIN; SET LOCAL kvist.track_reads = on; {sql}; SELECT kvist_register_read_set('r'); COMMIT"
        ));
        let res = res.unwrap();
        let summary = res[res.len() - 2].rows[0][0].to_pg_text();
        let summary: RegisterSummary = serde_json::from_str(&summary).unwrap();
        (summary.keys, summary.full_table_scans.len())
    };
    assert_eq!(reads("SELECT * FROM o WHERE status = 'paid'").1, 0);
    let (all, scans) = reads("SELECT * FROM o WHERE org = 7");
    let (some, _) = reads("SELECT * FROM o WHERE org = 7 AND at > 4000");
    assert_eq!(scans, 0);
    assert!(some + 30 < all, "{some} keys, not {all}");
}

#[test]
fn a_change_waits_and_looks_again() {
    let st = store();
    let mut a = orders(&st, 5_000);
    run(&mut a, "BEGIN; UPDATE o SET at = 1 WHERE id = 4907");
    let other = {
        let st = st.clone();
        std::thread::spawn(move || {
            let mut b = sess(&st);
            run(&mut b, "SET lock_timeout = '20s'");
            q(
                &mut b,
                "UPDATE o SET note = 'b' WHERE org = 7 AND at > 4900 RETURNING id",
            )
        })
    };
    std::thread::sleep(Duration::from_millis(300));
    run(&mut a, "COMMIT");
    // The row is no longer in the range.
    assert_eq!(other.join().unwrap(), "");
}

#[test]
fn bounds_that_nothing_meets() {
    let st = store();
    let mut s = orders(&st, 5_000);
    for cond in [
        "org = 7 AND at > NULL",
        "org = NULL AND at > 5",
        "org = 7.5 AND at > 5",
        "org = 7 AND at > 5 AND at < 3",
        "org = 7 AND at > 5 AND at < NULL",
        "org = 7 AND at > 9223372036854775807",
        "id > 10 AND id < 10",
    ] {
        assert_eq!(
            q(&mut s, &format!("SELECT * FROM o WHERE {cond}")),
            "",
            "{cond}"
        );
        assert_eq!(
            q(&mut s, &format!("SELECT count(*) FROM o WHERE {cond}")),
            "0",
            "{cond}"
        );
    }
    // The type decides if this is an error, not the plan.
    let bad = "SELECT * FROM o WHERE org = 7 AND at > 'x'";
    assert_eq!(code(&mut s, bad), "22P02");
}

/// Labels have the order of their type, not of their names.
#[test]
fn labels_after_an_equality_keep_their_order() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TYPE level AS ENUM ('z_low', 'm_mid', 'a_high');
         CREATE TABLE jobs (id INT, org INT, level level, PRIMARY KEY (org, level, id));
         CREATE INDEX jobs_id_level ON jobs (id, level);
         INSERT INTO jobs SELECT i, i % 50, (ARRAY['z_low', 'm_mid', 'a_high'])[1 + i % 3]::level
             FROM generate_series(1, 3000) i",
    );
    for (condition, count) in [
        ("org = 7 AND level > 'z_low'", "40"),
        ("org = 7 AND level >= 'm_mid' AND level < 'a_high'", "20"),
        ("org = 7 AND level < 'z_low'", "0"),
        ("id = 8 AND level > 'm_mid'", "1"),
    ] {
        let sql = format!("SELECT count(*) FROM jobs WHERE {condition}");
        assert_eq!(q(&mut s, &sql), count, "{sql}");
    }
}

/// The conditions are only for the table that they name.
#[test]
fn names_that_several_tables_have() {
    let st = store();
    let mut s = orders(&st, 5_000);
    run(
        &mut s,
        "CREATE SCHEMA other;
         CREATE TABLE other.o (id INT PRIMARY KEY, org INT, status TEXT, at INT);
         CREATE INDEX other_org_at ON other.o (org, at);
         INSERT INTO other.o SELECT i, 7, 'other', i FROM generate_series(1, 5000) i",
    );
    for (sql, expected) in [
        ("SELECT count(*) FROM o WHERE org = 7 AND at > 4900", "1"),
        (
            "SELECT count(*) FROM other.o WHERE org = 7 AND at > 4900",
            "100",
        ),
        (
            "SELECT id FROM o AS p WHERE p.org = 7 AND p.at > 4900",
            "4907",
        ),
        (
            "SELECT count(*) FROM o AS p JOIN other.o AS q ON p.id = q.id WHERE q.org = 7 AND q.at > 4990 AND p.org = 95",
            "1",
        ),
        (
            "WITH o AS (SELECT 1 AS id, 7 AS org, 9999 AS at) SELECT id FROM o WHERE org = 7 AND at > 4900",
            "1",
        ),
        (
            "SET search_path = other; SELECT count(*) FROM o WHERE org = 7 AND at > 4900",
            "100",
        ),
        (
            "SELECT id FROM public.o WHERE org = 7 AND at > 4900",
            "4907",
        ),
    ] {
        let res = s.execute_sql(sql).unwrap();
        assert_eq!(
            res.last().unwrap().rows[0][0].to_string(),
            expected,
            "{sql}"
        );
    }
}

#[test]
fn rows_of_a_range_are_locked() {
    let st = store();
    let mut a = orders(&st, 5_000);
    let mut b = sess(&st);
    run(
        &mut a,
        "BEGIN; SELECT * FROM o WHERE org = 7 AND at > 4800 FOR UPDATE",
    );
    let free = "SELECT id FROM o WHERE org = 7 AND at > 4700 FOR UPDATE SKIP LOCKED";
    assert_eq!(common::rows(&mut b, free), "4707");
    let locked = "SELECT id FROM o WHERE org = 7 AND at > 4700 FOR UPDATE NOWAIT";
    assert_eq!(code(&mut b, locked), "55P03");
}

/// The index has all conditions, so a page is read without looking for a better plan.
#[test]
fn pages_skip_locked_rows_and_large_offsets() {
    let st = store();
    let mut a = orders(&st, 40_000);
    let mut b = sess(&st);
    let page = "SELECT id FROM o WHERE org = 7 AND at > 1000 ORDER BY at";
    let ids = |from: i32, n: i32| {
        let ids: Vec<_> = (0..n).map(|i| (from + 100 * i).to_string()).collect();
        ids.join(";")
    };
    run(&mut a, &format!("BEGIN; {page} LIMIT 30 FOR UPDATE"));
    for (limit, expected) in [
        ("LIMIT 3", ids(1007, 3)),
        ("LIMIT 3 FOR UPDATE SKIP LOCKED", ids(4007, 3)),
        ("LIMIT 3 OFFSET 2 FOR UPDATE SKIP LOCKED", ids(4207, 3)),
        ("LIMIT 3 OFFSET 380", ids(39_007, 3)),
        ("LIMIT 30 OFFSET 380", ids(39_007, 10)),
        ("LIMIT 3 OFFSET 5000", String::new()),
        ("LIMIT 100000 OFFSET 385", ids(39_507, 5)),
    ] {
        assert_eq!(
            common::rows(&mut b, &format!("{page} {limit}")).replace('\n', ";"),
            expected,
            "{limit}"
        );
    }
    let sql = format!("{page} LIMIT 3 FOR UPDATE NOWAIT");
    assert_eq!(code(&mut b, &sql), "55P03");
    // Conditions that the index does not have are checked for each row.
    for (condition, expected) in [
        ("length(note) = 10 AND id % 3 = 1", "10207;10507;10807"),
        ("status LIKE 'p%' AND note LIKE '%99_7'", "9907;19907;29907"),
        (
            "(SELECT count(*) FROM tags WHERE o = id) = 1 AND id > 39700",
            "39707;39807;39907",
        ),
    ] {
        let sql = format!(
            "SELECT id FROM o WHERE org = 7 AND at > 1000 AND {condition} ORDER BY at LIMIT 3"
        );
        assert_eq!(q(&mut b, &sql), expected, "{sql}");
    }
}

#[test]
fn branches_and_the_past_have_their_own_rows() {
    let st = store();
    let mut s = orders(&st, 5_000);
    st.create_branch("b", "main").unwrap();
    let pause = || std::thread::sleep(Duration::from_millis(20));
    pause();
    let before = q(&mut s, "SELECT clock_timestamp()::text");
    pause();
    run(&mut s, "UPDATE o SET at = 4999 WHERE id = 7");
    let mut b = Session::new(st.clone(), "b");
    run(&mut b, "DELETE FROM o WHERE id = 4907");
    let find = |s: &mut Session, from: &str| {
        q(
            s,
            &format!("SELECT id FROM {from} WHERE org = 7 AND at > 4800 ORDER BY id"),
        )
    };
    assert_eq!(find(&mut s, "o"), "7;4807;4907");
    assert_eq!(find(&mut b, "o"), "4807");
    assert_eq!(find(&mut s, &format!("o AS OF '{before}'")), "4807;4907");
}

/// What a scan reads first must not decide if a query fails.
#[test]
fn comparisons_are_checked_before_what_can_fail() {
    let st = store();
    let mut s = orders(&st, 5_000);
    run(
        &mut s,
        "CREATE TABLE e (id INT PRIMARY KEY, x INT NOT NULL, at TIMESTAMPTZ NOT NULL);
         INSERT INTO e SELECT i, i, now() - CASE WHEN i = 5 THEN interval '9 days' ELSE interval '1 hour' END
           FROM generate_series(1, 5000) i;
         CREATE INDEX e_at ON e (at)",
    );
    for begin in ["", "BEGIN"] {
        run(&mut s, begin);
        for (query, rows) in [
            // `at - 20` is only zero for a `refunded` row.
            (
                "o WHERE 10 / (at - 20) >= 0 AND status = 'paid' ORDER BY id LIMIT 20",
                "20",
            ),
            (
                "o WHERE 10 / (at - 20) >= 0 AND status = 'paid' LIMIT 20",
                "20",
            ),
            (
                "e WHERE 10 / (x - 5) >= 0 AND at > now() - interval '1 day'",
                "4995",
            ),
            (
                "e WHERE 10 / (x - 5) >= 0 AND at > now() - interval '1 day' ORDER BY id LIMIT 9",
                "9",
            ),
        ] {
            let sql = format!("SELECT count(*) FROM (SELECT * FROM {query}) x");
            assert_eq!(q(&mut s, &sql), rows, "{sql}");
        }
        if !begin.is_empty() {
            run(&mut s, "ROLLBACK");
        }
    }
    // Nobody knows what a function of the user does for other rows.
    run(
        &mut s,
        "CREATE FUNCTION f(i INT) RETURNS BOOL LANGUAGE sql AS 'SELECT 10 / (i - 1000) >= 0'",
    );
    let sql = "SELECT count(*) > 1000 FROM o WHERE f(at) AND status = 'paid'";
    assert_eq!(q(&mut s, sql), "t");
    let plan = q(
        &mut s,
        "EXPLAIN SELECT * FROM o WHERE f(at) AND status = 'paid'",
    );
    assert!(plan.contains("IndexScan"), "{plan}");
}

/// A comparison with a `FLOAT` rounds the column, so rows next to the bound can meet it.
#[test]
fn bounds_of_another_type_lose_no_rows() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE b (big BIGINT PRIMARY KEY, org INT, copy BIGINT, n NUMERIC);
         INSERT INTO b SELECT 9007199254740992 + i, 7, 9007199254740992 + i, 0.1 + i * 0.00000000000000000001
           FROM generate_series(-9, 9) i;
         INSERT INTO b SELECT i, i % 9, i, i FROM generate_series(1, 2000) i;
         CREATE INDEX b_org_copy ON b (org, copy); CREATE INDEX b_copy ON b (copy);
         CREATE INDEX b_org_n ON b (org, n); CREATE INDEX b_n ON b (n);
         CREATE TABLE scanned (big BIGINT, org INT, copy BIGINT, n NUMERIC);
         INSERT INTO scanned SELECT * FROM b",
    );
    let mut found = 0;
    for column in ["big", "copy", "n"] {
        for op in ["<", "<=", ">", ">="] {
            for value in [
                "9007199254740992::float8",
                "9007199254740990::float8",
                "0.1::float8",
                "12.5::float8",
                "'NaN'::float8",
                "'Infinity'::float8",
            ] {
                for also in ["", " AND org = 7", " AND copy > 1900", " AND n < 1"] {
                    let cond = format!("{column} {op} {value}{also}");
                    let [with, without] = ["b", "scanned"].map(|t| {
                        let sql = format!("SELECT big FROM {t} WHERE {cond} ORDER BY big");
                        let count = format!("SELECT count(*) FROM {t} WHERE {cond}");
                        (q(&mut s, &sql), q(&mut s, &count))
                    });
                    assert_eq!(with, without, "{cond}");
                    found += usize::from(!with.0.is_empty());
                }
            }
        }
    }
    assert!(found > 100, "{found}");
    let sql = "SELECT count(*) FROM b WHERE org = 7 AND copy <= 9007199254740992::float8 AND copy > 9007199254740992";
    assert_eq!(q(&mut s, sql), "1");
}

/// The keys that a subquery has can be far fewer than the rows of a range.
#[test]
fn keys_of_a_subquery_win_over_a_wide_range() {
    let st = store();
    let mut s = orders(&st, 20_000);
    run(
        &mut s,
        "DROP INDEX o_at; CREATE INDEX o_at_org ON o (at, org);
         CREATE TABLE few (id INT); INSERT INTO few SELECT i * 950 FROM generate_series(1, 20) i",
    );
    let scan = pages(&st, &mut s, "SELECT * FROM o");
    let cond = "id IN (SELECT id FROM few) AND at > 18000";
    assert_eq!(
        q(&mut s, &format!("SELECT id FROM o WHERE {cond}")),
        "18050;19000"
    );
    for sql in [
        format!("SELECT * FROM o WHERE {cond}"),
        format!("BEGIN; UPDATE o SET note = 'x' WHERE {cond}; ROLLBACK"),
        format!("BEGIN; DELETE FROM o WHERE {cond}; ROLLBACK"),
    ] {
        let n = pages(&st, &mut s, &sql);
        assert!(n < scan, "{sql}: {n} pages, not {scan}");
    }
}

/// Without an `ORDER BY`, rows that a scan would find come in the order of the scan.
#[test]
fn a_range_instead_of_a_scan_keeps_the_order() {
    let st = store();
    let mut s = orders(&st, 5_000);
    run(
        &mut s,
        "DROP INDEX o_at; UPDATE o SET at = -at; CREATE INDEX o_at_org ON o (at, org)",
    );
    let sql = "SELECT id FROM o WHERE at < -4996";
    let plan = q(&mut s, &format!("EXPLAIN {sql}"));
    assert!(plan.contains("using o_at_org"), "{plan}");
    assert_eq!(q(&mut s, sql), "4997;4998;4999;5000");
}

/// A change reads the table in parts. None is left out or read twice.
#[test]
fn a_change_of_most_rows_finds_them_all() {
    let st = store();
    let mut s = orders(&st, 9_000);
    for begin in ["BEGIN", "BEGIN ISOLATION LEVEL SERIALIZABLE"] {
        run(&mut s, begin);
        run(
            &mut s,
            "DELETE FROM o WHERE id IN (4096, 4097, 8192);
             INSERT INTO o SELECT i, 1, 'paid', i FROM generate_series(9001, 12288) i",
        );
        let change = "WITH u AS (UPDATE o SET note = 'x' WHERE status = 'paid' RETURNING id)
             SELECT count(*), count(DISTINCT id) FROM u";
        let paid = q(
            &mut s,
            "SELECT count(*) FROM tags WHERE o % 20 > 1 AND o NOT IN (4096, 4097, 8192)",
        );
        let paid = paid.parse::<i64>().unwrap() + 3288;
        assert_eq!(q(&mut s, change), format!("{paid}|{paid}"), "{begin}");
        run(&mut s, "ROLLBACK");
    }
}
