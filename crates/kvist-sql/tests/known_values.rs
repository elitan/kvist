//! `id >= (SELECT ..)` and the like: the subquery runs first and its value finds the rows. The answer
//! must be the same as when the condition is checked for each row, and nobody may notice if no row
//! needed the subquery.

mod common;

use std::sync::mpsc::channel;
use std::time::Duration;

use common::{code, q, run, sess, store};
use kvist_sql::{Session, Value, parse_one};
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

const COLUMNS: [&str; 9] = ["id", "n", "f", "x", "a", "b", "u", "ts", "d"];

fn value(rng: &mut Rng, column: &str) -> String {
    let i = rng.below(250);
    if rng.below(12) == 0 {
        return "NULL".into();
    }
    match (column, rng.below(10)) {
        ("n", 0) => rng.pick(&["'NaN'", "0.00", "1.0", "1e20"]).into(),
        ("n", _) => format!("{}.{}", i / 4, i % 4),
        ("f", 0) => rng.pick(&["'NaN'", "'-0'", "0", "1e300"]).into(),
        ("f", _) => format!("{}", i as f64 / 2.0),
        ("x", 0) => rng.pick(&["''", "'K1'", "'k1 '", "'Ä'"]).into(),
        ("x", _) => format!("'k{i}'"),
        ("b", _) => (i % 6).to_string(),
        ("u", _) => format!("'00000000-0000-0000-0000-{i:012}'"),
        ("ts", _) => format!("'2026-01-01 00:00:00+00'::timestamptz + {i} * interval '7 hours'"),
        ("d", _) => format!("'2026-01-01'::date + {}", i / 3),
        _ => i.to_string(),
    }
}

/// `t` has 400 rows and an index on every column but `v`, `s` has 40 rows.
fn random_tables(rng: &mut Rng) -> KvistStore {
    let st = store();
    let mut s = sess(&st);
    let columns =
        "n NUMERIC, f FLOAT8, x TEXT, a INT, b INT, u UUID, ts TIMESTAMPTZ, d DATE, v INT";
    run(
        &mut s,
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY, {columns});
             CREATE INDEX t_n ON t (n); CREATE INDEX t_f ON t (f); CREATE INDEX t_x ON t (x);
             CREATE INDEX t_ab ON t (a, b); CREATE INDEX t_bts ON t (b, ts DESC);
             CREATE INDEX t_u ON t (u); CREATE INDEX t_ts ON t (ts); CREATE INDEX t_d ON t (d);
             CREATE TABLE s (k INT PRIMARY KEY, id BIGINT, {columns})"
        ),
    );
    for (table, n) in [("t", 400), ("s", 40)] {
        let skip = usize::from(table == "t");
        let rows: Vec<String> = (1..=n)
            .map(|i| {
                let values: Vec<String> = COLUMNS[skip..].iter().map(|c| value(rng, c)).collect();
                format!("({i}, {}, 0)", values.join(", "))
            })
            .collect();
        run(
            &mut s,
            &format!("INSERT INTO {table} VALUES {}", rows.join(", ")),
        );
    }
    st
}

/// A comparison of a column of `t` with a subquery.
fn compared(rng: &mut Rng) -> String {
    let column = COLUMNS[rng.below(9) as usize];
    // Sometimes another type.
    let of = match (column, rng.below(6)) {
        ("id" | "a" | "b" | "n" | "f", 0) => rng.pick(&["id", "n", "f", "a", "b"]),
        ("ts" | "d", 0) => rng.pick(&["ts", "d"]),
        _ => column,
    };
    let mut operand = || {
        let k = 1 + rng.below(44);
        let literal = value(rng, of);
        let query = match rng.below(12) {
            0 | 1 => format!("(SELECT max({of}) FROM s WHERE k < {k})", of = plain(of)),
            2 => format!("(SELECT {of} FROM s WHERE b = {})", k % 6),
            3 => format!("(SELECT {of} FROM s WHERE b = 2 ORDER BY k LIMIT 1)"),
            4 if literal != "NULL" && !matches!(of, "u" | "n" | "f") => {
                format!("(SELECT {literal})")
            }
            5 => format!("(SELECT 1 / 0 + k FROM s WHERE k = {k})"),
            _ => format!("(SELECT {of} FROM s WHERE k = {k})"),
        };
        match (of, rng.below(6)) {
            ("id" | "a" | "b" | "n" | "f", 0) => format!("{query} + 1"),
            ("id" | "a" | "b" | "n" | "f", 1) => format!("coalesce({query}, 7)"),
            ("ts", 0) => format!("{query} - interval '1 day'"),
            _ => query,
        }
    };
    let (one, other) = (operand(), operand());
    match rng.below(12) {
        0 => format!("{column} BETWEEN {one} AND {other}"),
        1 => format!("{one} {} t.{column}", rng.pick(&["=", "<", ">="])),
        2 => format!("({column} < {one} OR {column} = {other} AND id > 100)"),
        3 => format!(
            "{column} = ANY (SELECT {of} FROM s WHERE k < {})",
            rng.below(6)
        ),
        4..=6 => format!("{column} = {one}"),
        _ => format!("{column} {} {one}", rng.pick(&["<", "<=", ">", ">="])),
    }
}

/// The same for something that no index has.
fn compared_in_a_scan(rng: &mut Rng) -> String {
    let k = 1 + rng.below(44);
    match rng.below(10) {
        0 => "v = (SELECT 1 / 0)".into(),
        1 => "v < (SELECT id FROM s)".into(),
        2 => "(v = 0 OR a > (SELECT 1 / 0))".into(),
        3 => "(SELECT NULL::int) > v".into(),
        4 => format!("x || '' <> (SELECT x FROM s WHERE k = {k})"),
        5 => "a + b BETWEEN (SELECT min(a) FROM s) AND (SELECT avg(a) FROM s) + 60".into(),
        6 => format!("NOT v + a = (SELECT a FROM s WHERE k = {k})"),
        7 => "n * 2 > (SELECT avg(n) FROM s WHERE n <> 'NaN')".into(),
        _ => format!("a - v > (SELECT min(a) FROM s WHERE k < {k})"),
    }
}

/// There is no `max` of a UUID in older versions of PostgreSQL.
fn plain(column: &str) -> &str {
    match column {
        "u" => "id",
        c => c,
    }
}

fn outcome(s: &mut Session, sql: &str) -> Result<String, &'static str> {
    match s.execute_sql(sql) {
        Ok(res) => {
            let rows = res.last().unwrap().rows.iter();
            Ok(rows.map(|r| format!("{r:?}\n")).collect())
        }
        Err(e) => Err(e.sqlstate()),
    }
}

/// Keys and ranges that `sql` reads, and tables that it reads in full.
fn reads(s: &mut Session, sql: &str) -> (usize, usize) {
    let res = s
        .execute_sql(&format!(
            "BEGIN; SET LOCAL kvist.track_reads = on; {sql};
             SELECT kvist_register_read_set('known_values'); ROLLBACK"
        ))
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let summary = res[res.len() - 2].rows[0][0].to_pg_text();
    let summary: RegisterSummary = serde_json::from_str(&summary).unwrap();
    (
        summary.keys + summary.ranges,
        summary.full_table_scans.len(),
    )
}

/// `COALESCE` hides the condition, so that it is checked for every row.
#[test]
fn known_values_find_what_a_scan_finds() {
    let (mut by_key, mut with_rows, mut failed) = (0, 0, 0);
    for seed in 1..=6 {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ seed);
        let st = random_tables(&mut rng);
        let mut s = sess(&st);
        for i in 0..150 {
            let mut conditions = vec![compared(&mut rng)];
            if rng.below(3) == 0 {
                conditions.push(compared(&mut rng));
            }
            if rng.below(3) == 0 {
                let own = ["b = 3", "v = 0", "a > 20", "b IN (1, 2)", "x IS NOT NULL"];
                conditions.insert(0, rng.pick(&own).into());
            }
            match rng.below(6) {
                0 => conditions.push(compared_in_a_scan(&mut rng)),
                1 => conditions[0] = compared_in_a_scan(&mut rng),
                _ => {}
            }
            // A page then tries its first rows with the value and checks this for them.
            if rng.below(4) == 0 {
                conditions.push("EXISTS (SELECT 1 FROM s WHERE s.k % 6 = t.b)".into());
            }
            let wc = conditions.join(" AND ");
            let order = COLUMNS[rng.below(9) as usize];
            let end = match rng.below(3) {
                0 => String::new(),
                _ => format!(
                    " ORDER BY {order}{} LIMIT {} OFFSET {}",
                    rng.pick(&["", " DESC", ", id", " DESC, id DESC"]),
                    1 + rng.below(20),
                    rng.below(3)
                ),
            };
            let kind = rng.below(8);
            let least = plain(order);
            let sql = |wc: &str| match kind {
                0 => format!("UPDATE t SET a = a + 1, x = 'new' WHERE {wc} RETURNING *"),
                1 => format!("DELETE FROM t WHERE {wc} RETURNING *"),
                // Each from the end of an index.
                2 if i % 2 == 0 => format!("SELECT min({least}), max(ts) FROM t WHERE {wc}"),
                2 => format!("SELECT count(*), sum(a), min(x) FROM t WHERE {wc}"),
                3 => format!(
                    "SELECT k, (SELECT count(*) FROM t WHERE t.a > s.a AND {wc}) FROM s
                     WHERE k < 5 ORDER BY k"
                ),
                4 => format!(
                    "SELECT t.id, s.k FROM (SELECT k FROM s) s JOIN t ON t.b = s.k WHERE {wc}"
                ),
                _ => format!("SELECT * FROM t WHERE {wc}{end}"),
            };
            // Rows that this transaction has changed before, or nothing.
            let level = match i % 3 {
                0 => "BEGIN",
                1 => "BEGIN ISOLATION LEVEL SERIALIZABLE",
                _ => "BEGIN; SET LOCAL kvist.track_reads = on",
            };
            let change = format!(
                "{level}; UPDATE t SET a = {}, x = 'k3' WHERE id = {}; DELETE FROM t WHERE id = {};
                 INSERT INTO t (id, a, b, x, v) VALUES (9000, 3, 3, 'k5', 0)",
                rng.below(250),
                1 + rng.below(400),
                1 + rng.below(400),
            );
            let mut results = Vec::new();
            for sql in [sql(&wc), sql(&format!("COALESCE({wc}, false)"))] {
                if i % 4 > 0 {
                    run(&mut s, &change);
                } else {
                    run(&mut s, "BEGIN");
                }
                let mut got = outcome(&mut s, &sql);
                if kind < 2 || kind == 4 || kind > 4 && end.is_empty() {
                    // In any order.
                    got = got.map(|rows| {
                        let mut rows: Vec<_> = rows.lines().collect();
                        rows.sort_unstable();
                        rows.join("\n")
                    });
                }
                let after = got.is_ok().then(|| q(&mut s, "SELECT * FROM t"));
                run(&mut s, "ROLLBACK");
                results.push((sql, got, after));
            }
            let (fast, slow) = (&results[0], &results[1]);
            // Rows that are not read cause no errors.
            if slow.1.is_ok() || fast.1.is_err() {
                assert_eq!((&fast.1, &fast.2), (&slow.1, &slow.2), "{}", fast.0);
            }
            failed += usize::from(slow.1.is_err());
            if fast.1.is_ok() && slow.1.is_ok() {
                let key_reads = reads(&mut s, &fast.0);
                by_key += usize::from(key_reads.1 < reads(&mut s, &slow.0).1);
                with_rows += usize::from(fast.1.as_ref().is_ok_and(|r| !r.is_empty()));
            }
        }
    }
    println!("{by_key} by key, {with_rows} with rows, {failed} failed");
    assert!(
        by_key > 150 && with_rows > 200 && failed < 450,
        "{by_key} by key, {with_rows} with rows, {failed} failed"
    );
}

/// Many rows tie in `ORDER BY`. Whichever way finds a page, it is that part of the whole result.
#[test]
fn pages_with_ties_are_parts_of_the_whole_result() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE plain (id INT PRIMARY KEY, at INT, k INT);
         INSERT INTO plain SELECT (g * 7919) % 3001, (g * 31) % 40, g % 7
           FROM generate_series(1, 3000) g;
         CREATE TABLE e (id INT PRIMARY KEY, at INT, k INT);
         CREATE INDEX e_at ON e (at); CREATE INDEX e_k_at ON e (k, at);
         INSERT INTO e SELECT * FROM plain;
         CREATE TABLE c (at INT PRIMARY KEY);
         INSERT INTO c SELECT generate_series(0, 39)",
    );
    let mut pages = 0;
    for value in [0, 3, 20, 38, 39, 50] {
        let at = format!("(SELECT at FROM c WHERE at = {value})");
        for (condition, constant) in [
            (format!("at >= {at}"), format!("at >= {value}")),
            (format!("at <= {at}"), format!("at <= {value}")),
            (format!("at = {at}"), format!("at = {value}")),
            (
                format!("k = 3 AND at >= {at}"),
                format!("k = 3 AND at >= {value}"),
            ),
            (
                format!("k <> 3 AND at < {at}"),
                format!("k <> 3 AND at < {value}"),
            ),
            (
                format!("at >= {at} AND EXISTS (SELECT 1 FROM c WHERE c.at = k)"),
                format!("at >= {value}"),
            ),
            (
                format!("at <= {at} AND NOT EXISTS (SELECT 1 FROM c WHERE c.at = k + 36)"),
                format!("at <= {value} AND k NOT IN (0, 1, 2, 3)"),
            ),
        ] {
            // There is no such value.
            let constant = if value == 50 { "false" } else { &constant };
            for order in ["at", "at DESC", "at DESC, k", "at, id DESC", "k, at"] {
                let whole = format!("SELECT * FROM plain WHERE {constant} ORDER BY {order}");
                let whole = q(&mut s, &whole);
                let whole: Vec<_> = whole.split(';').filter(|r| !r.is_empty()).collect();
                for offset in [0, 20, 40, 100] {
                    let sql = format!(
                        "SELECT * FROM e WHERE {condition} ORDER BY {order} LIMIT 20 OFFSET {offset}"
                    );
                    let page: Vec<_> = whole.iter().skip(offset).take(20).copied().collect();
                    assert_eq!(q(&mut s, &sql), page.join(";"), "{sql}");
                    pages += usize::from(!page.is_empty());
                }
            }
        }
    }
    assert!(pages > 500, "only {pages} pages with rows");
}

/// Orders of 100 users, one per minute.
fn orders() -> KvistStore {
    let st = store();
    run(
        &mut sess(&st),
        "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE);
         INSERT INTO users SELECT i, 'user' || i FROM generate_series(1, 100) i;
         CREATE TABLE orders (id BIGINT PRIMARY KEY, user_id INT, org_id INT, at TIMESTAMPTZ,
                              note TEXT);
         INSERT INTO orders SELECT i, 1 + i % 100, i % 7,
             '2026-01-01 00:00:00+00'::timestamptz + i * interval '1 minute', 'n' || i
           FROM generate_series(1, 5000) i;
         CREATE INDEX orders_user ON orders (user_id);
         CREATE INDEX orders_at ON orders (at);
         CREATE INDEX orders_org_at ON orders (org_id, at);
         CREATE TABLE empty (id INT PRIMARY KEY)",
    );
    st
}

#[test]
fn only_the_rows_with_the_value_are_read() {
    let st = orders();
    let mut s = sess(&st);
    let at = "(SELECT at FROM orders WHERE id = 2500)";
    let user = "(SELECT id FROM users WHERE email = 'user77')";
    for (sql, max, want) in [
        (
            "SELECT id FROM orders WHERE id >= (SELECT id FROM orders WHERE id = 2500)
             ORDER BY id LIMIT 2 OFFSET 1"
                .to_string(),
            20,
            "2501;2502",
        ),
        (
            format!("SELECT id FROM orders WHERE at <= {at} ORDER BY at DESC LIMIT 2"),
            20,
            "2500;2499",
        ),
        (
            format!("SELECT id FROM orders WHERE at < {at} ORDER BY at DESC, id DESC LIMIT 2"),
            20,
            "2499;2498",
        ),
        (
            format!("SELECT id FROM orders WHERE org_id = 1 AND at > {at} ORDER BY at LIMIT 2"),
            20,
            "2507;2514",
        ),
        (
            "SELECT id FROM orders WHERE at > (SELECT max(at) FROM orders WHERE id > 4990)
                - interval '3 minutes' ORDER BY id"
                .into(),
            40,
            "4998;4999;5000",
        ),
        (
            format!("SELECT count(*) FROM orders WHERE user_id = {user}"),
            200,
            "50",
        ),
        (
            format!(
                "SELECT count(*), max(id) FROM orders WHERE user_id = {user} AND note <> 'n76'"
            ),
            200,
            "49|4976",
        ),
        (
            format!("SELECT count(*) FROM orders o WHERE {user} = o.user_id"),
            200,
            "50",
        ),
        (
            "SELECT id FROM orders WHERE id = (SELECT 5)".into(),
            10,
            "5",
        ),
        (
            "SELECT id FROM orders WHERE id = ANY (SELECT id FROM users WHERE id < 4) ORDER BY id"
                .into(),
            20,
            "1;2;3",
        ),
        (
            format!("SELECT id FROM orders WHERE at BETWEEN {at} AND {at} + interval '1 minute'"),
            20,
            "2500;2501",
        ),
        (
            format!("UPDATE orders SET note = 'x' WHERE id = {user} RETURNING id"),
            10,
            "77",
        ),
        (
            format!("DELETE FROM orders WHERE id = {user} RETURNING id"),
            10,
            "77",
        ),
        (
            "DELETE FROM orders WHERE id <= (SELECT min(id) + 1 FROM users WHERE id < 3)
             RETURNING id"
                .into(),
            20,
            "1;2",
        ),
        (
            "SELECT id FROM orders WHERE id = 5 OR id = (SELECT 7) ORDER BY id".into(),
            20,
            "5;7",
        ),
        (
            format!(
                "SELECT id FROM orders WHERE at < {at}
                   OR at = {at} AND id < (SELECT id FROM orders WHERE id = 2500)
                 ORDER BY at DESC, id DESC LIMIT 2"
            ),
            30,
            "2499;2498",
        ),
        // Behind a filter that a parameter turns on.
        (
            format!("SELECT count(*) FROM orders WHERE (5 IS NULL OR user_id = {user})"),
            200,
            "50",
        ),
        (
            format!(
                "SELECT id FROM orders WHERE (NULL IS NULL OR note = 'x')
                   AND (id = {user} OR 5 IS NULL)"
            ),
            10,
            "77",
        ),
        (
            format!("DELETE FROM orders WHERE (5 IS NULL OR id = {user}) RETURNING id"),
            10,
            "77",
        ),
        // Nothing can match.
        (
            "SELECT id FROM orders WHERE at < (SELECT at FROM orders WHERE id = 9999)".into(),
            10,
            "",
        ),
        (
            "UPDATE orders SET note = 'x' WHERE id <= (SELECT id FROM users WHERE id = 999)
             RETURNING id"
                .into(),
            10,
            "",
        ),
    ] {
        assert_eq!(q(&mut s, &format!("BEGIN; {sql}")), want, "{sql}");
        run(&mut s, "ROLLBACK");
        let (keys, scans) = reads(&mut s, &sql);
        assert!(
            keys <= max && scans == 0,
            "{keys} keys, {scans} scans: {sql}"
        );
    }
    // Reading most of the table one by one would be slower.
    for sql in [
        format!("SELECT count(*) FROM orders WHERE at > {at}"),
        format!("SELECT * FROM orders WHERE at > {at}"),
        format!("DELETE FROM orders WHERE at > {at}"),
    ] {
        let hidden = sql.replace("at >", "coalesce(at, at) >");
        let (keys, scans) = reads(&mut s, &hidden);
        let got = reads(&mut s, &sql);
        assert!(got.0 <= keys + 10 && got.1 == scans, "{got:?}: {sql}");
    }
}

/// 100 orders are recent, 714 are of each organization. The value may not replace a better index.
#[test]
fn an_index_for_other_conditions_stays_if_it_is_better() {
    let st = orders();
    let mut s = sess(&st);
    let recent = "at > '2026-01-04 09:40:00+00'";
    let latest = "(SELECT id FROM users WHERE id = 5)";
    for (sql, max, want) in [
        (
            format!("SELECT count(*) FROM orders WHERE {recent} AND org_id = (SELECT 3)"),
            250,
            "14",
        ),
        (
            format!("SELECT count(*) FROM orders WHERE org_id = (SELECT 3) AND {recent}"),
            250,
            "14",
        ),
        (
            format!("SELECT count(*) FROM orders WHERE {recent} AND id > {latest}"),
            250,
            "100",
        ),
        (
            format!("SELECT count(*) FROM orders WHERE id > 4900 AND id > {latest}"),
            250,
            "100",
        ),
        (
            format!("SELECT count(*) FROM orders WHERE id > {latest} AND id > 4900"),
            250,
            "100",
        ),
        (
            format!(
                "SELECT id FROM orders WHERE id > 4900 AND id > {latest} ORDER BY id DESC LIMIT 2"
            ),
            20,
            "5000;4999",
        ),
        (
            format!("SELECT id FROM orders WHERE id > 4900 AND id > {latest} ORDER BY id LIMIT 2"),
            20,
            "4901;4902",
        ),
        (
            format!("SELECT id FROM orders WHERE {recent} AND id > {latest} ORDER BY id LIMIT 2"),
            250,
            "4901;4902",
        ),
        (
            format!(
                "WITH d AS (DELETE FROM orders WHERE {recent} AND org_id = (SELECT 3) RETURNING 1)
                 SELECT count(*) FROM d"
            ),
            300,
            "14",
        ),
        (
            format!(
                "WITH u AS (UPDATE orders SET note = '' WHERE id > 4900 AND id > {latest}
                            RETURNING 1)
                 SELECT count(*) FROM u"
            ),
            300,
            "100",
        ),
        (
            "SELECT id, (SELECT count(*) FROM orders o WHERE o.user_id = u.id
                           AND o.org_id = (SELECT 3)) FROM users u WHERE id < 4 ORDER BY id"
                .into(),
            700,
            "1|7;2|7;3|7",
        ),
        // Here the value is the better one.
        (
            "SELECT id FROM orders WHERE id > 5 AND id > (SELECT 4997) ORDER BY id".into(),
            20,
            "4998;4999;5000",
        ),
        (
            "SELECT id FROM orders WHERE id > (SELECT 4997) AND id > 5 ORDER BY id".into(),
            20,
            "4998;4999;5000",
        ),
        (
            format!("SELECT id FROM orders WHERE {recent} AND id = (SELECT 4950)"),
            10,
            "4950",
        ),
    ] {
        assert_eq!(q(&mut s, &format!("BEGIN; {sql}")), want, "{sql}");
        run(&mut s, "ROLLBACK");
        let (keys, scans) = reads(&mut s, &sql);
        assert!(
            keys <= max && scans == 0,
            "{keys} keys, {scans} scans: {sql}"
        );
    }
    let sql = format!("EXPLAIN SELECT * FROM orders WHERE {recent} AND org_id = (SELECT 3)");
    let plan = q(&mut s, &sql);
    assert!(plan.contains("orders_at"), "{plan}");
}

#[test]
fn a_subquery_that_no_row_needs_changes_nothing() {
    let st = orders();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SEQUENCE seq;
         CREATE FUNCTION next() RETURNS INT LANGUAGE sql VOLATILE
           AS $$ SELECT nextval('seq')::int $$;
         CREATE VIEW ids AS SELECT nextval('seq')::int AS id",
    );
    let many = "(SELECT id FROM users)";
    let fails = "(SELECT 1 / 0)";
    let counts = "(SELECT nextval('seq')::int)";
    let calls = "(SELECT next())";
    let reads_view = "(SELECT id FROM ids)";
    for subquery in [many, fails, counts, calls, reads_view] {
        for sql in [
            format!("SELECT * FROM empty WHERE id = {subquery}"),
            format!("SELECT * FROM empty WHERE id >= {subquery} ORDER BY id LIMIT 1"),
            format!("SELECT count(*) FROM empty WHERE id = {subquery}"),
            format!("UPDATE empty SET id = 1 WHERE id = {subquery}"),
            format!("DELETE FROM empty WHERE id = {subquery}"),
            format!("SELECT * FROM orders WHERE 1 = 0 AND id = {subquery}"),
            format!("DELETE FROM orders WHERE false AND id = {subquery}"),
            format!("SELECT * FROM orders WHERE note = 'no' AND id = {subquery}"),
            format!("DELETE FROM orders WHERE note = 'no' AND id = {subquery}"),
            format!("SELECT count(*) FROM orders WHERE note = 'no' AND id < {subquery}"),
            format!("SELECT * FROM orders WHERE id = 1 OR id < 1 AND id = {subquery}"),
            // No index has these.
            format!("SELECT * FROM empty WHERE id % 2 = {subquery}"),
            format!("SELECT * FROM orders WHERE 1 = 0 AND id % 2 = {subquery}"),
            format!("SELECT * FROM orders WHERE note = 'no' AND id % 2 = {subquery}"),
            format!("SELECT count(*) FROM orders WHERE note = 'no' AND id % 2 = {subquery}"),
            format!("DELETE FROM orders WHERE note = 'no' AND id % 2 = {subquery}"),
        ] {
            assert_eq!(code(&mut s, &sql), "ok", "{sql}");
        }
    }
    let used = "SELECT last_value, is_called FROM seq";
    assert_eq!(q(&mut s, used), "1|f");
    // Once a row needs it.
    for (subquery, want) in [(many, "21000"), (fails, "22012")] {
        for sql in [
            format!("SELECT * FROM orders WHERE id = {subquery}"),
            format!("SELECT * FROM orders WHERE at IS NOT NULL AND user_id < {subquery}"),
            format!("SELECT count(*) FROM orders WHERE id = {subquery}"),
            format!("UPDATE orders SET note = '' WHERE id = {subquery}"),
            format!("DELETE FROM orders WHERE id BETWEEN 1 AND {subquery}"),
            format!("SELECT * FROM orders WHERE id % 2 = {subquery}"),
            format!("SELECT count(*) FROM orders WHERE id % 2 = {subquery}"),
            format!("UPDATE orders SET note = '' WHERE id % 2 = {subquery}"),
        ] {
            assert_eq!(code(&mut s, &sql), want, "{sql}");
        }
    }
    // These run once, not once for a plan and again for a row.
    for (i, subquery) in [counts, calls, reads_view].into_iter().enumerate() {
        let n = i + 1;
        let sql = format!("SELECT id FROM orders WHERE id = {subquery}");
        assert_eq!(q(&mut s, &sql), n.to_string(), "{sql}");
        assert_eq!(q(&mut s, used), format!("{n}|t"), "{sql}");
    }
}

/// It can take long, so it must not run if it is not needed.
#[test]
fn a_subquery_does_not_run_if_it_is_not_needed() {
    let st = orders();
    let mut s = sess(&st);
    // This reads all of `users`, which shows.
    let never = "(SELECT max(id) FROM users WHERE email LIKE '%7')";
    for sql in [
        format!("SELECT * FROM orders WHERE id = 9999 AND user_id = {never}"),
        format!("UPDATE orders SET note = '' WHERE id = 9999 AND user_id = {never}"),
        format!("SELECT * FROM orders WHERE user_id = 5000 AND id > {never}"),
        format!("SELECT count(*) FROM orders WHERE user_id = 5000 AND id > {never}"),
        format!("SELECT * FROM empty WHERE id = {never}"),
        format!("DELETE FROM empty WHERE id = {never}"),
        format!("SELECT * FROM orders WHERE 1 = 0 AND id = {never}"),
        format!("SELECT * FROM orders WHERE (NULL IS NULL OR id = {never})"),
        format!("SELECT count(*) FROM orders WHERE (NULL IS NULL OR id = {never})"),
        format!("SELECT * FROM orders WHERE NULL IS NOT NULL AND id = {never}"),
        // No index helps with these.
        format!("SELECT * FROM orders WHERE note LIKE 'n%' OR user_id = {never}"),
        format!("SELECT * FROM orders WHERE org_id >= 0 OR user_id = {never} ORDER BY id LIMIT 3"),
        format!("SELECT count(*) FROM orders WHERE org_id >= 0 OR user_id = {never}"),
        format!("DELETE FROM orders WHERE org_id >= 0 OR id < {never} AND user_id > 5"),
        format!("EXPLAIN SELECT * FROM orders WHERE id = {never}"),
        format!("EXPLAIN SELECT count(*) FROM orders WHERE id = {never}"),
    ] {
        assert!(!reads_users(&mut s, &sql), "{sql}");
    }
    let sql = format!("SELECT * FROM orders WHERE id = {never}");
    assert!(reads_users(&mut s, &sql));
}

fn reads_users(s: &mut Session, sql: &str) -> bool {
    let res = s.execute_sql(&format!(
        "BEGIN; SET LOCAL kvist.track_reads = on; {sql};
         SELECT kvist_register_read_set('known_values'); ROLLBACK"
    ));
    let res = res.unwrap_or_else(|e| panic!("{sql}: {e}"));
    let summary = res[res.len() - 2].rows[0][0].to_pg_text();
    let summary: RegisterSummary = serde_json::from_str(&summary).unwrap();
    (summary.full_table_scans.iter()).any(|t| t.contains("users"))
}

#[test]
fn a_subquery_that_locks_runs_once() {
    let st = orders();
    let mut first = sess(&st);
    let sql = "UPDATE orders SET note = 'done' WHERE id =
                 (SELECT id FROM orders WHERE note LIKE 'n%' AND id < 10 ORDER BY id LIMIT 1
                  FOR UPDATE SKIP LOCKED) RETURNING id";
    run(&mut first, "BEGIN");
    assert_eq!(q(&mut first, sql), "1");
    // If it ran twice, this would be 3.
    let mut second = sess(&st);
    run(&mut second, "BEGIN");
    assert_eq!(q(&mut second, sql), "2");
    let mut third = sess(&st);
    assert_eq!(q(&mut third, sql), "3");
    run(&mut first, "COMMIT");
    run(&mut second, "COMMIT");
    assert_eq!(q(&mut third, sql), "4");
}

#[test]
fn a_prepared_statement_runs_its_subquery_each_time() {
    let st = orders();
    let mut s = sess(&st);
    let page = "SELECT id FROM orders WHERE id >= (SELECT id FROM orders WHERE id = $1)
                ORDER BY id LIMIT 2 OFFSET 1";
    let mine = "SELECT count(*) FROM orders
                WHERE user_id = (SELECT id FROM users WHERE email = $1)";
    let (page, mine) = (parse_one(page).unwrap(), parse_one(mine).unwrap());
    let mut get = |stmt, param| {
        let rows = s.execute_stmt(stmt, &[param]).unwrap().rows;
        let rows: Vec<String> = rows.iter().map(|r| r[0].to_pg_text()).collect();
        rows.join(";")
    };
    for (id, want) in [
        (10, "11;12"),
        (4000, "4001;4002"),
        (4999, "5000"),
        (9999, ""),
    ] {
        assert_eq!(get(&page, Value::Int64(id)), want, "{id}");
    }
    assert_eq!(get(&page, Value::Null), "");
    let email = |e: &str| Value::Text(e.into());
    assert_eq!(get(&mine, email("user3")), "50");
    assert_eq!(get(&mine, email("nobody")), "0");
    run(
        &mut sess(&st),
        "UPDATE users SET email = 'nobody' WHERE id = 5",
    );
    assert_eq!(get(&mine, email("nobody")), "50");
}

#[test]
fn types_that_do_not_fit_are_compared_as_before() {
    let st = orders();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE k (id INT PRIMARY KEY, u UUID UNIQUE, m mood, n NUMERIC, f FLOAT4);
         CREATE INDEX k_m ON k (m); CREATE INDEX k_n ON k (n); CREATE INDEX k_f ON k (f);
         INSERT INTO k SELECT i, md5(i::text)::uuid,
             (ARRAY['sad', 'ok', 'happy']::mood[])[1 + i % 3], i / 2.0, i / 10.0
           FROM generate_series(1, 300) i",
    );
    for condition in [
        "u = (SELECT md5('7')::uuid)",
        "u = (SELECT md5('7'))",
        "u = (SELECT md5('7')::text::uuid)",
        "id = (SELECT 7.0)",
        "id = (SELECT 7.5)",
        "id < (SELECT 7.5)",
        "id <= (SELECT 7.5) AND id >= (SELECT 2.5)",
        "id < (SELECT 'NaN'::numeric)",
        "id > (SELECT 'NaN'::numeric)",
        "id = (SELECT 5000000000)",
        "id < (SELECT 5000000000)",
        "id > (SELECT -5000000000)",
        "id < (SELECT 1e30)",
        "id = (SELECT 7::float8)",
        "id = (SELECT NULL)",
        "id = (SELECT '7')",
        "n = (SELECT 7)",
        "n > (SELECT 140::bigint)",
        "f = (SELECT 0.7)",
        "f = (SELECT 0.7::float8)",
        "f = (SELECT 0.7::float4)",
        "f >= (SELECT 29.5::float4)",
        "m = (SELECT 'ok'::mood)",
        "m > (SELECT 'ok'::mood)",
        "m >= (SELECT m FROM k WHERE id = 1)",
        "id = (SELECT 2147483647) + 1",
        "(SELECT 7) = id",
    ] {
        let sql = |c: &str| format!("SELECT id FROM k WHERE {c} ORDER BY id");
        let want = outcome(&mut s, &sql(&format!("COALESCE({condition}, false)")));
        assert_eq!(outcome(&mut s, &sql(condition)), want, "{condition}");
    }
}

#[test]
fn names_of_other_tables_are_not_mixed_up() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT); INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);
         CREATE SCHEMA other; CREATE TABLE other.t (id INT PRIMARY KEY, a INT);
         INSERT INTO other.t VALUES (1, 30), (2, 1), (3, 3)",
    );
    for (sql, want) in [
        (
            "SELECT a FROM t WHERE id = (SELECT id FROM other.t WHERE a = 1)",
            "20",
        ),
        (
            "SELECT a FROM other.t WHERE id = (SELECT id FROM t WHERE a = 30)",
            "3",
        ),
        (
            "SELECT x.a FROM t x WHERE x.id = (SELECT t.id FROM t WHERE t.a = 20)",
            "20",
        ),
        (
            "SELECT a FROM t WHERE a = (SELECT a FROM other.t o WHERE o.id = t.id)",
            "",
        ),
        (
            "WITH t AS (SELECT 3 AS id) SELECT a FROM other.t WHERE id = (SELECT id FROM t)",
            "3",
        ),
        (
            "WITH x AS (SELECT 2 AS id) SELECT a FROM t WHERE id = (SELECT id FROM x)",
            "20",
        ),
        (
            "WITH x AS (SELECT 2 AS id), y AS (SELECT a FROM t WHERE id = (SELECT id FROM x))
             SELECT a FROM y",
            "20",
        ),
        (
            "SELECT a FROM t WHERE id = (SELECT 3) AND ctid IS NOT NULL",
            "30",
        ),
    ] {
        assert_eq!(q(&mut s, sql), want, "{sql}");
    }
}

#[test]
fn explain_shows_the_index() {
    let st = orders();
    let mut s = sess(&st);
    for (condition, want) in [
        ("id = (SELECT 1 / 0)", "PkLookup"),
        (
            "user_id = (SELECT id FROM users WHERE email = 'a')",
            "IndexScan on orders using orders_user",
        ),
        (
            "at > (SELECT max(at) FROM orders)",
            "IndexRangeScan on orders using orders_at",
        ),
        ("id = 5 AND at > (SELECT max(at) FROM orders)", "PkLookup"),
        ("id >= (SELECT 5) ORDER BY id LIMIT 3", "orders"),
        ("note = (SELECT 'n5')", "SeqScan"),
        ("id = (SELECT nextval('seq'))", "SeqScan"),
        ("id = (SELECT id FROM users FOR UPDATE)", "SeqScan"),
        (
            "id = (SELECT u.id FROM users u WHERE u.id = orders.user_id)",
            "SeqScan",
        ),
    ] {
        let sql = format!("EXPLAIN SELECT * FROM orders WHERE {condition}");
        let plan = q(&mut s, &sql);
        assert!(plan.contains(want), "{condition}: {plan}");
        let runs_first = want != "SeqScan" && !condition.starts_with("id = 5");
        assert_eq!(
            plan.contains("runs first"),
            runs_first,
            "{condition}: {plan}"
        );
    }
}

/// What the subquery has read counts, and so do the rows that its value found.
#[test]
fn serializable_transactions_depend_on_the_subquery_and_its_rows() {
    for sql in [
        "UPDATE orders SET note = 'x' WHERE id = (SELECT id FROM users WHERE email = 'user7')",
        "DELETE FROM orders WHERE id = (SELECT id FROM users WHERE email = 'user7')",
        "SELECT * FROM orders WHERE id = (SELECT id FROM users WHERE email = 'user7')",
        "SELECT count(*) FROM orders WHERE id = (SELECT id FROM users WHERE email = 'user7')",
        "SELECT * FROM orders WHERE id >= (SELECT id FROM users WHERE email = 'user7')
           ORDER BY id LIMIT 1",
    ] {
        for (other, want) in [
            ("UPDATE orders SET note = 'y' WHERE id = 900", "ok"),
            ("UPDATE orders SET note = 'y' WHERE id = 7", "40001"),
            ("UPDATE users SET email = 'gone' WHERE id = 7", "40001"),
        ] {
            let st = orders();
            let mut s = sess(&st);
            run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
            run(&mut s, sql);
            run(&mut sess(&st), other);
            let got = code(&mut s, "INSERT INTO empty VALUES (1); COMMIT");
            assert_eq!(got, want, "{sql}; {other}");
        }
    }
    // Each one reads what the other one writes.
    let st = orders();
    let (mut a, mut b) = (sess(&st), sess(&st));
    for (s, email) in [(&mut a, "user7"), (&mut b, "user8")] {
        run(s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        let sql = format!(
            "SELECT * FROM orders WHERE id = (SELECT id FROM users WHERE email = '{email}')"
        );
        run(s, &sql);
    }
    run(&mut a, "UPDATE users SET email = 'x' WHERE id = 8");
    run(&mut b, "UPDATE users SET email = 'y' WHERE id = 7");
    run(&mut a, "COMMIT");
    assert_eq!(code(&mut b, "COMMIT"), "40001");
}

/// Another session changes the row, or the value that it is looked up by, and commits while the
/// statement waits for it.
#[test]
fn rows_changed_by_others_are_checked_again() {
    let update = "UPDATE orders SET org_id = 99 WHERE user_id =
                    (SELECT id FROM users WHERE email = 'user7') AND id < 100";
    let delete = "DELETE FROM orders WHERE id = (SELECT id FROM users WHERE email = 'user7')";
    for (level, sql, change, want) in [
        ("READ COMMITTED", update, "note = 'new'", "1"),
        ("READ COMMITTED", update, "user_id = 50", "0"),
        ("READ COMMITTED", delete, "note = 'new'", "1"),
        ("REPEATABLE READ", update, "note = 'new'", "40001"),
        ("REPEATABLE READ", delete, "note = 'new'", "40001"),
    ] {
        let st = orders();
        let mut first = sess(&st);
        let id = if sql == update { 6 } else { 7 };
        run(
            &mut first,
            &format!("BEGIN; UPDATE orders SET {change} WHERE id = {id}"),
        );
        let (tx, started) = channel();
        std::thread::scope(|scope| {
            let st = &st;
            let second = scope.spawn(move || {
                let mut s = sess(st);
                run(&mut s, "SET lock_timeout = '20s'");
                run(
                    &mut s,
                    &format!("BEGIN ISOLATION LEVEL {level}; SELECT 1 FROM users WHERE id = 1"),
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
            assert_eq!(second.join().unwrap(), want, "{level}: {sql}; {change}");
        });
    }
}

/// The subquery and the table are read as of the same moment.
#[test]
fn a_statement_has_one_snapshot() {
    let st = store();
    run(
        &mut sess(&st),
        "CREATE TABLE cur (k INT PRIMARY KEY, id INT); INSERT INTO cur VALUES (1, 1);
         CREATE TABLE t (id INT PRIMARY KEY, v INT);
         INSERT INTO t SELECT i, i FROM generate_series(2, 60) i; INSERT INTO t VALUES (1, 0)",
    );
    // There is always exactly one row with `v = 0`, and `cur` names it.
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut s = sess(&st);
            for i in 0..600 {
                let (from, to) = (1 + i % 60, 1 + (i + 1) % 60);
                run(
                    &mut s,
                    &format!(
                        "BEGIN; UPDATE t SET v = id WHERE id = {from};
                         UPDATE t SET v = 0 WHERE id = {to}; UPDATE cur SET id = {to}; COMMIT"
                    ),
                );
            }
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let mut s = sess(&st);
        while !stop.load(std::sync::atomic::Ordering::SeqCst) {
            let sql = "SELECT v FROM t WHERE id = (SELECT id FROM cur WHERE k = 1)";
            assert_eq!(q(&mut s, sql), "0");
            assert_eq!(q(&mut s, &format!("BEGIN; {sql}")), "0");
            run(&mut s, "COMMIT");
        }
    });
}

#[test]
fn earlier_writes_of_the_transaction_count() {
    let st = orders();
    let mut s = sess(&st);
    let mine = "SELECT count(*) FROM orders WHERE id = (SELECT id FROM users WHERE email = 'me')";
    run(&mut s, "BEGIN; INSERT INTO users VALUES (6000, 'me')");
    assert_eq!(q(&mut s, mine), "0");
    run(&mut s, "SAVEPOINT a; INSERT INTO orders (id) VALUES (6000)");
    assert_eq!(q(&mut s, mine), "1");
    run(&mut s, "ROLLBACK TO a");
    assert_eq!(q(&mut s, mine), "0");
    // Not those of the same statement.
    let sql = "WITH w AS (INSERT INTO users VALUES (6001, 'new') RETURNING id)
               SELECT count(*) FROM orders WHERE id = (SELECT 1 FROM users WHERE email = 'new')";
    assert_eq!(q(&mut s, sql), "0");
    let sql = "WITH w AS (UPDATE orders SET note = 'w' WHERE id = 3 RETURNING id)
               UPDATE orders SET note = 'v' WHERE id = (SELECT id FROM w) RETURNING id";
    assert_eq!(q(&mut s, sql), "");
    run(&mut s, "ROLLBACK");
}

/// Nobody runs a live query again just because time goes on.
#[test]
fn live_queries_do_not_depend_on_when_they_ran() {
    let st = orders();
    let mut s = sess(&st);
    run(&mut s, "CREATE VIEW clock AS SELECT now() AS at");
    for subquery in [
        "(SELECT now())",
        "(SELECT max(at) FROM orders WHERE at < now())",
        "(SELECT at FROM clock)",
        "(SELECT '2026-01-01'::timestamptz) + (now() - now())",
    ] {
        let sql = format!("SELECT * FROM orders WHERE at = {subquery}");
        assert!(reads(&mut s, &sql).1 >= 1, "{sql}");
    }
}

#[test]
fn values_in_branches_and_the_past() {
    let st = orders();
    let mut s = sess(&st);
    std::thread::sleep(Duration::from_millis(10));
    let before = q(&mut s, "SELECT now()");
    std::thread::sleep(Duration::from_millis(10));
    st.create_branch("b", "main").unwrap();
    run(&mut s, "UPDATE orders SET note = 'main' WHERE id = 7");
    let mut b = Session::new(st.clone(), "b");
    run(
        &mut b,
        "UPDATE users SET id = 8000 WHERE id = 8; UPDATE users SET id = 8 WHERE id = 7",
    );
    let sql = "SELECT id, note FROM orders WHERE id = (SELECT id FROM users WHERE email = 'user7')";
    assert_eq!(q(&mut s, sql), "7|main");
    assert_eq!(q(&mut b, sql), "8|n8");
    let old = sql.replacen("orders", &format!("orders AS OF '{before}'"), 1);
    assert_eq!(q(&mut s, &old), "7|n7");
}

#[test]
fn a_parameter_in_the_subquery_can_have_any_type() {
    let st = orders();
    let mut s = sess(&st);
    let sql = "SELECT id FROM orders WHERE id = (SELECT id FROM users WHERE email = $1)";
    let mut find = |v: Value| {
        let res = s.execute_stmt(&parse_one(sql).unwrap(), &[v]).unwrap();
        res.rows.first().map(|r| r[0].to_pg_text())
    };
    assert_eq!(find(Value::Text("user9".into())).as_deref(), Some("9"));
    assert_eq!(find(Value::Text("user10".into())).as_deref(), Some("10"));
    assert_eq!(find(Value::Null), None);
}

/// The value of a subquery keeps the type that the subquery has: it is no string without a type.
#[test]
fn values_are_compared_with_the_type_of_the_subquery() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        r#"CREATE TYPE mood AS ENUM ('sad','ok','happy');
CREATE TABLE t (id int PRIMARY KEY, x text, c char(5), vc varchar(5), d date, ts timestamptz, lt timestamp, m mood, j jsonb, i interval, n numeric, f float8, r real, b bool, u uuid, by bytea, a int[], tm time);
INSERT INTO t VALUES (1,'ab','ab','ab','2026-01-01','2026-01-01 00:00+00','2026-01-01','sad','{"a": 1}','1 day',1.10,1.1,1.1,true,'00000000-0000-0000-0000-000000000001','\x01','{1,2}','10:00'),
 (2,'ab   ','b','b ','2026-01-02','2026-01-02 00:00+00','2026-01-02','ok','[1]','24:00',0.3,0.1::float8+0.2::float8,0.3,false,'00000000-0000-0000-0000-000000000002','\x02','{1,NULL}','11:00'),
 (3,'','','','infinity','infinity','infinity','happy','null','1 mon','NaN','NaN','NaN',NULL,NULL,'','{}','12:00'),
 (4,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
 (5,'10','10','9','2025-12-31','2025-12-31 23:00+00','2025-12-31 23:00','ok','"ab"','30 days',9007199254740993,9007199254740992,0,true,'00000000-0000-0000-0000-000000000003','\x0102','{2}','09:00');
INSERT INTO t (id) SELECT g FROM generate_series(100, 400) g;"#,
    );
    let mut differences = Vec::new();
    // The ids of the first five rows, or the error, in PostgreSQL 18. The others make the table large
    // enough for the values to be found before the scan.
    for (condition, want) in [
        ("x = (SELECT 'ab'::char(5))", "1"),
        ("x || '' = (SELECT 'ab'::char(5))", "1"),
        ("x = (SELECT c FROM t WHERE id = 2)", "-"),
        ("c = (SELECT 'ab')", "1"),
        ("c = (SELECT 'ab   '::text)", "-"),
        ("c = (SELECT 'ab '::varchar)", "1"),
        ("c < (SELECT 'b'::char(1))", "1 3 5"),
        ("vc = (SELECT 'b'::char(5))", "2"),
        ("vc = (SELECT 'b '::text)", "2"),
        ("x > (SELECT '9'::text)", "1 2"),
        ("x < (SELECT 9)", "42883"),
        ("d = (SELECT '2026-01-01'::text)", "42883"),
        ("d = (SELECT '2026-01-01')", "42883"),
        ("d + 0 = (SELECT '2026-01-01')", "42883"),
        ("d >= (SELECT '2026-01-01'::timestamptz)", "1 2 3"),
        ("d >= (SELECT '2026-01-01 00:00'::timestamp)", "1 2 3"),
        ("d + 1 > (SELECT '2026-01-02'::date)", "2 3"),
        ("ts = (SELECT '2026-01-01'::text)", "42883"),
        ("ts > (SELECT 'x')", "42883"),
        ("ts >= (SELECT '2026-01-02'::date)", "2 3"),
        ("ts >= (SELECT '2026-01-01 00:00'::timestamp)", "1 2 3"),
        ("lt >= (SELECT '2026-01-02'::date)", "2 3"),
        ("lt < (SELECT max(lt) FROM t)", "1 2 5"),
        ("tm > (SELECT '10:00'::text)", "42883"),
        ("tm > (SELECT '10:00'::time)", "2 3"),
        ("m = (SELECT 'ok'::mood)", "2 5"),
        ("m > (SELECT 'sad'::mood)", "2 3 5"),
        ("m = (SELECT 'ok')", "42883"),
        ("m = (SELECT 'ok'::text)", "42883"),
        ("m < (SELECT max(m) FROM t)", "1 2 5"),
        ("j = (SELECT '{\"a\":1}'::jsonb)", "1"),
        ("j = (SELECT '{\"a\":1}'::text)", "42883"),
        ("j = (SELECT 'null'::jsonb)", "3"),
        ("j @> (SELECT '1'::jsonb)", "2"),
        ("j->>'a' = (SELECT '1')", "1"),
        ("j->'a' = (SELECT 1)", "42883"),
        ("i = (SELECT '24 hours'::interval)", "1 2"),
        ("i > (SELECT '29 days'::interval)", "3 5"),
        ("i = (SELECT '1 day'::text)", "42883"),
        ("i * 2 = (SELECT '2 days'::interval)", "1 2"),
        ("n = (SELECT 1.1::float8)", "1"),
        ("n = (SELECT 1.1::numeric)", "1"),
        ("n = (SELECT 'NaN'::numeric)", "3"),
        ("n > (SELECT 'NaN'::float8)", "-"),
        ("n < (SELECT 'NaN'::float8)", "1 2 5"),
        ("n = (SELECT 9007199254740992::float8)", "5"),
        ("n > (SELECT avg(n) FROM t WHERE id < 3)", "1 3 5"),
        ("f = (SELECT 'NaN'::float8)", "3"),
        ("f >= (SELECT 'NaN'::numeric)", "3"),
        ("f = (SELECT 0.3::numeric)", "-"),
        ("f = (SELECT 9007199254740993::bigint)", "5"),
        ("f < (SELECT 1.1)", "2"),
        ("r = (SELECT 1.1::real)", "1"),
        ("r = (SELECT 1.1::float8)", "-"),
        ("r = (SELECT 0.3::numeric)", "-"),
        ("id = (SELECT 2.0)", "2"),
        ("id = (SELECT '2')", "42883"),
        ("id < (SELECT 2.5::float8)", "1 2"),
        ("id * 2 = (SELECT 4::bigint)", "2"),
        ("id = (SELECT true)", "42883"),
        ("b = (SELECT true)", "1 5"),
        ("b = (SELECT 'true')", "42883"),
        ("b <> (SELECT NULL::bool)", "-"),
        ("b = (SELECT 1)", "42883"),
        (
            "u = (SELECT '00000000-0000-0000-0000-000000000001'::uuid)",
            "1",
        ),
        (
            "u = (SELECT '00000000-0000-0000-0000-000000000001'::text)",
            "42883",
        ),
        (
            "u > (SELECT '00000000-0000-0000-0000-000000000001')",
            "42883",
        ),
        ("by = (SELECT '\\x01'::bytea)", "1"),
        ("by > (SELECT '\\x01'::bytea)", "2 5"),
        ("by = (SELECT '\\x01'::text)", "42883"),
        ("a = (SELECT '{1,2}'::int[])", "1"),
        ("a = (SELECT ARRAY[1, NULL])", "2"),
        ("a < (SELECT '{2}'::int[])", "1 2 3"),
        ("a = (SELECT '{1,2}'::text)", "42883"),
        ("id = (SELECT NULL::int)", "-"),
        ("NOT id = (SELECT NULL::int)", "-"),
        ("(id = (SELECT NULL::int)) IS NULL", "1 2 3 4 5"),
        ("(SELECT NULL::int) IS NULL", "1 2 3 4 5"),
        ("id < (SELECT NULL)", "42883"),
        ("x = (SELECT NULL)", "-"),
        ("n BETWEEN (SELECT 0) AND (SELECT 1.1::float8)", "1 2"),
        ("id BETWEEN (SELECT 2) AND (SELECT NULL::int)", "-"),
        ("id NOT BETWEEN (SELECT 2) AND (SELECT 3)", "1 4 5"),
        ("-(SELECT 2) = -id", "2"),
        ("(SELECT 'x') = x", "-"),
        ("x LIKE (SELECT 'a%')", "1 2"),
        ("x || (SELECT 'z') = 'abz'", "1"),
        ("id = (SELECT 1)::bigint", "1"),
        ("x = (SELECT 1)::text || '0'", "5"),
        ("(SELECT true)", "1 2 3 4 5"),
        ("(SELECT false)", "-"),
        ("(SELECT NULL::bool)", "-"),
        ("(SELECT 1) = 1", "1 2 3 4 5"),
    ] {
        let ids = |wc: &str| {
            format!(
                "SELECT coalesce(string_agg(id::text, ' ' ORDER BY id) FILTER (WHERE id < 100), '-') FROM t WHERE {wc}"
            )
        };
        let mut got = |sql: &str| match s.execute_sql(sql) {
            Ok(res) => res.last().unwrap().rows[0][0].to_pg_text(),
            Err(e) => e.sqlstate().to_string(),
        };
        let hidden = got(&ids(&format!("COALESCE({condition}, false)")));
        for sql in [
            ids(condition),
            ids(&format!("{condition} AND id + 0 > 0")),
            format!(
                "SELECT coalesce(string_agg(id::text, ' ' ORDER BY id) FILTER (WHERE id < 100), '-')
                 FROM (SELECT id FROM t WHERE {condition} ORDER BY id + 0) t"
            ),
        ] {
            let got = got(&sql);
            assert_eq!(got, hidden, "not as without the value: {sql}");
        }
        if hidden != want {
            differences.push(format!("{condition} -> {hidden}"));
        }
    }
    // Kvist also does this if each row is compared with the subquery itself.
    let known = [
        "c = (SELECT 'ab '::varchar) -> -",
        "vc = (SELECT 'b'::char(5)) -> -",
        "d = (SELECT '2026-01-01') -> 1",
        "d + 0 = (SELECT '2026-01-01') -> 1",
        "ts > (SELECT 'x') -> -",
        "m = (SELECT 'ok') -> 2 5",
        "m = (SELECT 'ok'::text) -> 2 5",
        "r = (SELECT 1.1::float8) -> 1",
        "r = (SELECT 0.3::numeric) -> 2",
        "id = (SELECT '2') -> 2",
        "b = (SELECT 'true') -> 1 5",
        "u > (SELECT '00000000-0000-0000-0000-000000000001') -> 2 5",
        "id < (SELECT NULL) -> -",
    ];
    assert_eq!(differences, known);
}
