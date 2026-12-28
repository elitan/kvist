//! `a = 1 OR b = 2` with an index for each side. The answer must be the same as when the condition is
//! checked for each row, and other statements must notice what each side has read.

mod common;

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

const COLUMNS: [&str; 7] = ["id", "n", "f", "x", "a", "b", "ts"];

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
        ("b", _) => (i % 60).to_string(),
        ("ts", _) => format!("'2026-01-01 00:00:00+00'::timestamptz + {i} * interval '7 hours'"),
        _ => i.to_string(),
    }
}

/// 400 rows and an index on every column but `v`, two of them only for some values of `v`.
fn random_table(rng: &mut Rng) -> KvistStore {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, n NUMERIC, f FLOAT8, x TEXT, a INT, b INT,
                         ts TIMESTAMPTZ, v INT);
         CREATE INDEX t_part_b ON t (b) WHERE v = 0; CREATE INDEX t_part_n ON t (n) WHERE v = 1;
         CREATE INDEX t_n ON t (n); CREATE INDEX t_f ON t (f); CREATE INDEX t_x ON t (lower(x));
         CREATE INDEX t_ab ON t (a, b); CREATE INDEX t_ba ON t (b, a DESC);
         CREATE INDEX t_ts ON t (ts);
         CREATE TABLE s (k INT PRIMARY KEY, a INT, b INT);
         INSERT INTO s SELECT g, g * 5, g FROM generate_series(1, 40) g",
    );
    let rows: Vec<String> = (1..=400)
        .map(|i| {
            let values: Vec<String> = COLUMNS[1..].iter().map(|c| value(rng, c)).collect();
            format!("({i}, {}, {})", values.join(", "), i % 3)
        })
        .collect();
    run(&mut s, &format!("INSERT INTO t VALUES {}", rows.join(", ")));
    st
}

/// A condition that an index can be used for, most of the time.
fn compared(rng: &mut Rng) -> String {
    let column = COLUMNS[rng.below(7) as usize];
    let one = value(rng, column);
    let name = match column {
        "x" if rng.below(4) > 0 => "lower(x)",
        c => c,
    };
    match rng.below(15) {
        0 => format!("{name} IN ({one}, {})", value(rng, column)),
        1 => format!("{name} BETWEEN {one} AND {}", value(rng, column)),
        2 => format!("{name} > {one}"),
        3 => format!("{name} < {one}"),
        4 => format!("({name} = {one} AND v = {})", rng.below(3)),
        5 => format!("(a = {} AND b = {})", rng.below(250), rng.below(60)),
        6 => format!("{one} = {name}"),
        7 => format!("({name} IS NULL AND v = {})", rng.below(3)),
        8 => format!("(a IS NULL AND b = {})", rng.below(60)),
        9 => format!("(a = {} AND b IS NOT NULL)", rng.below(250)),
        _ => format!("{name} = {one}"),
    }
}

fn condition(rng: &mut Rng) -> String {
    let sides = 2 + usize::from(rng.below(4) == 0);
    let sides: Vec<String> = (0..sides).map(|_| compared(rng)).collect();
    let mut conditions = vec![format!("({})", sides.join(" OR "))];
    match rng.below(8) {
        0 => conditions.push(format!("({} OR {})", compared(rng), compared(rng))),
        1 => conditions.push(format!("b = {}", rng.below(60))),
        2 => conditions.insert(0, rng.pick(&["v = 0", "id > 50", "x IS NOT NULL"]).into()),
        3 => conditions.push("b IN (SELECT b FROM s WHERE k < 20)".into()),
        _ => {}
    }
    conditions.join(" AND ")
}

fn outcome(s: &mut Session, sql: &str) -> Result<Vec<String>, &'static str> {
    match s.execute_sql(sql) {
        Ok(res) => {
            let rows = res.last().unwrap().rows.iter();
            Ok(rows.map(|r| format!("{r:?}")).collect())
        }
        Err(e) => Err(e.sqlstate()),
    }
}

/// Keys and ranges that `sql` reads, and tables that it reads in full.
fn reads(s: &mut Session, sql: &str) -> (usize, usize) {
    let res = s
        .execute_sql(&format!(
            "BEGIN; SET LOCAL kvist.track_reads = on; {sql};
             SELECT kvist_register_read_set('any_of'); ROLLBACK"
        ))
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let summary = res[res.len() - 2].rows[0][0].to_pg_text();
    let summary: RegisterSummary = serde_json::from_str(&summary).unwrap();
    (
        summary.keys + summary.ranges,
        summary.full_table_scans.len(),
    )
}

fn explain(s: &mut Session, sql: &str) -> String {
    q(s, &format!("EXPLAIN {sql}"))
}

/// `COALESCE` hides the condition, so that it is checked for every row.
#[test]
fn each_side_finds_what_a_scan_finds() {
    let (mut by_side, mut with_rows, mut partial) = (0, 0, 0);
    for seed in 1..=4 {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ seed);
        let st = random_table(&mut rng);
        let mut s = sess(&st);
        for i in 0..200 {
            let wc = condition(&mut rng);
            let order = COLUMNS[rng.below(7) as usize];
            let direction = rng.pick(&["", " DESC", ", id", " DESC, id DESC"]);
            let end = match rng.below(3) {
                0 => String::new(),
                _ => format!(
                    " ORDER BY {order}{direction} LIMIT {} OFFSET {}",
                    1 + rng.below(20),
                    rng.below(3)
                ),
            };
            let kind = rng.below(9);
            let sql = |wc: &str| match kind {
                0 => format!("UPDATE t SET a = a + 1, x = 'new' WHERE {wc} RETURNING *"),
                1 => format!("DELETE FROM t WHERE {wc} RETURNING *"),
                2 => format!("SELECT count(*), sum(a), min(x), max({order}) FROM t WHERE {wc}"),
                3 => format!("SELECT max({order}) FROM t WHERE {wc}"),
                4 => format!(
                    "SELECT k, (SELECT count(*) FROM t WHERE (t.a = s.a OR t.b = s.b) AND {})
                     FROM s WHERE k < 9 ORDER BY k",
                    wc.replace("k < 20", "s.k < 20")
                ),
                5 => format!(
                    "SELECT t.id, j.k FROM t JOIN (SELECT k, b AS c FROM s) j ON t.b = j.c
                     WHERE {wc} ORDER BY t.id, j.k"
                ),
                _ => format!("SELECT * FROM t WHERE {wc}{end}"),
            };
            // Rows that this transaction has changed before: also those that it moved from one side to
            // the other.
            let level = match i % 3 {
                0 => "BEGIN",
                1 => "BEGIN ISOLATION LEVEL SERIALIZABLE",
                _ => "BEGIN; SET LOCAL kvist.track_reads = on",
            };
            let change = format!(
                "{level}; UPDATE t SET a = {}, b = {} WHERE id = {}; DELETE FROM t WHERE id = {};
                 UPDATE t SET n = a, a = b, b = a WHERE id BETWEEN {} AND 400;
                 INSERT INTO t (id, a, b, x, v) VALUES (9000, 3, 3, 'k5', 0)",
                rng.below(250),
                rng.below(60),
                1 + rng.below(400),
                1 + rng.below(400),
                300 + rng.below(100),
            );
            let mut results = Vec::new();
            for sql in [sql(&wc), sql(&format!("COALESCE({wc}, false)"))] {
                run(&mut s, if i % 4 > 0 { &change } else { "BEGIN" });
                let mut got = outcome(&mut s, &sql);
                if let Ok(rows) = &mut got
                    && (kind < 2 || kind > 5 && end.is_empty())
                {
                    // In any order.
                    rows.sort_unstable();
                }
                let after = got.is_ok().then(|| q(&mut s, "SELECT * FROM t"));
                run(&mut s, "ROLLBACK");
                results.push((sql, got, after));
            }
            let (fast, slow) = (&results[0], &results[1]);
            assert_eq!((&fast.1, &fast.2), (&slow.1, &slow.2), "{}", fast.0);
            let plan = explain(&mut s, &format!("SELECT * FROM t WHERE {wc}"));
            if plan.contains("AnyOf") {
                by_side += 1;
                partial += usize::from(plan.contains("t_part_"));
                with_rows += usize::from(slow.1.as_ref().is_ok_and(|rows| !rows.is_empty()));
            }
        }
    }
    println!("{by_side} with a plan for each side, {with_rows} with rows, {partial} partial");
    assert!(by_side > 250 && with_rows > 150 && partial > 5);
}

/// 20,000 documents, 10 for each owner and 10 for each reader. Every other one is in org 1.
fn docs() -> KvistStore {
    let st = store();
    run(
        &mut sess(&st),
        "CREATE TABLE docs (id INT PRIMARY KEY, org INT, owner INT, reader INT, note TEXT);
         INSERT INTO docs SELECT g, g % 2, g % 2000, g / 10, 'note ' || g
           FROM generate_series(0, 19999) g;
         CREATE INDEX docs_owner ON docs (owner); CREATE INDEX docs_reader ON docs (reader);
         CREATE TABLE other (v INT)",
    );
    st
}

#[test]
fn only_the_rows_of_the_sides_are_read() {
    let st = docs();
    let mut s = sess(&st);
    for (condition, want) in [
        ("id = 5 OR owner = 77", 11),
        ("id = 5 OR owner = 77 OR reader = 9", 21),
        ("id < 5 OR reader = 9", 15),
        ("owner = 77 OR reader BETWEEN 9 AND 10", 30),
        ("owner IN (77, 78) OR reader = 9", 30),
        ("(owner = 77 AND note = 'note 77') OR id = 5", 2),
        ("note LIKE 'note%' AND (id = 5 OR owner = 77)", 11),
        ("(owner = 77 OR note = 'x') AND (id = 77 OR reader = 9)", 1),
        // Both sides match.
        ("owner = 90 OR reader = 9", 19),
        ("id = -5 OR owner = -7", 0),
        ("id = 5 OR owner = NULL", 1),
    ] {
        for (sql, want) in [
            (
                format!("SELECT count(*) FROM docs WHERE {condition}"),
                want.to_string(),
            ),
            (
                format!(
                    "SELECT count(*) FROM (SELECT * FROM docs WHERE {condition} ORDER BY note LIMIT 90) d"
                ),
                want.to_string(),
            ),
            (
                format!(
                    "WITH u AS (UPDATE docs SET note = note WHERE {condition} RETURNING 1) SELECT count(*) FROM u"
                ),
                want.to_string(),
            ),
            (
                format!(
                    "SELECT count(*) FROM docs d JOIN docs e ON e.id = d.id WHERE {}",
                    condition
                        .replace("id =", "d.id =")
                        .replace("id <", "d.id <")
                        .replace("owner", "d.owner")
                        .replace("reader", "d.reader")
                        .replace("note =", "d.note =")
                        .replace("note LIKE", "d.note LIKE")
                ),
                want.to_string(),
            ),
        ] {
            assert_eq!(q(&mut s, &sql), want, "{sql}");
            let (keys, scans) = reads(&mut s, &sql);
            assert!(
                scans == 0 && keys < 300,
                "{sql}: {keys} keys, {scans} scans"
            );
        }
        let plan = explain(&mut s, &format!("SELECT * FROM docs WHERE {condition}"));
        assert!(plan.contains("AnyOf on docs"), "{condition}: {plan}");
    }
}

/// The other conditions help to find the rows of a side, and decide if an index alone is better.
#[test]
fn other_conditions_hold_for_each_side() {
    let st = docs();
    let mut s = sess(&st);
    run(
        &mut s,
        "DROP INDEX docs_owner; DROP INDEX docs_reader;
         CREATE INDEX docs_org_owner ON docs (org, owner);
         CREATE INDEX docs_org_reader ON docs (org, reader)",
    );
    let either = "owner = 77 OR reader = 9";
    let plan = |s: &mut Session, condition: &str| {
        explain(s, &format!("SELECT * FROM docs WHERE {condition}"))
    };
    let found = plan(&mut s, &format!("org = 1 AND ({either})"));
    assert!(found.contains("AnyOf"), "{found}");
    let sql = format!("SELECT count(*) FROM docs WHERE org = 1 AND ({either})");
    assert_eq!(q(&mut s, &sql), "15");
    assert!(reads(&mut s, &sql).0 < 40);
    // No index starts with the columns of the sides.
    let found = plan(&mut s, either);
    assert!(found.contains("SeqScan"), "{found}");
    // One row is better than two sides.
    let found = plan(&mut s, &format!("id = 9 AND ({either})"));
    assert!(found.contains("PkLookup"), "{found}");
}

#[test]
fn a_scan_stays_if_it_is_better() {
    let st = docs();
    let mut s = sess(&st);
    run(&mut s, "CREATE INDEX docs_org ON docs (org)");
    for condition in [
        // Half of all rows.
        "org = 1 OR id = 5",
        // No index.
        "id = 5 OR note = 'note 7'",
        "id = 5 OR owner + 0 = 7",
        "id = 5 OR owner <> 7",
        // Not known before the row is.
        "id = 5 OR owner = reader",
        "id = 5 OR random() < 2",
    ] {
        let plan = explain(&mut s, &format!("SELECT * FROM docs WHERE {condition}"));
        assert!(plan.contains("SeqScan"), "{condition}: {plan}");
    }
    // Any 5 rows are found after a few.
    let any = "SELECT * FROM docs WHERE owner < 20 OR reader < 20";
    assert!(explain(&mut s, any).contains("AnyOf"));
    assert!(!explain(&mut s, &format!("{any} LIMIT 1")).contains("AnyOf"));
    // The page after a row: the index that is used anyway has the rows in order from there on.
    let page = "SELECT * FROM docs WHERE reader >= 1900 AND (reader > 1990 OR reader = 1990 AND id > 19905)";
    let sorted = explain(&mut s, &format!("{page} ORDER BY reader, id"));
    assert!(
        sorted.contains("docs_reader") && !sorted.contains("AnyOf"),
        "{sorted}"
    );
    for order in ["", "ORDER BY note", "ORDER BY reader, note"] {
        let plan = explain(&mut s, &format!("{page} {order}"));
        assert!(plan.contains("AnyOf"), "{order}: {plan}");
    }
    // One column has a list of values.
    let plan = explain(&mut s, "SELECT * FROM docs WHERE owner = 7 OR owner = 8");
    assert!(plan.contains("KeyLookup"), "{plan}");
}

/// Reading a few rows takes less time than a plan for each side. A prepared statement notices when the
/// table has grown. The number of rows is an estimate, so this stays away from the limit.
#[test]
fn a_small_table_is_read_until_it_grows() {
    let prepared =
        parse_one("SELECT id, k FROM small WHERE id = $1 OR k = $2 ORDER BY id").unwrap();
    let plain = "SELECT id, k FROM small WHERE id = 5 OR k = 7 ORDER BY id";
    for wide in [0, 60] {
        let st = store();
        let mut s = sess(&st);
        run(
            &mut s,
            "CREATE TABLE small (id INT PRIMARY KEY, k INT, pad TEXT); CREATE INDEX ON small (k)",
        );
        for (from, to, plan) in [(1, 100, "SeqScan"), (101, 300, "AnyOf")] {
            run(
                &mut s,
                &format!(
                    "INSERT INTO small SELECT g, g, repeat(md5(g::text), {wide})
                     FROM generate_series({from}, {to}) g"
                ),
            );
            let found = explain(&mut s, plain);
            assert!(found.contains(plan), "{to} rows, {wide}: {found}");
            assert_eq!(q(&mut s, plain), "5|5;7|7");
            run(&mut s, "BEGIN; SET LOCAL kvist.track_reads = on");
            let params = [Value::Int64(5), Value::Int64(7)];
            let rows = s.execute_stmt(&prepared, &params).unwrap().rows;
            let ids: Vec<String> = rows.iter().map(|r| r[0].to_pg_text()).collect();
            assert_eq!(ids, ["5", "7"]);
            let summary = q(&mut s, "SELECT kvist_register_read_set('small')");
            let summary: RegisterSummary = serde_json::from_str(&summary).unwrap();
            let scans = summary.full_table_scans.len();
            assert_eq!(scans, usize::from(plan == "SeqScan"), "{to} rows, {wide}");
            run(&mut s, "ROLLBACK");
        }
    }
}

/// One mail address is in many orgs, so only both keys of the index together find few rows.
#[test]
fn a_side_uses_a_partial_index_on_an_expression() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE people (id INT PRIMARY KEY, org INT, mail TEXT, gone BOOL);
         INSERT INTO people SELECT i, i / 4, 'Mail' || i % 4, i % 10 = 0 FROM generate_series(0, 19999) i;
         CREATE INDEX people_mail ON people (lower(mail), (org + 0)) WHERE NOT gone",
    );
    let both = "lower(mail) = 'mail3' AND org + 0 = 700 AND NOT gone";
    for (condition, want) in [
        (format!("id = 5 OR {both}"), "5,2803"),
        (format!("({both}) OR id IN (7, 2803)"), "7,2803"),
        // This one is gone.
        (
            format!(
                "id = 5 OR {}",
                both.replace("700", "702").replace("mail3", "mail2")
            ),
            "5",
        ),
    ] {
        let sql =
            |c: &str| format!("SELECT string_agg(id::text, ',' ORDER BY id) FROM people WHERE {c}");
        let plan = explain(&mut s, &sql(&condition));
        assert!(
            plan.contains("AnyOf") && plan.contains("people_mail"),
            "{condition}: {plan}"
        );
        assert_eq!(q(&mut s, &sql(&condition)), want, "{condition}");
        assert_eq!(
            q(&mut s, &sql(&format!("COALESCE({condition}, false)"))),
            want
        );
        assert_eq!(reads(&mut s, &sql(&condition)).1, 0, "{condition}");
    }
    // The index does not have those that are gone.
    let all = both.replace(" AND NOT gone", "");
    let plan = explain(
        &mut s,
        &format!("SELECT * FROM people WHERE id = 5 OR {all}"),
    );
    assert!(!plan.contains("people_mail"), "{plan}");
}

/// Each side counts, also one that has found nothing.
#[test]
fn others_notice_what_each_side_has_read() {
    for sql in [
        "SELECT * FROM docs WHERE id = 5 OR owner = 7000",
        "SELECT count(*) FROM docs WHERE owner = 7000 OR id = 5",
        "UPDATE docs SET note = 'x' WHERE id = 5 OR owner = 7000",
        "SELECT * FROM docs WHERE owner = 7000 OR reader = 8000",
        "SELECT * FROM docs WHERE id > 50000 OR owner = 7000",
        "SELECT * FROM docs WHERE org = 1 AND (owner = 7000 OR reader IN (8000, 8001))",
    ] {
        for (other, want) in [
            ("INSERT INTO docs VALUES (30000, 1, 7000, 1, '')", "40001"),
            ("UPDATE docs SET owner = 7000 WHERE id = 9001", "40001"),
            ("INSERT INTO docs VALUES (30000, 1, 6999, 7999, '')", "ok"),
            ("UPDATE docs SET note = 'y' WHERE id = 9001", "ok"),
        ] {
            let st = docs();
            let mut s = sess(&st);
            run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
            run(&mut s, sql);
            run(&mut sess(&st), other);
            let got = code(&mut s, "INSERT INTO other VALUES (1); COMMIT");
            assert_eq!(got, want, "{sql}; {other}");
        }
    }
}

/// A row that matches both sides, or that this transaction moved from one to the other, counts once and
/// with its newest values.
#[test]
fn a_row_is_found_once() {
    let st = docs();
    let mut s = sess(&st);
    // Reader 9 has 90 to 99, so 90 matches both sides.
    let both = "owner = 90 OR reader = 9";
    run(&mut s, "ALTER TABLE docs ADD COLUMN n INT DEFAULT 0");
    run(&mut s, "BEGIN");
    let sql = format!("UPDATE docs SET n = n + 1 WHERE {both}");
    assert_eq!(s.execute_sql(&sql).unwrap()[0].rows_affected, 19);
    let sql = format!("SELECT count(*), sum(n), max(n) FROM docs WHERE {both}");
    assert_eq!(q(&mut s, &sql), "19|19|1");
    // From the first side to the second one, and out of both.
    run(
        &mut s,
        "UPDATE docs SET owner = 1, reader = 9, note = 'moved' WHERE id = 2090;
         UPDATE docs SET reader = 1 WHERE id = 91;
         DELETE FROM docs WHERE id = 92",
    );
    let sql = format!("SELECT count(*), sum(n) FROM docs WHERE {both}");
    assert_eq!(q(&mut s, &sql), "17|17");
    let sql = format!("SELECT id, note FROM docs WHERE {both} ORDER BY id DESC LIMIT 100");
    assert!(q(&mut s, &sql).contains("2090|moved"));
    // The statement moves the rows that it finds.
    let sql =
        "UPDATE docs SET owner = reader, reader = owner, n = n + 1 WHERE owner = 9 OR reader = 9";
    let moved = s.execute_sql(sql).unwrap()[0].rows_affected;
    let sql = "SELECT count(*), max(n) FROM docs WHERE owner = 9 OR reader = 9";
    assert_eq!(q(&mut s, sql), format!("{moved}|2"));
    run(&mut s, "ROLLBACK");
    let sql = format!("SELECT count(*), sum(n) FROM docs WHERE {both}");
    assert_eq!(q(&mut s, &sql), "19|0");
}

/// Those are not in the estimates of what is stored.
#[test]
fn many_uncommitted_rows_are_found() {
    let st = docs();
    let mut s = sess(&st);
    let either = "SELECT count(*), sum(id) FROM docs WHERE owner = 77 OR reader = 9";
    run(&mut s, "BEGIN; UPDATE docs SET owner = 77 WHERE id >= 5000");
    let got = q(&mut s, either);
    let scan = "SELECT count(*), sum(id) FROM docs WHERE owner + 0 = 77 OR reader + 0 = 9";
    assert_eq!(got, q(&mut s, scan));
    run(&mut s, "ROLLBACK");
    // A transaction that has written all rows still uses the indexes.
    run(&mut s, "BEGIN; UPDATE docs SET note = 'new'");
    assert!(explain(&mut s, either).contains("AnyOf"));
    assert_eq!(q(&mut s, either), q(&mut s, scan));
    run(&mut s, "ROLLBACK");
}

#[test]
fn a_prepared_statement_gets_other_values() {
    let st = docs();
    let mut s = sess(&st);
    let stmt = parse_one("SELECT count(*) FROM docs WHERE owner = $1 OR reader = $2").unwrap();
    let list =
        parse_one("SELECT id FROM docs WHERE owner = $1 OR reader = $2 ORDER BY id").unwrap();
    let int = Value::Int64;
    for (owner, reader, want) in [
        (int(77), int(9), 20),
        (Value::Null, int(9), 10),
        (int(77), Value::Null, 10),
        (Value::Null, Value::Null, 0),
        (int(90), int(9), 19),
        (int(-1), int(-1), 0),
        (int(1 << 40), int(9), 10),
        (int(77), int(9), 20),
    ] {
        let params = [owner, reader];
        let count = s.execute_stmt(&stmt, &params).unwrap();
        assert_eq!(count.rows[0][0], int(want), "{params:?}");
        let rows = s.execute_stmt(&list, &params).unwrap().rows;
        assert_eq!(rows.len() as i64, want, "{params:?}");
    }
    // Turned off by a parameter.
    let stmt = parse_one("SELECT count(*) FROM docs WHERE $1::int IS NULL OR owner = $1").unwrap();
    for (owner, want) in [(Value::Null, 20_000), (int(77), 10), (Value::Null, 20_000)] {
        let count = s.execute_stmt(&stmt, &[owner]).unwrap();
        assert_eq!(count.rows[0][0], int(want));
    }
}

#[test]
fn locked_rows_are_skipped() {
    let st = docs();
    let (mut a, mut b) = (sess(&st), sess(&st));
    let next = "SELECT id FROM docs WHERE id = 5 OR owner = 77 ORDER BY id LIMIT 3
                FOR UPDATE SKIP LOCKED";
    run(&mut a, "BEGIN");
    run(&mut b, "BEGIN");
    assert_eq!(q(&mut a, next), "5;77;2077");
    assert_eq!(q(&mut b, next), "4077;6077;8077");
    let rest = "SELECT count(*) FROM (SELECT id FROM docs WHERE id = 5 OR owner = 77
                FOR UPDATE SKIP LOCKED) d";
    assert_eq!(q(&mut b, rest), "8");
    run(&mut b, "SET LOCAL lock_timeout = '50ms'");
    let update = "UPDATE docs SET note = 'x' WHERE id = 5 OR owner = 7000";
    assert_eq!(code(&mut b, update), "55P03");
    run(&mut a, "ROLLBACK");
    run(&mut b, "ROLLBACK");
    // Another transaction moves a row out of its side while the statement waits for it.
    run(&mut a, "BEGIN; UPDATE docs SET owner = 1 WHERE id = 77");
    std::thread::scope(|scope| {
        let waits = scope.spawn(|| {
            let sql = "UPDATE docs SET note = 'x' WHERE id = 5 OR owner = 77";
            sess(&st).execute_sql(sql).unwrap()[0].rows_affected
        });
        std::thread::sleep(std::time::Duration::from_millis(100));
        run(&mut a, "COMMIT");
        assert_eq!(waits.join().unwrap(), 10);
    });
}

/// A subquery that finds one row by its key is better than hundreds of rows of the sides.
#[test]
fn a_better_key_from_a_subquery_stays() {
    let st = docs();
    let mut s = sess(&st);
    run(&mut s, "INSERT INTO other VALUES (77)");
    let sql =
        "SELECT id FROM docs WHERE (owner < 40 OR reader < 40) AND id IN (SELECT v FROM other)";
    assert_eq!(q(&mut s, sql), "77");
    assert!(reads(&mut s, sql).0 < 50);
}
