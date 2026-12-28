//! Each query runs twice: with the groups made while the table is read, and in the usual way.

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

use super::*;

thread_local! {
    /// How many joins were grouped here, and whether none should be.
    pub(super) static GROUPED: Cell<usize> = const { Cell::new(0) };
    pub(super) static IS_OFF: Cell<bool> = const { Cell::new(false) };
}

fn store() -> KvistStore {
    let io = || Arc::new(SimIo::new());
    KvistStore::open_with_io(io(), io(), Arc::new(SystemClock), StoreConfig::default()).unwrap()
}

/// `big` has NULLs, keys without a match, and some rows for which conditions fail. The keys of `mid`
/// have another type, and several of its rows can have the same one.
fn with_tables() -> Session {
    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "SET statement_timeout = '60s';
         CREATE TABLE big (id INT PRIMARY KEY, mid_k BIGINT, small_id SMALLINT, t TEXT, n INT,
             f FLOAT8, num NUMERIC, code TEXT, at TIMESTAMP);
         INSERT INTO big SELECT i, CASE WHEN i % 7 > 0 THEN (i * 31) % 400 END,
             CASE WHEN i % 11 > 0 THEN i % 70 END, CASE WHEN i % 13 > 0 THEN 't' || i % 40 END,
             CASE WHEN i % 5 > 0 THEN i % 23 END,
             CASE i % 9 WHEN 0 THEN NULL WHEN 1 THEN '-0.0' WHEN 2 THEN 0.0 WHEN 3 THEN 'NaN'
                 ELSE (i % 50) * 0.25 END,
             CASE WHEN i % 8 > 0 THEN (i % 60) * 0.10 END,
             CASE WHEN i % 3000 = 2998 THEN 'x' ELSE (i % 10)::text END,
             '2024-01-01'::timestamp + i * interval '1 hour'
         FROM generate_series(1, 4000) i;
         CREATE TABLE mid (id INT PRIMARY KEY, k INT, t TEXT, n INT, f FLOAT8, code TEXT, small_id INT);
         INSERT INTO mid SELECT i, CASE WHEN i % 6 > 0 THEN i % 350 END,
             CASE WHEN i % 5 > 0 THEN 't' || i % 45 END, CASE WHEN i % 4 > 0 THEN i % 12 END,
             CASE i % 4 WHEN 0 THEN '-0.0' WHEN 1 THEN 0.0 WHEN 2 THEN 'NaN' ELSE i * 0.5 END,
             CASE WHEN i % 200 = 149 THEN 'x' ELSE (i % 10)::text END, i % 90
         FROM generate_series(1, 500) i;
         CREATE TABLE small (id INT PRIMARY KEY, name TEXT, n INT);
         INSERT INTO small SELECT i, 's' || i % 17, CASE WHEN i % 3 > 0 THEN i % 5 END
         FROM generate_series(1, 60) i",
    )
    .unwrap();
    s
}

/// What a query returns, with numbers written in one way, and how often it ran as intended.
fn run(s: &mut Session, sql: &str) -> (Result<Vec<Vec<String>>, String>, usize) {
    let before = GROUPED.get();
    let text = |v: &Value| match v {
        Value::Float64(f) if f.is_nan() => "NaN".into(),
        Value::Float64(f) => format!("{:?}", f + 0.0),
        // Which of `1.0` and `1.00` stands for a group depends on the first row.
        Value::Numeric(n) => format!("{:?}", n.to_f64()),
        v => v.to_pg_text(),
    };
    let found = (s.execute_sql(sql)).map(|res| {
        let mut rows: Vec<Vec<String>> = (res.last().unwrap().rows.iter())
            .map(|row| row.iter().map(text).collect())
            .collect();
        rows.sort();
        rows
    });
    if found.is_err() && s.tx.is_some() {
        s.execute_sql("ROLLBACK TO here").unwrap();
    }
    (
        found.map_err(|e| e.sqlstate().to_string()),
        GROUPED.get() - before,
    )
}

/// Fails if the result is not that of the usual way. Returns whether it was made in this one.
///
/// The usual way may check a condition that fails before another one that leaves out the row. In
/// PostgreSQL, the order is not defined either.
fn compare(s: &mut Session, sql: &str) -> (bool, Result<Vec<Vec<String>>, String>) {
    let (found, count) = run(s, sql);
    IS_OFF.set(true);
    let (want, _) = run(s, sql);
    IS_OFF.set(false);
    if !matches!((&found, &want), (Ok(_), Err(code)) if code == "22P02") {
        assert_eq!(found, want, "{sql}");
    }
    (count == 1, found)
}

struct Random(u64);

impl Random {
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

/// `FROM`, and which of `big`, `mid` and `small` it has.
fn random_from(random: &mut Random) -> (String, Vec<usize>) {
    let to_mid = random.pick(&[
        "big.mid_k = mid.k",
        "mid.k = big.mid_k",
        "big.t = mid.t AND big.n = mid.n",
        "mid.n = big.n AND mid.t = big.t",
        "big.t = mid.t AND big.mid_k = mid.k",
        "big.mid_k = mid.id",
    ]);
    let to_small = random.pick(&["big.small_id = small.id", "small.id = mid.small_id"]);
    let extra = |random: &mut Random| match random.below(4) {
        0 => " AND mid.n > big.n",
        1 => " AND mid.code::int > 3",
        _ => "",
    };
    let join = random.pick(&["JOIN", "LEFT JOIN"]);
    match random.below(6) {
        0 => (
            format!("big {join} small ON big.small_id = small.id"),
            vec![0, 2],
        ),
        1 => ("mid JOIN big ON big.mid_k = mid.k".into(), vec![0, 1]),
        2 => {
            let other = random.pick(&["JOIN", "LEFT JOIN"]);
            let extra = extra(random);
            (
                format!("big {join} mid ON {to_mid}{extra} {other} small ON {to_small}"),
                vec![0, 1, 2],
            )
        }
        3 => (
            format!("small, big, mid WHERE {to_mid} AND {to_small}"),
            vec![0, 1, 2],
        ),
        _ => {
            let extra = extra(random);
            (format!("big {join} mid ON {to_mid}{extra}"), vec![0, 1])
        }
    }
}

const GROUPS: [&[&str]; 3] = [
    &[
        "big.n",
        "big.t",
        "big.f",
        "big.num",
        "big.small_id",
        "big.n + 1",
        "big.id % 5",
        "big.mid_k",
        "date_trunc('month', big.at)",
        "CASE WHEN big.n > 9 THEN 'many' ELSE big.t END",
    ],
    &[
        "mid.t",
        "mid.n",
        "mid.f",
        "mid.id",
        "mid.n * 2",
        "mid.id % 9",
        "upper(mid.t)",
    ],
    &["small.name", "small.n", "small.id"],
];
const ARGS: [&[&str]; 3] = [
    &[
        "big.n",
        "big.f",
        "big.num",
        "big.id * 2",
        "big.at",
        "big.t",
        "big.n + big.id",
        "CASE WHEN big.n > 9 THEN 1 ELSE 0 END",
        "abs(big.n - 9) % 4",
    ],
    &["mid.n", "mid.f", "mid.id", "mid.t", "mid.n - big.n"],
    &["small.n", "small.name", "small.id + big.id"],
];
const CONDITIONS: [&[&str]; 3] = [
    &[
        "big.n < 15",
        "big.t ILIKE '%1%'",
        "big.code::int < 8",
        "big.id > 1500",
        "big.f IS NOT NULL",
        "coalesce(big.n, 3) <> 3",
    ],
    &[
        "mid.n IS NULL",
        "mid.code::int < 9",
        "mid.n <> 4",
        "lower(mid.t) > 't2'",
        "coalesce(mid.n, big.n) > 3",
    ],
    &[
        "small.n = 2",
        "small.name IS NOT NULL",
        "small.n + big.n > 4",
    ],
];

#[test]
fn random_joins_have_the_same_groups() {
    let mut s = with_tables();
    let mut random = Random(0x9e37_79b9_7f4a_7c15);
    let (mut count, mut failed, mut found_rows) = (0, 0, 0);
    let all = 300;
    for i in 0..all {
        let (from, tables) = random_from(&mut random);
        let of = |random: &mut Random, list: &[&[&'static str]; 3]| {
            let table = tables[random.below(tables.len())];
            random.pick(list[table])
        };
        let groups: Vec<_> = (0..random.below(3))
            .map(|_| of(&mut random, &GROUPS))
            .collect();
        let mut outputs: Vec<String> = groups.iter().map(|g| g.to_string()).collect();
        for _ in 0..random.below(3) + usize::from(groups.is_empty()) {
            let call = random.pick(&["count(*)", "count", "sum", "min", "max", "avg"]);
            let arg = of(&mut random, &ARGS);
            let is_number = !["big.t", "mid.t", "small.name", "big.at"].contains(&arg);
            outputs.push(match call {
                "count(*)" => call.into(),
                "sum" | "avg" if !is_number => format!("max({arg})"),
                call => format!("{call}({arg})"),
            });
        }
        let mut sql = format!("SELECT {} FROM {from}", outputs.join(", "));
        for i in 0..random.below(3) {
            let is_first = i == 0 && !from.contains(" WHERE ");
            sql += if is_first { " WHERE " } else { " AND " };
            sql += of(&mut random, &CONDITIONS);
        }
        if !groups.is_empty() {
            sql += &format!(" GROUP BY {}", groups.join(", "));
        }
        if random.below(5) == 0 {
            sql += " HAVING count(*) > 20";
        }
        let (is_grouped, rows) = compare(&mut s, &sql);
        count += usize::from(is_grouped);
        if let Err(code) = &rows {
            assert_eq!(code, "22P02", "{sql}");
            failed += 1;
        }
        found_rows += usize::from(rows.is_ok_and(|r| !r.is_empty()));
        // The same in a transaction with changes.
        if i == all / 2 {
            s.execute_sql(
                "BEGIN; DELETE FROM big WHERE id % 9 = 4; UPDATE mid SET n = 99, k = 5 WHERE id < 40;
                 INSERT INTO big SELECT i, 5, 5, 't5', 5, 5, 5, '5', '2025-01-01' FROM generate_series(7001, 7100) i;
                 SAVEPOINT here",
            )
            .unwrap();
        }
    }
    // The others have few rows left, or a condition that fails for a row of the result.
    assert!(count > all / 2, "{count} of {all}");
    assert!((1..all / 4).contains(&failed), "{failed} have failed");
    assert!(found_rows > all / 2, "{found_rows} have rows");
}

#[test]
fn only_some_queries_are_grouped_here() {
    let mut s = with_tables();
    let on = "ON mid.k = big.mid_k";
    for (is_grouped, sql) in [
        (true, format!("SELECT count(*) FROM big JOIN mid {on}")),
        (
            true,
            "SELECT count(*) FROM big, mid WHERE mid.k = big.mid_k".into(),
        ),
        (
            true,
            format!(
                "SELECT mid.t, count(*) FROM big JOIN mid {on} GROUP BY 1 ORDER BY 2 DESC LIMIT 3"
            ),
        ),
        // After a comma, a join is a group of its own, see `open_groups`.
        (
            true,
            "SELECT mid.t, count(*) FROM big, mid JOIN small ON small.id = mid.small_id WHERE mid.k = big.mid_k GROUP BY 1".into(),
        ),
        (
            true,
            "SELECT mid.t, count(*) FROM big, mid LEFT JOIN small ON small.id = mid.small_id WHERE small.n = big.n GROUP BY 1".into(),
        ),
        (
            true,
            "SELECT mid.t, count(small.id) FROM big, mid LEFT JOIN small ON small.id = mid.small_id WHERE mid.k = big.mid_k GROUP BY 1".into(),
        ),
        (
            false,
            "SELECT mid.t, count(small.id) FROM big, mid FULL JOIN small ON small.id = mid.small_id WHERE mid.k = big.mid_k GROUP BY 1".into(),
        ),
        // The primary key stands for the other columns.
        (
            true,
            format!("SELECT mid.t, mid.n, sum(big.n) + 1 FROM big JOIN mid {on} GROUP BY mid.id"),
        ),
        (
            true,
            format!("SELECT big.t, mid.t FROM big LEFT JOIN mid {on} GROUP BY 1, 2"),
        ),
        (
            true,
            format!(
                "SELECT upper(mid.t) || '!', count(*) FROM big JOIN mid {on} GROUP BY mid.t HAVING max(big.id) > 3500"
            ),
        ),
        (
            true,
            format!(
                "SELECT count(*), sum(big.n), min(mid.t) FROM big JOIN mid {on} WHERE big.n > 1000 OR mid.n > 1000"
            ),
        ),
        // All of these conditions make it an inner join.
        (
            true,
            format!("SELECT count(*) FROM mid LEFT JOIN big {on} WHERE big.n < 15"),
        ),
        (
            false,
            format!("SELECT count(*) FROM mid LEFT JOIN big {on}"),
        ),
        (
            false,
            format!("SELECT count(*) FROM big RIGHT JOIN mid {on}"),
        ),
        (
            false,
            format!("SELECT count(*) FROM big FULL JOIN mid {on}"),
        ),
        (false, "SELECT count(*) FROM big JOIN mid USING (n)".into()),
        (
            false,
            "SELECT count(*) FROM big JOIN mid ON mid.f = big.f".into(),
        ),
        (false, "SELECT count(*) FROM small CROSS JOIN mid".into()),
        // Both are small.
        (
            false,
            "SELECT count(*) FROM small JOIN mid ON small.id = mid.small_id".into(),
        ),
        (
            false,
            format!("SELECT count(DISTINCT big.n) FROM big JOIN mid {on}"),
        ),
        (
            false,
            format!("SELECT count(*) FILTER (WHERE big.n > 3) FROM big JOIN mid {on}"),
        ),
        (
            false,
            format!("SELECT string_agg(big.t, ',') IS NULL FROM big JOIN mid {on}"),
        ),
        (
            false,
            format!(
                "SELECT mid.t, rank() OVER (ORDER BY count(*)) FROM big JOIN mid {on} GROUP BY 1"
            ),
        ),
        (
            false,
            format!("SELECT (SELECT max(id) FROM small) + count(*) FROM big JOIN mid {on}"),
        ),
        (
            false,
            format!("SELECT count(*) FROM big JOIN mid {on} WHERE big.n IN (SELECT n FROM small)"),
        ),
        // A few rows are looked up.
        (
            false,
            format!("SELECT count(*) FROM big JOIN mid {on} WHERE big.id = 7"),
        ),
        (
            false,
            format!("SELECT count(*) FROM big JOIN mid {on} WHERE big.id IN (7, 9)"),
        ),
        (
            false,
            format!("SELECT count(*) FROM big JOIN mid {on} WHERE big.id % 500 = 7"),
        ),
    ] {
        assert_eq!(compare(&mut s, &sql).0, is_grouped, "{sql}");
    }
    // With an index, a few rows are looked up. Not if they are many.
    s.execute_sql(
        "ALTER TABLE big ADD COLUMN half INT; UPDATE big SET half = id % 2;
         CREATE INDEX ON big (at); CREATE INDEX ON big (half); CREATE INDEX ON mid (small_id)",
    )
    .unwrap();
    for (is_grouped, condition) in [
        (false, "big.at = '2024-01-05'"),
        (false, "at = '2024-01-05' AND big.n > 0"),
        (false, "mid.small_id = 7"),
        (true, "big.half = 1"),
        (true, "half = 1 AND mid.n > 0"),
    ] {
        let sql = format!("SELECT count(*) FROM big JOIN mid {on} WHERE {condition}");
        assert_eq!(compare(&mut s, &sql).0, is_grouped, "{sql}");
    }
    // Wrong queries.
    for (code, sql) in [
        (
            "42803",
            format!("SELECT big.t, count(*) FROM big JOIN mid {on} GROUP BY mid.t"),
        ),
        (
            "42702",
            format!("SELECT t, count(*) FROM big JOIN mid {on} GROUP BY 1"),
        ),
        (
            "42703",
            format!("SELECT count(nope) FROM big JOIN mid {on}"),
        ),
        ("42883", format!("SELECT sum(big.t) FROM big JOIN mid {on}")),
        (
            "22012",
            format!("SELECT sum(1 / (big.n - 3)) FROM big JOIN mid {on}"),
        ),
    ] {
        assert_eq!(compare(&mut s, &sql).1.unwrap_err(), code, "{sql}");
    }
}

/// Not even the last digit depends on which thread was faster.
#[test]
fn a_sum_of_floats_is_the_same_each_time() {
    let mut s = with_tables();
    s.execute_sql("UPDATE big SET f = 1.0 / id + id * 1e10 WHERE id % 3 = 0")
        .unwrap();
    let sql =
        "SELECT small.name, sum(big.f), avg(big.f) FROM big JOIN small ON small.id = big.small_id
               WHERE big.f IS NOT NULL AND big.f <> 'NaN' GROUP BY 1";
    let mut rows = || format!("{:?}", s.execute_sql(sql).unwrap().last().unwrap().rows);
    let first = rows();
    for _ in 0..20 {
        assert_eq!(rows(), first);
    }
    assert_eq!(GROUPED.get(), 21);
}

#[test]
fn a_column_that_was_not_read_is_noticed() {
    let mut s = with_tables();
    let sql = "SELECT mid.t, mid.f, big.n, count(big.code), sum(small.n) FROM big JOIN mid ON mid.k = big.mid_k
               LEFT JOIN small ON small.id = big.small_id WHERE big.at > '2024-01-03' AND mid.code <> '4'
               GROUP BY mid.t, mid.f, big.n";
    let (is_grouped, want) = compare(&mut s, sql);
    assert!(is_grouped);
    for column in ["t", "f", "n", "code", "k", "mid_k", "at", "small_id", "id"] {
        s.forget_column = Some(column.into());
        let (found, _) = run(&mut s, sql);
        assert_eq!(found, want, "{column}");
        assert!(!s.missed_column.take().is_empty(), "{column}");
        s.forget_column = None;
    }
}

/// Two transactions that read what the other one writes cannot both commit.
#[test]
fn serializable_transactions_note_what_they_read() {
    let mut a = with_tables();
    let mut b = Session::new(a.store().clone(), "main");
    let sql = "SELECT mid.t, count(*) FROM big JOIN mid ON mid.k = big.mid_k GROUP BY 1";
    for table in ["big", "mid"] {
        let before = GROUPED.get();
        for s in [&mut a, &mut b] {
            s.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
            s.execute_sql(sql).unwrap();
        }
        assert_eq!(GROUPED.get() - before, 2);
        a.execute_sql(&format!("INSERT INTO {table} (id) VALUES (10001); COMMIT"))
            .unwrap();
        b.execute_sql(&format!("INSERT INTO {table} (id) VALUES (10002)"))
            .unwrap();
        assert_eq!(b.execute_sql("COMMIT").unwrap_err().sqlstate(), "40001");
        b.execute_sql("ROLLBACK").unwrap();
    }
    // Only a range of an index was read.
    a.execute_sql("CREATE INDEX ON big (n)").unwrap();
    let sql = "SELECT count(*) FROM big JOIN mid ON mid.k = big.mid_k WHERE big.n < 9";
    assert!(compare(&mut a, sql).0);
    a.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE").unwrap();
    assert!(!compare(&mut a, sql).0);
}

/// What a transaction reads can fail another one, so it has to be what the usual way reads.
#[test]
fn a_serializable_transaction_reads_no_more_than_before() {
    let mut s = with_tables();
    s.execute_sql(
        "CREATE TABLE a (id INT PRIMARY KEY, n INT); INSERT INTO a SELECT i, 5 FROM generate_series(1, 2500) i;
         CREATE TABLE b (id INT PRIMARY KEY, n INT, k INT); INSERT INTO b SELECT i, 5, i FROM generate_series(1, 300) i;
         CREATE TABLE c (id INT PRIMARY KEY, k INT); INSERT INTO c SELECT i, -i FROM generate_series(1, 300) i",
    )
    .unwrap();
    let mut reads = |level: &str, sql: &str, is_off: bool| {
        s.execute_sql(&format!("BEGIN ISOLATION LEVEL {level}; SAVEPOINT here"))
            .unwrap();
        IS_OFF.set(is_off);
        let (found, count) = run(&mut s, sql);
        IS_OFF.set(false);
        let tx = s.tx.as_ref().unwrap();
        let mut ranges = tx.read_ranges.take();
        let keys = tx.read_keys.take();
        s.execute_sql("ROLLBACK").unwrap();
        ranges.sort();
        (count, ranges, keys, found.is_ok())
    };
    let mut random = Random(0x2545_f491_4f6c_dd1d);
    let mut grouped = 0;
    for _ in 0..150 {
        let (from, tables) = random_from(&mut random);
        let is_first = !from.contains(" WHERE ");
        let table = tables[random.below(tables.len())];
        let condition = random.pick(CONDITIONS[table]);
        let word = if is_first { "WHERE" } else { "AND" };
        let sql = format!("SELECT count(*) FROM {from} {word} {condition}");
        let (count, ranges, keys, _) = reads("SERIALIZABLE", &sql, false);
        let (_, want, want_keys, is_ok) = reads("SERIALIZABLE", &sql, true);
        // One that fails ends early.
        if is_ok {
            assert!(!want.is_empty(), "{sql}");
            assert_eq!((ranges, keys), (want, want_keys), "{sql}");
        }
        grouped += count;
    }
    assert!(grouped > 10, "{grouped}");
    // All other levels don't note what they read.
    let sql = "SELECT count(*) FROM big JOIN small ON small.id = big.small_id";
    assert_eq!(reads("REPEATABLE READ", sql, false).0, 1);
    assert_eq!(reads("SERIALIZABLE", sql, false).0, 0);
    // This gives up after it has read all tables, as the pairs of the first two come to nothing.
    let sql = "SELECT count(*) FROM a JOIN b ON b.n = a.n JOIN c ON c.k = b.k";
    let (count, ranges, ..) = reads("SERIALIZABLE", sql, false);
    assert_eq!((count, ranges), (0, reads("SERIALIZABLE", sql, true).1));
}

/// With a `LEFT JOIN`, a condition on one table stays in `ON`. The usual way looks up its rows by it.
#[test]
fn a_condition_of_on_that_finds_one_row() {
    let mut a = with_tables();
    let mut b = Session::new(a.store().clone(), "main");
    for (table, from) in [
        (
            "small",
            "big LEFT JOIN small ON big.n = small.n AND small.id = 5",
        ),
        (
            "mid",
            "big JOIN mid ON big.mid_k = mid.k AND mid.id = 5 LEFT JOIN small ON small.n = big.n",
        ),
        (
            "small",
            "big LEFT JOIN small ON big.n = small.n AND small.id < 5",
        ),
    ] {
        let sql = format!("SELECT count(*), count(small.id) FROM {from}");
        for s in [&mut a, &mut b] {
            s.execute_sql("BEGIN ISOLATION LEVEL SERIALIZABLE; SAVEPOINT here")
                .unwrap();
            assert!(!compare(s, &sql).0, "{sql}");
        }
        // Both add a row that the other one has not looked for.
        for (s, id) in [(&mut a, 10001), (&mut b, 10002)] {
            s.execute_sql(&format!("INSERT INTO {table} (id) VALUES ({id}); COMMIT"))
                .unwrap();
        }
        a.execute_sql(&format!("DELETE FROM {table} WHERE id > 10000"))
            .unwrap();
    }
    // Here, all of the table has to be read.
    let sql = "SELECT count(*), count(small.id) FROM big LEFT JOIN small ON big.n = small.n AND small.name <> 's5'";
    assert!(compare(&mut a, sql).0);
}

/// Each part has all groups. After they are put together, only one of them counts.
#[test]
fn groups_that_several_parts_have_count_once() {
    let names = [(None, "t".to_string()), (None, "n".to_string())];
    let column = |name: &str| Expr::Identifier(name.into());
    let max = Expr::Function {
        name: "max".into(),
        args: vec![column("t")],
        distinct: false,
        over: None,
        filter: None,
        order_by: Vec::new(),
        function_id: None,
    };
    let env = RowEnv::empty(&[], "main");
    let of = (&names[..], &[DataType::Text, DataType::Int4][..]);
    let aggregates = [aggregate_of(&max, of, &[], &env).unwrap()];
    let exprs = vec![row_expr(&column("t"), &names, &[]).unwrap()];
    let kind = KeyKind::of(&exprs, of.1);
    let by = GroupBy::Values {
        exprs,
        kept: vec![0],
        kind,
    };
    let part = || {
        let mut groups = Groups::new(&by, &aggregates);
        for i in 0..500 {
            let row = [
                Value::Text(format!("{i} {}", "wide ".repeat(50))),
                Value::Int64(i),
            ];
            let matches = Matches::default();
            let group = groups.find(&by, &aggregates, &matches, &row, &env).unwrap();
            groups.add(group, &aggregates, &row, &env).unwrap();
        }
        groups
    };
    let (mut all, one) = (part(), part());
    for _ in 0..7 {
        all.merge(part(), &aggregates, &Interrupt::default(), true)
            .unwrap();
    }
    assert_eq!((all.len, all.size()), (500, one.size()));
    // Key is stored once in the index (no duplicate copy in `values`) plus once in `max(t)`.
    assert!(one.size() > 500 * 2 * 250);
    assert!(one.size() < 500 * 3 * 250);
}

/// Its condition is in no `ON`, and there may be another one to join by.
#[test]
fn a_natural_join_keeps_its_condition() {
    let mut s = with_tables();
    s.execute_sql(
        "CREATE TABLE many (id INT PRIMARY KEY, k INT, x INT);
         INSERT INTO many SELECT i, i % 50, i % 40 FROM generate_series(1, 60000) i;
         CREATE TABLE few (k INT, y INT); INSERT INTO few SELECT i, i FROM generate_series(1, 30) i",
    )
    .unwrap();
    let from = "FROM many NATURAL JOIN few WHERE many.x = few.y";
    let count = "(SELECT count(*) FROM many WHERE k = x AND k BETWEEN 1 AND 30)";
    let want = run(&mut s, &format!("SELECT {count}")).0;
    let (is_grouped, found) = compare(&mut s, &format!("SELECT count(*) {from}"));
    assert_eq!((is_grouped, found), (false, want));
}

/// Then the usual way looks up the few rows that match, see `filtered_first`.
#[test]
fn a_filter_that_only_some_parts_of_the_table_meet() {
    let mut s = with_tables();
    let from = "FROM big JOIN small ON small.id = big.small_id";
    for (is_grouped, condition) in [
        // The first 300 of 4,000 rows, the last ones, and some in between.
        (false, "big.at < '2024-01-13 12:00'"),
        (false, "big.at > '2024-06-04'"),
        (false, "big.at BETWEEN '2024-03-10' AND '2024-03-20'"),
        (false, "big.id % 50 = 3"),
        (true, "big.at < '2024-05-01'"),
        (true, "big.at > '2024-02-01'"),
        (true, "big.id % 5 = 3"),
    ] {
        let sql = format!("SELECT small.name, count(*) {from} WHERE {condition} GROUP BY 1");
        let (found, rows) = compare(&mut s, &sql);
        assert_eq!(found, is_grouped, "{sql}");
        assert!(!rows.unwrap().is_empty(), "{sql}");
    }
}

/// Such a query is not tried in one way and then in the other, as that would call `nextval` twice.
#[test]
fn a_select_list_with_effects_runs_once() {
    let mut s = with_tables();
    s.execute_sql(
        "CREATE SEQUENCE s;
         CREATE FUNCTION next() RETURNS BIGINT LANGUAGE sql AS $$ SELECT nextval('s') $$",
    )
    .unwrap();
    let from = "FROM big JOIN small ON small.id = big.small_id GROUP BY small.id";
    let sql = format!("SELECT small.id, 1 / (small.id - 60) {from}");
    let (is_grouped, found) = compare(&mut s, &sql);
    assert!(is_grouped);
    assert_eq!(found.unwrap_err(), "22012");
    let mut last = 0;
    for call in ["nextval('s')", "next()"] {
        for (rest, most) in [("count(*)", 60), ("1 / (small.id - 60)", 60)] {
            let (_, count) = run(&mut s, &format!("SELECT {call}, {rest} {from}"));
            assert_eq!(count, 0, "{call}");
            let res = s.execute_sql("SELECT nextval('s')").unwrap();
            let next = res[0].rows[0][0].as_i64().unwrap().unwrap();
            assert!((1..=most).contains(&(next - last - 1)), "{call}, {rest}");
            last = next;
        }
    }
}

/// These have several groups for one row.
#[test]
fn grouping_sets_keep_the_usual_way() {
    let mut s = with_tables();
    let from = "FROM big JOIN small ON small.id = big.small_id";
    for (is_grouped, rest) in [
        (true, "GROUP BY small.name, small.n"),
        (false, "GROUP BY (small.name, small.n)"),
        (false, "GROUP BY ROLLUP (small.name, small.n)"),
        (false, "GROUP BY CUBE (small.name, small.n)"),
        (false, "GROUP BY small.name, ROLLUP (small.n)"),
        (
            false,
            "GROUP BY GROUPING SETS ((small.name), (small.n), ())",
        ),
        (false, "GROUP BY DISTINCT small.name, small.n"),
        (
            false,
            "GROUP BY small.name, small.n HAVING GROUPING(small.n) = 0",
        ),
        (
            false,
            "GROUP BY small.name, small.n ORDER BY GROUPING(small.n), 1",
        ),
    ] {
        let sql = format!("SELECT small.name, small.n, count(*), sum(big.n) {from} {rest}");
        let (found, rows) = compare(&mut s, &sql);
        assert_eq!(found, is_grouped, "{sql}");
        assert!(rows.unwrap().len() > 17, "{sql}");
    }
    let sql = format!("SELECT small.n, GROUPING(small.n), count(*) {from} GROUP BY small.n");
    assert!(!compare(&mut s, &sql).0);
}

/// Then the usual way looks up the rows of the large table by those that are left of the other one. An
/// `ILIKE` is not compiled, so the threads have to check it in another way.
#[test]
fn a_filter_on_another_table() {
    let mut s = with_tables();
    s.execute_sql(
        "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, city TEXT);
         INSERT INTO users SELECT i, CASE WHEN i % 1000 = 5 THEN 'Anna ' ELSE 'Person ' END || i, 'c' || i % 9
         FROM generate_series(1, 20000) i;
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT, other_id INT);
         INSERT INTO orders SELECT i, 1 + i % 20000, 1 + i % 20000 FROM generate_series(1, 50000) i;
         CREATE INDEX ON orders (user_id)",
    )
    .unwrap();
    for (is_grouped, column, condition) in [
        (false, "user_id", "u.name ILIKE 'anna%'"),
        (false, "user_id", "u.name < 'B'"),
        (true, "user_id", "u.name ILIKE 'p%'"),
        // Without an index, all of the large table has to be read.
        (true, "other_id", "u.name ILIKE 'anna%'"),
        (true, "other_id", "u.name < 'B'"),
        // These are too many to look up their rows, with an index or without.
        (true, "user_id", "u.id % 20 = 3"),
        (true, "other_id", "u.id % 20 = 3"),
        // Without any user, there is nothing to read.
        (true, "other_id", "u.name ILIKE 'nobody%'"),
    ] {
        let sql = format!(
            "SELECT u.city, count(*) FROM orders o JOIN users u ON u.id = o.{column}
             WHERE {condition} GROUP BY u.city"
        );
        let (found, rows) = compare(&mut s, &sql);
        assert_eq!(found, is_grouped, "{sql}");
        let has_rows = !condition.contains("nobody");
        assert_eq!(!rows.unwrap().is_empty(), has_rows, "{sql}");
        if !has_rows {
            let [none, all] = ["nobody", "p"].map(|name| {
                subquery::FOLDED.take();
                run(&mut s, &sql.replace("nobody", name)).0.unwrap();
                subquery::FOLDED.take()
            });
            assert!(none < all / 2, "read about {none} rows of {all}");
        }
    }
}

/// A key that both tables have is taken from the smaller one, so that not each thread needs all groups.
#[test]
fn a_foreign_key_is_grouped_by_the_other_table() {
    let mut s = with_tables();
    s.execute_sql("ALTER TABLE big ALTER COLUMN small_id TYPE INT")
        .unwrap();
    let on = "ON small.id = big.small_id";
    for sql in [
        format!("SELECT big.small_id, count(*) FROM big JOIN small {on} GROUP BY 1"),
        format!(
            "SELECT big.small_id % 7, max(big.t) FROM big JOIN small {on} GROUP BY big.small_id % 7"
        ),
        format!(
            "SELECT big.small_id, small.name, sum(big.n) FROM big JOIN small {on} GROUP BY 1, 2"
        ),
        // Not here, as it can be NULL there.
        format!("SELECT big.small_id, count(*) FROM big LEFT JOIN small {on} GROUP BY 1"),
    ] {
        let (is_grouped, rows) = compare(&mut s, &sql);
        assert!(is_grouped, "{sql}");
        assert!(rows.unwrap().len() >= 7, "{sql}");
    }
}

#[test]
fn growth_of_groups_is_estimated() {
    // Of 125,000 rows, 7,800 were read.
    let groups = |of: f64| {
        let after = |rows: f64| (of * (1.0 - (-rows / of).exp())) as usize;
        let expected = expected_groups(7_800, after(3_900.0), after(7_800.0), 125_000);
        (expected, after(125_000.0) as f64)
    };
    for of in [10.0, 1_000.0, 20_000.0, 100_000.0, 1e6] {
        let (expected, want) = groups(of);
        assert!((expected / want - 1.0).abs() < 0.1, "{expected} for {want}");
    }
    // Ten rows for each group, one after the other.
    let expected = expected_groups(7_800, 390, 780, 125_000);
    assert!((expected / 12_500.0 - 1.0).abs() < 0.01, "{expected}");
    // Each row has its own.
    assert!(expected_groups(7_800, 3_900, 7_800, 125_000) > 120_000.0);
}
