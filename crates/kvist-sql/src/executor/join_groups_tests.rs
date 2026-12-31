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
            true,
            format!("SELECT count(*) FILTER (WHERE big.n > 3) FROM big JOIN mid {on}"),
        ),
        (
            false,
            format!("SELECT string_agg(big.t, ',') IS NULL FROM big JOIN mid {on}"),
        ),
        (
            true,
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

/// `Held` / `JOIN_MEMORY` counts the exact size of typed `HashedRows` (unique vs duplicate keys,
/// omitted vs retained key columns, wide duplicate text strings, UUID, and multi-column keys).
#[test]
fn hashed_rows_held_matches_real_size_and_frees_on_drop() {
    use super::super::hashed_rows::HashedIndex;

    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "SET statement_timeout = '30s';
         CREATE TABLE hr_uniq (id INT PRIMARY KEY, k8 BIGINT, v INT);
         INSERT INTO hr_uniq SELECT i, i::bigint * 10000000000, i * 3 FROM generate_series(1, 2000) i;
         CREATE TABLE hr_dup (id INT PRIMARY KEY, k INT, t TEXT, u UUID, v INT);
         INSERT INTO hr_dup SELECT
             i,
             i % 200,
             (i % 200)::text || ' ' || repeat('wide ', 50),
             md5((i % 200)::text)::uuid,
             i % 50
         FROM generate_series(1, 2000) i;
         CREATE TABLE hr_big (id INT PRIMARY KEY, k INT, k8 BIGINT, t TEXT, u UUID, v INT);
         INSERT INTO hr_big SELECT
             i,
             i % 200,
             (i % 200)::bigint * 10000000000,
             (i % 200)::text || ' ' || repeat('wide ', 50),
             md5((i % 200)::text)::uuid,
             i % 50
         FROM generate_series(1, 6000) i;",
    )
    .unwrap();

    let build_step = |sql: &str, keep_key: bool| {
        let stmt = crate::parser::parse_sql(sql).unwrap().pop().unwrap();
        let Statement::Query(q) = stmt else {
            panic!("expected query");
        };
        let SetExpr::Select(sel) = q.body else {
            panic!("expected select");
        };
        let ctes = CteMap::new();
        let tables = s.tables_of_join(&sel, &ctes).unwrap().unwrap();
        let driving = largest_table(&tables).unwrap();
        let mut plan = s
            .plan_join(&sel, tables, driving, &[], &ctes)
            .unwrap()
            .unwrap();
        plan.is_grouped = true;
        let mut needed = plan.needed();
        let wanted = plan.wanted(&needed);
        let mut keep = needed.clone();
        if keep_key {
            keep = wanted.clone();
        }
        let held = Held::default();
        let steps = s
            .hash_tables(plan, (&mut needed, &wanted, &keep), &[], &held)
            .unwrap()
            .unwrap();
        let rows = &steps.steps[0].rows;
        assert_eq!(
            held.now(),
            rows.size(),
            "Held must equal HashedRows::size() for {sql}"
        );
        (
            rows.size(),
            rows.len(),
            rows.next.len(),
            matches!(rows.first, HashedIndex::Int32s(_)),
            matches!(rows.first, HashedIndex::Ints(_)),
            matches!(rows.first, HashedIndex::Texts(_)),
            matches!(rows.first, HashedIndex::Uuids(_)),
            matches!(rows.first, HashedIndex::Any(_)),
        )
    };

    // 1. Unique INT4 key with omitted key column: lazy `next` stays empty, compact `Int32s`
    // index (9 B/slot) + 4-byte `Int32s` `v` column.
    let (size_u, len_u, next_u, is_i32, _, _, _, _) = build_step(
        "SELECT count(*), sum(r.v) FROM hr_big b JOIN hr_uniq r ON r.id = b.k",
        false,
    );
    assert!(is_i32);
    assert_eq!((len_u, next_u), (2000, 0));
    assert!(
        size_u < 2000 * 48,
        "compact unique Int32 HashedRows too large: {size_u}"
    );

    // 1b. BIGINT (INT8) key uses 64-bit `Ints` index.
    let (_, _, _, _, is_i64, _, _, _) = build_step(
        "SELECT count(*), sum(r.v) FROM hr_big b JOIN hr_uniq r ON r.k8 = b.k8",
        false,
    );
    assert!(is_i64);

    // 2. Duplicate INT4 key: `next` allocated (2000 entries).
    let (_, len_d, next_d, is_i32_d, _, _, _, _) = build_step(
        "SELECT count(*), sum(r.v) FROM hr_big b JOIN hr_dup r ON r.k = b.k",
        false,
    );
    assert!(is_i32_d);
    assert_eq!((len_d, next_d), (2000, 2000));

    // 3. Duplicate wide TEXT keys (200 distinct 255-byte strings across 2000 rows):
    // when key column is dropped, duplicate strings are freed so only ~200 strings remain.
    let (size_t_drop, _, _, _, _, is_txt_drop, _, _) = build_step(
        "SELECT count(*), sum(r.v) FROM hr_big b JOIN hr_dup r ON r.t = b.t",
        false,
    );
    let (size_t_keep, _, _, _, _, is_txt_keep, _, _) = build_step(
        "SELECT count(*), sum(r.v) FROM hr_big b JOIN hr_dup r ON r.t = b.t",
        true,
    );
    assert!(is_txt_drop && is_txt_keep);
    assert!(
        size_t_drop < size_t_keep / 2,
        "dropped duplicate text keys should use far less memory: drop={size_t_drop} keep={size_t_keep}"
    );
    assert!(size_t_drop > 200 * 250);

    // 4. UUID key and multi-column (`Any`) key.
    let (_, _, _, _, _, _, is_uuid, _) = build_step(
        "SELECT count(*), sum(r.v) FROM hr_big b JOIN hr_dup r ON r.u = b.u",
        false,
    );
    assert!(is_uuid);
    let (_, _, _, _, _, _, _, is_any) = build_step(
        "SELECT count(*), sum(r.v) FROM hr_big b JOIN hr_dup r ON r.k = b.k AND r.v = b.v",
        false,
    );
    assert!(is_any);

    // 5. `MemoryTracker` / `QueryMemoryBudget` (`work_mem`) tracks the typed `HashedRows` table
    // via `Held`, releases all bytes on drop, and rejects builds that exceed `work_mem`.
    {
        let budget = crate::memory::QueryMemoryBudget::new(
            crate::interrupt::BranchTier::Protected,
            16 * 1024 * 1024,
            None,
            None,
        );
        let _guard = crate::memory::enter_query(Arc::clone(&budget));
        let sql = "SELECT count(*), sum(r.v) FROM hr_big b JOIN hr_uniq r ON r.id = b.k";
        let stmt = crate::parser::parse_sql(sql).unwrap().pop().unwrap();
        let Statement::Query(q) = stmt else {
            panic!("expected query");
        };
        let SetExpr::Select(sel) = q.body else {
            panic!("expected select");
        };
        let ctes = CteMap::new();
        let tables = s.tables_of_join(&sel, &ctes).unwrap().unwrap();
        let driving = largest_table(&tables).unwrap();
        let mut plan = s
            .plan_join(&sel, tables, driving, &[], &ctes)
            .unwrap()
            .unwrap();
        plan.is_grouped = true;
        let mut needed = plan.needed();
        let wanted = plan.wanted(&needed);
        let keep = needed.clone();
        {
            let held = Held::default();
            let steps = s
                .hash_tables(plan, (&mut needed, &wanted, &keep), &[], &held)
                .unwrap()
                .unwrap();
            let sz = steps.steps[0].rows.size() as u64;
            assert_eq!(budget.used_bytes(), sz);
            assert!(budget.peak_bytes() >= sz);
        }
        assert_eq!(budget.used_bytes(), 0);
    }
    {
        // Tight `work_mem` (64 KiB) forces `hash_tables` to reject the >100 KiB typed table and
        // release all bytes cleanly; end-to-end `SET work_mem = '64kB'` surfaces SQLSTATE 53200.
        let tight = crate::memory::QueryMemoryBudget::new(
            crate::interrupt::BranchTier::Protected,
            64 * 1024,
            None,
            None,
        );
        {
            let _guard = crate::memory::enter_query(Arc::clone(&tight));
            let sql = "SELECT count(*), sum(r.v) FROM hr_big b JOIN hr_dup r ON r.t = b.t";
            let stmt = crate::parser::parse_sql(sql).unwrap().pop().unwrap();
            let Statement::Query(q) = stmt else {
                panic!("expected query");
            };
            let SetExpr::Select(sel) = q.body else {
                panic!("expected select");
            };
            let ctes = CteMap::new();
            let tables = s.tables_of_join(&sel, &ctes).unwrap().unwrap();
            let driving = largest_table(&tables).unwrap();
            let mut plan = s
                .plan_join(&sel, tables, driving, &[], &ctes)
                .unwrap()
                .unwrap();
            plan.is_grouped = true;
            let mut needed = plan.needed();
            let wanted = plan.wanted(&needed);
            let keep = wanted.clone();
            let held = Held::default();
            let steps = s
                .hash_tables(plan, (&mut needed, &wanted, &keep), &[], &held)
                .unwrap();
            assert!(steps.is_none(), "64 KiB work_mem must reject wide table");
        }
        assert_eq!(tight.used_bytes(), 0);

        s.execute_sql("SET work_mem = '64kB'").unwrap();
        let err = s
            .execute_sql("SELECT b.t, count(*), sum(r.v) FROM hr_big b JOIN hr_dup r ON r.t = b.t GROUP BY b.t")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "53200");
        s.execute_sql("RESET work_mem").unwrap();
    }
}

/// 3-way differential test (1 thread, multi-thread, general path) covering every join equality
/// type, NULLs, duplicates on both sides, residual ON, WHERE on both sides, LEFT/SEMI/ANTI and
/// non-grouped streaming joins, float/interval fixed parts, promotion, and open transactions.
#[test]
fn three_way_join_equality_types_duplicates_residual_on_where_and_tx() {
    use crate::catalog::encode_row_key;
    use crate::numeric::PgNumeric;
    use crate::types::encode_row;
    use kvist_store::WriteBatch;

    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "SET statement_timeout = '60s';
         CREATE TABLE jr (
             id INT PRIMARY KEY,
             k2 SMALLINT,
             k4 INT,
             k8 BIGINT,
             knum NUMERIC,
             kf FLOAT8,
             kt TEXT,
             kv VARCHAR(32),
             kc CHAR(4),
             ku UUID,
             kts TIMESTAMP,
             ktz TIMESTAMPTZ,
             kd DATE,
             iv INTERVAL,
             val INT,
             fval FLOAT8,
             tag TEXT
         );
         INSERT INTO jr SELECT
             i,
             CASE WHEN i % 11 = 0 THEN NULL ELSE (i % 40)::smallint END,
             CASE WHEN i % 13 = 0 THEN NULL ELSE i % 40 END,
             CASE WHEN i % 17 = 0 THEN NULL ELSE (i % 40)::bigint END,
             CASE i % 6 WHEN 0 THEN NULL WHEN 1 THEN 1.0::numeric WHEN 2 THEN 1.00::numeric ELSE (i % 20)::numeric END,
             CASE i % 7 WHEN 0 THEN NULL WHEN 1 THEN '-0.0'::float8 WHEN 2 THEN 0.0::float8 WHEN 3 THEN 'NaN'::float8 ELSE (i % 20)::float8 END,
             CASE WHEN i % 9 = 0 THEN NULL ELSE 't' || (i % 35) END,
             CASE WHEN i % 9 = 0 THEN NULL ELSE 't' || (i % 35) END,
             CASE i % 3 WHEN 0 THEN 'a' WHEN 1 THEN 'a ' ELSE 'b' END,
             CASE WHEN i % 10 = 0 THEN NULL ELSE md5((i % 35)::text)::uuid END,
             CASE WHEN i % 12 = 0 THEN NULL ELSE '2024-01-01 00:00:00'::timestamp + ((i % 20) * interval '1 day') END,
             CASE WHEN i % 12 = 0 THEN NULL ELSE '2024-01-01 00:00:00+00'::timestamptz + ((i % 20) * interval '1 day') END,
             CASE WHEN i % 12 = 0 THEN NULL ELSE ('2024-01-01'::date + (i % 20)) END,
             CASE WHEN i % 8 = 0 THEN NULL ELSE ((i % 5) * interval '10 minutes') END,
             CASE WHEN i % 5 = 0 THEN NULL ELSE (i % 30) - 10 END,
             CASE i % 5 WHEN 0 THEN 1e16::float8 WHEN 1 THEN -1e16::float8 WHEN 2 THEN 0.1::float8 ELSE (i % 9) * 0.25 END,
             'r' || i
         FROM generate_series(1, 220) i;

         CREATE TABLE jl (
             id INT PRIMARY KEY,
             k2 SMALLINT,
             k4 INT,
             k8 BIGINT,
             knum NUMERIC,
             kf FLOAT8,
             kt TEXT,
             kv VARCHAR(32),
             kc CHAR(4),
             ku UUID,
             kts TIMESTAMP,
             ktz TIMESTAMPTZ,
             kd DATE,
             val INT
         );
         INSERT INTO jl SELECT
             i,
             CASE WHEN i % 19 = 0 THEN NULL ELSE (i % 45)::smallint END,
             CASE WHEN i % 23 = 0 THEN NULL ELSE i % 45 END,
             CASE WHEN i % 29 = 0 THEN NULL ELSE (i % 45)::bigint END,
             CASE i % 6 WHEN 0 THEN NULL WHEN 1 THEN 1.00::numeric WHEN 2 THEN 1.0::numeric ELSE (i % 22)::numeric END,
             CASE i % 7 WHEN 0 THEN NULL WHEN 1 THEN 0.0::float8 WHEN 2 THEN '-0.0'::float8 WHEN 3 THEN 'NaN'::float8 ELSE (i % 22)::float8 END,
             CASE WHEN i % 11 = 0 THEN NULL ELSE 't' || (i % 40) END,
             CASE WHEN i % 11 = 0 THEN NULL ELSE 't' || (i % 40) END,
             CASE i % 3 WHEN 0 THEN 'a  ' WHEN 1 THEN 'a' ELSE 'b ' END,
             CASE WHEN i % 13 = 0 THEN NULL ELSE md5((i % 40)::text)::uuid END,
             CASE WHEN i % 14 = 0 THEN NULL ELSE '2024-01-01 00:00:00'::timestamp + ((i % 22) * interval '1 day') END,
             CASE WHEN i % 14 = 0 THEN NULL ELSE '2024-01-01 00:00:00+00'::timestamptz + ((i % 22) * interval '1 day') END,
             CASE WHEN i % 14 = 0 THEN NULL ELSE ('2024-01-01'::date + (i % 22)) END,
             CASE WHEN i % 7 = 0 THEN NULL ELSE (i % 25) - 5 END
         FROM generate_series(1, 2600) i;",
    )
    .unwrap();

    let fmt = |v: &Value| match v {
        Value::Null => "NULL".to_string(),
        Value::Float64(f) => format!("f64:{:#018x}", f.to_bits()),
        v => v.to_pg_text(),
    };
    let snap = |s: &mut Session, sql: &str| -> Result<Vec<Vec<String>>, String> {
        s.execute_sql(sql)
            .map(|mut out| {
                out.pop()
                    .unwrap()
                    .rows
                    .into_iter()
                    .map(|r| r.iter().map(fmt).collect())
                    .collect()
            })
            .map_err(|e| e.sqlstate().to_string())
    };
    let check_3way = |s: &mut Session, sql: &str| {
        let multi = snap(s, sql);
        let lone = kvist_store::with_single_scan_thread(|| snap(s, sql));
        IS_OFF.set(true);
        let general = snap(s, sql);
        IS_OFF.set(false);
        assert_eq!(lone, multi, "1-thread vs multi-thread mismatch: {sql}");
        assert_eq!(multi, general, "streaming vs general mismatch: {sql}");
    };

    for sql in [
        // INT2 / INT4 / INT8 against each other (typed Ints, duplicates on both sides, match order).
        "SELECT l.k4, count(*), sum(r.val), min(r.tag), max(r.tag) FROM jl l JOIN jr r ON r.k2 = l.k8 GROUP BY l.k4",
        "SELECT r.k8, count(*), sum(l.val), avg(r.val) FROM jl l JOIN jr r ON r.k8 = l.k4 GROUP BY r.k8",
        "SELECT count(*), sum(r.val), sum(l.val) FROM jl l JOIN jr r ON r.id = l.k4",
        // Cross-type numeric / float / -0.0 / 0.0 / NaN / 1.0 vs 1.00.
        "SELECT l.k4, count(*), sum(r.val) FROM jl l JOIN jr r ON r.knum = l.k4 GROUP BY l.k4 ORDER BY 1",
        "SELECT l.k4, count(*), sum(r.val) FROM jl l JOIN jr r ON r.kf = l.k4 GROUP BY l.k4 ORDER BY 1",
        "SELECT r.knum, count(*) FROM jl l JOIN jr r ON r.knum = l.knum GROUP BY r.knum ORDER BY 1",
        "SELECT r.kf, count(*) FROM jl l JOIN jr r ON r.kf = l.kf GROUP BY r.kf ORDER BY 1",
        // Text vs Varchar, Char(n) padding, UUID, Timestamp vs Timestamptz, Date vs Timestamp.
        "SELECT l.kt, count(*), sum(r.val), min(r.tag) FROM jl l JOIN jr r ON r.kv = l.kt GROUP BY l.kt",
        "SELECT l.kc, count(*) FROM jl l JOIN jr r ON r.kc = l.kc GROUP BY l.kc ORDER BY 1",
        "SELECT l.ku, count(*), sum(r.val) FROM jl l JOIN jr r ON r.ku = l.ku GROUP BY l.ku",
        "SELECT l.kts, count(*) FROM jl l JOIN jr r ON r.ktz = l.kts GROUP BY l.kts ORDER BY 1",
        "SELECT l.kd, count(*) FROM jl l JOIN jr r ON r.kts = l.kd GROUP BY l.kd ORDER BY 1",
        // Multi-column join key, LEFT JOIN, residual ON, WHERE on both sides.
        "SELECT l.k4, count(*), count(r.id), sum(r.val) FROM jl l LEFT JOIN jr r ON r.k4 = l.k4 AND r.val > l.val GROUP BY l.k4",
        "SELECT r.kt, count(*), sum(l.val) FROM jl l JOIN jr r ON r.k4 = l.k4 AND r.kt = l.kt WHERE l.val > 0 AND r.val < 15 GROUP BY r.kt",
        // Interval sum/avg (fixed 8-part order).
        "SELECT l.k4 % 5, count(*), sum(r.iv), avg(r.iv) FROM jl l JOIN jr r ON r.k4 = l.k4 GROUP BY 1",
        // SEMI / ANTI and plain streaming join without GROUP BY (exercises HashedRows in stream_join).
        "SELECT l.id, r.tag FROM jl l JOIN jr r ON r.id = l.k4 WHERE l.id <= 100 ORDER BY l.id, r.id",
        "SELECT l.id, r.tag FROM jl l LEFT JOIN jr r ON r.k4 = l.k4 WHERE l.id <= 60 ORDER BY l.id, r.id",
        "SELECT count(*) FROM jl l WHERE EXISTS (SELECT 1 FROM jr r WHERE r.k4 = l.k4)",
        "SELECT count(*) FROM jl l WHERE NOT EXISTS (SELECT 1 FROM jr r WHERE r.k4 = l.k4)",
    ] {
        check_3way(&mut s, sql);
    }

    // Float sum/avg (non-associative 1e16 + 0.1 - 1e16): 1-thread must equal multi-thread bit-for-bit.
    for sql in [
        "SELECT l.k4, sum(r.fval), avg(r.fval) FROM jl l JOIN jr r ON r.k4 = l.k4 GROUP BY l.k4",
        "SELECT r.kt, sum(r.fval) FROM jl l JOIN jr r ON r.kt = l.kt GROUP BY r.kt",
    ] {
        let multi = snap(&mut s, sql);
        let lone = kvist_store::with_single_scan_thread(|| snap(&mut s, sql));
        assert_eq!(
            lone, multi,
            "float join sum/avg 1-thread vs multi-thread: {sql}"
        );
    }

    // Open transaction with pending writes on both tables.
    s.execute_sql(
        "BEGIN;
         INSERT INTO jr (id, k4, kt, val, tag) VALUES (9999, 7, 't7', 1000, 'tx_r');
         UPDATE jl SET val = 77 WHERE id = 10;
         DELETE FROM jl WHERE id = 11;",
    )
    .unwrap();
    check_3way(
        &mut s,
        "SELECT l.k4, count(*), sum(r.val), sum(l.val) FROM jl l JOIN jr r ON r.k4 = l.k4 GROUP BY l.k4",
    );
    check_3way(
        &mut s,
        "SELECT l.kt, count(*), min(r.tag), max(r.tag) FROM jl l JOIN jr r ON r.kt = l.kt GROUP BY l.kt",
    );
    s.execute_sql("ROLLBACK").unwrap();

    // Randomized 3-way differential check (40 queries).
    let mut rng = Random(0x51a7_9b23_c0de_f00d);
    let join_clauses = [
        "JOIN jr r ON r.k4 = l.k4",
        "JOIN jr r ON r.k2 = l.k8",
        "JOIN jr r ON r.kt = l.kt",
        "JOIN jr r ON r.ku = l.ku",
        "JOIN jr r ON r.k4 = l.k4 AND r.kt = l.kt",
        "LEFT JOIN jr r ON r.k4 = l.k4",
        "LEFT JOIN jr r ON r.kt = l.kt AND r.val > l.val",
    ];
    let group_exprs = ["l.k4", "r.k4", "l.kt", "r.kt", "l.k4 % 7", "r.val % 5"];
    let agg_exprs = [
        "count(*)",
        "count(r.val)",
        "sum(l.val)",
        "sum(r.val)",
        "min(r.tag)",
        "max(r.tag)",
    ];
    let wheres = [
        "",
        "WHERE l.val > 0",
        "WHERE r.val IS NOT NULL AND r.val < 10",
        "WHERE l.k4 IS NOT NULL AND r.k4 > 5",
    ];
    for _ in 0..40 {
        let j = rng.pick(&join_clauses);
        let g = rng.pick(&group_exprs);
        let a1 = rng.pick(&agg_exprs);
        let a2 = rng.pick(&agg_exprs);
        let w = rng.pick(&wheres);
        let sql = format!("SELECT {g}, {a1}, {a2} FROM jl l {j} {w} GROUP BY {g}");
        check_3way(&mut s, &sql);
    }

    // Unexpected stored Value kind in a compact Int column (`jr.val`) and in probe column (`jl.k4`).
    let jr_tbl = s.load_table_cached("jr").unwrap().unwrap();
    let jr_key = s.scope_physical_key(&encode_row_key(jr_tbl.id, &[Value::Int64(5)]));
    let mut jr_odd = vec![Value::Null; jr_tbl.columns.len()];
    jr_odd[0] = Value::Int64(5);
    jr_odd[2] = Value::Int64(5);
    jr_odd[6] = Value::Text("t5".into());
    jr_odd[14] = Value::Numeric(PgNumeric::parse("12.5").unwrap()); // unexpected Numeric in INT val
    jr_odd[16] = Value::Text("odd_r".into());
    let mut wb = WriteBatch::new("main");
    wb.put(jr_key, encode_row(&jr_odd));
    let jl_tbl = s.load_table_cached("jl").unwrap().unwrap();
    let jl_key = s.scope_physical_key(&encode_row_key(jl_tbl.id, &[Value::Int64(5)]));
    let mut jl_odd = vec![Value::Null; jl_tbl.columns.len()];
    jl_odd[0] = Value::Int64(5);
    jl_odd[2] = Value::Numeric(PgNumeric::parse("5.0").unwrap()); // whole Numeric probing Ints index
    jl_odd[13] = Value::Int64(9);
    wb.put(jl_key, encode_row(&jl_odd));
    s.store().commit(wb).unwrap();

    check_3way(
        &mut s,
        "SELECT r.k4, count(*), sum(r.val) FROM jl l JOIN jr r ON r.k4 = l.k4 GROUP BY r.k4",
    );
}

/// Edge-case differential test for `HashedIndex::Int32s` and `HashedCol::Int32s`:
/// `i32::MIN/MAX`, `NULL`s, `INT4` joined with `INT8` probe values outside `i32` (including
/// modulo-2^32 wraparound traps), out-of-range `i64` promotion in build key & value columns,
/// and early pre-scan bailout when `work_mem` headroom cannot fit the estimated build peak.
#[test]
fn int32_hashed_rows_edges_promotion_and_early_fallback() {
    use crate::catalog::encode_row_key;
    use crate::types::encode_row;
    use kvist_store::WriteBatch;

    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "SET statement_timeout = '30s';
         CREATE TABLE i32_r (id INT PRIMARY KEY, k4 INT, v4 INT);
         INSERT INTO i32_r VALUES
             (1, -2147483648, -2147483648),
             (2, 2147483647, 2147483647),
             (3, 0, NULL),
             (4, -1, 42),
             (5, 5, 100),
             (6, NULL, 999);
         INSERT INTO i32_r SELECT i, i % 100, CASE WHEN i % 7 = 0 THEN NULL ELSE i % 50 END
         FROM generate_series(7, 400) i;

         CREATE TABLE i64_l (id INT PRIMARY KEY, k8 BIGINT, v INT);
         INSERT INTO i64_l VALUES
             (1, -2147483648, 1),
             (2, 2147483647, 2),
             (3, 2147483648, 3),
             (4, -2147483649, 4),
             (5, 4294967301, 5),
             (6, -4294967291, 6),
             (7, 5, 7),
             (8, 0, 8),
             (9, -1, 9),
             (10, NULL, 10);
         INSERT INTO i64_l SELECT
             i,
             CASE i % 6
                 WHEN 0 THEN 2147483648::bigint + (i % 20)
                 WHEN 1 THEN -2147483649::bigint - (i % 20)
                 WHEN 2 THEN 4294967296::bigint + (i % 100)
                 WHEN 3 THEN NULL
                 ELSE (i % 100)::bigint
             END,
             i % 30
         FROM generate_series(11, 5000) i;",
    )
    .unwrap();

    // Verify `Int4` build joined with `Int8` probe: i32::MIN/MAX match, NULLs don't match,
    // out-of-range i64 and `(1<<32) + k` wraparound traps do NOT match.
    for sql in [
        "SELECT l.k8, count(*), sum(r.v4) FROM i64_l l JOIN i32_r r ON r.k4 = l.k8 GROUP BY l.k8 ORDER BY 1",
        "SELECT l.k8, count(*), count(r.id), sum(r.v4) FROM i64_l l LEFT JOIN i32_r r ON r.k4 = l.k8 GROUP BY l.k8 ORDER BY 1",
        "SELECT l.id, r.v4 FROM i64_l l JOIN i32_r r ON r.k4 = l.k8 WHERE l.id <= 10 ORDER BY l.id, r.id",
    ] {
        let (grouped, found) = compare(&mut s, sql);
        if sql.contains("GROUP BY") {
            assert!(grouped, "{sql}");
        }
        let rows = found.unwrap();
        assert!(!rows.is_empty(), "{sql}");
    }
    // Explicitly assert out-of-range / wraparound probe rows (ids 3, 4, 5, 6, 10) yield 0 matches.
    let res = s
        .execute_sql(
            "SELECT count(*) FROM i64_l l JOIN i32_r r ON r.k4 = l.k8 WHERE l.id IN (3, 4, 5, 6, 10)",
        )
        .unwrap();
    assert_eq!(res[0].rows[0][0], Value::Int64(0));

    // Promote `HashedCol::Int32s -> Ints` (out-of-range value) and `HashedIndex::Int32s -> Ints`
    // (out-of-range key) from legacy/unvalidated storage; verify exact match against general path.
    let r_tbl = s.load_table_cached("i32_r").unwrap().unwrap();
    let mut wb = WriteBatch::new("main");
    let big_key: i64 = (1i64 << 32) + 5; // 4294967301, matches i64_l.id = 5!
    let big_val: i64 = 5_000_000_000;
    wb.put(
        s.scope_physical_key(&encode_row_key(r_tbl.id, &[Value::Int64(401)])),
        encode_row(&[
            Value::Int64(401),
            Value::Int64(big_key),
            Value::Int64(big_val),
        ]),
    );
    s.store().commit(wb).unwrap();

    for sql in [
        "SELECT l.k8, count(*), sum(r.v4) FROM i64_l l JOIN i32_r r ON r.k4 = l.k8 GROUP BY l.k8 ORDER BY 1",
        "SELECT count(*), sum(r.v4) FROM i64_l l JOIN i32_r r ON r.k4 = l.k8 WHERE l.k8 = 4294967301",
    ] {
        let (_, found) = compare(&mut s, sql);
        let rows = found.unwrap();
        assert!(!rows.is_empty(), "{sql}");
    }
    let res = s
        .execute_sql(
            "SELECT count(*), sum(r.v4) FROM i64_l l JOIN i32_r r ON r.k4 = l.k8 WHERE l.k8 = 4294967301",
        )
        .unwrap();
    assert_eq!(res[0].rows[0][0], Value::Int64(1));
    assert_eq!(res[0].rows[0][1], Value::Int64(big_val));

    // Early pre-scan bailout: a tight QueryMemoryBudget rejects the build before scanning and
    // leaves zero reserved bytes in the budget.
    let tight = crate::memory::QueryMemoryBudget::new(
        crate::interrupt::BranchTier::Protected,
        1024,
        None,
        None,
    );
    {
        let _guard = crate::memory::enter_query(Arc::clone(&tight));
        let sql = "SELECT count(*), sum(r.v4) FROM i64_l l JOIN i32_r r ON r.k4 = l.k8";
        let stmt = crate::parser::parse_sql(sql).unwrap().pop().unwrap();
        let Statement::Query(q) = stmt else {
            panic!("expected query");
        };
        let SetExpr::Select(sel) = q.body else {
            panic!("expected select");
        };
        let ctes = CteMap::new();
        let tables = s.tables_of_join(&sel, &ctes).unwrap().unwrap();
        let driving = largest_table(&tables).unwrap();
        let mut plan = s
            .plan_join(&sel, tables, driving, &[], &ctes)
            .unwrap()
            .unwrap();
        plan.is_grouped = true;
        let mut needed = plan.needed();
        let wanted = plan.wanted(&needed);
        let keep = needed.clone();
        let held = Held::default();
        let steps = s
            .hash_tables(plan, (&mut needed, &wanted, &keep), &[], &held)
            .unwrap();
        assert!(steps.is_none());
        assert_eq!(held.now(), 0);
    }
    assert_eq!(tight.used_bytes(), 0);
    assert_eq!(tight.peak_bytes(), 0);
}

/// Review regression tests:
/// 1. A transaction deleting 99% of the build table still uses `try_join_groups` under tight
///    `work_mem` (not rejected by stale `rough_size`).
/// 2. Falling back from `Held::add` leaves `GlobalMemoryBudget` OOM and shed counters at 0 and
///    does not shed active `Standard` queries.
/// 3. Merging a promoted part reserves the widest column representation across all parts before
///    allocating so `used <= reserved`.
#[test]
fn tx_delete_99pct_fallback_no_oom_metrics_and_promoted_merge_reservation() {
    use crate::catalog::encode_row_key;
    use crate::numeric::PgNumeric;
    use crate::types::encode_row;
    use kvist_store::WriteBatch;

    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "SET statement_timeout = '30s';
         CREATE TABLE del_r (id INT PRIMARY KEY, v INT);
         INSERT INTO del_r SELECT i, i % 50 FROM generate_series(1, 10000) i;
         CREATE TABLE del_l (id INT PRIMARY KEY, r_id INT, x INT);
         INSERT INTO del_l SELECT i, 1 + (i % 10000), i % 20 FROM generate_series(1, 20000) i;",
    )
    .unwrap();

    // 1. Delete 99% of `del_r` (10,000 -> 100 rows) in an open transaction under `work_mem = 64kB`
    // (too small for 10,000 rows ~240 KiB, plenty for 100 rows ~5 KiB): must still use streaming path.
    s.execute_sql("BEGIN; DELETE FROM del_r WHERE id > 100;")
        .unwrap();
    let sql = "SELECT r.id % 5, count(*), sum(r.v), sum(l.x) FROM del_l l JOIN del_r r ON r.id = l.r_id GROUP BY r.id % 5 ORDER BY 1";
    let budget = crate::memory::QueryMemoryBudget::new(
        crate::interrupt::BranchTier::Protected,
        64 * 1024,
        None,
        None,
    );
    let (grouped, found) = {
        let _guard = crate::memory::enter_query(Arc::clone(&budget));
        compare(&mut s, sql)
    };
    assert!(
        grouped,
        "99%-deleted build table must still use streaming join path"
    );
    assert_eq!(found.unwrap().len(), 5);
    assert_eq!(budget.used_bytes(), 0);
    s.execute_sql("ROLLBACK").unwrap();

    // 2. Fallback on `Held::add` leaves `GlobalMemoryBudget` OOM/shed counters at 0 and does not
    // shed active `Standard` queries.
    let global = Arc::new(crate::memory::GlobalMemoryBudget::new(128 * 1024));
    let std_active = crate::memory::QueryMemoryBudget::new(
        crate::interrupt::BranchTier::Standard,
        64 * 1024,
        Some(Arc::clone(&global)),
        None,
    );
    assert!(std_active.try_reserve_direct_no_oom(32 * 1024));
    for tier in [
        crate::interrupt::BranchTier::Protected,
        crate::interrupt::BranchTier::Standard,
    ] {
        let q =
            crate::memory::QueryMemoryBudget::new(tier, 64 * 1024, Some(Arc::clone(&global)), None);
        {
            let _guard = crate::memory::enter_query(Arc::clone(&q));
            let stmt = crate::parser::parse_sql(sql).unwrap().pop().unwrap();
            let Statement::Query(query) = stmt else {
                panic!("expected query");
            };
            let SetExpr::Select(sel) = query.body else {
                panic!("expected select");
            };
            let ctes = CteMap::new();
            let tables = s.tables_of_join(&sel, &ctes).unwrap().unwrap();
            let driving = largest_table(&tables).unwrap();
            let mut plan = s
                .plan_join(&sel, tables, driving, &[], &ctes)
                .unwrap()
                .unwrap();
            plan.is_grouped = true;
            let mut needed = plan.needed();
            let wanted = plan.wanted(&needed);
            let keep = needed.clone();
            let held = Held::default();
            let steps = s
                .hash_tables(plan, (&mut needed, &wanted, &keep), &[], &held)
                .unwrap();
            assert!(steps.is_none(), "64 KiB budget must reject 10k-row build");
            assert_eq!(held.now(), 0);
        }
        assert_eq!(q.used_bytes(), 0);
    }
    let stats = global.stats();
    assert_eq!(stats.oom_rejected_protected_total, 0);
    assert_eq!(stats.oom_rejected_standard_total, 0);
    assert_eq!(stats.standard_shed_total, 0);
    assert!(
        !std_active.is_shed(),
        "fallback must not shed Standard queries"
    );
    std_active.release_direct(32 * 1024);
    assert_eq!(global.stats().used_bytes, 0);

    // 3. Promoted part in a later key range: merge computes the widest column type (`Values`)
    // across all parts BEFORE reserving and allocating, so `used <= reserved` and tight `work_mem`
    // rejects before allocating the 32 B/row `Values` column.
    let r_tbl = s.load_table_cached("del_r").unwrap().unwrap();
    let mut wb = WriteBatch::new("main");
    wb.put(
        s.scope_physical_key(&encode_row_key(r_tbl.id, &[Value::Int64(9995)])),
        encode_row(&[
            Value::Int64(9995),
            Value::Numeric(PgNumeric::parse("7.5").unwrap()),
        ]),
    );
    s.store().commit(wb).unwrap();

    // Exact reservation check when `work_mem` is ample: merged `v` column has exact `Values`
    // footprint and `Held::now() == rows.size() <= budget.peak_bytes()`.
    let wide_budget = crate::memory::QueryMemoryBudget::new(
        crate::interrupt::BranchTier::Protected,
        16 * 1024 * 1024,
        None,
        None,
    );
    let rows_size = {
        let _guard = crate::memory::enter_query(Arc::clone(&wide_budget));
        let stmt = crate::parser::parse_sql(sql).unwrap().pop().unwrap();
        let Statement::Query(query) = stmt else {
            panic!("expected query");
        };
        let SetExpr::Select(sel) = query.body else {
            panic!("expected select");
        };
        let ctes = CteMap::new();
        let tables = s.tables_of_join(&sel, &ctes).unwrap().unwrap();
        let driving = largest_table(&tables).unwrap();
        let mut plan = s
            .plan_join(&sel, tables, driving, &[], &ctes)
            .unwrap()
            .unwrap();
        plan.is_grouped = true;
        let mut needed = plan.needed();
        let v_col = plan
            .names
            .iter()
            .position(|(t, c)| t.as_deref() == Some("r") && c == "v")
            .unwrap();
        needed[v_col] = true;
        let wanted = plan.wanted(&needed);
        let keep = needed.clone();
        let held = Held::default();
        let steps = s
            .hash_tables(plan, (&mut needed, &wanted, &keep), &[], &held)
            .unwrap()
            .unwrap();
        let rows = &steps.steps[0].rows;
        assert_eq!(held.now(), rows.size());
        assert_eq!(wide_budget.used_bytes(), rows.size() as u64);
        assert!(wide_budget.peak_bytes() >= rows.size() as u64);
        rows.size()
    };
    assert_eq!(wide_budget.used_bytes(), 0);
    // 10,000 promoted `Value`s take >= 320,000 bytes (vs 40,000 bytes for `Int32s`).
    assert!(rows_size >= 10_000 * size_of::<Value>());

    // Tight `work_mem` (260 KiB: fits 10k `Int32s` parts ~100 KiB + 40 KiB, does NOT fit 320 KiB
    // promoted `Values` merge): must reject BEFORE allocating `Values` and record 0 OOMs.
    let tight_global = Arc::new(crate::memory::GlobalMemoryBudget::new(16 * 1024 * 1024));
    let tight_merge = crate::memory::QueryMemoryBudget::new(
        crate::interrupt::BranchTier::Protected,
        260 * 1024,
        Some(Arc::clone(&tight_global)),
        None,
    );
    {
        let _guard = crate::memory::enter_query(Arc::clone(&tight_merge));
        let stmt = crate::parser::parse_sql(sql).unwrap().pop().unwrap();
        let Statement::Query(query) = stmt else {
            panic!("expected query");
        };
        let SetExpr::Select(sel) = query.body else {
            panic!("expected select");
        };
        let ctes = CteMap::new();
        let tables = s.tables_of_join(&sel, &ctes).unwrap().unwrap();
        let driving = largest_table(&tables).unwrap();
        let mut plan = s
            .plan_join(&sel, tables, driving, &[], &ctes)
            .unwrap()
            .unwrap();
        plan.is_grouped = true;
        let mut needed = plan.needed();
        let v_col = plan
            .names
            .iter()
            .position(|(t, c)| t.as_deref() == Some("r") && c == "v")
            .unwrap();
        needed[v_col] = true;
        let wanted = plan.wanted(&needed);
        let keep = needed.clone();
        let held = Held::default();
        let steps = s
            .hash_tables(plan, (&mut needed, &wanted, &keep), &[], &held)
            .unwrap();
        assert!(steps.is_none());
        assert!(tight_merge.peak_bytes() <= 260 * 1024);
    }
    assert_eq!(tight_merge.used_bytes(), 0);
    assert_eq!(tight_global.stats().oom_rejected_protected_total, 0);
}

#[test]
fn join_groups_with_filter_and_rls_as_of() {
    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "SET statement_timeout = '30s';
         CREATE TYPE j_status AS ENUM ('draft', 'paid', 'archived');
         CREATE TABLE j_users (
             id INT PRIMARY KEY,
             acct INT,
             tier TEXT
         );
         INSERT INTO j_users SELECT
             i,
             CASE WHEN i % 25 = 0 THEN NULL ELSE i % 15 END,
             CASE i % 3 WHEN 0 THEN 'free' WHEN 1 THEN 'pro' ELSE NULL END
         FROM generate_series(1, 300) i;
         CREATE TABLE j_orders (
             id INT PRIMARY KEY,
             user_id INT,
             st j_status,
             cents INT,
             ok BOOL
         );
         INSERT INTO j_orders SELECT
             i,
             CASE WHEN i % 40 = 0 THEN 99999 ELSE 1 + (i % 300) END,
             CASE i % 4
                 WHEN 0 THEN 'draft'::j_status
                 WHEN 1 THEN 'paid'::j_status
                 WHEN 2 THEN 'archived'::j_status
                 ELSE NULL
             END,
             CASE WHEN i % 17 = 0 THEN NULL WHEN i % 19 = 0 THEN 0 ELSE (i % 50) - 10 END,
             CASE WHEN i % 7 = 0 THEN NULL ELSE (i % 2 = 0) END
         FROM generate_series(1, 3000) i;",
    )
    .unwrap();

    // Streaming join groups MUST run for INNER and LEFT joins with FILTER (global, GROUP BY, enum, HAVING, ORDER BY).
    let queries = [
        // Global join aggregation with multiple filters on both tables
        "SELECT count(*) FILTER (WHERE o.st = 'paid'),
                count(*) FILTER (WHERE o.st = 'draft'),
                sum(o.cents) FILTER (WHERE u.tier = 'pro' AND o.st = 'paid'),
                avg(o.cents) FILTER (WHERE o.ok),
                min(o.cents) FILTER (WHERE u.tier = 'free'),
                max(o.cents) FILTER (WHERE o.st < 'archived'),
                bool_and(o.ok) FILTER (WHERE u.tier = 'pro')
         FROM j_orders o JOIN j_users u ON u.id = o.user_id",
        // GROUP BY joined column + multiple FILTERs + HAVING + ORDER BY filtered agg
        "SELECT u.acct,
                count(*) FILTER (WHERE o.st = 'paid') AS c_paid,
                count(*) FILTER (WHERE o.st = 'archived') AS c_arch,
                sum(o.cents) FILTER (WHERE o.st = 'paid') AS s_paid,
                sum(o.cents) FILTER (WHERE u.tier = 'pro') AS s_pro,
                bool_or(o.ok) FILTER (WHERE o.st = 'paid') AS bo
         FROM j_orders o JOIN j_users u ON u.id = o.user_id
         GROUP BY u.acct
         HAVING count(*) FILTER (WHERE o.st = 'paid') > 10
         ORDER BY count(*) FILTER (WHERE o.st = 'draft') DESC, u.acct NULLS LAST",
        // Enum ordering in FILTER + min/max over enum
        "SELECT u.acct,
                count(*) FILTER (WHERE o.st < 'paid'),
                min(o.st) FILTER (WHERE o.st > 'draft'),
                max(o.st) FILTER (WHERE o.st < 'archived')
         FROM j_orders o JOIN j_users u ON u.id = o.user_id
         GROUP BY u.acct
         ORDER BY u.acct NULLS LAST",
        // LEFT JOIN with FILTER inspecting NULL right-side column
        "SELECT o.st,
                count(*) FILTER (WHERE u.id IS NULL),
                count(*) FILTER (WHERE u.tier = 'pro'),
                sum(o.cents) FILTER (WHERE u.id IS NOT NULL)
         FROM j_orders o LEFT JOIN j_users u ON u.id = o.user_id
         GROUP BY o.st
         ORDER BY o.st NULLS LAST",
        // Division by zero guarded by FILTER must NOT error
        "SELECT u.acct, sum(100 / o.cents) FILTER (WHERE o.cents <> 0)
         FROM j_orders o JOIN j_users u ON u.id = o.user_id
         GROUP BY u.acct
         ORDER BY u.acct NULLS LAST",
        // All rows filtered out inside existing groups
        "SELECT u.acct, count(*) FILTER (WHERE false), sum(o.cents) FILTER (WHERE NULL::boolean)
         FROM j_orders o JOIN j_users u ON u.id = o.user_id
         GROUP BY u.acct
         ORDER BY u.acct NULLS LAST",
        // Newly allowed bitwise aggregates (with and without FILTER)
        "SELECT u.acct,
                bit_and(o.cents),
                bit_or(o.cents),
                bit_xor(o.cents),
                bit_and(o.cents) FILTER (WHERE o.st = 'paid'),
                bit_or(o.cents) FILTER (WHERE u.tier = 'pro'),
                bit_xor(o.cents) FILTER (WHERE o.ok)
         FROM j_orders o JOIN j_users u ON u.id = o.user_id
         GROUP BY u.acct
         ORDER BY u.acct NULLS LAST",
    ];
    for sql in queries {
        let (grouped, res) = compare(&mut s, sql);
        assert!(grouped, "expected try_join_groups to run for: {sql}");
        assert!(res.is_ok(), "unexpected error for {sql}: {res:?}");
    }

    // Division by zero inside FILTER on WHERE-passing rows must still raise 22012.
    let (_, err) = compare(
        &mut s,
        "SELECT u.acct, count(*) FILTER (WHERE 100 / o.cents > 0)
         FROM j_orders o JOIN j_users u ON u.id = o.user_id
         GROUP BY u.acct",
    );
    assert_eq!(err.unwrap_err(), "22012");

    // Time-travel `kvist.as_of_commit` must NOT bypass RLS enabled after the pinned commit.
    let before_rls = s
        .execute_sql("SELECT kvist_current_commit()")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .to_pg_text();
    s.execute_sql(
        "ALTER TABLE j_users ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_pro ON j_users FOR SELECT TO alice USING (tier = 'pro');",
    )
    .unwrap();
    s.execute_sql(&format!(
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL kvist.as_of_commit = '{before_rls}';"
    ))
    .unwrap();
    GROUPED.set(0);
    let rows = s
        .execute_sql(
            "SELECT count(*) FILTER (WHERE u.tier = 'free')
             FROM j_orders o JOIN j_users u ON u.id = o.user_id",
        )
        .unwrap()
        .pop()
        .unwrap()
        .rows;
    assert_eq!(GROUPED.get(), 0, "as_of_commit must leave join_groups path");
    assert_eq!(rows, vec![vec![Value::Int64(0)]]);
    s.execute_sql("COMMIT;").unwrap();
}

#[test]
fn join_groups_window_over_group_by_and_rls_as_of() {
    let mut s = Session::new(store(), "main");
    s.execute_sql(
        "SET statement_timeout = '30s';
         CREATE TYPE jw_status AS ENUM ('draft', 'paid', 'archived');
         CREATE TABLE jw_users (
             id INT PRIMARY KEY,
             acct INT,
             region TEXT
         );
         INSERT INTO jw_users SELECT
             i,
             CASE WHEN i % 25 = 0 THEN NULL ELSE i % 15 END,
             CASE i % 3 WHEN 0 THEN 'eu' WHEN 1 THEN 'us' ELSE NULL END
         FROM generate_series(1, 300) i;
         CREATE TABLE jw_orders (
             id INT PRIMARY KEY,
             user_id INT,
             st jw_status,
             cents INT
         );
         INSERT INTO jw_orders SELECT
             i,
             CASE WHEN i % 40 = 0 THEN 99999 ELSE 1 + (i % 300) END,
             CASE i % 4
                 WHEN 0 THEN 'draft'::jw_status
                 WHEN 1 THEN 'paid'::jw_status
                 WHEN 2 THEN 'archived'::jw_status
                 ELSE NULL
             END,
             CASE WHEN i % 17 = 0 THEN NULL ELSE (i % 50) - 5 END
         FROM generate_series(1, 3000) i;",
    )
    .unwrap();

    let queries = [
        // Classic window over joined GROUP BY + ORDER BY window result + LIMIT
        "SELECT u.acct, sum(o.cents) AS total,
                rank() OVER (ORDER BY sum(o.cents) DESC) AS rnk
         FROM jw_orders o JOIN jw_users u ON u.id = o.user_id
         GROUP BY u.acct
         ORDER BY rnk, u.acct NULLS LAST
         LIMIT 5",
        // Multiple windows + HAVING + grouping column only in OVER
        "SELECT u.region, sum(o.cents) AS total,
                rank() OVER (PARTITION BY u.region ORDER BY sum(o.cents) DESC) AS reg_rnk,
                sum(sum(o.cents)) OVER () AS grand_total
         FROM jw_orders o JOIN jw_users u ON u.id = o.user_id
         GROUP BY u.region, u.acct
         HAVING count(*) > 5
         ORDER BY u.region NULLS LAST, reg_rnk, total DESC NULLS LAST",
        // DISTINCT + window over joined GROUP BY
        "SELECT DISTINCT rank() OVER (ORDER BY count(*) DESC) AS rnk
         FROM jw_orders o JOIN jw_users u ON u.id = o.user_id
         GROUP BY u.acct
         ORDER BY rnk",
        // Enum ordering in OVER (ORDER BY o.st DESC) + LEFT JOIN
        "SELECT o.st, count(u.id), rank() OVER (ORDER BY o.st DESC NULLS LAST) AS rnk
         FROM jw_orders o LEFT JOIN jw_users u ON u.id = o.user_id
         GROUP BY o.st
         ORDER BY rnk",
    ];
    for sql in queries {
        let (grouped, res) = compare(&mut s, sql);
        assert!(grouped, "expected try_join_groups to run for: {sql}");
        assert!(res.is_ok(), "unexpected error for {sql}: {res:?}");
    }

    // Window in HAVING must fall back and raise 42803.
    let (grouped, err) = compare(
        &mut s,
        "SELECT u.acct, sum(o.cents)
         FROM jw_orders o JOIN jw_users u ON u.id = o.user_id
         GROUP BY u.acct
         HAVING rank() OVER (ORDER BY sum(o.cents) DESC) = 1",
    );
    assert!(!grouped);
    assert!(err.is_err());

    // Tight work_mem = '64kB' on joined GROUP BY + window must return 53200 with 0 leaked bytes.
    let global = Arc::new(crate::memory::GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut ms = Session::new(s.store().clone(), "main").with_memory_budget(Arc::clone(&global));
    ms.execute_sql("SET work_mem = '64kB'").unwrap();
    let oom = ms.execute_sql(
        "SELECT o.id, sum(o.cents), rank() OVER (ORDER BY sum(o.cents) DESC)
         FROM jw_orders o JOIN jw_users u ON u.id = o.user_id
         GROUP BY o.id",
    );
    assert_eq!(oom.unwrap_err().sqlstate(), "53200");
    assert_eq!(global.used_bytes(), 0);

    // Time-travel `kvist.as_of_commit` must NOT bypass RLS enabled after the pinned commit.
    let before_rls = s
        .execute_sql("SELECT kvist_current_commit()")
        .unwrap()
        .pop()
        .unwrap()
        .rows[0][0]
        .to_pg_text();
    s.execute_sql(
        "ALTER TABLE jw_users ENABLE ROW LEVEL SECURITY;
         CREATE POLICY p_eu ON jw_users FOR SELECT TO alice USING (region = 'eu');",
    )
    .unwrap();
    s.execute_sql(&format!(
        "BEGIN; SET LOCAL ROLE alice; SET LOCAL kvist.as_of_commit = '{before_rls}';"
    ))
    .unwrap();
    GROUPED.set(0);
    let rows = s
        .execute_sql(
            "SELECT u.region, count(*), rank() OVER (ORDER BY count(*) DESC)
             FROM jw_orders o JOIN jw_users u ON u.id = o.user_id
             GROUP BY u.region",
        )
        .unwrap()
        .pop()
        .unwrap()
        .rows;
    assert_eq!(GROUPED.get(), 0);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Text("eu".into()));
    s.execute_sql("COMMIT;").unwrap();
}
