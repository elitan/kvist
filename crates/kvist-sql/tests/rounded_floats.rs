//! `n = 0.1::float8` for a NUMERIC or BIGINT column compares floats, so several values of the column
//! can be equal to one float. An index has to find all of them.

mod common;

use common::{q, run, sess, store};
use kvist_sql::{Session, Value, parse_one};

const VALUES: [&str; 17] = [
    "0",
    "0.1",
    "0.10000000000000001",
    "0.100000000000000000001",
    "0.09999999999999999999",
    "0.1000000000000001",
    "0.30000000000000004",
    "0.3",
    "-0.1",
    "-0.10000000000000001",
    "5",
    "5.00000000000000000001",
    "1e30",
    "1000000000000000000000000000001",
    "'NaN'",
    "'Infinity'",
    "'-Infinity'",
];

const BIG: [i64; 13] = [
    7,
    8,
    9007199254740991,
    9007199254740992,
    9007199254740993,
    9007199254740994,
    -9007199254740992,
    -9007199254740993,
    1152921504606846975,
    1152921504606846976,
    1152921504606847000,
    i64::MAX,
    i64::MIN,
];

const FLOATS: [f64; 17] = [
    0.0,
    0.1,
    0.3,
    0.30000000000000004,
    -0.1,
    5.0,
    7.0,
    7.5,
    1e30,
    9007199254740992.0,
    9007199254740994.0,
    -9007199254740992.0,
    1152921504606846976.0,
    9223372036854775808.0,
    f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
];

/// `n` and `b` are the primary key of `by_n` and `by_b`, and have an index in `t`.
fn tables() -> Session {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, n NUMERIC, b BIGINT, k INT);
         CREATE TABLE by_n (n NUMERIC PRIMARY KEY, id INT, k INT);
         CREATE TABLE by_b (b BIGINT PRIMARY KEY, id INT, k INT);
         CREATE TABLE pair (k INT, n NUMERIC, id INT, PRIMARY KEY (k, n));
         CREATE TABLE floats (f FLOAT8)",
    );
    for (i, n) in VALUES.into_iter().enumerate() {
        let k = i % 2;
        run(
            &mut s,
            &format!(
                "INSERT INTO by_n VALUES ({n}, {i}, {k}); INSERT INTO pair VALUES ({k}, {n}, {i});
                 INSERT INTO t (id, n, k) VALUES ({i}, {n}, {k})"
            ),
        );
    }
    for (i, b) in BIG.into_iter().enumerate() {
        let (k, id) = (i % 2, 100 + i);
        run(
            &mut s,
            &format!(
                "INSERT INTO by_b VALUES ('{b}', {id}, {k});
                 INSERT INTO t (id, b, k) VALUES ({id}, '{b}', {k})"
            ),
        );
    }
    for f in FLOATS {
        run(&mut s, &format!("INSERT INTO floats VALUES ('{f}')"));
    }
    run(
        &mut s,
        "INSERT INTO t (id) VALUES (999);
         INSERT INTO t SELECT i, 1000 + i, 1000 + i, 3 FROM generate_series(1000, 1060) i;
         CREATE INDEX t_n ON t (n); CREATE INDEX t_b ON t (b); CREATE INDEX t_kn ON t (k, n);
         CREATE INDEX t_nk ON t (n, k); CREATE INDEX t_more ON t ((n + 1))",
    );
    s
}

/// Rows of `sql` for a parameter, in any order.
fn rows(s: &mut Session, sql: &str, params: &[Value]) -> Vec<String> {
    let res = s.execute_stmt(&parse_one(sql).unwrap(), params);
    let rows = res.unwrap_or_else(|e| panic!("{sql} {params:?}: {e}")).rows;
    let mut rows: Vec<_> = rows.iter().map(|r| format!("{r:?}")).collect();
    rows.sort_unstable();
    rows
}

/// `IS TRUE` hides the condition from the planner.
#[test]
fn an_index_finds_all_values_that_round_to_a_float() {
    let mut s = tables();
    let mut found = 0;
    for (table, column) in [
        ("t", "n"),
        ("t", "b"),
        ("t", "(n + 1)"),
        ("by_n", "n"),
        ("by_b", "b"),
        ("pair", "n"),
    ] {
        for (i, f) in FLOATS.into_iter().enumerate() {
            let next = FLOATS[(i + 1) % FLOATS.len()];
            let mut conditions: Vec<String> = ["=", "<", "<=", ">", ">="]
                .iter()
                .map(|op| format!("{column} {op} $1::float8"))
                .collect();
            conditions.extend([
                format!("$1::float8 = {column}"),
                format!("$1::float8 >= {column}"),
                format!("{column} BETWEEN $1::float8 AND $2::float8"),
                format!("{column} > $1::float8 AND {column} <= $2::float8"),
                format!("{column} = $1::float8 AND {column} > 2"),
                format!("{column} IN ($1::float8, $2::float8)"),
                format!("{column} = ANY (ARRAY[$1, $2]::float8[])"),
                format!("({column} = $1::float8 OR {column} = $2::float8)"),
                format!("k = 1 AND {column} = $1::float8"),
                format!("k = 1 AND {column} >= $1::float8"),
                format!("({column}, k) = ($1::float8, 0)"),
                format!("({column}, k) >= ($1::float8, 1)"),
            ]);
            for condition in conditions {
                // As drivers send it, and as a literal.
                let literal = condition
                    .replace("$1", &format!("'{f}'"))
                    .replace("$2", &format!("'{next}'"));
                let params = [Value::Float64(f), Value::Float64(next)];
                let plain = condition.replace("$1::float8", "$1");
                let used = 1 + usize::from(condition.contains("$2"));
                for (condition, params) in [(&plain, &params[..used]), (&literal, &[][..])] {
                    for sql in [
                        format!("SELECT id FROM {table} WHERE {{}}"),
                        format!("SELECT count(*), min(id), max(id) FROM {table} WHERE {{}}"),
                        format!("SELECT min({column}) FROM {table} WHERE {{}}"),
                        format!("SELECT id FROM {table} WHERE {{}} ORDER BY {column}, id LIMIT 3"),
                    ] {
                        let fast = rows(&mut s, &sql.replace("{}", condition), params);
                        let hidden = format!("({condition}) IS TRUE");
                        let slow = rows(&mut s, &sql.replace("{}", &hidden), params);
                        assert_eq!(fast, slow, "{sql} {condition} {params:?}");
                        found += usize::from(!fast.is_empty());
                    }
                }
            }
        }
    }
    assert!(found > 5_000, "{found}");
}

#[test]
fn updates_deletes_and_joins_find_them_too() {
    let mut s = tables();
    for (table, column) in [("t", "n"), ("t", "b"), ("by_n", "n"), ("by_b", "b")] {
        for f in FLOATS {
            for start in [
                format!("UPDATE {table} SET k = 9"),
                format!("DELETE FROM {table}"),
            ] {
                let mut change = |condition: &str| {
                    let sql = format!("{start} WHERE {condition}");
                    run(&mut s, "BEGIN");
                    let changed = s
                        .execute_stmt(&parse_one(&sql).unwrap(), &[Value::Float64(f)])
                        .unwrap()
                        .command_tag;
                    let left = q(&mut s, &format!("SELECT * FROM {table} ORDER BY id"));
                    run(&mut s, "ROLLBACK");
                    (changed, left)
                };
                for op in ["=", "<="] {
                    let condition = format!("{column} {op} $1");
                    let slow = change(&format!("({condition}) IS TRUE"));
                    assert_eq!(change(&condition), slow, "{start} {condition} {f}");
                }
            }
        }
        for join in [
            format!("floats JOIN {table} x ON x.{column} = f"),
            format!("{table} x JOIN floats ON f = x.{column}"),
            format!("(SELECT f FROM floats WHERE f = 0.1) y LEFT JOIN {table} x ON x.{column} = f"),
            format!("floats, LATERAL (SELECT id FROM {table} WHERE {column} = f) x"),
        ] {
            let sql = format!("SELECT f, x.id FROM {join}");
            let slow = match sql.split_once(&format!("x.{column} = f")) {
                Some((start, end)) => format!("{start}(x.{column} = f) IS TRUE{end}"),
                None => (sql.replace("ON f =", "ON (f =")).replace(
                    &format!("WHERE {column} = f"),
                    &format!("WHERE ({column} = f) IS TRUE"),
                ),
            };
            let slow = match slow.contains("ON (f =") {
                true => format!("{slow}) IS TRUE"),
                false => slow,
            };
            assert_ne!(sql, slow);
            assert_eq!(rows(&mut s, &sql, &[]), rows(&mut s, &slow, &[]), "{sql}");
        }
    }
}

/// What PostgreSQL finds, and with which plan. It has no index for these.
#[test]
fn they_are_still_found_by_an_index() {
    let mut s = tables();
    for (sql, plan, want) in [
        (
            "SELECT id FROM t WHERE n = 0.1::float8",
            "IndexRangeScan on t using t_n",
            "1;2;3;4",
        ),
        (
            "SELECT id FROM by_n WHERE n = 0.1::float8",
            "IndexRangeScan on by_n using PRIMARY KEY",
            "1;2;3;4",
        ),
        (
            "SELECT id FROM t WHERE b = 9007199254740993::float8",
            "IndexRangeScan on t using t_b",
            "103;104",
        ),
        (
            "SELECT id FROM by_b WHERE b >= 1152921504606846976::float8",
            "IndexRangeScan on by_b using PRIMARY KEY",
            "108;109;110;111",
        ),
        (
            "SELECT id FROM by_b WHERE b <= (-9007199254740992)::float8",
            "IndexRangeScan on by_b using PRIMARY KEY",
            "106;107;112",
        ),
        // Below 2^53, a float is equal to one integer at most.
        (
            "SELECT id FROM t WHERE b = 7::float8",
            "IndexScan on t using t_b",
            "100",
        ),
        ("SELECT id FROM by_b WHERE b = 7::float8", "PkLookup", "100"),
        (
            "SELECT id FROM t WHERE id = 3::float8 AND n = 0.1::float8",
            "PkLookup",
            "3",
        ),
    ] {
        let shown = q(&mut s, &format!("EXPLAIN {sql}"));
        assert!(shown.contains(plan), "{sql}: {shown}");
        assert_eq!(q(&mut s, &format!("{sql} ORDER BY id")), want, "{sql}");
    }
}
