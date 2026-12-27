//! A condition is only skipped if the scan of the query's own table has checked it. What the tables
//! inside of a query in `FROM` have checked says nothing about the conditions outside.

mod common;

use common::*;

#[test]
fn a_condition_on_an_inner_query_is_checked() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE a (id INT PRIMARY KEY, k INT, n INT, name TEXT);
         CREATE TABLE b (id INT PRIMARY KEY, k INT, n INT, name TEXT);
         INSERT INTO a SELECT i, i % 50, i % 10, 'Name ' || i FROM generate_series(1, 500) i;
         INSERT INTO b SELECT * FROM a",
    );
    let inner = [
        "SELECT b.id AS i FROM a, b WHERE b.n > 3 LIMIT 5",
        "SELECT b.id AS i FROM a, b WHERE b.n > 3 AND a.n > 3 LIMIT 5",
        "SELECT b.id AS i FROM a CROSS JOIN b WHERE b.n > 3 LIMIT 5",
        "SELECT b.id AS i FROM a JOIN b ON true WHERE b.n > 3 LIMIT 5",
        "SELECT b.id AS i FROM a JOIN b ON b.id = a.id WHERE b.n > 3 LIMIT 5",
        "SELECT b.id AS i FROM a JOIN b ON b.k = a.k WHERE b.name ILIKE '%9' LIMIT 100",
        "SELECT b.id AS i FROM a LEFT JOIN b ON b.k = a.k AND b.n > 3 LIMIT 100",
        "SELECT b.id AS i, count(*) FROM a JOIN b ON b.id = a.id WHERE b.name ILIKE '%9' GROUP BY b.id",
        "SELECT b.id AS i, count(*) FROM a, b WHERE b.id = a.id AND b.n > 3 GROUP BY b.id",
        "SELECT a.id AS i FROM a, LATERAL (SELECT * FROM b WHERE b.n > 3 AND b.k = a.k LIMIT 2) l",
        "SELECT 1 AS i UNION ALL SELECT * FROM (SELECT b.id FROM a, b WHERE b.n > 3 LIMIT 5) y",
        "SELECT a.id AS i FROM a WHERE a.n > 3 AND a.id < (SELECT max(b.id) FROM a, b WHERE b.n > 3) LIMIT 5",
    ];
    let mut wrong = Vec::new();
    for (i, inner) in inner.iter().enumerate() {
        run(&mut s, &format!("CREATE VIEW v{i} AS {inner}"));
        for sql in [
            format!("SELECT count(*) FROM ({inner}) x WHERE x.i = -1"),
            format!("SELECT * FROM ({inner}) x WHERE x.i = -1"),
            format!("SELECT * FROM ({inner}) x WHERE x.i + 0 = -1"),
            format!("SELECT * FROM v{i} x WHERE x.i + 0 = -1"),
            format!("WITH x AS ({inner}) SELECT * FROM x WHERE x.i + 0 = -1"),
            format!("WITH x AS MATERIALIZED ({inner}) SELECT * FROM x WHERE x.i + 0 = -1"),
            format!(
                "SELECT * FROM (SELECT 1) o, LATERAL (SELECT * FROM ({inner}) x WHERE x.i + 0 = -1) l"
            ),
            format!("SELECT * FROM (SELECT x.i + 0 AS j FROM ({inner}) x) y WHERE y.j = -1"),
            format!("SELECT 5 WHERE EXISTS (SELECT 1 FROM ({inner}) x WHERE x.i + 0 = -1)"),
            format!(
                "SELECT * FROM generate_series(1, (SELECT count(*) FROM ({inner}) x)) g WHERE g = -1"
            ),
            format!("SELECT * FROM (SELECT * FROM ({inner}) x LIMIT 50) y WHERE y.i = -1"),
        ] {
            let res = s.execute_sql(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let rows = &res.last().unwrap().rows;
            let is_count = sql.starts_with("SELECT count(*)");
            let n = if is_count {
                q(&mut s, &sql)
            } else {
                rows.len().to_string()
            };
            if n != "0" {
                wrong.push(format!("{n} rows: {sql}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
