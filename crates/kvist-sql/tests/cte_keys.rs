//! Joins of a table with a query of `WITH`, like walking a tree with a recursive one, find the rows
//! of the table by key. They must return the same as when they read the whole table.

mod common;

use common::{code, q, run, sess, store};
use kvist_sql::Session;
use kvist_store::{KvistStore, RegisterSummary};
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};

/// Keys, ranges and full scans that a query reads.
fn reads(s: &mut Session, sql: &str) -> (usize, usize, usize) {
    let res = s
        .execute_sql(&format!(
            "BEGIN; SET LOCAL kvist.track_reads = on; {sql};
             SELECT kvist_register_read_set('reads'); COMMIT"
        ))
        .unwrap();
    let summary = res[res.len() - 2].rows[0][0].to_pg_text();
    let summary: RegisterSummary = serde_json::from_str(&summary).unwrap();
    (summary.keys, summary.ranges, summary.full_table_scans.len())
}

/// A chain of the rows 1 to 200, each with ten more children that have none.
fn tree() -> KvistStore {
    let st = store();
    run(
        &mut sess(&st),
        "CREATE TABLE o (id BIGINT PRIMARY KEY, parent_id BIGINT, name TEXT);
         CREATE INDEX o_parent ON o (parent_id);
         INSERT INTO o SELECT i, nullif(i - 1, 0), 'n' || i FROM generate_series(1, 200) i;
         INSERT INTO o SELECT 1000 + i, 1 + i % 200, 'leaf' FROM generate_series(0, 1999) i;
         CREATE TABLE names (id BIGINT PRIMARY KEY, label TEXT);
         INSERT INTO names SELECT i, 'l' || i FROM generate_series(1, 3000) i",
    );
    st
}

#[test]
fn walking_a_tree_reads_only_its_rows() {
    let st = tree();
    let mut s = sess(&st);
    let up = "WITH RECURSIVE t AS (SELECT id, parent_id, 1 AS level FROM o WHERE id = 100
              UNION ALL SELECT o.id, o.parent_id, level + 1 FROM # WHERE &)
              SELECT count(*), sum(id), max(level) FROM t";
    let down = "WITH RECURSIVE t AS (SELECT id, parent_id, 1 AS level FROM o WHERE id = 101
                UNION ALL SELECT o.id, o.parent_id, level + 1 FROM # WHERE &)
                SELECT count(*), sum(id), max(level) FROM t";
    let down_sum = (101..=200).sum::<u64>()
        + (0..2000)
            .filter(|i| 1 + i % 200 > 100)
            .map(|i| 1000 + i)
            .sum::<u64>();
    for (walk, on, want, most) in [
        (up, "o.id = t.parent_id", "100|5050|100".to_string(), 500),
        (
            down,
            "o.parent_id = t.id",
            format!("1100|{down_sum}|101"),
            5000,
        ),
        (
            down,
            "t.id = o.parent_id",
            format!("1100|{down_sum}|101"),
            5000,
        ),
    ] {
        for from in [
            "o JOIN t ON ^",
            "t JOIN o ON ^",
            "o, t",
            "t, o",
            "o CROSS JOIN t",
            "o JOIN t ON ^ JOIN names n ON n.id = o.id",
            "o JOIN t ON ^ LEFT JOIN names n ON n.id = o.id",
            "o LEFT JOIN names n ON n.id = o.id JOIN t ON ^",
            "o JOIN names n ON n.id = o.id JOIN t ON ^",
        ] {
            let sql = walk.replace('#', &from.replace('^', on));
            let sql = sql.replace('&', if from.contains('^') { "true" } else { on });
            assert_eq!(q(&mut s, &sql), want, "{sql}");
            let (keys, ranges, full) = reads(&mut s, &sql);
            assert!(
                full == 0 && keys + ranges < most,
                "{sql}: {keys}, {ranges}, {full}"
            );
        }
    }
}

#[test]
fn other_queries_with_a_cte_use_keys_too() {
    let st = tree();
    let mut s = sess(&st);
    for (sql, want, full) in [
        (
            "WITH x AS (SELECT 5::int AS id) SELECT o.name FROM o JOIN x ON o.id = x.id",
            "n5",
            0,
        ),
        (
            "WITH x AS (SELECT 5 AS id) SELECT o.name FROM o JOIN x USING (id)",
            "n5",
            0,
        ),
        // Only one of them has the name.
        (
            "WITH x AS (SELECT 5 AS a) SELECT name FROM o, x WHERE id = a",
            "n5",
            0,
        ),
        (
            "WITH x AS (SELECT 5 AS a), y AS (SELECT 6 AS a)
             SELECT o.name FROM o JOIN x ON o.id < x.a + 9 JOIN y ON y.a = o.id",
            "n6",
            0,
        ),
        // No row, and NULL.
        (
            "WITH x AS (SELECT 5 AS a WHERE false) SELECT o.name FROM o JOIN x ON o.id = x.a",
            "",
            0,
        ),
        (
            "WITH x AS (SELECT NULL::int AS a) SELECT o.name FROM o JOIN x ON o.parent_id = x.a",
            "",
            0,
        ),
        // Outer joins keep rows without a match.
        (
            "WITH x AS (SELECT 5 AS a) SELECT count(*), count(x.a) FROM o LEFT JOIN x ON o.id = x.a",
            "2200|1",
            1,
        ),
        (
            "WITH x AS (SELECT 5 AS a) SELECT count(*), count(x.a) FROM o FULL JOIN x ON o.id = x.a",
            "2200|1",
            1,
        ),
        // With many rows, reading the table is faster.
        (
            "WITH x AS (SELECT generate_series(1, 2000) AS a)
             SELECT count(*) FROM o JOIN x ON o.id = x.a",
            "1200",
            1,
        ),
    ] {
        assert_eq!(q(&mut s, sql), want, "{sql}");
        assert_eq!(reads(&mut s, sql).2, full, "{sql}");
    }
}

#[test]
fn names_that_several_tables_have_mean_the_same_as_before() {
    let st = tree();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA other; CREATE TABLE other.o (id BIGINT PRIMARY KEY, parent_id BIGINT);
         INSERT INTO other.o VALUES (5, 7), (7, 9);
         CREATE VIEW v AS SELECT * FROM o WHERE id < 10",
    );
    for (sql, want) in [
        // `t.id` is a table, and the query of the same name is used under another one.
        (
            "WITH t AS (SELECT 5 AS id) SELECT o.id FROM o JOIN t x ON o.id = x.id",
            "5",
        ),
        (
            "WITH o AS (SELECT 5 AS id) SELECT o.id FROM o JOIN names n ON n.id = o.id",
            "5",
        ),
        (
            "WITH t AS (SELECT 5 AS id) SELECT x.parent_id FROM other.o x JOIN t ON x.id = t.id",
            "7",
        ),
        (
            "WITH t AS (SELECT 5 AS id) SELECT v.id FROM v JOIN t ON v.id = t.id",
            "5",
        ),
        (
            "WITH t AS (SELECT 7 AS id) SELECT a.id, b.id FROM o a JOIN o b ON b.id = a.parent_id
             JOIN t ON t.id = b.id AND a.id < 100",
            "8|7",
        ),
        // Inside of a query for each row.
        (
            "SELECT n.id, (WITH t AS (SELECT n.id + 1 AS id) SELECT o.name FROM o JOIN t ON o.id = t.id)
             FROM names n WHERE n.id < 4 ORDER BY 1",
            "1|n2;2|n3;3|n4",
        ),
        (
            "SELECT n.id, x.name FROM names n, LATERAL (WITH t AS (SELECT 5 AS id)
               SELECT o.name FROM o JOIN t ON o.id = t.id + n.id OR o.id = t.id AND o.id = n.id) x
             WHERE n.id < 6 AND x.name = 'n5'",
            "5|n5",
        ),
    ] {
        assert_eq!(q(&mut s, sql), want, "{sql}");
    }
    for (sql, want) in [
        (
            "WITH t AS (SELECT 5 AS id) SELECT 1 FROM o JOIN t ON id = 5",
            "42702",
        ),
        (
            "WITH t AS (SELECT 5 AS id) SELECT 1 FROM o, t WHERE id = o.parent_id",
            "42702",
        ),
        (
            "WITH t AS (SELECT 5 AS id) SELECT 1 FROM o JOIN t ON o.id = t.nope",
            "42703",
        ),
    ] {
        assert_eq!(code(&mut s, sql), want, "{sql}");
    }
}

/// Rows of the transaction itself, its savepoints, and other branches.
#[test]
fn changes_are_seen() {
    let st = tree();
    let mut s = sess(&st);
    let up = "WITH RECURSIVE t AS (SELECT id, parent_id FROM o WHERE id = 4
              UNION ALL SELECT o.id, o.parent_id FROM o JOIN t ON o.id = t.parent_id)
              SELECT string_agg(id::text, ' ') FROM t";
    let down = "WITH RECURSIVE t AS (SELECT id FROM o WHERE id = 200
                UNION ALL SELECT o.id FROM o JOIN t ON o.parent_id = t.id)
                SELECT count(*) FROM t";
    st.create_branch("b", "main").unwrap();
    assert_eq!(q(&mut s, up), "4 3 2 1");
    assert_eq!(q(&mut s, down), "11");
    run(
        &mut s,
        "BEGIN; UPDATE o SET parent_id = 1 WHERE id = 4; SAVEPOINT a;
         DELETE FROM o WHERE id = 1; INSERT INTO o VALUES (5000, 200), (5001, 5000)",
    );
    assert_eq!(q(&mut s, up), "4");
    assert_eq!(q(&mut s, down), "13");
    run(&mut s, "ROLLBACK TO a");
    assert_eq!(q(&mut s, up), "4 1");
    assert_eq!(q(&mut s, down), "11");
    run(&mut s, "COMMIT");
    assert_eq!(q(&mut Session::new(st.clone(), "b"), up), "4 3 2 1");
}

/// A transaction depends on the rows that it found, and on those that it looked for.
#[test]
fn serializable_transactions_depend_on_the_keys() {
    let up = "WITH RECURSIVE t AS (SELECT id, parent_id FROM o WHERE id = 4
              UNION ALL SELECT o.id, o.parent_id FROM o JOIN t ON o.id = t.parent_id)
              SELECT * FROM t";
    let down = "WITH RECURSIVE t AS (SELECT id FROM o WHERE id = 200
                UNION ALL SELECT o.id FROM o JOIN t ON o.parent_id = t.id)
                SELECT * FROM t";
    for (sql, other, want) in [
        (up, "UPDATE o SET name = '' WHERE id = 50", "ok"),
        (up, "UPDATE o SET parent_id = 7 WHERE id = 2", "40001"),
        (up, "DELETE FROM o WHERE id = 1", "40001"),
        (down, "UPDATE o SET name = '' WHERE id = 50", "ok"),
        (down, "INSERT INTO o VALUES (5000, 200)", "40001"),
        // Below a row that had no children.
        (down, "INSERT INTO o VALUES (5000, 1199)", "40001"),
        (down, "UPDATE o SET parent_id = 3 WHERE id = 1199", "40001"),
    ] {
        let st = tree();
        let mut s = sess(&st);
        run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        run(&mut s, sql);
        run(&mut sess(&st), other);
        let got = code(&mut s, "INSERT INTO names VALUES (9000, ''); COMMIT");
        assert_eq!(got, want, "{sql}; {other}");
    }
}

/// `fast` has indexes, and `slow` has none and the same rows.
#[test]
fn random_queries_return_the_same_as_with_a_full_scan() {
    let mut rng = StdRng::seed_from_u64(20261227);
    let (mut by_key, mut with_rows) = (0, 0);
    for _ in 0..6 {
        let st = store();
        let mut s = sess(&st);
        run(
            &mut s,
            "CREATE TABLE fast (id INT PRIMARY KEY, p BIGINT, n NUMERIC, f FLOAT8, x TEXT, v INT);
             CREATE INDEX fast_p ON fast (p); CREATE INDEX fast_n ON fast (n);
             CREATE INDEX fast_f ON fast (f, v); CREATE INDEX fast_x ON fast (x);
             CREATE TABLE slow (id INT, p BIGINT, n NUMERIC, f FLOAT8, x TEXT, v INT);
             CREATE TABLE more (id INT PRIMARY KEY, w INT);
             INSERT INTO more SELECT i, i % 7 FROM generate_series(1, 200, 2) i",
        );
        let rows: Vec<String> = (1..=400)
            .map(|i| {
                // Most parents come before their children, so few walks go around in circles.
                let mut key =
                    |null: &str, some: &dyn Fn(u32) -> String| match rng.random_range(0..10) {
                        0 => null.to_string(),
                        _ => some(rng.random_range(0..i)),
                    };
                let p = key("NULL", &|k| k.to_string());
                let n = key("'NaN'", &|k| format!("{k}.0"));
                let f = key("'-0'", &|k| k.to_string());
                let x = key("''", &|k| format!("'{k}'"));
                format!("({i}, {p}, {n}, {f}, {x}, {})", i % 5)
            })
            .collect();
        for t in ["fast", "slow"] {
            run(
                &mut s,
                &format!("INSERT INTO {t} VALUES {}", rows.join(", ")),
            );
        }
        for _ in 0..80 {
            let key = *["id", "p", "n", "f", "x"].choose(&mut rng).unwrap();
            let start = rng.random_range(1..=400);
            // `up` compares the key of the table with a column of the row before.
            let (mine, other) = match (rng.random_bool(0.5), key) {
                (_, "x") => ("x", "id::text"),
                (true, _) => ("id", if key == "id" { "p" } else { key }),
                (false, _) => (if key == "id" { "p" } else { key }, "id"),
            };
            let carry = if other == "id::text" {
                "id::text"
            } else {
                other
            };
            let on = match rng.random_range(0..3) {
                0 => format!("o.{mine} = t.k"),
                1 => format!("t.k = o.{mine}"),
                // Only the table has `v` and only the query has `k`.
                _ => format!("o.{mine} = k AND v < 4"),
            };
            let from = *[
                "@ o JOIN t ON ^",
                "t JOIN @ o ON ^",
                "@ o, t WHERE ^",
                "t, @ o WHERE ^",
                "@ o JOIN t ON true WHERE ^",
                "@ o JOIN t ON ^ LEFT JOIN more m ON m.id = o.id",
                "@ o LEFT JOIN more m ON m.id = o.id JOIN t ON ^",
                "@ o JOIN more m ON m.id > o.id AND m.w = 3 JOIN t ON ^",
                "@ o LEFT JOIN t ON ^ WHERE t.level > 0",
            ]
            .choose(&mut rng)
            .unwrap();
            let own = *[
                "",
                " AND o.v <> 2",
                " AND 10 / (o.v + 1) > 2",
                " AND o.id < 300",
            ]
            .choose(&mut rng)
            .unwrap();
            let glue = if from.contains("WHERE") {
                "AND"
            } else {
                "WHERE"
            };
            let all = *["UNION", "UNION ALL"].choose(&mut rng).unwrap();
            let sql = format!(
                "WITH RECURSIVE t (id, k, level) AS (
                   SELECT id, {carry}, 1 FROM @ WHERE id = {start}
                   {all} SELECT o.id, o.{carry}, t.level + 1 FROM {} {glue} t.level < 9)
                 SELECT level, id, k FROM t ORDER BY 1, 2, 3",
                from.replace('^', &format!("{on}{own}")),
            );
            let run_on = |s: &mut Session, table: &str| {
                let sql = sql.replace('@', table);
                match s.execute_sql(&sql) {
                    Ok(res) => format!("{:?}", res.last().unwrap().rows),
                    Err(e) => e.sqlstate().to_string(),
                }
            };
            let (got, want) = (run_on(&mut s, "fast"), run_on(&mut s, "slow"));
            assert_eq!(got, want, "{sql}");
            if want.starts_with('[') && reads(&mut s, &sql.replace('@', "fast")).2 == 0 {
                by_key += 1;
                with_rows += usize::from(want.matches("Int64(2)").count() > 0);
            }
        }
    }
    assert!(
        by_key > 250 && with_rows > 100,
        "{by_key} by key, {with_rows} with rows"
    );
}
