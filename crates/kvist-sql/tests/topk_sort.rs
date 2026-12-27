//! Bounded top-K sorting (`ORDER BY ... LIMIT k [OFFSET o]`): parity with full sorting,
//! edge cases (`DISTINCT`, `DISTINCT ON`, enums, expressions, joins, transactions), and bounded
//! memory on large tables.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use common::{code, rows, run, sess, store};
use kvist_sql::{Session, Value};
use kvist_store::RegisterSummary;

const MB: usize = 1 << 20;

/// Per-thread allocator tracking so peak memory assertions ignore other threads.
struct Counting;

thread_local! {
    static USED: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn count(bytes: isize) {
    let _ = USED.try_with(|used| {
        used.set(used.get() + bytes);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(used.get())));
    });
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn peak<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = USED.get();
    PEAK.set(before);
    let res = f();
    (res, (PEAK.get() - before).max(0) as usize)
}

fn query_rows(s: &mut Session, sql: &str) -> Vec<Vec<Value>> {
    let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    res.last().unwrap().rows.clone()
}

/// Assert that `base_sql LIMIT lim OFFSET off` matches slicing the unbounded `base_sql` result.
#[track_caller]
fn assert_matches_full(s: &mut Session, base_sql: &str, lim: usize, off: usize) {
    let full = query_rows(s, base_sql);
    let expected: Vec<Vec<Value>> = full.into_iter().skip(off).take(lim).collect();
    let limited_sql = if off == 0 {
        format!("{base_sql} LIMIT {lim}")
    } else {
        format!("{base_sql} LIMIT {lim} OFFSET {off}")
    };
    let actual = query_rows(s, &limited_sql);
    assert_eq!(actual, expected, "mismatch for: {limited_sql}");
}

#[test]
fn parity_with_full_sort_single_table() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (
            id INT PRIMARY KEY,
            grp INT,
            score INT,
            f FLOAT8,
            n NUMERIC,
            label TEXT
        );
        INSERT INTO t VALUES
            (1,  2,  10,    1.5,        10.50,  'beta'),
            (2,  1,  NULL,  'NaN',      NULL,   NULL),
            (3,  2,  10,    -2.5,       10.5,   'alpha'),
            (4,  3,  -5,    'Infinity', -3.25,  'gamma'),
            (5,  1,  10,    0.0,        0.00,   'alpha'),
            (6,  NULL, 20,  '-Infinity', 100,   'delta'),
            (7,  2,  NULL,  1.5,        'NaN',  'Beta'),
            (8,  3,  20,    -0.0,       0,      ''),
            (9,  1,  -5,    NULL,       -3.25,  'epsilon'),
            (10, 2,  0,     2.25,       1.0,    NULL),
            (11, 3,  10,    1.5,        10.5,   'alpha'),
            (12, NULL, 10,  NULL,       NULL,   'zeta'),
            (13, 1,  30,    3.5,        20,     'eta'),
            (14, 2,  -5,    -2.5,       -10,    'theta'),
            (15, 3,  NULL,  0.0,        0.0,    'alpha')",
    );

    let queries = [
        // Single-column ASC / DESC / NULLS FIRST / NULLS LAST
        "SELECT id, score FROM t ORDER BY score ASC",
        "SELECT id, score FROM t ORDER BY score DESC",
        "SELECT id, score FROM t ORDER BY score ASC NULLS FIRST",
        "SELECT id, score FROM t ORDER BY score ASC NULLS LAST",
        "SELECT id, score FROM t ORDER BY score DESC NULLS FIRST",
        "SELECT id, score FROM t ORDER BY score DESC NULLS LAST",
        // Floats (NaN, +/-Infinity, -0.0), Numeric, Text
        "SELECT id, f FROM t ORDER BY f ASC",
        "SELECT id, f FROM t ORDER BY f DESC NULLS LAST",
        "SELECT id, n FROM t ORDER BY n ASC NULLS FIRST",
        "SELECT id, label FROM t ORDER BY label DESC NULLS LAST",
        // Multi-column with ties (also checks exact row-key stability!)
        "SELECT id, grp, score FROM t ORDER BY grp ASC NULLS LAST, score DESC NULLS FIRST",
        "SELECT id, score, label FROM t ORDER BY score ASC NULLS FIRST, label ASC NULLS LAST",
        // Hidden sort key not in SELECT list
        "SELECT id, label FROM t ORDER BY score DESC NULLS LAST, grp ASC NULLS FIRST",
        // Expression ORDER BY and aliased SELECT expression
        "SELECT id, score FROM t ORDER BY coalesce(score, 0) + grp DESC NULLS LAST",
        "SELECT id, lower(label) AS low FROM t ORDER BY low ASC NULLS FIRST",
        "SELECT id, score FROM t ORDER BY CASE WHEN score IS NULL THEN 0 WHEN score < 0 THEN 1 ELSE 2 END, score DESC",
        // With WHERE (SeqScan and PK IndexRangeScan)
        "SELECT id, score FROM t WHERE grp IS NOT NULL ORDER BY score DESC NULLS LAST",
        "SELECT id, score FROM t WHERE id > 3 ORDER BY score ASC NULLS FIRST",
        "SELECT id, score FROM t WHERE id >= 2 AND id <= 12 ORDER BY label DESC NULLS LAST",
    ];

    for base in queries {
        for (lim, off) in [(0, 0), (1, 0), (3, 0), (4, 2), (5, 10), (3, 25), (30, 0)] {
            assert_matches_full(&mut s, base, lim, off);
        }
    }

    // Also verify a table without a PRIMARY KEY (implicit rowid).
    run(
        &mut s,
        "CREATE TABLE nopk (k INT, v TEXT);
         INSERT INTO nopk VALUES (3, 'c1'), (1, 'a1'), (2, 'b1'), (1, 'a2'), (3, 'c2'), (NULL, 'n1'), (2, 'b2')",
    );
    for (lim, off) in [(0, 0), (1, 0), (3, 0), (3, 2), (5, 10)] {
        assert_matches_full(
            &mut s,
            "SELECT k, v FROM nopk ORDER BY k ASC NULLS LAST",
            lim,
            off,
        );
        assert_matches_full(
            &mut s,
            "SELECT k, v FROM nopk ORDER BY k DESC NULLS FIRST",
            lim,
            off,
        );
    }
}

#[test]
fn distinct_and_distinct_on_with_limit() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE d (id INT PRIMARY KEY, grp INT, val INT);
         INSERT INTO d VALUES
            (1, 1, 10), (2, 1, 10), (3, 1, 20), (4, 1, 30),
            (5, 2, 10), (6, 2, 20), (7, 2, 20), (8, 2, NULL),
            (9, 3, 5),  (10, 3, 5), (11, 3, 40), (12, 4, 15),
            (13, 4, 15), (14, 5, 25), (15, 5, 25)",
    );

    // DISTINCT deduplicates before LIMIT/OFFSET.
    for (lim, off) in [(0, 0), (1, 0), (3, 0), (3, 2), (4, 4), (5, 20)] {
        assert_matches_full(
            &mut s,
            "SELECT DISTINCT val FROM d ORDER BY val ASC NULLS LAST",
            lim,
            off,
        );
        assert_matches_full(
            &mut s,
            "SELECT DISTINCT val FROM d ORDER BY val DESC NULLS FIRST",
            lim,
            off,
        );
        assert_matches_full(
            &mut s,
            "SELECT DISTINCT grp, val FROM d ORDER BY val DESC NULLS LAST, grp ASC",
            lim,
            off,
        );
    }

    // DISTINCT ON deduplicates AFTER sorting and BEFORE LIMIT/OFFSET.
    for (lim, off) in [(0, 0), (1, 0), (2, 0), (2, 1), (3, 2), (5, 10)] {
        assert_matches_full(
            &mut s,
            "SELECT DISTINCT ON (grp) grp, id, val FROM d ORDER BY grp ASC, val DESC NULLS LAST",
            lim,
            off,
        );
        assert_matches_full(
            &mut s,
            "SELECT DISTINCT ON (val) val, grp, id FROM d ORDER BY val ASC NULLS FIRST, id DESC",
            lim,
            off,
        );
    }
}

#[test]
fn enum_ordering_with_limit() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TYPE prio AS ENUM ('low', 'medium', 'high', 'urgent');
         CREATE TABLE jobs (id INT PRIMARY KEY, p prio, rank INT);
         INSERT INTO jobs VALUES
            (1, 'urgent', 5),
            (2, 'low', 1),
            (3, 'high', 3),
            (4, NULL, 9),
            (5, 'medium', 2),
            (6, 'high', 8),
            (7, 'low', 4),
            (8, 'urgent', 6),
            (9, 'medium', 7),
            (10, NULL, 0)",
    );

    let queries = [
        "SELECT id, p FROM jobs ORDER BY p ASC NULLS LAST, id ASC",
        "SELECT id, p FROM jobs ORDER BY p DESC NULLS FIRST, id DESC",
        "SELECT id, p FROM jobs ORDER BY p DESC NULLS LAST",
        // Expression involving enum ordering on a table with an enum column.
        "SELECT id, p FROM jobs ORDER BY (p > 'medium') DESC NULLS LAST, id ASC",
        // Non-enum bare column on a table that has an enum column.
        "SELECT id, p, rank FROM jobs ORDER BY rank DESC",
    ];
    for base in queries {
        for (lim, off) in [(0, 0), (1, 0), (3, 0), (3, 2), (4, 6), (5, 20)] {
            assert_matches_full(&mut s, base, lim, off);
        }
    }
}

#[test]
fn join_aggregate_union_cte_and_correlated_subquery_topk() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE teams (id INT PRIMARY KEY, name TEXT);
         CREATE TABLE players (id INT PRIMARY KEY, team_id INT, score INT);
         INSERT INTO teams SELECT i, 'team_' || i FROM generate_series(1, 10) i;
         INSERT INTO players
           SELECT i, ((i - 1) % 10) + 1, ((i * 37) % 101) - 20
           FROM generate_series(1, 200) i",
    );

    let queries = [
        // JOIN (exercises exec_query_body bounded Top-K over materialized join rows)
        "SELECT p.id, t.name, p.score FROM players p JOIN teams t ON t.id = p.team_id ORDER BY p.score DESC, p.id ASC",
        // GROUP BY + aggregate ORDER BY
        "SELECT t.id, sum(p.score) AS total FROM teams t JOIN players p ON t.id = p.team_id GROUP BY t.id ORDER BY total DESC, t.id ASC",
        // UNION ALL and UNION
        "SELECT id, score FROM players WHERE id <= 50 UNION ALL SELECT id + 1000, score FROM players WHERE id > 150 ORDER BY score ASC, id DESC",
        "SELECT score FROM players WHERE id <= 80 UNION SELECT score FROM players WHERE id > 120 ORDER BY score DESC",
        // CTE
        "WITH big AS (SELECT id, score, score * 2 AS doubled FROM players) SELECT id, doubled FROM big ORDER BY doubled DESC, id ASC",
    ];
    for base in queries {
        for (lim, off) in [(0, 0), (1, 0), (5, 0), (7, 4), (10, 500)] {
            assert_matches_full(&mut s, base, lim, off);
        }
    }

    // Correlated subquery using unindexed ORDER BY ... LIMIT must not mis-cache outer row values.
    let actual = rows(
        &mut s,
        "SELECT t.id,
                (SELECT p.id FROM players p WHERE p.team_id = t.id ORDER BY p.score DESC, p.id ASC LIMIT 1)
         FROM teams t ORDER BY t.id",
    );
    let expected = rows(
        &mut s,
        "SELECT t.id,
                (SELECT p.id FROM players p WHERE p.team_id = t.id ORDER BY p.score DESC, p.id ASC LIMIT 1 OFFSET 0)
         FROM teams t ORDER BY t.id",
    );
    assert_eq!(actual, expected);
    // Verify each team got its own distinct top player id.
    let top_ids: std::collections::HashSet<&str> = actual
        .lines()
        .map(|line| line.split('|').nth(1).unwrap())
        .collect();
    assert_eq!(top_ids.len(), 10);

    // LIMIT 0 preserves column metadata and returns 0 rows.
    let res = s
        .execute_sql(
            "SELECT p.id, t.name FROM players p JOIN teams t ON t.id = p.team_id ORDER BY p.score DESC LIMIT 0",
        )
        .unwrap();
    let cols: Vec<&str> = res[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(cols, ["id", "name"]);
    assert!(res[0].rows.is_empty());

    // SortKey::Expr validation/errors still trigger on LIMIT 0 / OFFSET past end.
    assert_eq!(
        code(&mut s, "VALUES (1) ORDER BY nonexistent_col LIMIT 0"),
        "42703"
    );
    assert_eq!(
        code(&mut s, "VALUES (0) ORDER BY 1 / column1 LIMIT 0"),
        "22012"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT 1 AS a UNION ALL SELECT 2 AS a ORDER BY nonexistent_col LIMIT 0"
        ),
        "42703"
    );
}

#[test]
fn transaction_overlay_and_read_tracking() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, score INT, note TEXT);
         INSERT INTO items SELECT i, (i * 17) % 100, 'row_' || i FROM generate_series(1, 200) i",
    );

    // Explicit transaction with uncommitted insert, update, and delete.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO items VALUES (201, 999, 'inserted_top'), (202, -50, 'inserted_low');
         UPDATE items SET score = 500 WHERE id = 10;
         DELETE FROM items WHERE id IN (1, 2, 3, 50, 100);",
    );
    for (lim, off) in [(1, 0), (5, 0), (5, 3), (10, 20)] {
        assert_matches_full(
            &mut s,
            "SELECT id, score, note FROM items ORDER BY score DESC, id ASC",
            lim,
            off,
        );
        assert_matches_full(
            &mut s,
            "SELECT id, score FROM items WHERE score > 0 ORDER BY score ASC, id DESC",
            lim,
            off,
        );
    }
    run(&mut s, "ROLLBACK");

    // Read tracking (live query) records a single range + full table scan on unindexed SeqScan top-K.
    let res = s
        .execute_sql(
            "BEGIN;
             SET LOCAL kvist.track_reads = on;
             SELECT id, score FROM items ORDER BY score DESC, id ASC LIMIT 5;
             SELECT kvist_register_read_set('topk_reads');
             COMMIT",
        )
        .unwrap();
    let top5 = &res[2].rows;
    assert_eq!(top5.len(), 5);
    let summary: RegisterSummary = serde_json::from_str(&res[3].rows[0][0].to_pg_text()).unwrap();
    assert_eq!(
        summary.ranges, 1,
        "expected one table range, got {summary:?}"
    );
    assert_eq!(summary.full_table_scans.len(), 1);
}

#[test]
fn scale_and_bounded_memory_unindexed_topk() {
    let mut s = sess(&store());
    let n: i64 = 50_000;
    run(
        &mut s,
        &format!(
            "CREATE TABLE big (id INT PRIMARY KEY, score INT, pad TEXT);
             INSERT INTO big
               SELECT i, ((i * 2654435761) % 1000000), repeat('x', 400)
               FROM generate_series(1, {n}) i"
        ),
    );

    // Compute exact reference top 25 in Rust so we never materialize the whole table in SQL.
    let mut expected: Vec<(i64, i64)> = (1..=n)
        .map(|i| (((i * 2_654_435_761) % 1_000_000), i))
        .collect();
    expected.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let expected_slice: Vec<Vec<Value>> = expected[5..25]
        .iter()
        .map(|&(score, id)| vec![Value::Int64(id), Value::Int64(score)])
        .collect();

    // Streaming scan top-K on 50k wide rows (~20 MB of text) must stay well under 8 MB peak memory.
    let (actual, used_bytes) = peak(|| {
        query_rows(
            &mut s,
            "SELECT id, score, pad FROM big ORDER BY score DESC, id ASC LIMIT 20 OFFSET 5",
        )
    });
    let actual_pairs: Vec<Vec<Value>> = actual
        .iter()
        .map(|r| vec![r[0].clone(), r[1].clone()])
        .collect();
    assert_eq!(actual_pairs, expected_slice);
    assert!(
        actual.iter().all(|r| r[2].to_pg_text().len() == 400),
        "payload column must still be returned intact for kept rows"
    );
    assert!(
        used_bytes < 8 * MB,
        "unindexed SeqScan top-K used {} MB (expected < 8 MB)",
        used_bytes / MB
    );

    // PK IndexRangeScan + unindexed ORDER BY LIMIT also stays bounded in memory.
    let expected_range: Vec<Vec<Value>> = expected
        .iter()
        .filter(|&&(_, id)| id > 100)
        .take(20)
        .map(|&(score, id)| vec![Value::Int64(id), Value::Int64(score)])
        .collect();
    let (actual_range, range_bytes) = peak(|| {
        query_rows(
            &mut s,
            "SELECT id, score, pad FROM big WHERE id > 100 ORDER BY score DESC, id ASC LIMIT 20",
        )
    });
    let actual_range_pairs: Vec<Vec<Value>> = actual_range
        .iter()
        .map(|r| vec![r[0].clone(), r[1].clone()])
        .collect();
    assert_eq!(actual_range_pairs, expected_range);
    assert!(
        range_bytes < 8 * MB,
        "PK IndexRangeScan top-K used {} MB (expected < 8 MB)",
        range_bytes / MB
    );

    // Expression ORDER BY on 50k rows also stays bounded in memory and matches exact calculation.
    let mut expected_expr: Vec<(i64, i64)> = (1..=n)
        .map(|i| {
            let score = (i * 2_654_435_761) % 1_000_000;
            (score + (i % 7), i)
        })
        .collect();
    expected_expr.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let expected_expr_ids: Vec<i64> = expected_expr.iter().take(15).map(|&(_, id)| id).collect();
    let (actual_expr, expr_bytes) = peak(|| {
        query_rows(
            &mut s,
            "SELECT id, pad FROM big ORDER BY score + (id % 7) DESC, id ASC LIMIT 15",
        )
    });
    let actual_expr_ids: Vec<i64> = actual_expr
        .iter()
        .map(|r| match r[0] {
            Value::Int64(id) => id,
            ref v => panic!("expected Int64, got {v:?}"),
        })
        .collect();
    assert_eq!(actual_expr_ids, expected_expr_ids);
    assert!(
        expr_bytes < 8 * MB,
        "expression ORDER BY top-K used {} MB (expected < 8 MB)",
        expr_bytes / MB
    );
}

/// Rows that an index finds go into the same heap, so only their keys are all in memory.
#[test]
fn a_range_of_an_index_keeps_only_the_first_rows() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE big (id INT PRIMARY KEY, n INT, score INT, pad TEXT);
         INSERT INTO big SELECT i, i * 7919 % 10007, i % 50, repeat('x', 2000)
           FROM generate_series(1, 10000) i;
         CREATE INDEX big_n ON big (n)",
    );
    // `n + 0` hides the column from the index.
    let sql = |n: &str, what: &str| {
        format!("SELECT {what} FROM big WHERE {n} < 900 AND id % 3 > 0 ORDER BY score DESC, id")
    };
    let limited = format!("{} LIMIT 20 OFFSET 5", sql("n", "*"));
    let plan = format!("{:?}", query_rows(&mut s, &format!("EXPLAIN {limited}")));
    assert!(plan.contains("using big_n"), "{plan}");

    run(&mut s, "BEGIN");
    for change in [
        "SELECT 1",
        "INSERT INTO big VALUES (0, 1, 999, 'new'), (10001, 1, NULL, 'null');
         UPDATE big SET n = 5000 WHERE id % 50 = 49 AND id < 3000;
         UPDATE big SET n = 3 WHERE id BETWEEN 4000 AND 4100;
         DELETE FROM big WHERE id % 50 = 48 AND id < 2000",
    ] {
        run(&mut s, change);
        let expected = query_rows(&mut s, &sql("n + 0", "id, score, length(pad)"));
        let (rows, bytes) = peak(|| query_rows(&mut s, &limited));
        let found: Vec<_> = (rows.iter())
            .map(|r| {
                let length = Value::Int64(r[3].to_pg_text().len() as i64);
                vec![r[0].clone(), r[2].clone(), length]
            })
            .collect();
        assert_eq!(found, expected[5..25], "{change}");
        assert!(bytes < MB, "{} KB, {change}", bytes / 1024);
    }

    // Rows that tie are the same ones as without a limit.
    let ties = "SELECT id, score FROM big WHERE n < 900 ORDER BY score";
    assert_matches_full(&mut s, ties, 30, 7);
    let nothing = "SELECT id FROM big WHERE n < 5 AND n > 9 ORDER BY score LIMIT 3";
    assert!(query_rows(&mut s, nothing).is_empty());
    run(&mut s, "ROLLBACK");
}
