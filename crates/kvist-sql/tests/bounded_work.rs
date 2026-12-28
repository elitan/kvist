//! Statements that need little must not build much first: memory, rows and time are bounded.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::*;
use kvist_sql::{Session, Value, parse_one};
use kvist_store::RegisterSummary;

const MB: usize = 1 << 20;

/// Counts the memory of each thread, so that other tests do not matter.
struct Counting;

thread_local! {
    static USED: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn count(bytes: isize) {
    // Not while the thread ends.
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

/// What `run` returns, and the most memory that this thread needed for it.
fn peak<T>(run: impl FnOnce() -> T) -> (T, usize) {
    let before = USED.get();
    PEAK.set(before);
    let res = run();
    (res, (PEAK.get() - before) as usize)
}

/// The rows of `sql`, which must not need more than `max` bytes.
#[track_caller]
fn small(s: &mut Session, sql: &str, max: usize) -> String {
    let (res, used) = peak(|| rows(s, sql));
    assert!(used < max, "{sql} needed {} MB", used / MB);
    res
}

/// Fails with SQLSTATE `want`, without much memory.
#[track_caller]
fn stops(s: &mut Session, sql: &str, want: &str, max: usize) {
    let (res, used) = peak(|| code(s, sql));
    assert_eq!(res, want, "{sql}");
    assert!(used < max, "{sql} needed {} MB", used / MB);
}

fn explain(s: &mut Session, sql: &str) -> String {
    rows(s, &format!("EXPLAIN {sql}"))
}

/// Keys, ranges and full scans that a live query reads.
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

// ---- Set-returning functions ----

fn with_large_row() -> Session {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, tags TEXT[], body TEXT, n INT);
         INSERT INTO t SELECT 1, array_agg('tag' || i), string_agg('bcda', ''), 3
           FROM generate_series(1, 8000) i",
    );
    s
}

#[test]
fn a_large_row_is_not_copied_for_each_of_its_elements() {
    let mut s = with_large_row();
    for (sql, count, first, last) in [
        (
            "SELECT id, unnest(tags) FROM t WHERE id = 1",
            8000,
            "1|tag1",
            "1|tag8000",
        ),
        (
            "SELECT id, regexp_split_to_table(body, 'a') FROM t",
            8001,
            "1|bcd",
            "1|",
        ),
        (
            "SELECT id, x FROM t, unnest(tags) x WHERE id = 1",
            8000,
            "1|tag1",
            "1|tag8000",
        ),
        (
            "SELECT id, x FROM t, regexp_split_to_table(body, 'a') x",
            8001,
            "1|bcd",
            "1|",
        ),
        (
            "SELECT t.id, x, y FROM t LEFT JOIN LATERAL unnest(t.tags) x ON x <> 'tag2',
               generate_series(1, t.n) y",
            7999 * 3,
            "1|tag1|1",
            "1|tag8000|3",
        ),
    ] {
        let res = small(&mut s, sql, 30 * MB);
        let res: Vec<&str> = res.split('\n').collect();
        assert_eq!(
            (res.len(), res[0], res[res.len() - 1]),
            (count, first, last),
            "{sql}"
        );
    }
    let sql = "SELECT count(*), max(x) FROM t, unnest(tags) x";
    assert_eq!(small(&mut s, sql, 30 * MB), "8000|tag999");
}

/// What a query uses after the join is still there.
#[test]
fn values_that_are_used_after_a_lateral_join_are_kept() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT[], b TEXT, c INT);
         INSERT INTO t VALUES (1, '{1,2}', 'x', 10), (2, '{3}', 'y', 20), (3, '{}', 'z', 30);
         CREATE TABLE u (id INT, d TEXT); INSERT INTO u VALUES (1, 'one'), (2, 'two');",
    );
    for (sql, want) in [
        (
            "SELECT * FROM t, unnest(a) e WHERE id = 1",
            "1|{1,2}|x|10|1\n1|{1,2}|x|10|2",
        ),
        ("SELECT t.* FROM t, unnest(a) e WHERE e = 3", "2|{3}|y|20"),
        (
            "SELECT t, e FROM t, unnest(a) e WHERE e = 3",
            "(2,{3},y,20)|3",
        ),
        ("SELECT e FROM t, unnest(a) e ORDER BY b DESC, e", "3\n1\n2"),
        ("SELECT e FROM t, unnest(a) e WHERE c + e > 11", "2\n3"),
        (
            "SELECT e, d FROM t CROSS JOIN unnest(a) e JOIN u USING (id) ORDER BY e",
            "1|one\n2|one\n3|two",
        ),
        (
            "SELECT id, d, e FROM t JOIN u USING (id), unnest(a) e ORDER BY e",
            "1|one|1\n1|one|2\n2|two|3",
        ),
        (
            "SELECT e FROM t LEFT JOIN LATERAL unnest(a) e ON c > 10 ORDER BY 1",
            "3\n~\n~",
        ),
        (
            "SELECT f FROM t, unnest(a) e, generate_series(c, c + e) f WHERE e = 2",
            "10\n11\n12",
        ),
        (
            "SELECT b, sum(e) FROM t, unnest(a) e GROUP BY b HAVING max(c) < 20",
            "x|3",
        ),
        (
            "SELECT e, (SELECT d FROM u WHERE u.id = t.id) FROM t, unnest(a) e WHERE e < 2",
            "1|one",
        ),
        (
            "SELECT e, row_number() OVER (ORDER BY c DESC, e) FROM t, unnest(a) e",
            "1|2\n2|3\n3|1",
        ),
        ("SELECT id, unnest(a), c FROM t", "1|1|10\n1|2|10\n2|3|20"),
        (
            "SELECT id, unnest(a), generate_series(1, 3) FROM t WHERE id = 2",
            "2|3|1\n2|~|2\n2|~|3",
        ),
        (
            "SELECT unnest(a) + c, * FROM t WHERE id = 2",
            "23|2|{3}|y|20",
        ),
    ] {
        assert_eq!(rows(&mut s, sql), want, "{sql}");
    }
}

#[test]
fn a_lateral_function_can_be_stopped() {
    let mut s = with_large_row();
    run(&mut s, "SET statement_timeout = '200ms'");
    for sql in [
        "SELECT count(*) FROM t, generate_series(1, 3000 * t.n) a, generate_series(1, 9000 + a) b",
        "SELECT tags, x FROM t, unnest(tags || tags || tags || tags) x",
        "SELECT count(*) FROM generate_series(1, 1000000000)",
        "SELECT count(*) FROM generate_series(1, 100000) g, LATERAL unnest(ARRAY(SELECT generate_series(1, 5000))) u",
    ] {
        let start = Instant::now();
        let res = code(&mut s, sql);
        // A fast machine may be done with the second one, or get the third one to its largest size.
        let is_done = sql.starts_with("SELECT tags") && res == "ok"
            || sql.contains("1000000000") && res == "54000";
        assert!(res == "57014" || is_done, "{sql}: {res}");
        assert!(start.elapsed() < Duration::from_secs(5), "{sql}");
    }
}

#[test]
fn a_path_can_be_stopped_and_is_not_too_deep() {
    let mut s = sess(&store());
    // Nested conditions used to overflow the stack.
    let deep = "SELECT jsonb_path_exists('1', '$' || repeat(' ? (@', 200) || ' == 1'
                || repeat(') == 1', 199) || ')')";
    assert_eq!(code(&mut s, deep), "54001");
    run(&mut s, "SET statement_timeout = '200ms'");
    let start = Instant::now();
    let slow = "SELECT jsonb_path_exists(a, '$ ? (@[*] == $x[*])', jsonb_build_object('x', b))
                FROM (SELECT jsonb_agg((repeat('9', 1900) || i)::numeric) a,
                             jsonb_agg((repeat('8', 1900) || i)::numeric) b
                      FROM generate_series(1, 3000) i) t";
    assert_eq!(code(&mut s, slow), "57014");
    assert_eq!(code(&mut s, "SELECT pg_sleep(1000)"), "57014");
    assert!(start.elapsed() < Duration::from_secs(10));
}

#[test]
fn replacing_items_has_a_largest_result() {
    let mut s = sess(&store());
    let sql = "SELECT array_replace(array_fill(1::text, ARRAY[100000]), '1', repeat('x', 100000))";
    assert_eq!(code(&mut s, sql), "54000");
}

#[test]
fn a_long_calculation_can_be_stopped() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE f (id INT PRIMARY KEY, f FLOAT8);
         INSERT INTO f SELECT g, g FROM generate_series(1, 100000) g;
         CREATE TABLE a (items INT[]);
         INSERT INTO a SELECT array_agg(g) FROM generate_series(1, 100000) g;
         SET statement_timeout = '200ms'",
    );
    for sql in [
        "SELECT repeat('7', 120000)::numeric * repeat('8', 120000)::numeric * repeat('8', 120000)::numeric",
        "SELECT repeat('7', 130000)::numeric / repeat('8', 65000)::numeric",
        // Floats are added up for each frame, as in PostgreSQL.
        "SELECT sum(f) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM f",
        // A list from another row.
        "SELECT count(*) FROM f, a WHERE -f.id = ANY (a.items)",
        // The select list after a window function.
        "SELECT row_number() OVER (), (SELECT count(*) FROM f i WHERE i.f < -f.id) FROM f",
    ] {
        let start = Instant::now();
        assert_eq!(code(&mut s, sql), "57014", "{sql}");
        let took = start.elapsed();
        assert!(took < Duration::from_secs(3), "{sql}: {took:?}");
    }
    // The next statement starts anew.
    run(&mut s, "SET statement_timeout = 0");
    assert_eq!(rows(&mut s, "SELECT 2.5 * 2"), "5.0");
}

// ---- Arrays in PL/pgSQL ----

/// A copy of the array for each of these would take minutes.
#[test]
fn loops_over_arrays_do_not_copy_them() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION build(n INT) RETURNS INT[] LANGUAGE plpgsql AS $$
         DECLARE s INT[] := '{}'; t INT[];
         BEGIN
           FOR i IN 1..n LOOP
             s := s || i;
             t := array_append(t, s[i]);
           END LOOP;
           FOR i IN 1..5000 LOOP t := array_prepend(-i, t); END LOOP;
           RETURN t;
         END $$;
         CREATE FUNCTION total(s INT[]) RETURNS BIGINT LANGUAGE plpgsql AS $$
         DECLARE sum BIGINT := 0; i INT := 1;
         BEGIN
           WHILE i <= array_length(s, 1) LOOP
             IF s[i] > 0 THEN sum := sum + s[i]; END IF;
             i := i + 1;
           END LOOP;
           RETURN sum;
         END $$;
         SET statement_timeout = '20s'",
    );
    assert_eq!(rows(&mut s, "SELECT total(build(30000))"), "450015000");
    run(
        &mut s,
        "CREATE FUNCTION mixed(k INT) RETURNS TEXT LANGUAGE plpgsql AS $$
         DECLARE n NUMERIC[] := '{}'; f FLOAT8[] := '{}'; s INT[] := '{}'; items BIGINT := 0;
         BEGIN
           FOR i IN 1..k LOOP
             n := n || i;
             f := f || i;
             s := s || ARRAY[i, -i];
             items := items + cardinality(s);
           END LOOP;
           RETURN concat_ws(' ', n[k], f[k], s[2 * k], items);
         END $$",
    );
    assert_eq!(
        rows(&mut s, "SELECT mixed(10000)"),
        "10000 10000 -10000 100010000"
    );
}

// ---- LIMIT ----

fn with_tables() -> Session {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE a (id INT PRIMARY KEY, x INT);
         CREATE TABLE b (id INT PRIMARY KEY, a_id INT);
         INSERT INTO a SELECT i, i % 10 FROM generate_series(1, 5000) i;
         INSERT INTO b SELECT i, i % 7 FROM generate_series(1, 5000) i;
         CREATE TABLE empty (id INT)",
    );
    s
}

#[test]
fn a_limit_stops_a_join() {
    let mut s = with_tables();
    for (sql, want) in [
        ("SELECT * FROM a, b LIMIT 1", "1|1|1|1"),
        (
            "SELECT a.id, b.id FROM a, b LIMIT 2 OFFSET 4999",
            "1|5000\n2|1",
        ),
        (
            "SELECT a.id, b.id, c.id FROM a, b, a c LIMIT 2",
            "1|1|1\n1|1|2",
        ),
        (
            "SELECT a.id, i FROM a CROSS JOIN generate_series(1, 40) i LIMIT 2",
            "1|1\n1|2",
        ),
        (
            "SELECT a.id, i FROM a CROSS JOIN generate_series(1, 1000000000) i LIMIT 2",
            "1|1\n1|2",
        ),
        (
            "SELECT a.id, i FROM a, generate_series(a.id, 1000000000) i LIMIT 2",
            "1|1\n1|2",
        ),
        (
            "SELECT a.id, b.id FROM a JOIN b ON true LIMIT 2",
            "1|1\n1|2",
        ),
        (
            "SELECT a.id, b.id FROM a JOIN b ON a.id < b.id LIMIT 2",
            "1|2\n1|3",
        ),
        (
            "SELECT a.id, b.id FROM a JOIN b ON a.x = b.a_id AND a.id < b.id LIMIT 2",
            "1|8\n1|15",
        ),
        (
            "SELECT a.id, b.id FROM a LEFT JOIN b ON a.x > 1 LIMIT 3",
            "1|~\n2|1\n2|2",
        ),
        (
            "SELECT a.id, b.id FROM a FULL JOIN b ON true LIMIT 1",
            "1|1",
        ),
        (
            "SELECT a.id, b.id, c.id FROM a, b LEFT JOIN a c ON c.id = b.id + 1 LIMIT 2",
            "1|1|2\n1|2|3",
        ),
        (
            "SELECT a.id, b.id, c.id FROM a, b, a c WHERE b.id = c.id LIMIT 2",
            "1|1|1\n1|2|2",
        ),
        ("SELECT * FROM a, b LIMIT 0", ""),
        ("SELECT * FROM a, empty LIMIT 1", ""),
        ("SELECT * FROM (SELECT a.id FROM a, b LIMIT 1) q", "1"),
    ] {
        let start = Instant::now();
        assert_eq!(small(&mut s, sql, 20 * MB), want, "{sql}");
        assert!(start.elapsed() < Duration::from_secs(2), "{sql}");
    }
}

/// The rows with a limit are the first ones without it. This also covers all that must not stop.
#[test]
fn a_limit_does_not_change_which_rows_come_first() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE a (id INT PRIMARY KEY, x INT);
         CREATE TABLE b (id INT PRIMARY KEY, x INT);
         CREATE TABLE c (id INT, x INT);
         INSERT INTO a SELECT i, i % 4 FROM generate_series(1, 9) i;
         INSERT INTO b SELECT i, i % 5 FROM generate_series(1, 8) i;
         INSERT INTO c SELECT i, i % 3 FROM generate_series(3, 9) i; CREATE TABLE none (x INT)",
    );
    let from = [
        "a, b",
        "a, b, c",
        "a, b, c WHERE a.x = c.x",
        "a, b, c WHERE b.x = c.x",
        "a, b, c WHERE a.x = b.x AND b.id = c.id",
        "a, c, b WHERE a.x = b.x AND b.id = c.id",
        "a, b WHERE a.id > 4",
        "a, b WHERE b.id > 4",
        "a, b WHERE a.id + b.id > 9",
        "a JOIN b ON a.x = b.x",
        "a JOIN b ON a.x = b.x AND a.id < b.id",
        "a JOIN b ON a.x = b.x WHERE b.id > 2",
        "a JOIN b USING (x)",
        "a LEFT JOIN b ON a.x = b.id",
        "a LEFT JOIN b ON a.x = b.id JOIN c ON c.x = a.x",
        "a, b LEFT JOIN c ON c.id = b.id",
        "a LEFT JOIN b USING (x) LEFT JOIN c USING (x)",
        "a RIGHT JOIN b ON a.x = b.id",
        "a FULL JOIN b ON a.x = b.id",
        "a, b RIGHT JOIN c ON c.id = b.id",
        "a, generate_series(1, a.x) g",
        "a LEFT JOIN LATERAL generate_series(1, a.x) g ON g > 1",
        "a, generate_series(1, a.x) g, b",
        "a, none",
        "a LEFT JOIN none ON true",
    ];
    let mut compared = 0;
    for from in from {
        for items in [
            "*",
            "a.id",
            "DISTINCT a.x",
            "a.x, count(*)",
            "a.id, unnest(CASE WHEN a.x = 1 THEN '{}' ELSE '{7,8}' END::int[])",
            "a.id, row_number() OVER ()",
        ] {
            let end = if items.contains("count") {
                "GROUP BY a.x"
            } else {
                ""
            };
            let sql = format!("SELECT {items} FROM {from} {end}");
            let all = rows(&mut s, &sql);
            let all: Vec<&str> = all.split('\n').filter(|r| !r.is_empty()).collect();
            for (limit, offset) in [(0, 0), (1, 0), (3, 0), (4, 5), (1000, 0)] {
                let some = rows(&mut s, &format!("{sql} LIMIT {limit} OFFSET {offset}"));
                let want: Vec<&str> = all.iter().skip(offset).take(limit).copied().collect();
                assert_eq!(some, want.join("\n"), "{sql} LIMIT {limit} OFFSET {offset}");
                compared += 1;
            }
            // Any order has to look at all rows.
            if items == "*" {
                continue;
            }
            let sql = format!("{sql} ORDER BY 1 DESC");
            let all = rows(&mut s, &sql);
            let some = rows(&mut s, &format!("{sql} LIMIT 2"));
            assert!(all.starts_with(&some), "{sql}");
        }
    }
    assert_eq!(compared, 25 * 6 * 5);
}

#[test]
fn a_series_stops_at_the_limit() {
    let mut s = sess(&store());
    for (sql, want) in [
        (
            "SELECT * FROM generate_series(1, 1000000000) LIMIT 5",
            "1\n2\n3\n4\n5",
        ),
        (
            "SELECT * FROM generate_series(1, 1000000000) LIMIT 2 OFFSET 3",
            "4\n5",
        ),
        ("SELECT generate_series(1, 1000000000) LIMIT 2", "1\n2"),
        (
            "SELECT * FROM generate_series(1.5, 1000000000) LIMIT 2",
            "1.5\n2.5",
        ),
        (
            "SELECT * FROM generate_series('2024-01-01'::timestamp, '9999-01-01', '1 day') LIMIT 2",
            "2024-01-01 00:00:00\n2024-01-02 00:00:00",
        ),
        // These need more of it.
        (
            "SELECT * FROM generate_series(1, 9) i WHERE i > 5 LIMIT 2",
            "6\n7",
        ),
        (
            "SELECT * FROM generate_series(1, 9) i ORDER BY i DESC LIMIT 2",
            "9\n8",
        ),
        ("SELECT count(*) FROM generate_series(1, 9) LIMIT 1", "9"),
    ] {
        assert_eq!(small(&mut s, sql, MB), want, "{sql}");
    }
    // Without a limit, it fails before the memory runs out.
    let sql = "SELECT count(*) FROM generate_series(1, 1000000000)";
    stops(&mut s, sql, "54000", 1000 * MB);
}

// ---- Large texts ----

#[test]
fn texts_have_a_largest_size() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE FUNCTION doubled(times INT) RETURNS INT LANGUAGE plpgsql AS $$
         DECLARE s TEXT := 'x';
         BEGIN
           FOR i IN 1..times LOOP s := s || s; END LOOP;
           RETURN length(s);
         END $$;
         CREATE TABLE big (s TEXT);
         INSERT INTO big SELECT repeat('a', 1000000)",
    );
    assert_eq!(rows(&mut s, "SELECT doubled(20)"), "1048576");
    for sql in [
        "SELECT doubled(40)",
        // This one has no check of its own.
        "SELECT length(quote_literal(repeat('''', 60000000)))",
        "SELECT repeat('a', 2000000000)",
        "SELECT lpad('a', 2000000000)",
        "SELECT rpad('a', 2000000000, 'xy')",
        "SELECT length(replace(s, 'a', s)) FROM big",
        "SELECT length(regexp_replace(s, 'a', s, 'g')) FROM big",
        "SELECT length(regexp_replace(s, '.*', repeat('\\&', 1000))) FROM big",
        "SELECT length(string_agg(s, '')) FROM big, generate_series(1, 200)",
        "SELECT length(string_agg(s, i::text)) FROM big, generate_series(1, 200) i",
        "SELECT length(concat_ws(s, VARIADIC array_fill('b'::text, ARRAY[1000]))) FROM big",
        "SELECT length(array_to_string(array_fill('b'::text, ARRAY[1000]), s)) FROM big",
        "SELECT length(concat(r, r, 'x')) FROM (SELECT repeat('a', 50000000) r) q",
        "SELECT length(overlay(r placing r from 1 for 0)) FROM (SELECT repeat('😀', 13000000) r) q",
        "SELECT length(b || b) FROM (SELECT convert_to(repeat('a', 60000000), 'UTF8') b) q",
    ] {
        stops(&mut s, sql, "54000", 1200 * MB);
    }
    stops(&mut s, "SELECT lpad('', 100000000, '😀')", "54000", MB);
    // Only what is in the result counts.
    let sql = "SELECT length(string_agg(r, r)) FROM (SELECT repeat('a', 60000000) r) q";
    assert_eq!(rows(&mut s, sql), "60000000");
    assert_eq!(
        rows(
            &mut s,
            "SELECT length(string_agg(s, ',')) FROM big, generate_series(1, 3)"
        ),
        "3000002"
    );
}

#[test]
fn texts_are_repeated_and_padded() {
    let mut s = sess(&store());
    for (sql, want) in [
        (
            "SELECT repeat('ab', 3), repeat('ab', 0), repeat('ab', -1), repeat(NULL, 2)",
            "ababab|||~",
        ),
        (
            "SELECT lpad('hi', 5), lpad('hi', 5, 'xy'), lpad('hello', 2)",
            "   hi|xyxhi|he",
        ),
        (
            "SELECT rpad('hi', 5, 'xy'), rpad('hello', 2), rpad('hi', 5, '')",
            "hixyx|he|hi",
        ),
        (
            "SELECT lpad('hi', -1), lpad('hi', NULL), lpad('é', 3, 'ü'), lpad('7', '3', '0')",
            "|~|üüé|007",
        ),
    ] {
        assert_eq!(rows(&mut s, sql), want, "{sql}");
    }
    assert_eq!(code(&mut s, "SELECT lpad(7, 3, '0')"), "42883");
    assert_eq!(code(&mut s, "SELECT repeat('a')"), "42883");
}

// ---- Constants ----

fn with_events() -> Session {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE e (id INT PRIMARY KEY, ts TIMESTAMPTZ, day DATE, k INT, note TEXT);
         CREATE INDEX e_ts ON e (ts); CREATE INDEX e_day ON e (day); CREATE INDEX e_k ON e (k);
         INSERT INTO e SELECT i, now() - i * interval '10 minutes', current_date - i, i / 2, 'n' || i
           FROM generate_series(1, 5000) i;",
    );
    s
}

#[test]
fn computed_constants_use_an_index() {
    let mut s = with_events();
    for (condition, plan, want) in [
        (
            "ts > now() - interval '1 hour'",
            "IndexRangeScan on e using e_ts",
            "1,2,3,4,5",
        ),
        (
            "now() - interval '1 hour' < ts",
            "IndexRangeScan on e using e_ts",
            "1,2,3,4,5",
        ),
        (
            "ts BETWEEN now() - interval '35 min' AND now() - interval '15 min'",
            "IndexRangeScan on e using e_ts",
            "2,3",
        ),
        (
            "day >= current_date - 2",
            "IndexRangeScan on e using e_day",
            "1,2",
        ),
        (
            "day = current_date - 1 - 1",
            "IndexScan on e using e_day",
            "2",
        ),
        ("id = 2 + 3", "PkLookup", "5"),
        ("id = abs(-5)", "PkLookup", "5"),
        ("abs(-5) = id", "PkLookup", "5"),
        (
            "k = length('abc') AND note <> 'n6'",
            "IndexScan on e using e_k",
            "7",
        ),
        ("id IN (1 + 1, 3, abs(-4))", "KeyLookup", "2,3,4"),
        ("id = ANY(ARRAY[1 + 1, 3])", "KeyLookup", "2,3"),
        ("id = 1 + 1 OR id = 3 + 3", "KeyLookup", "2,6"),
        ("id = 2 + NULL", "PkLookup", "~"),
        ("id = 1.5 * 3", "PkLookup", "~"),
    ] {
        let sql = format!("SELECT * FROM e WHERE {condition}");
        let shown = explain(&mut s, &sql);
        assert!(shown.contains(plan), "{sql}: {shown}");
        let sql = format!("SELECT string_agg(id::text, ',' ORDER BY id) FROM e WHERE {condition}");
        assert_eq!(rows(&mut s, &sql), want, "{sql}");
        let sql =
            format!(
            "SELECT string_agg(e.id::text, ',' ORDER BY e.id) FROM e LEFT JOIN e f ON f.id = e.id
             WHERE {}",
            ["id", "ts", "day", "k", "note"].iter().fold(format!(" {condition}"), |c, n| {
                c.replace(&format!(" {n} "), &format!(" e.{n} "))
            })
        );
        if !condition.ends_with("id") && !condition.ends_with("ts") {
            assert_eq!(rows(&mut s, &sql), want, "{sql}");
        }
    }
    // An `UPDATE` finds its rows the same way.
    run(
        &mut s,
        "UPDATE e SET note = 'new' WHERE ts > now() - interval '1 hour'",
    );
    assert_eq!(
        rows(&mut s, "SELECT count(*) FROM e WHERE note = 'new'"),
        "5"
    );
}

#[test]
fn computed_constants_read_few_rows() {
    let mut s = with_events();
    let lookup = reads(&mut s, "SELECT * FROM e WHERE id = 5");
    assert_eq!(reads(&mut s, "SELECT * FROM e WHERE id = 2 + 3"), lookup);
    let (keys, _, scans) = reads(
        &mut s,
        "SELECT * FROM e WHERE ts > now() - interval '1 hour'",
    );
    assert!(keys <= 10 && scans == 0, "{keys} keys, {scans} scans");
    assert_eq!(
        reads(&mut s, "SELECT * FROM e WHERE id = floor(random() * 10)").2,
        1
    );
}

/// Filters that a parameter turns on or off.
#[test]
fn optional_filters_use_an_index() {
    let mut s = with_events();
    let mut check = |condition: &str, params: &[Value], plan: &str| {
        let sql = |c: &str| format!("SELECT count(*), min(id), max(id), sum(k) FROM e WHERE {c}");
        let hidden = format!("({condition}) IS TRUE");
        let mut run = |sql: &str| {
            let res = s.execute_stmt(&parse_one(sql).unwrap(), params);
            res.unwrap_or_else(|e| panic!("{sql}: {e}")).rows
        };
        let shown = run(&format!("EXPLAIN SELECT * FROM e WHERE {condition}"));
        let shown = shown.iter().map(|r| r[0].to_pg_text()).collect::<String>();
        assert!(shown.contains(plan), "{condition}: {shown}");
        assert_eq!(run(&sql(condition)), run(&sql(&hidden)), "{condition}");
        let join =
            |c: &str| format!("SELECT count(*), sum(f.k) FROM e JOIN e f ON f.id = e.id WHERE {c}");
        let of_e = |c: &str| {
            ["id", "day", "k", "note"]
                .iter()
                .fold(format!(" {c}"), |c, n| {
                    c.replace(&format!(" {n}"), &format!(" e.{n}"))
                        .replace(&format!("({n}"), &format!("(e.{n}"))
                })
        };
        assert_eq!(
            run(&join(&of_e(condition))),
            run(&join(&of_e(&hidden))),
            "{condition}"
        );
    };
    let (int, none) = (Value::Int64, Value::Null);
    let off = [Value::Null];
    let text = |t: &str| Value::Text(t.into());
    let user = "($1::int IS NULL OR k = $1::int)";
    check(user, &[int(5)], "IndexScan on e using e_k");
    check(user, &off, "SeqScan");
    check("(k = $1::int OR $1::int IS NULL)", &[int(5)], "e_k");
    check("(k = $1::int OR $1::int IS NULL)", &off, "SeqScan");
    let two = "($1::int IS NULL OR id = $1::int) AND ($2::int IS NULL OR k = $2::int)";
    check(two, &[int(5), none.clone()], "PkLookup");
    check(two, &[none.clone(), int(5)], "e_k");
    check(two, &[int(5), int(7)], "PkLookup");
    check(two, &[none.clone(), none.clone()], "SeqScan");
    let named = "($1::text = '' OR note = $1::text) AND id < 50";
    check(
        named,
        &[text("n6")],
        "IndexRangeScan on e using PRIMARY KEY",
    );
    check(named, &[text("")], "IndexRangeScan on e using PRIMARY KEY");
    let list = "(cardinality($1::int[]) = 0 OR id = ANY($1::int[]))";
    let ids = |ids: &[i64]| Value::Array(ids.iter().map(|&i| int(i)).collect());
    check(list, &[ids(&[3, 9])], "KeyLookup");
    check(list, &[ids(&[])], "SeqScan");
    let kind = "($1::text = 'id' AND id = $2::int OR $1::text = 'k' AND k = $2::int)";
    check(kind, &[text("id"), int(9)], "PkLookup");
    check(kind, &[text("k"), int(9)], "e_k");
    check(kind, &[none.clone(), int(9)], "NoRows");
    let default = "k = COALESCE($1::int, k)";
    check(default, &[int(5)], "e_k");
    check(default, &off, "SeqScan");
    check("day >= COALESCE($1::date, current_date - 9)", &off, "e_day");
    // All rows match.
    check("day >= COALESCE($1::date, '2000-01-01')", &off, "SeqScan");
    check(
        "id = 5 AND ($1::int IS NOT NULL OR k = 7)",
        &off,
        "PkLookup",
    );
    check("id = 5 AND ($1::int IS NOT NULL OR 1 = 2)", &off, "NoRows");
}

/// These run for each row, or not at all, whatever the other side is.
#[test]
fn an_optional_filter_keeps_effects_and_errors() {
    let mut s = with_events();
    run(&mut s, "CREATE SEQUENCE q");
    let used = "SELECT last_value, is_called FROM q";
    let count = |c: &str| format!("SELECT count(*) FROM e WHERE {c}");
    assert_eq!(rows(&mut s, &count("true OR nextval('q') > 0")), "5000");
    assert_eq!(rows(&mut s, used), "1|f");
    assert_eq!(rows(&mut s, &count("nextval('q') > 0 OR true")), "5000");
    assert_eq!(rows(&mut s, used), "5000|t");
    let page = "SELECT id FROM e WHERE nextval('q') < 0 OR true ORDER BY id LIMIT 1";
    assert_eq!(rows(&mut s, page), "1");
    assert_eq!(rows(&mut s, used), "10000|t");
    assert_eq!(
        rows(&mut s, &count("NULL::int IS NULL OR id = 1 / 0")),
        "5000"
    );
    assert_eq!(code(&mut s, &count("5 IS NULL OR id = 1 / 0")), "22012");
    // Not known without the session, or only for a moment.
    run(&mut s, "SET application_name = '5'");
    for switch in [
        "current_setting('application_name') = '5'",
        "random() < 2",
        "now() > '2000-01-01'",
    ] {
        let sql = format!("SELECT count(*) FROM e WHERE {switch} OR id = 5");
        let plan = explain(&mut s, &sql);
        assert!(plan.contains("SeqScan"), "{sql}: {plan}");
        assert_eq!(rows(&mut s, &sql), "5000", "{sql}");
    }
    // This one adds no rows, which is found out each time that the statement runs.
    let sql = "SELECT id FROM e WHERE now() < '2000-01-01' OR id = 5";
    let plan = explain(&mut s, sql);
    assert!(
        plan.contains("PkLookup") && plan.contains("NoRows"),
        "{plan}"
    );
    assert_eq!(rows(&mut s, sql), "5");
}

/// A name or a type that is wrong is an error, also in a filter that is off.
#[test]
fn an_optional_filter_does_not_hide_a_mistake() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE e (id INT PRIMARY KEY, k INT, note TEXT); CREATE INDEX e_k ON e (k);
         INSERT INTO e SELECT i, i / 2, 'n' || i FROM generate_series(1, 60) i;
         CREATE TABLE nothing (id INT PRIMARY KEY, k INT, note TEXT)",
    );
    let off = [Value::Null];
    for mistake in [
        "t.no_such_column = 5",
        "no_such_column = 5",
        "t.id = 'x'::text",
        "t.id = 'x'",
        "1 / (t.id - 5) = 5",
        "no_such_function(t.id) = 5",
        "t.note + 1 = 5",
        "t.id = COALESCE(5, no_such_column)",
        "t.id = COALESCE(5, t.note)",
        "t.k",
    ] {
        for filter in [
            format!("($1::int IS NULL OR {mistake})"),
            format!("({mistake} OR $1::int IS NULL)"),
            format!("t.k = 3 AND ($1::int IS NOT NULL AND {mistake} OR t.id = 5)"),
            format!("({mistake} OR t.id = 5)"),
        ] {
            for sql in [
                "SELECT * FROM e t WHERE ",
                "SELECT count(*) FROM e t WHERE ",
                "SELECT * FROM nothing t WHERE ",
                "SELECT * FROM e t JOIN e f ON f.id = t.id WHERE ",
                "SELECT * FROM e t LEFT JOIN nothing f ON f.id = t.id WHERE ",
                "SELECT * FROM nothing f, e t WHERE f.id = t.id AND ",
                "UPDATE e t SET note = 'x' WHERE ",
                "UPDATE nothing t SET note = 'x' WHERE ",
                "DELETE FROM e t WHERE ",
            ] {
                let mut outcome = |filter: &str| {
                    let stmt = parse_one(&format!("{sql}{filter}")).unwrap();
                    run(&mut s, "BEGIN");
                    let res = s.execute_stmt(&stmt, &off);
                    run(&mut s, "ROLLBACK");
                    res.map(|r| (r.rows, r.rows_affected))
                        .map_err(|e| (e.sqlstate(), e.to_string()))
                };
                // The planner does not look into this.
                let want = outcome(&format!("({filter}) IS TRUE"));
                assert_eq!(outcome(&filter), want, "{sql}{filter}");
                // These can only fail for a row.
                let is_certain = !matches!(mistake, "t.id = 'x'" | "1 / (t.id - 5) = 5");
                assert!(want.is_err() || !is_certain, "{sql}{filter}");
            }
        }
    }
}

/// `n` rows with columns of many types, all with an index. The first two differ by less than a float
/// can tell.
fn with_types(n: usize) -> Session {
    let mut s = sess(&store());
    run(
        &mut s,
        &format!(
            "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE v (id INT PRIMARY KEY, n NUMERIC, f FLOAT8, r FLOAT4, b BIGINT, d DATE,
                         ts TIMESTAMPTZ, c CHAR(4), vc VARCHAR(4), t TEXT, m mood);
         INSERT INTO v SELECT i, i, i, i, i, '2026-01-01'::date + i, '2026-01-01'::date + i,
             'c' || i % 900, 'c' || i % 900, 'c' || i, 'sad' FROM generate_series(1, {n}) i;
         UPDATE v SET n = 0.1, f = 0.1, r = 0.1, b = 9007199254740992, c = 'ab', vc = 'ab', t = 'ab',
             m = 'ok' WHERE id = 1;
         UPDATE v SET n = 0.10000000000000001, f = 0.5, b = 9007199254740993, t = 'ab  ',
             m = 'happy' WHERE id = 2;
         CREATE INDEX v_n ON v (n); CREATE INDEX v_f ON v (f); CREATE INDEX v_r ON v (r);
         CREATE INDEX v_b ON v (b); CREATE INDEX v_d ON v (d); CREATE INDEX v_ts ON v (ts);
         CREATE INDEX v_c ON v (c); CREATE INDEX v_vc ON v (vc); CREATE INDEX v_t ON v (t);
         CREATE INDEX v_m ON v (m); CREATE TABLE one (x INT); INSERT INTO one VALUES (1)"
        ),
    );
    s
}

/// All arguments of `COALESCE` decide how its value is compared.
#[test]
fn a_default_keeps_the_type_of_all_arguments() {
    let mut s = with_types(2000);
    for (condition, want) in [
        // As floats, both are 0.1.
        ("v.n = COALESCE(0.1, v.f)", Some("1,2")),
        ("v.n = COALESCE(0.1, v.n)", Some("1")),
        ("v.n = COALESCE(0.1::float8, v.n)", Some("1,2")),
        ("v.f = COALESCE(0.1, v.f)", Some("1")),
        ("v.f = COALESCE(0.1, v.n)", None),
        ("v.r = COALESCE(0.1, v.r)", None),
        ("v.r = COALESCE(0.1::float4, v.r)", None),
        ("v.b = COALESCE(9007199254740993, v.f)", Some("1,2")),
        ("v.b = COALESCE(9007199254740993, v.b)", Some("2")),
        ("v.b = COALESCE(9007199254740993, v.id)", Some("2")),
        ("v.b = COALESCE(NULL, 9007199254740993, v.f)", Some("1,2")),
        (
            "v.b = COALESCE(NULL::float8, 9007199254740993, v.b)",
            Some("1,2"),
        ),
        ("v.b = COALESCE(9007199254740992::float8, v.b)", Some("1,2")),
        ("v.n <= COALESCE(0.1::float8, v.n)", Some("1,2")),
        ("v.n = COALESCE(0.1::float4, v.f)", None),
        ("v.b = COALESCE('77', v.b)", Some("77")),
        ("v.d = COALESCE('2026-01-08', v.d)", Some("7")),
        ("v.d <= COALESCE('2026-01-03', v.d)", Some("1,2")),
        ("v.d = COALESCE('2026-01-08', v.ts)", None),
        ("v.ts = COALESCE('2026-01-08', v.d)", None),
        ("v.ts = COALESCE('2026-01-08'::date, v.ts)", None),
        ("v.c = COALESCE('ab  ', v.c)", None),
        ("v.c = COALESCE('ab  ', v.t)", None),
        ("v.t = COALESCE('ab  ', v.t)", Some("2")),
        ("v.t = COALESCE('ab  ', v.c)", None),
        ("v.vc = COALESCE('ab', v.vc)", None),
        ("v.vc = COALESCE('ab and more', v.vc)", None),
        ("v.m = COALESCE('ok', v.m)", Some("1")),
        ("v.m >= COALESCE('ok', v.m)", Some("1,2")),
        ("v.m > COALESCE('ok'::mood, v.m)", Some("2")),
    ] {
        for (from, end) in [
            ("v", ""),
            ("v JOIN one ON x = 1", ""),
            ("one, v", "AND x = 1"),
        ] {
            let mut get = |condition: &str| {
                let sql = format!(
                    "SELECT string_agg(v.id::text, ',' ORDER BY v.id) FROM {from}
                     WHERE {condition} {end}"
                );
                match s.execute_sql(&sql) {
                    Ok(res) => res[0].rows[0][0].to_pg_text(),
                    Err(e) => e.sqlstate().into(),
                }
            };
            let got = get(condition);
            assert_eq!(
                got,
                get(&format!("({condition}) IS TRUE")),
                "{condition}: {from}"
            );
            if let Some(want) = want {
                assert_eq!(got, want, "{condition}: {from}");
            }
        }
    }
    for (condition, index) in [
        ("b = COALESCE(77, b)", "v_b"),
        ("n = COALESCE(77, n)", "v_n"),
        ("f = COALESCE(77::float8, f)", "v_f"),
        ("d = COALESCE('2026-01-08', d)", "v_d"),
        ("t = COALESCE('c7', t)", "v_t"),
        ("ts >= COALESCE(NULL, '2031-01-01', ts)", "v_ts"),
    ] {
        let plan = explain(&mut s, &format!("SELECT * FROM v WHERE {condition}"));
        assert!(plan.contains(index), "{condition}: {plan}");
    }
}

#[test]
fn a_default_of_any_type_finds_what_a_scan_finds() {
    let mut s = with_types(80);
    let columns = ["id", "n", "f", "r", "b", "d", "ts", "c", "vc", "t", "m"];
    let constants = [
        "0.1",
        "0.1::float8",
        "0.1::float4",
        "9007199254740993",
        "9007199254740992::float8",
        "9007199254740993::numeric",
        "7",
        "7::float8",
        "'2026-01-08'",
        "'2026-01-08'::date",
        "'2026-01-08 00:00+00'::timestamptz",
        "'2026-01-08 12:00+00'::timestamptz",
        "'2026-01-08'::timestamp",
        "'ab  '",
        "'ab'",
        "'ab  '::text",
        "'ab  '::char(4)",
        "'ab'::varchar(4)",
        "'ok'",
        "'ok'::mood",
        "'77'",
    ];
    let mut compared = 0;
    for column in columns {
        for constant in constants {
            for other in columns {
                for op in ["=", "<="] {
                    let condition = format!("{column} {op} COALESCE({constant}, {other})");
                    let sql = |c: &str| format!("SELECT count(*), sum(id) FROM v WHERE {c}");
                    let Ok(found) = s.execute_sql(&sql(&condition)) else {
                        continue;
                    };
                    let hidden = format!("({condition}) IS TRUE");
                    assert_eq!(
                        found[0].rows,
                        s.execute_sql(&sql(&hidden)).unwrap()[0].rows,
                        "{condition}"
                    );
                    compared += 1;
                }
            }
        }
    }
    assert!(compared > 600, "{compared}");
}

#[test]
fn optional_filters_read_few_rows() {
    let mut s = with_events();
    for sql in [
        "SELECT * FROM e WHERE (5 IS NULL OR id = 5)",
        "UPDATE e SET note = 'x' WHERE (5 IS NULL OR id = 5)",
        "DELETE FROM e WHERE (NULL IS NULL OR k = 1) AND id = COALESCE(5, id)",
        "SELECT count(*) FROM e WHERE (5 IS NULL OR id = 5)",
    ] {
        let (keys, ranges, scans) = reads(&mut s, sql);
        assert!(
            keys + ranges <= 10 && scans == 0,
            "{sql}: {keys} keys, {ranges} ranges"
        );
    }
}

/// A parameter can make the condition false for all rows, but only for this run of the statement.
#[test]
fn a_filter_that_no_row_meets_reads_nothing_until_it_changes() {
    let mut s = with_events();
    for condition in [
        "($1::text = 'id' AND id = 5 OR $1::text = 'k' AND k = 7)",
        "($1::text IS NOT NULL AND id < 3 OR $1::text = 'k' AND k = 7) AND note <> ''",
        "note <> '' AND ($1::text = 'id' OR $1::text = 'k')",
    ] {
        for from in ["e", "e JOIN (SELECT 1 AS one) o ON true"] {
            let sql = format!("SELECT id FROM {from} WHERE {condition}");
            let query = parse_one(&sql).unwrap();
            let shown = parse_one(&format!("EXPLAIN {sql}")).unwrap();
            let always = format!("SELECT id FROM {from} WHERE ({condition}) IS TRUE");
            let always = parse_one(&always).unwrap();
            for param in [None, Some("id"), None, Some("k"), Some("id"), None] {
                let params = [param.map_or(Value::Null, |p| Value::Text(p.into()))];
                run(&mut s, "BEGIN; SET LOCAL kvist.track_reads = on");
                let mut found = s.execute_stmt(&query, &params).unwrap().rows;
                let end = "SELECT kvist_register_read_set('reads'); COMMIT";
                let summary = s.execute_sql(end).unwrap()[0].rows[0][0].to_pg_text();
                let read: RegisterSummary = serde_json::from_str(&summary).unwrap();
                let mut want = s.execute_stmt(&always, &params).unwrap().rows;
                found.sort_by_key(|r| r[0].to_pg_text());
                want.sort_by_key(|r| r[0].to_pg_text());
                assert_eq!(found, want, "{sql} {param:?}");
                assert_eq!(found.is_empty(), param.is_none(), "{sql} {param:?}");
                let scans = read.full_table_scans.len();
                if param.is_none() {
                    // The keys are those of the table in the catalog.
                    let few = read.keys < 5 && read.ranges == 0 && scans == 0;
                    assert!(few, "{sql}: {} keys, {scans} scans", read.keys);
                }
                if from == "e" {
                    let plan = s.execute_stmt(&shown, &params).unwrap().rows;
                    let plan: String = plan.iter().map(|r| r[0].to_pg_text()).collect();
                    assert_eq!(
                        plan.contains("NoRows on e"),
                        param.is_none(),
                        "{sql}: {plan}"
                    );
                }
            }
        }
    }
}

/// What a constant is compared with does not depend on whether there is a join.
#[test]
fn computed_arrays_without_items_keep_their_type() {
    let mut s = with_events();
    for (condition, want) in [
        ("e.id = ANY(ARRAY[]::int[])", "0"),
        ("e.k = ANY(ARRAY[NULL]::int[])", "0"),
        ("e.k + 0 = ANY(string_to_array('', ',')::int[])", "0"),
        ("e.k = ANY(string_to_array('2,3', ',')::int[])", "4"),
        ("ARRAY[e.k] = ARRAY[]::int[]", "0"),
        ("e.k IN (1 + 1, NULL)", "2"),
        ("e.id = 5 AND e.day = ANY(ARRAY[]::date[])", "0"),
    ] {
        for from in [
            "e",
            "e JOIN e f ON f.id = e.id",
            "e LEFT JOIN e f ON f.id = e.id",
            "e, e f",
        ] {
            let end = if from == "e, e f" {
                "AND f.id = e.id"
            } else {
                ""
            };
            let sql = format!("SELECT count(*) FROM {from} WHERE {condition} {end}");
            assert_eq!(rows(&mut s, &sql), want, "{sql}");
        }
    }
}

/// The first rows can expire, and then others have to be known.
#[test]
fn a_live_query_with_a_limit_knows_the_rows_that_come_next() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE e (id INT PRIMARY KEY, ts TIMESTAMPTZ); CREATE INDEX e_ts ON e (ts);
         INSERT INTO e SELECT i, now() - i * interval '1 minute' FROM generate_series(2, 400, 2) i",
    );
    let named = Arc::new(Mutex::new(false));
    let log = named.clone();
    st.on_commit_event_with_store(move |st, ev| {
        *log.lock().unwrap() |= st
            .reactive()
            .match_commit(ev)
            .iter()
            .any(|id| id == "reads");
    });
    let recent = "WHERE e.ts > now() - interval '1 day'";
    // Is the query told about a new row that is far from the first ones?
    for (sql, want) in [
        (format!("SELECT id FROM e {recent} LIMIT 2"), true),
        (
            format!("SELECT id FROM e {recent} ORDER BY id LIMIT 2"),
            true,
        ),
        (
            format!("SELECT id FROM e {recent} ORDER BY id DESC LIMIT 2"),
            true,
        ),
        (
            format!("SELECT id FROM e {recent} ORDER BY ts LIMIT 2"),
            true,
        ),
        (
            format!("SELECT e.id FROM e JOIN e f ON f.id = e.id {recent} LIMIT 2"),
            true,
        ),
        (
            format!("SELECT id FROM e {recent} AND ts < now() ORDER BY ts DESC LIMIT 2"),
            true,
        ),
        // The last ones expire first, so what comes after them has expired as well.
        (
            format!("SELECT id FROM e {recent} ORDER BY ts DESC LIMIT 2"),
            false,
        ),
        (
            format!("SELECT id FROM e {recent} AND id + 0 > 0 ORDER BY ts DESC LIMIT 2"),
            false,
        ),
    ] {
        assert_eq!(rows(&mut s, &sql).lines().count(), 2, "{sql}");
        reads(&mut s, &sql);
        *named.lock().unwrap() = false;
        run(
            &mut s,
            "INSERT INTO e VALUES (201, now() - interval '201 minutes')",
        );
        assert_eq!(*named.lock().unwrap(), want, "{sql}");
        run(&mut s, "DELETE FROM e WHERE id = 201");
    }
}

/// Nobody runs a live query again just because time goes on. So it may only leave out rows that
/// cannot appear later.
#[test]
fn live_queries_do_not_depend_on_when_they_ran() {
    let mut s = with_events();
    for condition in [
        "ts <= now()",
        "ts < now() + interval '1 hour'",
        "day = current_date",
        "day IN (current_date, current_date - 1)",
        "ts > now() - interval '1 month'",
        "ts > '2100-01-01'::timestamptz - (now() - '2024-01-01'::timestamptz)",
    ] {
        let sql = format!("SELECT * FROM e WHERE {condition}");
        assert_eq!(reads(&mut s, &sql).2, 1, "{sql}");
        // An index would be better, if not for the time. Without another condition, most rows match.
        let sql = format!("{sql} AND ts > now() - interval '5 hours' AND ts < now()");
        assert!(!explain(&mut s, &sql).contains("SeqScan"), "{sql}");
    }
}

#[test]
fn what_differs_between_rows_is_not_a_constant() {
    let mut s = with_events();
    run(
        &mut s,
        "CREATE SEQUENCE q; CREATE FUNCTION next() RETURNS INT LANGUAGE sql VOLATILE
           AS $$ SELECT nextval('q')::int $$",
    );
    for constant in [
        "floor(random() * 10)",
        "floor(random() * 10)::int + 1",
        "nextval('q')",
        "next()",
        "k + 1",
        "CASE WHEN true THEN 5 END",
        "length(gen_random_uuid()::text)",
        "extract(second FROM clock_timestamp())",
    ] {
        let sql = format!("SELECT * FROM e WHERE id = {constant}");
        let plan = explain(&mut s, &sql);
        assert!(plan.contains("SeqScan"), "{sql}: {plan}");
    }
    // Once per row, or it would be 1 for all of them.
    assert_eq!(
        rows(&mut s, "SELECT count(*) FROM e WHERE id = nextval('q')"),
        "5000"
    );
    // An error only counts for a row that gets there.
    run(&mut s, "CREATE TABLE empty (id INT PRIMARY KEY)");
    assert_eq!(rows(&mut s, "SELECT * FROM empty WHERE id = 1 / 0"), "");
    assert_eq!(
        rows(
            &mut s,
            "SELECT id FROM e WHERE id = 1 OR id < 1 AND id = 1 / 0"
        ),
        "1"
    );
    assert_eq!(code(&mut s, "SELECT * FROM e WHERE id = 1 / 0"), "22012");
}

#[test]
fn a_prepared_statement_computes_its_constants_each_time() {
    let mut s = with_events();
    run(&mut s, "CREATE TABLE seen (at TIMESTAMPTZ PRIMARY KEY)");
    let later = parse_one("SELECT count(*) FROM seen WHERE at > now() - interval '2 s'").unwrap();
    let count = |s: &mut Session| s.execute_stmt(&later, &[]).unwrap().rows[0][0].to_pg_text();
    // Each row leaves the range as time goes on.
    run(
        &mut s,
        "INSERT INTO seen VALUES (now() + interval '1 hour'), (now())",
    );
    let start = Instant::now();
    while count(&mut s) != "1" {
        assert!(start.elapsed() < Duration::from_secs(30));
        std::thread::sleep(Duration::from_millis(100));
    }
    run(
        &mut s,
        "INSERT INTO seen VALUES (now() + interval '2 hours')",
    );
    assert_eq!(count(&mut s), "2");

    let sum = parse_one("SELECT id FROM e WHERE id = $1 + 1").unwrap();
    for n in [4, 6] {
        let res = s.execute_stmt(&sum, &[Value::Int64(n)]).unwrap();
        assert_eq!(res.rows, [[Value::Int64(n + 1)]]);
    }
}

// ---- Conditions that are never true ----

/// Clients send these for an empty list.
#[test]
fn a_condition_that_is_never_true_reads_nothing() {
    let mut s = with_events();
    for sql in [
        "SELECT * FROM e WHERE 1=0",
        "SELECT * FROM e WHERE false",
        "SELECT * FROM e WHERE NULL",
        "SELECT * FROM e WHERE 1 = NULL",
        "SELECT * FROM e WHERE id = 5 AND NOT true",
        "SELECT * FROM e WHERE (1=0) AND note = 'n1' ORDER BY ts DESC LIMIT 20",
        "SELECT * FROM e WHERE 10 / (id - 5) = 1 AND 1 = 0",
        "SELECT * FROM e WHERE 'a' = ANY ('{}'::text[])",
        "SELECT * FROM e LIMIT 0",
        "SELECT * FROM e ORDER BY note LIMIT 0",
        "SELECT * FROM e WHERE note = 'n1' ORDER BY ts LIMIT 0",
        "UPDATE e SET note = 'x' WHERE 1=0",
        "DELETE FROM e WHERE id > 5 AND 1=0",
    ] {
        let (keys, ranges, scans) = reads(&mut s, sql);
        // The keys are those of the table in the catalog.
        assert!(keys < 5, "{sql} read {keys} keys");
        assert_eq!((ranges, scans), (0, 0), "{sql}");
        assert_eq!(rows(&mut s, sql), "", "{sql}");
    }
    for sql in [
        "SELECT * FROM e WHERE id = 5 AND 1=0",
        "SELECT count(*) FROM e WHERE 1=0",
        "SELECT * FROM e ORDER BY note LIMIT 0",
    ] {
        let plan = explain(&mut s, sql);
        assert!(plan.contains("NoRows on e"), "{sql}: {plan}");
    }
    for (sql, want) in [
        ("SELECT count(*), max(id), 7 FROM e WHERE 1=0", "0|~|7"),
        ("SELECT note, count(*) FROM e WHERE 1=0 GROUP BY note", ""),
        ("SELECT count(*) FROM e WHERE 1=0 HAVING true", "0"),
        ("SELECT count(*) FROM e WHERE 1=1 AND NOT false", "5000"),
        ("SELECT count(*) FROM e WHERE id = 5 OR 1=0", "1"),
        ("SELECT count(*) FROM e WHERE NOT (1=0)", "5000"),
        (
            "SELECT id FROM (SELECT * FROM e WHERE 1=0) x UNION ALL SELECT 3",
            "3",
        ),
        // Also if a row of another table decides it.
        (
            "SELECT i, (SELECT count(*) FROM e WHERE i = 2 AND id < 9) FROM generate_series(1, 3) i",
            "1|0\n2|8\n3|0",
        ),
        (
            "SELECT i, EXISTS (SELECT 1 FROM e WHERE i = 2) FROM (VALUES (1), (2), (1), (2)) v(i)",
            "1|f\n2|t\n1|f\n2|t",
        ),
        (
            "SELECT count(*) FROM e a LEFT JOIN e b ON a.id = b.id AND 1=0",
            "5000",
        ),
    ] {
        assert_eq!(rows(&mut s, sql), want, "{sql}");
    }
    let is_any = parse_one("SELECT count(*) FROM e WHERE $1 AND id < 4").unwrap();
    for (param, want) in [
        (Value::Bool(false), 0),
        (Value::Bool(true), 3),
        (Value::Null, 0),
        (Value::Bool(true), 3),
    ] {
        let res = s.execute_stmt(&is_any, &[param]).unwrap();
        assert_eq!(res.rows, [[Value::Int64(want)]]);
    }
    // The columns are still there, and have to be right.
    let res = s.execute_sql("SELECT id, note FROM e WHERE 1=0").unwrap();
    let names: Vec<_> = res[0].columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "note"]);
    for (sql, want) in [
        ("SELECT nope FROM e WHERE 1=0", "42703"),
        ("SELECT * FROM e WHERE 1=0 AND nope = 1", "42703"),
        ("SELECT * FROM nope WHERE 1=0", "42P01"),
        ("SELECT * FROM e WHERE 1", "42804"),
    ] {
        assert_eq!(code(&mut s, sql), want, "{sql}");
    }
}

/// What a condition does besides giving a result happens as before.
#[test]
fn a_condition_with_effects_runs_before_one_that_is_never_true() {
    let mut s = with_events();
    run(
        &mut s,
        "CREATE SEQUENCE q; CREATE TABLE few (id INT PRIMARY KEY); INSERT INTO few VALUES (1), (2);
         CREATE TABLE log (what TEXT);
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS
           'BEGIN INSERT INTO log VALUES (TG_OP); RETURN NULL; END';
         CREATE TRIGGER few_note AFTER UPDATE OR DELETE ON few FOR EACH STATEMENT
           EXECUTE FUNCTION note()",
    );
    let next = |s: &mut Session| rows(s, "SELECT nextval('q')");
    run(&mut s, "SELECT * FROM few WHERE nextval('q') > 0 AND 1=0");
    assert_eq!(next(&mut s), "3");
    run(&mut s, "SELECT * FROM few WHERE 1=0 AND nextval('q') > 0");
    assert_eq!(next(&mut s), "4");
    // It fails if there is a row, and only then.
    let sql = "SELECT * FROM few WHERE 1 / 0 = 1 AND 1=0";
    assert_eq!(code(&mut s, sql), "22012");
    run(
        &mut s,
        "UPDATE few SET id = 5 WHERE 1=0; DELETE FROM few WHERE 1=0",
    );
    assert_eq!(rows(&mut s, "SELECT * FROM log"), "UPDATE\nDELETE");
}

/// A live query runs again only if what it has read changes. So one that shows nothing just because
/// of the time, or of a setting, has to read the table.
#[test]
fn a_live_query_that_time_or_a_setting_empties_reads_the_table() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE few (id INT PRIMARY KEY); INSERT INTO few SELECT generate_series(1, 400);
         SET app.shown = 'no'",
    );
    for condition in [
        "now() > '2100-01-01'",
        "(now() < '2100-01-01') = false",
        "NOT (now() < '2100-01-01')",
        "now() < '2020-01-01'",
        "'2020-01-01' > now()",
        "statement_timestamp() > '2100-01-01'",
        "current_date = '2100-01-01'",
        "current_date BETWEEN '2100-01-01' AND '2100-02-01'",
        "current_setting('app.shown') = 'yes'",
        "current_setting('app.shown') IN ('yes', 'on')",
        "to_char(now(), 'YYYY') = '2100'",
    ] {
        let sql = format!("SELECT * FROM few WHERE {condition}");
        assert_eq!(rows(&mut s, &sql), "", "{sql}");
        assert_eq!(reads(&mut s, &sql).2, 1, "{sql}");
        // Also next to another table.
        let sql = format!("SELECT * FROM few a JOIN few b ON a.id = b.id WHERE {condition}");
        assert_ne!(reads(&mut s, &sql).2, 0, "{sql}");
        // Also if other rows are shown anyway.
        let sql = format!("SELECT * FROM few WHERE id = 1 OR {condition}");
        assert_eq!(rows(&mut s, &sql), "1", "{sql}");
        assert_eq!(reads(&mut s, &sql).2, 1, "{sql}");
        // Here the row that may be shown later is enough.
        let either = |c: &str| format!("SELECT * FROM few WHERE id = 1 OR id = 2 AND {c}");
        let sql = either(condition);
        assert_eq!(rows(&mut s, &sql), "1", "{sql}");
        let (without, _, full) = reads(&mut s, &either("1 = 0"));
        assert_eq!(full, 0);
        assert!(reads(&mut s, &sql).0 > without, "{sql}");
    }
    assert_eq!(reads(&mut s, "SELECT * FROM few WHERE 1=0").2, 0);
}

/// The table is still locked, but nothing that was read can be in conflict.
#[test]
fn a_condition_that_is_never_true_locks_the_table() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY); CREATE TABLE log (id INT)",
    );
    let mut other = sess(&st);
    for sql in ["DELETE FROM t WHERE 1=0", "UPDATE t SET id = 1 WHERE 1=0"] {
        run(&mut s, &format!("BEGIN; {sql}"));
        run(&mut other, "BEGIN");
        let lock = "LOCK TABLE t IN SHARE MODE NOWAIT";
        assert_eq!(code(&mut other, lock), "55P03", "{sql}");
        run(&mut other, "ROLLBACK");
        run(&mut s, "ROLLBACK");
    }
    run(
        &mut s,
        "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT * FROM t WHERE 1=0; INSERT INTO log VALUES (1)",
    );
    run(&mut other, "INSERT INTO t VALUES (1)");
    run(&mut s, "COMMIT");
}

/// Each row is freed when its row of the result is made. A copy of it for the window functions took
/// more than half of the memory.
#[test]
fn window_functions_do_not_copy_rows() {
    let mut s = sess(&store());
    const ROWS: usize = 40_000;
    run(
        &mut s,
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT, amount FLOAT8);
             INSERT INTO t SELECT i, i::BIGINT * 7919 % 1000003, 'name ' || i % 500, i * 0.5
                 FROM generate_series(1, {ROWS}) i"
        ),
    );
    let number = "row_number() OVER (PARTITION BY b ORDER BY a) r";
    for (items, max) in [(number.to_string(), 400), (format!("*, {number}"), 550)] {
        let sql = format!("SELECT max(r) FROM (SELECT {items} FROM t) x");
        assert_eq!(small(&mut s, &sql, max * ROWS), "80", "{sql}");
    }
}

/// Aggregates over `()` compute one value instead of a hash map, sort keys and N copies.
#[test]
fn over_empty_aggregates_do_not_allocate_per_row() {
    let mut s = sess(&store());
    const ROWS: usize = 40_000;
    run(
        &mut s,
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT, amount FLOAT8);
             INSERT INTO t SELECT i, i % 100, 'åäö-' || (i % 50), i * 0.5
                 FROM generate_series(1, {ROWS}) i"
        ),
    );
    // Four OVER () aggregates together should add almost no per-row peak memory beyond the scan.
    let sql = "SELECT id, count(*) OVER (), sum(a) OVER (), min(b) OVER (), max(amount) OVER ()
               FROM t ORDER BY id LIMIT 5";
    let (out, used) = peak(|| rows(&mut s, sql));
    assert_eq!(
        out,
        "1|40000|1980000|åäö-0|20000\n\
         2|40000|1980000|åäö-0|20000\n\
         3|40000|1980000|åäö-0|20000\n\
         4|40000|1980000|åäö-0|20000\n\
         5|40000|1980000|åäö-0|20000"
    );
    // Without WindowColumn::Constant, four eval_window calls add ~18 MB on 40k rows.
    assert!(
        used < 450 * ROWS,
        "OVER () aggregates used {} bytes/row",
        used / ROWS
    );
}

/// Edge cases for constant `OVER ()` window aggregates: NULLs, frames, UTF-8, errors, volatile
/// functions, transactions with savepoints, and prepared statement types.
#[test]
fn over_empty_aggregate_edge_cases() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE e (id INT PRIMARY KEY, g TEXT, n INT, v NUMERIC);
         INSERT INTO e VALUES
             (1, 'åäö', 10, 1.50),
             (2, NULL, NULL, NULL),
             (3, '🔥', 30, 2.50),
             (4, 'beta', 20, 3.00);
         CREATE SEQUENCE seq_w;",
    );
    // Whole-partition frames vs non-whole frames (running ROWS and EXCLUDE CURRENT ROW).
    assert_eq!(
        rows(
            &mut s,
            "SELECT id,
                    count(*) OVER (),
                    count(g) OVER (),
                    sum(n) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING),
                    sum(n) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    sum(n) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    sum(n) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW),
                    min(g) OVER (),
                    max(g) OVER ()
             FROM e ORDER BY id"
        ),
        "1|4|3|60|60|10|50|beta|🔥\n\
         2|4|3|60|60|10|60|beta|🔥\n\
         3|4|3|60|60|40|30|beta|🔥\n\
         4|4|3|60|60|60|40|beta|🔥"
    );
    // All-NULL values and empty result keep exact column types.
    let res = s
        .execute_sql("SELECT id, count(*) OVER (), sum(v) OVER () FROM e WHERE id = 2")
        .unwrap();
    assert_eq!(res[0].columns[1].data_type, kvist_sql::DataType::Int8);
    assert_eq!(res[0].columns[2].data_type, kvist_sql::DataType::Numeric);
    assert_eq!(
        res[0].rows[0],
        vec![Value::Int64(2), Value::Int64(1), Value::Null]
    );

    let empty = s
        .execute_sql("SELECT id, count(*) OVER (), sum(v) OVER () FROM e WHERE false")
        .unwrap();
    assert!(empty[0].rows.is_empty());
    assert_eq!(empty[0].columns[1].data_type, kvist_sql::DataType::Int8);
    assert_eq!(empty[0].columns[2].data_type, kvist_sql::DataType::Numeric);

    // Volatile function inside OVER () still runs once per row.
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, sum(nextval('seq_w')) OVER () FROM e ORDER BY id LIMIT 2"
        ),
        "1|10\n2|10"
    );
    assert_eq!(rows(&mut s, "SELECT last_value FROM seq_w"), "4");

    // Errors in aggregate argument and FILTER still fire.
    assert_eq!(
        code(&mut s, "SELECT sum(1 / (id - 3)) OVER () FROM e"),
        "22012"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT count(*) FILTER (WHERE 1 / (id - 3) > 0) OVER () FROM e"
        ),
        "22012"
    );

    // Uncommitted transaction writes and savepoints.
    run(&mut s, "BEGIN");
    run(&mut s, "INSERT INTO e VALUES (5, 'new', 40, 4.00)");
    run(&mut s, "SAVEPOINT sp1");
    run(&mut s, "DELETE FROM e WHERE id = 1");
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, count(*) OVER (), sum(n) OVER () FROM e ORDER BY id LIMIT 2"
        ),
        "2|4|90\n3|4|90"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp1");
    assert_eq!(
        rows(
            &mut s,
            "SELECT id, count(*) OVER (), sum(n) OVER () FROM e ORDER BY id LIMIT 2"
        ),
        "1|5|100\n2|5|100"
    );
    run(&mut s, "ROLLBACK");

    // Prepared statement with parameters in WHERE, FILTER, string_agg separator, and LIMIT.
    let stmt = parse_one(
        "SELECT id, count(*) OVER (), count(*) FILTER (WHERE n >= $1) OVER (),
                string_agg(g, $2) OVER ()
         FROM e WHERE id <= $3 ORDER BY id LIMIT $4",
    )
    .unwrap();
    let res = s
        .execute_stmt(
            &stmt,
            &[
                Value::Int64(20),
                Value::Text("|".into()),
                Value::Int64(4),
                Value::Int64(2),
            ],
        )
        .unwrap();
    assert_eq!(res.columns[1].data_type, kvist_sql::DataType::Int8);
    assert_eq!(res.columns[2].data_type, kvist_sql::DataType::Int8);
    assert_eq!(res.rows.len(), 2);
    assert_eq!(res.rows[0][1], Value::Int64(4));
    assert_eq!(res.rows[0][2], Value::Int64(2));
    assert_eq!(res.rows[0][3], Value::Text("åäö|🔥|beta".into()));
}

/// Paginated queries with `OVER ()` aggregates read only the page and stream the aggregate without
/// materializing all rows, while live queries still track full-table reads.
#[test]
fn window_limit_split_uses_bounded_memory_and_tracks_live_reads() {
    let mut s = sess(&store());
    const ROWS: usize = 40_000;
    run(
        &mut s,
        &format!(
            "CREATE TABLE u (id INT PRIMARY KEY, name TEXT);
             INSERT INTO u SELECT i, 'user-' || i FROM generate_series(1, 500) i;
             CREATE TABLE t (
                 id INT PRIMARY KEY,
                 user_id INT,
                 status TEXT,
                 created_at INT,
                 v INT,
                 body TEXT
             );
             INSERT INTO t SELECT i, (i % 500) + 1,
                 CASE WHEN i % 5 = 0 THEN 'open' ELSE 'closed' END,
                 ((i::BIGINT * 7919) % 1000003)::INT,
                 i % 100,
                 repeat('x', 200)
             FROM generate_series(1, {ROWS}) i;
             CREATE INDEX idx_status_created ON t (status, created_at);"
        ),
    );

    // All three indexed split forms must stay well under 2 MB (full scan of 40k wide rows is ~20 MB).
    for (sql, want_first) in [
        (
            "SELECT id, count(*) OVER () FROM t ORDER BY id LIMIT 5",
            "1|40000",
        ),
        (
            "SELECT *, count(*) OVER () AS total FROM t ORDER BY id LIMIT 5",
            &format!("1|2|closed|7919|1|{}|40000", "x".repeat(200)),
        ),
        (
            "SELECT t.id, u.name, count(*) OVER () AS total FROM t LEFT JOIN u ON u.id = t.user_id ORDER BY t.id LIMIT 5",
            "1|user-2|40000",
        ),
        (
            "SELECT id, status, count(*) OVER () FROM t WHERE status = 'open' ORDER BY created_at DESC LIMIT 5 OFFSET 20",
            "",
        ),
    ] {
        let out = small(&mut s, sql, 2 * MB);
        let lines: Vec<&str> = out.lines().collect();
        assert_eq!(lines.len(), 5, "{sql}");
        if !want_first.is_empty() {
            assert_eq!(lines[0], want_first, "{sql}");
        } else {
            assert!(lines[0].ends_with("|8000"), "{sql}: {}", lines[0]);
        }
    }

    // Live queries (track_reads = on) stay off the split path and still note the full table scan.
    let (_, _, full_scans) = reads(
        &mut s,
        "SELECT id, count(*) OVER () FROM t ORDER BY id LIMIT 5",
    );
    assert_eq!(full_scans, 1);

    // Volatile function in select list or WHERE stays off split path.
    run(&mut s, "CREATE SEQUENCE seq_wl");
    let _ = rows(
        &mut s,
        "SELECT id, nextval('seq_wl'), count(*) OVER () FROM t WHERE id <= 100 ORDER BY id LIMIT 5",
    );
    assert_eq!(rows(&mut s, "SELECT last_value FROM seq_wl"), "100");
}

/// Ordered window functions with LIMIT read only the needed prefix in O(K) memory.
#[test]
fn ordered_window_limit_uses_bounded_memory() {
    const ROWS: usize = 30_000;
    let mut s = sess(&store());
    run(
        &mut s,
        &format!(
            "CREATE TABLE wl (id INT8 PRIMARY KEY, a INT8, b INT8, x INT8, pad TEXT);
             INSERT INTO wl SELECT i, (i - 1) % 200, ((i * 7919) % {ROWS}) / 4, (i % 50) + 1,
                 repeat('p', 120)
             FROM generate_series(1, {ROWS}) i;
             CREATE INDEX idx_wl_b ON wl (b);
             CREATE INDEX idx_wl_ab ON wl (a, b);"
        ),
    );
    // Warm up catalog cache before measuring peak query memory.
    let _ = rows(
        &mut s,
        "SELECT id, row_number() OVER (ORDER BY id) FROM wl ORDER BY id LIMIT 1",
    );
    for sql in [
        "SELECT id, row_number() OVER (ORDER BY id) FROM wl ORDER BY id LIMIT 20",
        "SELECT id, sum(x) OVER (ORDER BY id), lead(x, 2) OVER (ORDER BY id) FROM wl ORDER BY id LIMIT 20 OFFSET 200",
        "SELECT id, b, rank() OVER (ORDER BY b), sum(x) OVER (ORDER BY b) FROM wl ORDER BY b LIMIT 20",
        "SELECT id, a, b, row_number() OVER (PARTITION BY a ORDER BY b) FROM wl ORDER BY a, b LIMIT 20",
    ] {
        let out = small(&mut s, sql, 4 * MB);
        assert_eq!(out.lines().count(), 20, "{sql}");
    }
}

/// Newest-row-per-group queries with an index on (a, b) jump from group to group in O(G*k) memory.
#[test]
fn window_topn_group_skip_uses_bounded_memory() {
    const ROWS: usize = 30_000;
    let mut s = sess(&store());
    run(
        &mut s,
        &format!(
            "CREATE TABLE wt (id INT8 PRIMARY KEY, a INT8, b INT8, x INT8, pad TEXT);
             INSERT INTO wt SELECT i, (i - 1) % 100, ((i * 7919) % {ROWS}) / 4, (i % 50) + 1,
                 repeat('p', 120)
             FROM generate_series(1, {ROWS}) i;
             CREATE INDEX idx_wt_ab ON wt (a, b);"
        ),
    );
    let _ = rows(
        &mut s,
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM wt) s WHERE rn = 1 LIMIT 1",
    );
    let out1 = small(
        &mut s,
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM wt) s WHERE rn = 1",
        4 * MB,
    );
    assert_eq!(out1.lines().count(), 100);
    let out3 = small(
        &mut s,
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM wt) s WHERE rn <= 3",
        4 * MB,
    );
    assert_eq!(out3.lines().count(), 300);
    let out_lim = small(
        &mut s,
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM wt) s WHERE rn = 1 ORDER BY a LIMIT 20",
        2 * MB,
    );
    assert_eq!(out_lim.lines().count(), 20);
}

/// `SELECT DISTINCT ON (a) ... ORDER BY a, b DESC` jumps between index groups in O(G) memory.
#[test]
fn distinct_on_group_skip_uses_bounded_memory() {
    const ROWS: usize = 30_000;
    let mut s = sess(&store());
    run(
        &mut s,
        &format!(
            "CREATE TABLE don (id INT8 PRIMARY KEY, a INT8, b INT8, x INT8, pad TEXT);
             INSERT INTO don SELECT i, (i - 1) % 100, ((i * 7919) % {ROWS}) / 4, (i % 50) + 1,
                 repeat('p', 120)
             FROM generate_series(1, {ROWS}) i;
             CREATE INDEX idx_don_ab ON don (a, b);"
        ),
    );
    let _ = rows(
        &mut s,
        "SELECT DISTINCT ON (a) * FROM don ORDER BY a, b DESC LIMIT 1",
    );
    let out1 = small(
        &mut s,
        "SELECT DISTINCT ON (a) * FROM don ORDER BY a, b DESC",
        4 * MB,
    );
    assert_eq!(out1.lines().count(), 100);
    let out_lim = small(
        &mut s,
        "SELECT DISTINCT ON (a) * FROM don ORDER BY a, b DESC LIMIT 20",
        2 * MB,
    );
    assert_eq!(out_lim.lines().count(), 20);
}

/// Unindexed `DISTINCT ON` and `row_number() ... WHERE rn <= k` stream in O(G*k) memory.
#[test]
fn group_topk_uses_bounded_memory() {
    const ROWS: usize = 30_000;
    let mut s = sess(&store());
    run(
        &mut s,
        &format!(
            "CREATE TABLE gt (id INT8 PRIMARY KEY, a INT8, b INT8, x INT8, pad TEXT);
             INSERT INTO gt SELECT i, (i - 1) % 100, ((i * 7919) % {ROWS}) / 4, (i % 50) + 1,
                 repeat('p', 120)
             FROM generate_series(1, {ROWS}) i;"
        ),
    );
    // Warm up catalog cache before measuring peak query memory.
    let _ = rows(
        &mut s,
        "SELECT DISTINCT ON (a) id, a, b FROM gt ORDER BY a, b DESC LIMIT 1",
    );
    let out_don = small(
        &mut s,
        "SELECT DISTINCT ON (a) * FROM gt ORDER BY a, b DESC",
        4 * MB,
    );
    assert_eq!(out_don.lines().count(), 100);
    let out_rn1 = small(
        &mut s,
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM gt) s WHERE rn = 1",
        4 * MB,
    );
    assert_eq!(out_rn1.lines().count(), 100);
    let out_rn3 = small(
        &mut s,
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY a ORDER BY b DESC) rn FROM gt) s WHERE rn <= 3",
        4 * MB,
    );
    assert_eq!(out_rn3.lines().count(), 300);
}
