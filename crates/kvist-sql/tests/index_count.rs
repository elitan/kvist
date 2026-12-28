//! Correctness, isolation, and plan tests for counting rows from B-Tree index entries alone.

mod common;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use common::*;
use kvist_sql::{Session, Value};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

fn explain(s: &mut Session, sql: &str) -> String {
    q(s, &format!("EXPLAIN {sql}"))
}

/// Compare a query's result against the same query forced off `IndexOnlyCount` by an opaque
/// tautology (`AND (id = id OR id IS NULL)`).
#[track_caller]
fn assert_matches_scan(s: &mut Session, select_from: &str, filter: &str) {
    let fast = format!("{select_from} WHERE {filter}");
    let slow = format!("{select_from} WHERE ({filter}) AND (id = id OR id IS NULL)");
    assert_eq!(q(s, &fast), q(s, &slow), "mismatch for: {fast}");
}

#[test]
fn index_count_plan_choices_and_skip_cases() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE t (
             id INT PRIMARY KEY,
             a INT,
             b INT,
             nn INT NOT NULL,
             txt TEXT,
             m mood,
             f FLOAT8,
             num NUMERIC,
             ip INET,
             net CIDR,
             tz TIMETZ,
             active BOOL,
             extra INT
         );
         CREATE INDEX t_ab ON t (a, b);
         CREATE INDEX t_txt ON t (txt);
         CREATE INDEX t_m ON t (m);
         CREATE INDEX t_f ON t (f);
         CREATE INDEX t_num ON t (num);
         CREATE INDEX t_ip ON t (ip);
         CREATE INDEX t_net ON t (net);
         CREATE INDEX t_tz ON t (tz);
         CREATE INDEX t_active ON t (active);
         CREATE INDEX t_part_active ON t (a) WHERE active = true;
         CREATE INDEX t_part_broad ON t (a) WHERE extra > 0;
         CREATE INDEX t_expr ON t (lower(txt));
         INSERT INTO t SELECT g, g % 20, g % 100, g, 'v' || (g % 10),
                CASE g % 3 WHEN 0 THEN 'sad'::mood WHEN 1 THEN 'ok'::mood ELSE 'happy'::mood END,
                (g % 5)::float8, (g % 5)::numeric,
                ('10.0.0.' || (g % 20))::inet, ('10.0.' || (g % 20) || '.0/24')::cidr,
                '10:00:00+00'::timetz,
                g % 2 = 0, g % 30
         FROM generate_series(1, 200) g;",
    );

    // Cases that MUST use IndexOnlyCount.
    for sql in [
        "SELECT count(*) FROM t WHERE a = 1",
        "SELECT count(a) FROM t WHERE a = 1",
        "SELECT count(nn) FROM t WHERE a = 1",
        "SELECT count(1) FROM t WHERE a = 1",
        "SELECT count(*), count(a), count(nn) FROM t WHERE a = 1",
        "SELECT count(*) + 5 FROM t WHERE a = 1",
        "SELECT count(*) FROM t WHERE a = 1 AND b >= 10 AND b < 50",
        "SELECT count(*) FROM t WHERE a = 1 AND b BETWEEN 10 AND 50",
        "SELECT count(*) FROM t WHERE a IN (1, 1, 2, 3)",
        "SELECT count(*) FROM t WHERE a = ANY(ARRAY[1, 1, 2])",
        "SELECT count(*) FROM t WHERE a IS NULL",
        "SELECT count(*) FROM t WHERE a IS NOT NULL",
        "SELECT count(a) FROM t WHERE a IS NOT NULL",
        "SELECT count(*) FROM t WHERE txt = 'v1'",
        "SELECT count(*) FROM t WHERE txt >= 'v1' AND txt <= 'v5'",
        "SELECT count(*) FROM t WHERE m = 'ok'",
        "SELECT count(*) FROM t WHERE m IN ('sad', 'happy')",
        "SELECT count(*) FROM t WHERE active",
        "SELECT count(*) FROM t WHERE NOT active",
        "SELECT count(*) FROM t WHERE active = true AND a = 1",
        "SELECT count(*) FROM t WHERE id BETWEEN 10 AND 150",
        "SELECT count(*) FROM t AS x WHERE x.a = 1 AND x.b >= 10",
    ] {
        let plan = explain(&mut s, sql);
        assert!(plan.contains("IndexOnlyCount"), "{sql}: {plan}");
    }

    // Works inside an open transaction too.
    run(&mut s, "BEGIN");
    let tx_plan = explain(&mut s, "SELECT count(*) FROM t WHERE a = 1");
    assert!(tx_plan.contains("IndexOnlyCount"), "{tx_plan}");
    run(&mut s, "ROLLBACK");

    // Cases that MUST NOT use IndexOnlyCount.
    for sql in [
        "SELECT count(a) FROM t WHERE a IS NULL",
        "SELECT count(b) FROM t WHERE a = 1",
        "SELECT count(NULL) FROM t WHERE a = 1",
        "SELECT count(DISTINCT a) FROM t WHERE a = 1",
        "SELECT count(*) FILTER (WHERE b > 0) FROM t WHERE a = 1",
        "SELECT a, count(*) FROM t WHERE a = 1 GROUP BY a",
        "SELECT count(*), sum(nn) FROM t WHERE a = 1",
        "SELECT count(*) FROM t WHERE f = 1.0",
        "SELECT count(*) FROM t WHERE num = 1",
        "SELECT count(*) FROM t WHERE ip = '10.0.0.1'::inet",
        "SELECT count(*) FROM t WHERE net = '10.0.1.0/24'::cidr",
        "SELECT count(*) FROM t WHERE tz = '10:00:00+00'::timetz",
        "SELECT count(*) FROM t WHERE lower(txt) = 'v1'",
        "SELECT count(*) FROM t WHERE a = 1 AND extra = 5",
        "SELECT count(*) FROM t WHERE a = 1 AND extra > 10",
        "SELECT count(*) FROM t WHERE a > 1.5",
        "SELECT count(*) FROM t WHERE a = 9007199254740992::float8",
        "SELECT count(*) FROM t WHERE m > 'ok'",
        "SELECT count(*) FROM t WHERE a = 1 OR b = 2",
        "SELECT count(*) FROM t WHERE a > 1 AND b = 5",
    ] {
        let plan = explain(&mut s, sql);
        assert!(!plan.contains("IndexOnlyCount"), "{sql}: {plan}");
    }

    // Disabled when reads are tracked.
    run(&mut s, "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on");
    let tracked_plan = explain(&mut s, "SELECT count(*) FROM t WHERE a = 1");
    assert!(!tracked_plan.contains("IndexOnlyCount"), "{tracked_plan}");
    run(&mut s, "ROLLBACK");

    // Exact results on edge cases including duplicate IN and count(a) WHERE a IS NULL.
    run(
        &mut s,
        "INSERT INTO t (id, a, b, nn, txt, active, extra) VALUES (901, NULL, 1, 1, 'é', true, 1), (902, 1, NULL, 2, '🚀', true, 2);",
    );
    assert_eq!(q(&mut s, "SELECT count(a) FROM t WHERE a IS NULL"), "0");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t WHERE a IS NULL"), "1");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE a IN (1, 1, 2, NULL)"),
        q(&mut s, "SELECT count(*) FROM t WHERE a = 1 OR a = 2")
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM t WHERE a = ANY(ARRAY[1, 1, 2])"
        ),
        q(&mut s, "SELECT count(*) FROM t WHERE a = 1 OR a = 2")
    );
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE a = 1 AND a = 2"),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM t WHERE a = 1 AND b > 50 AND b < 10"
        ),
        "0"
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM t WHERE a = 1.5"), "0");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM t WHERE a > 1.5"),
        q(&mut s, "SELECT count(*) FROM t WHERE a >= 2")
    );
    assert_eq!(q(&mut s, "SELECT count(*) FROM t WHERE txt = 'é'"), "1");
    assert_eq!(q(&mut s, "SELECT count(*) FROM t WHERE txt = '🚀'"), "1");
}

/// Counting from index entries reads only index pages, not table row pages.
#[test]
fn index_count_reads_fewer_pages_than_table_lookups() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, pad TEXT);
         INSERT INTO t SELECT g, g % 10, repeat('x', 200) FROM generate_series(1, 4000) g;
         CREATE INDEX t_a ON t (a);",
    );

    let count_pages = |s: &mut Session, sql: &str| {
        let visited = || st.stats().cache_hits + st.stats().cache_misses;
        // Warm catalog lookup first.
        let _ = q(s, sql);
        let before = visited();
        let out = q(s, sql);
        (out, visited() - before)
    };

    let (fast_out, fast_pages) = count_pages(&mut s, "SELECT count(*) FROM t WHERE a = 3");
    let (slow_out, slow_pages) = count_pages(
        &mut s,
        "SELECT count(*) FROM t WHERE a = 3 AND (id = id OR id IS NULL)",
    );
    assert_eq!(fast_out, "400");
    assert_eq!(fast_out, slow_out);
    assert!(
        fast_pages * 4 < slow_pages,
        "expected far fewer page reads: index_count={fast_pages}, full_scan={slow_pages}"
    );
}

#[test]
fn index_count_random_equivalence_across_writes_tx_as_of_branch_and_alter() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (
             id INT PRIMARY KEY,
             a INT,
             b INT,
             nn INT NOT NULL,
             txt TEXT,
             vc VARCHAR(10),
             ts TIMESTAMP,
             active BOOL
         );
         CREATE INDEX t_ab ON t (a, b);
         CREATE INDEX t_txt ON t (txt);
         CREATE INDEX t_vc ON t (vc);
         CREATE INDEX t_ts ON t (ts);
         CREATE INDEX t_part ON t (a) WHERE active = true;",
    );

    let mut rng = StdRng::seed_from_u64(0xC007_1D3E);
    let check_all = |s: &mut Session| {
        let filters = [
            "a = 1",
            "a = 2",
            "a = 99",
            "a IS NULL",
            "a IS NOT NULL",
            "a >= 1 AND a <= 4",
            "a > 2 AND a < 5",
            "a = 1 AND b >= 2 AND b <= 6",
            "a = 1 AND b > 3 AND b < 8",
            "a = 1 AND b IS NULL",
            "a = 1 AND b IS NOT NULL",
            "a IN (1, 1, 3, 5, NULL)",
            "a = ANY(ARRAY[0, 2, 2, 4])",
            "a IN (1, 2) AND b >= 3 AND b < 7",
            "a = 1 AND a = 2",
            "a = 1 AND b > 8 AND b < 2",
            "txt = 'k1'",
            "txt >= 'k1' AND txt <= 'k3'",
            "txt IS NULL",
            "vc = 'v1'",
            "vc = 'v1  '",
            "vc >= 'v1' AND vc <= 'v3'",
            "vc IN ('v1', 'v1  ', 'v2', NULL)",
            "vc IS NULL",
            "ts = '2026-03-29 01:30:00'::timestamp",
            "ts >= '2026-03-29 00:30:00'::timestamp AND ts <= '2026-03-29 03:30:00'::timestamp",
            "ts IS NULL",
            "active = true AND a = 1",
            "active = true AND a IN (1, 2, 2)",
            "active = true",
            "id >= 5 AND id <= 25",
            "id IN (1, 1, 10, 20)",
        ];
        for f in filters {
            assert_matches_scan(s, "SELECT count(*) FROM t", f);
            assert_matches_scan(s, "SELECT count(nn) FROM t", f);
            assert_matches_scan(s, "SELECT count(a) FROM t", f);
            assert_matches_scan(s, "SELECT count(b) FROM t", f);
        }
    };

    let mut commits = Vec::new();
    let rand_write = |rng: &mut StdRng| -> String {
        let id = rng.random_range(1..40);
        let a = match rng.random_range(0..7) {
            0 => "NULL".to_string(),
            n => (n - 1).to_string(),
        };
        let b = match rng.random_range(0..10) {
            0 => "NULL".to_string(),
            n => n.to_string(),
        };
        let txt = match rng.random_range(0..6) {
            0 => "NULL".to_string(),
            1 => "'é'".to_string(),
            n => format!("'k{n}'"),
        };
        let vc = match rng.random_range(0..6) {
            0 => "NULL",
            1 => "'v1'",
            2 => "'v1  '",
            3 => "'v2'",
            4 => "'v3'",
            _ => "'v4'",
        };
        let ts = match rng.random_range(0..6) {
            0 => "NULL",
            1 => "'2026-03-29 00:30:00'",
            2 => "'2026-03-29 01:30:00'",
            3 => "'2026-03-29 02:30:00'",
            4 => "'2026-03-29 03:30:00'",
            _ => "'2026-03-29 04:30:00'",
        };
        let active = match rng.random_range(0..3) {
            0 => "NULL",
            1 => "true",
            _ => "false",
        };
        match rng.random_range(0..6) {
            0..3 => format!(
                "INSERT INTO t (id, a, b, nn, txt, vc, ts, active)
                 VALUES ({id}, {a}, {b}, {id}, {txt}, {vc}, {ts}, {active})
                 ON CONFLICT (id) DO UPDATE SET a = excluded.a, b = excluded.b, txt = excluded.txt,
                 vc = excluded.vc, ts = excluded.ts, active = excluded.active"
            ),
            3 => format!(
                "UPDATE t SET a = {a}, b = {b}, vc = {vc}, ts = {ts}, active = {active} WHERE id = {id}"
            ),
            4 => format!("UPDATE t SET txt = {txt} WHERE a = {}", id % 6),
            _ => format!("DELETE FROM t WHERE id = {id}"),
        }
    };

    // 1. Committed random writes + capture snapshots for AS OF.
    for step in 0..80 {
        let sql = rand_write(&mut rng);
        run(&mut s, &sql);
        if step % 20 == 19 {
            check_all(&mut s);
            commits.push(st.branch_head("main").unwrap().0);
        }
    }

    // 2. Open transaction with own uncommitted writes, SAVEPOINT, and ROLLBACK TO SAVEPOINT.
    run(&mut s, "BEGIN");
    for _ in 0..15 {
        let sql = rand_write(&mut rng);
        run(&mut s, &sql);
    }
    check_all(&mut s);
    run(&mut s, "SAVEPOINT sp1");
    for _ in 0..15 {
        let sql = rand_write(&mut rng);
        run(&mut s, &sql);
    }
    check_all(&mut s);
    run(&mut s, "ROLLBACK TO SAVEPOINT sp1");
    check_all(&mut s);
    run(&mut s, "COMMIT");
    check_all(&mut s);

    // 3. AS OF historical commits.
    for cid in &commits {
        run(&mut s, &format!("SET kvist.as_of_commit = {cid}"));
        check_all(&mut s);
    }
    run(&mut s, "RESET kvist.as_of_commit");

    // 4. Forked branch with divergent writes.
    st.create_branch("dev", "main").unwrap();
    let mut dev = Session::new(st.clone(), "dev");
    for _ in 0..25 {
        let sql = rand_write(&mut rng);
        run(&mut dev, &sql);
    }
    check_all(&mut dev);
    check_all(&mut s);

    // 5. After ALTER TABLE ... ALTER COLUMN TYPE (same-encoding, varchar->text, timestamp->timestamptz, and rewritten).
    run(&mut s, "ALTER TABLE t ALTER COLUMN a TYPE BIGINT");
    check_all(&mut s);
    run(&mut s, "ALTER TABLE t ALTER COLUMN vc TYPE TEXT");
    assert!(explain(&mut s, "SELECT count(*) FROM t WHERE vc = 'v1'").contains("IndexOnlyCount"));
    check_all(&mut s);
    run(&mut s, "SET timezone = 'Europe/Stockholm'");
    run(&mut s, "ALTER TABLE t ALTER COLUMN ts TYPE TIMESTAMPTZ");
    assert!(
        explain(
            &mut s,
            "SELECT count(*) FROM t WHERE ts = '2026-03-29 01:30:00+01'::timestamptz"
        )
        .contains("IndexOnlyCount")
    );
    for f in [
        "ts = '2026-03-29 01:30:00+01'::timestamptz",
        "ts = '2026-03-29 01:30:00'::timestamp",
        "ts >= '2026-03-29'::date AND ts < '2026-03-30'::date",
        "ts >= '2026-03-29 00:30:00+01'::timestamptz AND ts <= '2026-03-29 04:30:00+02'::timestamptz",
        "ts IS NULL",
    ] {
        assert_matches_scan(&mut s, "SELECT count(*) FROM t", f);
    }
    run(&mut s, "RESET timezone");
    for f in [
        "ts = '2026-03-29 00:30:00+00'::timestamptz",
        "ts >= '2026-03-29'::date AND ts < '2026-03-30'::date",
        "ts IS NULL",
    ] {
        assert_matches_scan(&mut s, "SELECT count(*) FROM t", f);
    }
    run(&mut s, "ALTER TABLE t ALTER COLUMN b TYPE TEXT");
    assert_matches_scan(
        &mut s,
        "SELECT count(*) FROM t",
        "a = 1 AND b >= '2' AND b <= '6'",
    );
    assert_matches_scan(&mut s, "SELECT count(*) FROM t", "a = 1 AND b IS NULL");
    assert_matches_scan(&mut s, "SELECT count(b) FROM t", "a = 1 AND b IS NOT NULL");

    // 6. Prepared statements with parameters, including NULL (using t_ab).
    let stmt = kvist_sql::parse_one("SELECT count(*) FROM t WHERE a = $1 AND b >= $2").unwrap();
    let slow_stmt = kvist_sql::parse_one(
        "SELECT count(*) FROM t WHERE (a = $1 AND b >= $2) AND (id = id OR id IS NULL)",
    )
    .unwrap();
    for (p1, p2) in [
        (Value::Int64(1), Value::Text("2".into())),
        (Value::Null, Value::Text("2".into())),
        (Value::Int64(1), Value::Null),
        (Value::Int64(999), Value::Text("0".into())),
    ] {
        let got = s
            .execute_stmt(&stmt, &[p1.clone(), p2.clone()])
            .unwrap()
            .rows[0][0]
            .to_string();
        let want = s.execute_stmt(&slow_stmt, &[p1, p2]).unwrap().rows[0][0].to_string();
        assert_eq!(got, want);
    }
}

#[test]
fn index_count_deferrable_unique_duplicates_in_tx() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE u (id INT PRIMARY KEY, k INT UNIQUE DEFERRABLE INITIALLY DEFERRED);
         INSERT INTO u VALUES (1, 10), (2, 20);",
    );
    run(&mut s, "BEGIN");
    run(&mut s, "INSERT INTO u VALUES (3, 10)");
    assert!(explain(&mut s, "SELECT count(*) FROM u WHERE k = 10").contains("IndexOnlyCount"));
    assert_eq!(q(&mut s, "SELECT count(*) FROM u WHERE k = 10"), "2");
    run(&mut s, "UPDATE u SET k = 30 WHERE id = 3");
    assert_eq!(q(&mut s, "SELECT count(*) FROM u WHERE k = 10"), "1");
    run(&mut s, "COMMIT");
}

#[test]
fn index_count_serializable_conflict_on_insert_in_range() {
    for (filter, insert_in, insert_out) in [
        (
            "a = 7",
            "INSERT INTO t VALUES (9001, 7, 'in')",
            "INSERT INTO t VALUES (9003, 8, 'out')",
        ),
        (
            "a = 777",
            "INSERT INTO t VALUES (9001, 777, 'in')",
            "INSERT INTO t VALUES (9003, 778, 'out')",
        ),
        (
            "a BETWEEN 10 AND 20",
            "INSERT INTO t VALUES (9001, 15, 'in')",
            "INSERT INTO t VALUES (9003, 25, 'out')",
        ),
    ] {
        // Conflicting insert into counted range -> one must fail with 40001.
        let st = store();
        let mut a = sess(&st);
        let mut b = sess(&st);
        run(
            &mut a,
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, pad TEXT);
             CREATE INDEX t_a ON t (a);
             CREATE TABLE log (n BIGINT);
             INSERT INTO t SELECT g, g % 50, 'x' FROM generate_series(1, 200) g;",
        );
        let count_sql = format!("SELECT count(*) FROM t WHERE {filter}");
        assert!(explain(&mut a, &count_sql).contains("IndexOnlyCount"));

        run(&mut a, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        run(&mut b, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        run(&mut a, &count_sql);
        run(&mut b, &count_sql);
        run(&mut a, insert_in);
        run(&mut b, &insert_in.replace("9001", "9002"));
        run(&mut a, "COMMIT");
        assert_eq!(code(&mut b, "COMMIT"), "40001", "{filter}: {insert_in}");

        // Non-conflicting insert outside counted range -> both commit.
        let mut a = sess(&st);
        let mut b = sess(&st);
        run(&mut a, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        run(&mut b, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        run(&mut a, &count_sql);
        run(&mut b, &count_sql);
        run(&mut a, insert_out);
        run(&mut b, "INSERT INTO log VALUES (1)");
        run(&mut a, "COMMIT");
        assert_eq!(code(&mut b, "COMMIT"), "ok", "{filter}: {insert_out}");

        // Updating an unrelated column of a matching row does not change the index entry.
        let mut a = sess(&st);
        let mut b = sess(&st);
        run(&mut a, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        run(&mut b, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        run(&mut a, &count_sql);
        run(&mut b, &count_sql);
        run(
            &mut a,
            &format!("UPDATE t SET pad = 'changed' WHERE {filter}"),
        );
        run(&mut b, "INSERT INTO log VALUES (2)");
        run(&mut a, "COMMIT");
        assert_eq!(code(&mut b, "COMMIT"), "ok", "{filter}: unrelated update");
    }
}

#[test]
fn index_count_live_query_sees_insert() {
    let st = store();
    let named = Arc::new(Mutex::new(BTreeSet::new()));
    let log = named.clone();
    st.on_commit_event_with_store(move |st, ev| {
        log.lock().unwrap().extend(st.reactive().match_commit(ev));
    });

    let mut sub = sess(&st);
    let mut writer = sess(&st);
    run(
        &mut writer,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, pad TEXT);
         CREATE INDEX t_a ON t (a);
         INSERT INTO t SELECT g, g % 10, 'x' FROM generate_series(1, 100) g;",
    );

    run(
        &mut sub,
        "BEGIN READ ONLY;
         SET LOCAL kvist.track_reads = on;
         SELECT count(*) FROM t WHERE a = 7;
         SELECT kvist_register_read_set('cnt_a7');
         COMMIT;",
    );
    named.lock().unwrap().clear();

    // Unrelated insert does not have to notify, matching insert MUST notify.
    run(&mut writer, "INSERT INTO t VALUES (201, 7, 'new')");
    assert!(
        named.lock().unwrap().contains("cnt_a7"),
        "live query missed insert into counted range"
    );

    // Standalone track_reads also sees an insert.
    named.lock().unwrap().clear();
    run(
        &mut sub,
        "SET kvist.track_reads = on;
         SELECT count(*) FROM t WHERE a = 3;
         SELECT kvist_register_read_set('cnt_a3');
         SET kvist.track_reads = off;",
    );
    named.lock().unwrap().clear();
    run(&mut writer, "INSERT INTO t VALUES (202, 3, 'new')");
    assert!(
        named.lock().unwrap().contains("cnt_a3"),
        "standalone live query missed insert into counted range"
    );
}

#[test]
fn index_count_time_zones_and_dst() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE ev (
             id INT PRIMARY KEY,
             ts TIMESTAMPTZ,
             lt TIMESTAMP,
             d DATE
         );
         CREATE INDEX ev_ts ON ev (ts);
         CREATE INDEX ev_lt ON ev (lt);
         CREATE INDEX ev_d ON ev (d);
         INSERT INTO ev VALUES
             (1,  '2026-03-28 22:30:00+00', '2026-03-28 23:30:00', '2026-03-28'),
             (2,  '2026-03-28 23:00:00+00', '2026-03-29 00:00:00', '2026-03-29'),
             (3,  '2026-03-29 00:00:00+00', '2026-03-29 01:00:00', '2026-03-29'),
             (4,  '2026-03-29 00:30:00+00', '2026-03-29 01:30:00', '2026-03-29'),
             (5,  '2026-03-29 01:00:00+00', '2026-03-29 02:30:00', '2026-03-29'),
             (6,  '2026-03-29 01:30:00+00', '2026-03-29 03:30:00', '2026-03-29'),
             (7,  '2026-03-29 21:30:00+00', '2026-03-29 23:30:00', '2026-03-29'),
             (8,  '2026-03-29 22:00:00+00', '2026-03-30 00:00:00', '2026-03-30'),
             (9,  '2026-10-25 00:30:00+00', '2026-10-25 02:30:00', '2026-10-25'),
             (10, '2026-10-25 01:30:00+00', '2026-10-25 02:30:00', '2026-10-25'),
             (11, '2026-10-25 02:30:00+00', '2026-10-25 03:30:00', '2026-10-25'),
             (12, NULL, NULL, NULL);
         INSERT INTO ev (id, d) VALUES
             (20, (now() - INTERVAL '1 day')::date),
             (21, now()::date),
             (22, (now() + INTERVAL '1 day')::date);",
    );

    run(&mut s, "SET timezone = 'Europe/Stockholm'");

    // Mixed date/timestamp/timestamptz comparisons must skip IndexOnlyCount outside UTC.
    for sql in [
        "SELECT count(*) FROM ev WHERE ts = '2026-03-29'::date",
        "SELECT count(*) FROM ev WHERE ts >= '2026-03-29'::date AND ts < '2026-03-30'::date",
        "SELECT count(*) FROM ev WHERE ts = '2026-03-29 01:30:00'::timestamp",
        "SELECT count(*) FROM ev WHERE ts >= '2026-03-29 01:30:00'::timestamp AND ts <= '2026-03-29 03:30:00'::timestamp",
        "SELECT count(*) FROM ev WHERE ts = '2026-10-25 02:30:00'::timestamp",
        "SELECT count(*) FROM ev WHERE ts IN ('2026-03-29'::date, '2026-03-30'::date)",
        "SELECT count(*) FROM ev WHERE lt = '2026-03-29 00:30:00+00'::timestamptz",
        "SELECT count(*) FROM ev WHERE lt = '2026-03-29'::date",
        "SELECT count(*) FROM ev WHERE d = now()",
        "SELECT count(*) FROM ev WHERE d >= now()",
        "SELECT count(*) FROM ev WHERE d = '2026-03-28 23:00:00+00'::timestamptz",
    ] {
        let plan = explain(&mut s, sql);
        assert!(!plan.contains("IndexOnlyCount"), "{sql}: {plan}");
    }

    // Same-type comparisons still use IndexOnlyCount in non-UTC time zones.
    for sql in [
        "SELECT count(*) FROM ev WHERE ts = '2026-03-28 23:00:00+00'::timestamptz",
        "SELECT count(*) FROM ev WHERE ts >= '2026-03-28 23:00:00+00'::timestamptz AND ts < '2026-03-29 22:00:00+00'::timestamptz",
        "SELECT count(*) FROM ev WHERE lt = '2026-03-29 01:30:00'::timestamp",
        "SELECT count(*) FROM ev WHERE d = '2026-03-29'::date",
    ] {
        let plan = explain(&mut s, sql);
        assert!(plan.contains("IndexOnlyCount"), "{sql}: {plan}");
    }

    // All queries match full scan in Europe/Stockholm around DST transitions and now().
    for filter in [
        "ts = '2026-03-29'::date",
        "ts = '2026-03-30'::date",
        "ts >= '2026-03-29'::date AND ts < '2026-03-30'::date",
        "ts IN ('2026-03-29'::date, '2026-03-30'::date)",
        "ts = '2026-03-29 01:30:00'::timestamp",
        "ts = '2026-03-29 02:30:00'::timestamp",
        "ts = '2026-03-29 03:30:00'::timestamp",
        "ts >= '2026-03-29 01:30:00'::timestamp AND ts <= '2026-03-29 03:30:00'::timestamp",
        "ts = '2026-10-25 02:30:00'::timestamp",
        "ts >= '2026-10-25 02:30:00'::timestamp AND ts <= '2026-10-25 03:30:00'::timestamp",
        "ts = '2026-03-28 23:00:00+00'::timestamptz",
        "ts >= '2026-03-28 23:00:00+00'::timestamptz AND ts < '2026-03-29 22:00:00+00'::timestamptz",
        "lt = '2026-03-29 00:30:00+00'::timestamptz",
        "lt >= '2026-03-29 00:00:00+00'::timestamptz AND lt <= '2026-03-29 01:30:00+00'::timestamptz",
        "lt = '2026-03-29'::date",
        "d = now()",
        "d < now()",
        "d <= now()",
        "d > now()",
        "d >= now()",
        "d = '2026-03-28 23:00:00+00'::timestamptz",
        "d = '2026-03-29 00:00:00+00'::timestamptz",
        "d >= '2026-03-28 23:00:00+00'::timestamptz AND d < '2026-03-29 22:00:00+00'::timestamptz",
        "d = '2026-03-29'::date",
    ] {
        assert_matches_scan(&mut s, "SELECT count(*) FROM ev", filter);
    }

    // In UTC, mixed comparisons use IndexOnlyCount and still match the scan.
    run(&mut s, "RESET timezone");
    assert!(
        explain(
            &mut s,
            "SELECT count(*) FROM ev WHERE ts = '2026-03-29'::date"
        )
        .contains("IndexOnlyCount")
    );
    assert!(
        explain(
            &mut s,
            "SELECT count(*) FROM ev WHERE ts >= '2026-03-29 01:00:00'::timestamp AND ts <= '2026-03-29 22:00:00'::timestamp"
        )
        .contains("IndexOnlyCount")
    );
    for filter in [
        "ts = '2026-03-29'::date",
        "ts >= '2026-03-29'::date AND ts < '2026-03-30'::date",
        "ts = '2026-03-29 01:00:00'::timestamp",
        "ts >= '2026-03-29 01:00:00'::timestamp AND ts <= '2026-03-29 22:00:00'::timestamp",
        "d = now()",
        "d <= now()",
        "d >= '2026-03-29 00:00:00+00'::timestamptz",
    ] {
        assert_matches_scan(&mut s, "SELECT count(*) FROM ev", filter);
    }
}

#[test]
fn index_count_char_and_varchar_trailing_spaces() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE strs (
             id INT PRIMARY KEY,
             c CHAR(5),
             vc VARCHAR(5)
         );
         CREATE INDEX strs_c ON strs (c);
         CREATE INDEX strs_vc ON strs (vc);
         INSERT INTO strs VALUES
             (1, 'ab',    'ab'),
             (2, 'ab  ',  'ab  '),
             (3, 'ab   ', 'ab   '),
             (4, 'ab   ', 'ab   '),
             (5, 'ac',    'ac'),
             (6, '',      ''),
             (7, NULL,    NULL);
         INSERT INTO strs SELECT g, 'z' || (g % 9), 'z' || (g % 9) FROM generate_series(10, 110) g;",
    );

    for col in ["c", "vc"] {
        for filter in [
            format!("{col} = 'ab'"),
            format!("{col} = 'ab  '"),
            format!("{col} = 'ab   '"),
            format!("{col} = 'ab      '::varchar(5)"),
            format!("{col} >= 'ab' AND {col} <= 'ab   '"),
            format!("{col} > 'ab' AND {col} < 'ac'"),
            format!("{col} BETWEEN 'ab' AND 'ab  '"),
            format!("{col} IN ('ab', 'ab  ', 'ab   ', 'ab')"),
            format!("{col} IN ('ab', 'ab   ')"),
            format!("{col} = ANY(ARRAY['ab', 'ab  ', 'ab   '])"),
            format!("{col} IS NULL"),
        ] {
            let sql = format!("SELECT count(*) FROM strs WHERE {filter}");
            assert!(
                explain(&mut s, &sql).contains("IndexOnlyCount"),
                "{sql}: {}",
                explain(&mut s, &sql)
            );
            assert_matches_scan(&mut s, "SELECT count(*) FROM strs", &filter);
        }
        assert_eq!(
            q(
                &mut s,
                &format!("SELECT count(*) FROM strs WHERE {col} = 'ab'")
            ),
            "1"
        );
        assert_eq!(
            q(
                &mut s,
                &format!("SELECT count(*) FROM strs WHERE {col} = 'ab  '")
            ),
            "1"
        );
        assert_eq!(
            q(
                &mut s,
                &format!("SELECT count(*) FROM strs WHERE {col} = 'ab   '")
            ),
            "2"
        );
        assert_eq!(
            q(
                &mut s,
                &format!("SELECT count(*) FROM strs WHERE {col} IN ('ab', 'ab   ', 'ab')")
            ),
            "3"
        );
    }
}
