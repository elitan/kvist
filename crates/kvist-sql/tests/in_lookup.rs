//! Correctness tests for indexed `IN` lookups in `WHERE`: NULLs, types, duplicates, inner WHERE
//! errors/effects, transactions, `AS OF`, prepared statements, views, `FOR UPDATE`, `SERIALIZABLE`,
//! live queries, and unchanged non-WHERE / `NOT IN` / `OR` paths.

mod common;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use common::*;
use kvist_sql::{Session, Value, parse_one};

fn outcome(s: &mut Session, sql: &str) -> String {
    match s.execute_sql(sql) {
        Ok(res) => format!("{:?}", res.last().unwrap().rows),
        Err(e) => format!("{} {e}", e.sqlstate()),
    }
}

/// Compare a query with indexed `IN` lookup against the usual path forced by `random() >= 0`.
fn assert_same_as_usual(s: &mut Session, prefix: &str, in_cond: &str, suffix: &str) {
    let new_sql = format!("{prefix} {in_cond}{suffix}");
    // Force the usual path by putting the condition under `OR false` (not top-level AND) and
    // `random() >= 0`.
    let old_sql = format!("{prefix} random() >= 0 AND ({in_cond} OR false){suffix}");
    assert_eq!(outcome(s, &new_sql), outcome(s, &old_sql), "{new_sql}");
}

#[test]
fn nulls_not_in_select_list_case_and_or_stay_exact() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE small (id INT PRIMARY KEY, n INT);
         INSERT INTO small VALUES (1, 1), (2, 2), (3, 99999), (4, NULL);
         CREATE TABLE big (id INT PRIMARY KEY, n INT);
         INSERT INTO big SELECT g, CASE WHEN g = 4000 THEN NULL ELSE g END
         FROM generate_series(1, 5000) g;
         CREATE INDEX ON big (n);
         CREATE TABLE empty_t (id INT PRIMARY KEY, n INT);
         CREATE INDEX ON empty_t (n)",
    );

    // Top-level positive `IN` and `= ANY` with NULLs on left, right, both, and empty inner table.
    for cond in [
        "n IN (SELECT n FROM big)",
        "n = ANY (SELECT n FROM big)",
        "n IN (SELECT n FROM empty_t)",
        "n = ANY (SELECT n FROM empty_t)",
        "n IN (SELECT id FROM big)",
    ] {
        assert_same_as_usual(&mut s, "SELECT id FROM small WHERE", cond, " ORDER BY id");
    }

    // `NOT IN` with NULLs, `SELECT` list, `CASE`, `IS NULL`, `OR`, `NOT (...)`: exact 3VL preserved.
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM small WHERE n NOT IN (SELECT n FROM big)"
        ),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM small WHERE NOT (n IN (SELECT n FROM big))"
        ),
        "0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM small WHERE n NOT IN (SELECT id FROM big)"
        ),
        "1"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM small WHERE n NOT IN (SELECT n FROM empty_t)"
        ),
        "4"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id, n IN (SELECT n FROM big), n NOT IN (SELECT n FROM big) FROM small ORDER BY id"
        ),
        "1|t|f;2|t|f;3|NULL|NULL;4|NULL|NULL"
    );
    // 99999 is not in `big`, and `big` has a NULL -> `IN` returns NULL (not false!).
    assert_eq!(
        q(
            &mut s,
            "SELECT 99999 IN (SELECT n FROM big), (99999 IN (SELECT n FROM big)) IS NULL"
        ),
        "NULL|t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id, CASE WHEN n IN (SELECT n FROM big) THEN 'y' WHEN (n IN (SELECT n FROM big)) IS NULL THEN 'u' ELSE 'n' END FROM small ORDER BY id"
        ),
        "1|y;2|y;3|u;4|u"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM small WHERE id = 4 OR n IN (SELECT n FROM big) ORDER BY id"
        ),
        "1;2;4"
    );
}

#[test]
fn types_duplicates_and_utf8_match_usual_path() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE small (
             id INT PRIMARY KEY, i2 INT2, i4 INT4, i8 INT8, num NUMERIC, f4 FLOAT4, f8 FLOAT8,
             txt TEXT, u UUID, d DATE, ts TIMESTAMP
         );
         INSERT INTO small VALUES
             (1, 1, 1, 1, 1.00, 1.0, 1.0, 'åäö', '00000000-0000-0000-0000-000000000001', '2026-01-01', '2026-01-01 00:00:00'),
             (2, 2, 2, 2, 5.5, -0.0, -0.0, 'é ', '00000000-0000-0000-0000-000000000002', '2026-01-02', '2026-01-02 00:00:00'),
             (3, 3, 3, 9007199254740993, 'NaN', 'NaN', 'NaN', 'A', '00000000-0000-0000-0000-000000000003', '2026-01-03', '2026-01-03 00:00:00'),
             (4, NULL, NULL, 1000000000000000000, 2.0, 1e18, 1e18, 'a', NULL, NULL, NULL),
             (5, 5, 5, 5, 5, 0.0, 0.0, '', '00000000-0000-0000-0000-000000000005', '2026-01-05', '2026-01-05 00:00:00');
         CREATE TABLE big (
             id INT PRIMARY KEY, i4 INT4, i8 INT8, num NUMERIC, f8 FLOAT8,
             txt TEXT, u UUID, d DATE, ts TIMESTAMP
         );
         INSERT INTO big SELECT g,
             CASE WHEN g <= 5 THEN g ELSE g END,
             CASE WHEN g = 10 THEN 9007199254740993 WHEN g = 11 THEN 1000000000000000001 ELSE g END,
             CASE WHEN g = 1 THEN 1.0 WHEN g = 2 THEN 2.000 WHEN g = 3 THEN 'NaN' ELSE g::numeric END,
             CASE WHEN g = 1 THEN 0.0 WHEN g = 2 THEN -0.0 WHEN g = 3 THEN 'NaN' ELSE g::float8 END,
             CASE WHEN g = 1 THEN 'åäö' WHEN g = 2 THEN 'é ' WHEN g = 3 THEN 'a' WHEN g = 4 THEN '' ELSE 'v' || g END,
             ('00000000-0000-0000-0000-' || lpad(g::text, 12, '0'))::uuid,
             DATE '2026-01-01' + (g % 100),
             TIMESTAMP '2026-01-01 00:00:00' + (g % 100) * INTERVAL '1 day'
         FROM generate_series(1, 5000) g;
         -- Duplicates on inner side.
         INSERT INTO big SELECT g + 5000, g % 5, g % 5, g % 5, g % 5, 'åäö',
             '00000000-0000-0000-0000-000000000001'::uuid, DATE '2026-01-01', TIMESTAMP '2026-01-01 00:00:00'
         FROM generate_series(1, 50) g;
         CREATE INDEX ON big (i4);
         CREATE INDEX ON big (i8);
         CREATE INDEX ON big (num);
         CREATE INDEX ON big (f8);
         CREATE INDEX ON big (txt DESC);
         CREATE INDEX ON big (u);
         CREATE INDEX ON big (d);
         CREATE INDEX ON big (ts)",
    );

    for cond in [
        "i2 IN (SELECT i4 FROM big)",
        "i4 IN (SELECT i8 FROM big)",
        "i8 IN (SELECT i4 FROM big)",
        "num IN (SELECT i4 FROM big)",
        "num IN (SELECT num FROM big)",
        "num IN (SELECT f8 FROM big)",
        "f8 IN (SELECT i8 FROM big)",
        "f8 IN (SELECT num FROM big)",
        "f8 IN (SELECT f8 FROM big)",
        "f4 IN (SELECT f8 FROM big)",
        "txt IN (SELECT txt FROM big)",
        "u IN (SELECT u FROM big)",
        "d IN (SELECT d FROM big)",
        "ts IN (SELECT ts FROM big)",
        // Type mismatch must error just like the usual way.
        "i4 IN (SELECT txt FROM big)",
    ] {
        assert_same_as_usual(&mut s, "SELECT id FROM small WHERE", cond, " ORDER BY id");
    }
}

#[test]
fn inner_where_errors_and_effects_stay_unchanged() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE SEQUENCE seq;
         CREATE TABLE small (id INT PRIMARY KEY, n INT);
         INSERT INTO small SELECT g, g FROM generate_series(1, 10) g;
         CREATE TABLE big (id INT PRIMARY KEY, n INT, txt TEXT);
         INSERT INTO big SELECT g, g,
             CASE WHEN g = 4500 THEN 'ab' WHEN g = 4501 THEN 'oops' WHEN g = 4502 THEN 'a\\b' ELSE '1' END
         FROM generate_series(1, 5000) g;
         CREATE INDEX ON big (n)",
    );

    // Volatile function in inner WHERE must still run for every row of `big`.
    run(&mut s, "ALTER SEQUENCE seq RESTART");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM small WHERE n IN (SELECT n FROM big WHERE nextval('seq') > 0)"
        ),
        "10"
    );
    assert_eq!(q(&mut s, "SELECT nextval('seq')"), "5001");

    // Errors on unmatched rows of `big` (rows 4500/4501) must still be raised with the exact code.
    for (cond, code) in [
        (
            "n IN (SELECT n FROM big WHERE 1 / (id - 4500) < 2)",
            "22012",
        ),
        ("n IN (SELECT n FROM big WHERE txt::int > 0)", "22P02"),
        ("n IN (SELECT n FROM big WHERE txt LIKE 'a\\')", "22025"),
        ("n IN (SELECT n FROM big WHERE txt LIKE 'a\\\\\\')", "22025"),
    ] {
        let sql = format!("SELECT count(*) FROM small WHERE {cond}");
        let err = s.execute_sql(&sql).unwrap_err();
        assert_eq!(err.sqlstate(), code, "{sql}: {err}");
        assert_same_as_usual(&mut s, "SELECT count(*) FROM small WHERE", cond, "");
    }
    // Even number of trailing backslashes is a valid literal backslash pattern.
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM small WHERE n IN (SELECT n FROM big WHERE txt LIKE 'a\\\\')"
        ),
        "0"
    );
}

#[test]
fn transactions_as_of_prepared_views_for_update_and_correlated() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE small (id INT PRIMARY KEY, n INT);
         INSERT INTO small SELECT g, g FROM generate_series(1, 10) g;
         CREATE TABLE big (id INT PRIMARY KEY, n INT, tag TEXT);
         INSERT INTO big SELECT g, g, CASE WHEN g % 2 = 0 THEN 'even' ELSE 'odd' END
         FROM generate_series(1, 5000) g;
         CREATE INDEX ON big (n);
         CREATE INDEX big_even ON big (n) WHERE tag = 'even';
         CREATE VIEW v_big AS SELECT n FROM big WHERE tag = 'even'",
    );
    let snap_commit = q(&mut a, "SELECT kvist_current_commit()");
    std::thread::sleep(std::time::Duration::from_millis(20));
    let before = q(&mut a, "SELECT clock_timestamp()::text");
    std::thread::sleep(std::time::Duration::from_millis(20));

    // Uncommitted writes in the same transaction + self-referencing UPDATE/DELETE.
    run(&mut a, "BEGIN");
    run(
        &mut a,
        "DELETE FROM big WHERE n IN (1, 2);
         INSERT INTO big VALUES (6001, 99, 'even');
         INSERT INTO small VALUES (11, 99)",
    );
    assert_eq!(
        q(
            &mut a,
            "SELECT id FROM small WHERE n IN (SELECT n FROM big) ORDER BY id"
        ),
        "3;4;5;6;7;8;9;10;11"
    );
    run(
        &mut a,
        "UPDATE small SET n = n + 10000 WHERE id <= 4 AND n IN (SELECT n FROM big)",
    );
    assert_eq!(
        q(&mut a, "SELECT id, n FROM small WHERE id <= 4 ORDER BY id"),
        "1|1;2|2;3|10003;4|10004"
    );
    run(&mut a, "ROLLBACK");

    // Earlier point in time via `kvist.as_of_commit` after mutating `big`.
    run(&mut a, "DELETE FROM big WHERE n <= 5");
    assert_eq!(
        q(
            &mut a,
            "SELECT count(*) FROM small WHERE n IN (SELECT n FROM big)"
        ),
        "5"
    );
    run(&mut a, &format!("SET kvist.as_of_commit = {snap_commit}"));
    assert_eq!(
        q(
            &mut a,
            "SELECT count(*) FROM small WHERE n IN (SELECT n FROM big)"
        ),
        "10"
    );
    run(&mut a, "RESET kvist.as_of_commit");
    // Table-level AS OF stays correct too.
    assert_eq!(
        q(
            &mut a,
            &format!("SELECT count(*) FROM small WHERE n IN (SELECT n FROM big AS OF '{before}')")
        ),
        "10"
    );

    // Prepared statement with changing parameter (including partial index eligibility change).
    let stmt =
        parse_one("SELECT count(*) FROM small WHERE n IN (SELECT n FROM big WHERE tag = $1)")
            .unwrap();
    let res = a
        .execute_stmt(&stmt, &[Value::Text("even".into())])
        .unwrap();
    assert_eq!(res.rows[0][0], Value::Int64(3));
    let res = a.execute_stmt(&stmt, &[Value::Text("odd".into())]).unwrap();
    assert_eq!(res.rows[0][0], Value::Int64(2));

    // Views and correlated subqueries.
    assert_eq!(
        q(
            &mut a,
            "SELECT count(*) FROM small WHERE n IN (SELECT n FROM v_big)"
        ),
        "3"
    );
    assert_eq!(
        q(
            &mut a,
            "SELECT count(*) FROM small s WHERE s.n IN (SELECT b.n FROM big b WHERE b.id = s.id + 0)"
        ),
        "5"
    );

    // `FOR UPDATE` inside subquery must still lock all matching rows of `big`.
    run(&mut a, "BEGIN");
    q(
        &mut a,
        "SELECT count(*) FROM small WHERE n IN (SELECT n FROM big WHERE id <= 20 FOR UPDATE)",
    );
    assert!(
        b.execute_sql("SELECT id FROM big WHERE id = 15 FOR UPDATE NOWAIT")
            .is_err()
    );
    run(&mut a, "ROLLBACK");
}

#[test]
fn serializable_detects_concurrent_changes_to_looked_up_keys() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE small (id INT PRIMARY KEY, n INT);
         INSERT INTO small VALUES (1, 10), (2, 20), (3, 9999);
         CREATE TABLE big (id INT PRIMARY KEY, n INT, tag TEXT);
         INSERT INTO big SELECT g, g, CASE WHEN g % 2 = 0 THEN 'a' ELSE 'b' END
         FROM generate_series(1, 5000) g;
         CREATE INDEX ON big (n);
         CREATE TABLE other (id INT)",
    );

    let mut commits = |sql: &str, write: &str| {
        run(&mut a, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        q(&mut a, sql);
        run(
            &mut b,
            &format!(
                "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM other; {write}; COMMIT"
            ),
        );
        run(&mut a, "INSERT INTO other VALUES (1)");
        let ok = a.execute_sql("COMMIT").is_ok();
        if !ok {
            let _ = a.execute_sql("ROLLBACK");
        }
        ok
    };

    // Deleting a matched key, inserting a previously missing key, or flipping `tag` on a matched key
    // must all conflict in SERIALIZABLE.
    assert!(!commits(
        "SELECT count(*) FROM small WHERE n IN (SELECT n FROM big)",
        "DELETE FROM big WHERE id = 10",
    ));
    assert!(!commits(
        "SELECT count(*) FROM small WHERE n IN (SELECT n FROM big)",
        "INSERT INTO big VALUES (6000, 9999, 'a')",
    ));
    assert!(!commits(
        "SELECT count(*) FROM small WHERE n IN (SELECT n FROM big WHERE tag = 'a')",
        "UPDATE big SET tag = 'b' WHERE id = 20",
    ));
    // Touching an unrelated key does not have to conflict (and result is unchanged).
    assert!(commits(
        "SELECT count(*) FROM small WHERE n IN (SELECT n FROM big)",
        "INSERT INTO big VALUES (6001, 8888, 'a')",
    ));
}

#[test]
fn live_queries_invalidate_on_every_result_changing_write() {
    let st = store();
    let named: Arc<Mutex<BTreeSet<String>>> = Arc::default();
    let log = named.clone();
    st.on_commit_event_with_store(move |st, ev| {
        log.lock().unwrap().extend(st.reactive().match_commit(ev));
    });
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE small (id INT PRIMARY KEY, n INT);
         INSERT INTO small VALUES (1, 10), (2, 20), (3, 9999);
         CREATE TABLE big (id INT PRIMARY KEY, n INT, tag TEXT);
         INSERT INTO big SELECT g, g, CASE WHEN g % 2 = 0 THEN 'a' ELSE 'b' END
         FROM generate_series(1, 5000) g;
         CREATE INDEX ON big (n)",
    );

    let sql = "SELECT id FROM small WHERE n IN (SELECT n FROM big WHERE tag = 'a') ORDER BY id";
    let register = |s: &mut Session| {
        let res = s
            .execute_sql(&format!(
                "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on; {sql};
                 SELECT kvist_register_read_set('q1'); COMMIT"
            ))
            .unwrap();
        format!("{:?}", res[2].rows)
    };

    for write in [
        "INSERT INTO big VALUES (6000, 9999, 'a')",
        "UPDATE big SET tag = 'b' WHERE id = 20",
        "DELETE FROM big WHERE id = 10",
        "UPDATE big SET tag = 'a' WHERE id = 20",
    ] {
        let before = register(&mut s);
        named.lock().unwrap().clear();
        run(&mut s, write);
        let after = register(&mut s);
        assert_ne!(before, after, "test write did not change result: {write}");
        assert!(
            named.lock().unwrap().contains("q1"),
            "live query was not invalidated by: {write}"
        );
    }
}
