//! `LOCK TABLE`: modes, conflicts, timeouts, deadlocks, savepoints, and PL/pgSQL.

mod common;

use std::sync::mpsc;
use std::time::Duration;

use common::{code, rows as q, run, sess, store};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[test]
fn syntax_validation_and_transaction_requirement() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA app;
         CREATE TABLE a (id int PRIMARY KEY, n int);
         CREATE TABLE app.b (id int PRIMARY KEY, n int);
         CREATE VIEW v AS SELECT * FROM a;",
    );
    // Must be inside a transaction block.
    assert_eq!(code(&mut s, "LOCK TABLE a"), "25P01");
    assert_eq!(code(&mut s, "LOCK a IN SHARE MODE"), "25P01");

    // Missing table fails with 42P01.
    run(&mut s, "BEGIN");
    assert_eq!(code(&mut s, "LOCK TABLE missing"), "42P01");
    run(&mut s, "ROLLBACK");

    run(&mut s, "BEGIN");
    assert_eq!(code(&mut s, "LOCK TABLE a, missing"), "42P01");
    run(&mut s, "ROLLBACK");

    // Views are rejected cleanly.
    run(&mut s, "BEGIN");
    assert_eq!(code(&mut s, "LOCK TABLE v"), "0A000");
    run(&mut s, "ROLLBACK");

    // All 8 modes and syntax forms work inside a transaction.
    run(&mut s, "BEGIN");
    let res = s.execute_sql("LOCK a").unwrap();
    assert_eq!(res[0].command_tag, "LOCK TABLE");
    for sql in [
        "LOCK TABLE ONLY a",
        "LOCK TABLE ONLY app.b*",
        "LOCK TABLE a, app.b IN ACCESS SHARE MODE",
        "LOCK TABLE a IN ROW SHARE MODE",
        "LOCK TABLE a IN ROW EXCLUSIVE MODE",
        "LOCK TABLE a IN SHARE UPDATE EXCLUSIVE MODE",
        "LOCK TABLE a IN SHARE MODE",
        "LOCK TABLE a IN SHARE ROW EXCLUSIVE MODE",
        "LOCK TABLE a IN EXCLUSIVE MODE",
        "LOCK TABLE a, app.b IN ACCESS EXCLUSIVE MODE NOWAIT",
    ] {
        run(&mut s, sql);
    }
    run(&mut s, "COMMIT");
}

#[test]
fn share_allows_share_and_blocks_writes() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE t (id int PRIMARY KEY, n int);
         INSERT INTO t VALUES (1, 10);",
    );

    run(&mut a, "BEGIN; LOCK TABLE t IN SHARE MODE;");
    // Another SHARE lock succeeds immediately.
    run(&mut b, "BEGIN; LOCK TABLE t IN SHARE MODE NOWAIT;");
    // Plain SELECT reads its snapshot without blocking.
    assert_eq!(q(&mut b, "SELECT n FROM t WHERE id = 1"), "10");
    // SHARE conflicts with ROW EXCLUSIVE (UPDATE) and EXCLUSIVE.
    assert_eq!(
        code(&mut b, "LOCK TABLE t IN EXCLUSIVE MODE NOWAIT"),
        "55P03"
    );
    run(&mut b, "ROLLBACK");

    // A write in another session waits until session A commits.
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        let st = &st;
        sc.spawn(move || {
            let mut w = sess(st);
            run(&mut w, "UPDATE t SET n = 20 WHERE id = 1");
            tx.send(()).unwrap();
        });
        assert!(
            rx.recv_timeout(ms(150)).is_err(),
            "write must wait for SHARE"
        );
        run(&mut a, "COMMIT");
        rx.recv_timeout(ms(5_000)).unwrap();
    });
    assert_eq!(q(&mut a, "SELECT n FROM t WHERE id = 1"), "20");
}

#[test]
fn exclusive_and_access_exclusive_conflicts_and_nowait() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE t (id int PRIMARY KEY, n int);
         INSERT INTO t VALUES (1, 1);",
    );

    // EXCLUSIVE blocks FOR UPDATE (ROW SHARE) and writes, but allows ACCESS SHARE.
    run(&mut a, "BEGIN; LOCK TABLE t IN EXCLUSIVE MODE;");
    run(&mut b, "BEGIN; LOCK TABLE t IN ACCESS SHARE MODE NOWAIT;");
    assert_eq!(code(&mut b, "SELECT * FROM t FOR UPDATE NOWAIT"), "55P03");
    run(&mut b, "ROLLBACK");

    // Upgrade same transaction's lock to ACCESS EXCLUSIVE without self-blocking.
    run(&mut a, "LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT;");
    run(&mut b, "BEGIN");
    assert_eq!(
        code(&mut b, "LOCK TABLE t IN ACCESS SHARE MODE NOWAIT"),
        "55P03"
    );
    run(&mut b, "ROLLBACK");

    // lock_timeout fires when waiting on a table lock.
    run(&mut b, "SET lock_timeout = '50ms'; BEGIN;");
    assert_eq!(code(&mut b, "LOCK TABLE t IN SHARE MODE"), "55P03");
    run(&mut b, "ROLLBACK");
    run(&mut a, "COMMIT");
}

#[test]
fn waiting_for_table_lock_sees_committed_rows() {
    let st = store();
    let mut a = sess(&st);
    run(
        &mut a,
        "CREATE TABLE t (id int PRIMARY KEY, n int);
         INSERT INTO t VALUES (1, 1);",
    );

    run(
        &mut a,
        "BEGIN; LOCK TABLE t IN EXCLUSIVE MODE; UPDATE t SET n = 42 WHERE id = 1;",
    );
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        let st = &st;
        sc.spawn(move || {
            let mut b = sess(st);
            run(&mut b, "BEGIN ISOLATION LEVEL REPEATABLE READ;");
            // Fresh REPEATABLE READ transaction that hasn't read anything yet
            // should see the committed state once LOCK TABLE is granted.
            run(&mut b, "LOCK TABLE t IN SHARE MODE;");
            let val = q(&mut b, "SELECT n FROM t WHERE id = 1");
            run(&mut b, "COMMIT");
            tx.send(val).unwrap();
        });
        assert!(rx.recv_timeout(ms(150)).is_err());
        run(&mut a, "COMMIT");
        assert_eq!(rx.recv_timeout(ms(5_000)).unwrap(), "42");
    });
}

#[test]
fn table_lock_deadlock_is_detected() {
    let st = store();
    let mut a = sess(&st);
    run(
        &mut a,
        "CREATE TABLE t1 (id int PRIMARY KEY);
         CREATE TABLE t2 (id int PRIMARY KEY);",
    );
    run(&mut a, "BEGIN; LOCK TABLE t1 IN EXCLUSIVE MODE;");
    std::thread::scope(|sc| {
        let (ready_tx, ready_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let st = &st;
        sc.spawn(move || {
            let mut b = sess(st);
            run(&mut b, "BEGIN; LOCK TABLE t2 IN EXCLUSIVE MODE;");
            ready_tx.send(()).unwrap();
            let err = b.execute_sql("LOCK TABLE t1 IN EXCLUSIVE MODE");
            let _ = b.execute_sql("ROLLBACK");
            done_tx.send(err.err().map(|e| e.sqlstate())).unwrap();
        });
        ready_rx.recv_timeout(ms(5_000)).unwrap();
        let a_err = a
            .execute_sql("LOCK TABLE t2 IN EXCLUSIVE MODE")
            .err()
            .map(|e| e.sqlstate());
        let _ = a.execute_sql("ROLLBACK");
        let b_err = done_rx.recv_timeout(ms(5_000)).unwrap();
        assert!(
            a_err == Some("40P01") || b_err == Some("40P01"),
            "expected deadlock 40P01, got a={a_err:?}, b={b_err:?}"
        );
    });
}

#[test]
fn savepoints_release_only_locks_taken_after_them() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE t1 (id int PRIMARY KEY);
         CREATE TABLE t2 (id int PRIMARY KEY);",
    );

    run(
        &mut a,
        "BEGIN;
         LOCK TABLE t1 IN EXCLUSIVE MODE;
         SAVEPOINT sp;
         LOCK TABLE t2 IN EXCLUSIVE MODE;",
    );
    run(&mut b, "BEGIN");
    assert_eq!(code(&mut b, "LOCK TABLE t1 IN SHARE MODE NOWAIT"), "55P03");
    run(&mut b, "ROLLBACK; BEGIN");
    assert_eq!(code(&mut b, "LOCK TABLE t2 IN SHARE MODE NOWAIT"), "55P03");
    run(&mut b, "ROLLBACK");

    // Rolling back to sp releases t2 but keeps t1.
    run(&mut a, "ROLLBACK TO sp");
    run(&mut b, "BEGIN; LOCK TABLE t2 IN SHARE MODE NOWAIT; COMMIT;");
    run(&mut b, "BEGIN");
    assert_eq!(code(&mut b, "LOCK TABLE t1 IN SHARE MODE NOWAIT"), "55P03");
    run(&mut b, "ROLLBACK");
    run(&mut a, "COMMIT");
}

#[test]
fn lock_table_inside_plpgsql_and_procedures() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(
        &mut a,
        "CREATE TABLE items (id int PRIMARY KEY, n int);
         INSERT INTO items VALUES (1, 0);
         CREATE PROCEDURE bump(delta int) LANGUAGE plpgsql AS $$
         BEGIN
           LOCK TABLE items IN EXCLUSIVE MODE;
           UPDATE items SET n = n + delta WHERE id = 1;
         END $$;
         CREATE FUNCTION lock_and_read() RETURNS int LANGUAGE plpgsql AS $$
         DECLARE v int;
         BEGIN
           EXECUTE 'LOCK TABLE items IN SHARE MODE NOWAIT';
           SELECT n INTO v FROM items WHERE id = 1;
           RETURN v;
         END $$;
         CREATE FUNCTION bad_stable() RETURNS int STABLE LANGUAGE plpgsql AS $$
         BEGIN
           LOCK TABLE items IN SHARE MODE;
           RETURN 1;
         END $$;",
    );

    // Standalone CALL runs in its own transaction, so LOCK TABLE succeeds and releases at end.
    run(&mut a, "CALL bump(5)");
    assert_eq!(q(&mut a, "SELECT n FROM items WHERE id = 1"), "5");

    // Inside BEGIN, lock taken by CALL stays held until COMMIT.
    run(&mut a, "BEGIN; CALL bump(7);");
    run(&mut b, "BEGIN");
    assert_eq!(code(&mut b, "SELECT lock_and_read()"), "55P03");
    run(&mut b, "ROLLBACK");
    run(&mut a, "COMMIT");
    assert_eq!(q(&mut b, "SELECT lock_and_read()"), "12");

    // STABLE function cannot LOCK TABLE.
    assert_eq!(code(&mut a, "SELECT bad_stable()"), "0A000");
}

#[test]
fn zero_row_dml_and_empty_truncate_wait_for_lock_table() {
    let st = store();
    let mut a = sess(&st);
    run(&mut a, "CREATE TABLE t (id int PRIMARY KEY, n int);");

    // Session A holds ACCESS EXCLUSIVE and inserts id=99 (uncommitted).
    // Session B runs UPDATE WHERE id=99 (0 rows in pre-A snapshot): must wait and update id=99.
    run(
        &mut a,
        "BEGIN; LOCK TABLE t IN ACCESS EXCLUSIVE MODE; INSERT INTO t VALUES (99, 1);",
    );
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        let st = &st;
        sc.spawn(move || {
            let mut b = sess(st);
            run(&mut b, "UPDATE t SET n = 2 WHERE id = 99");
            tx.send(()).unwrap();
        });
        assert!(rx.recv_timeout(ms(150)).is_err(), "0-row UPDATE must wait");
        run(&mut a, "COMMIT");
        rx.recv_timeout(ms(5_000)).unwrap();
    });
    assert_eq!(q(&mut a, "SELECT n FROM t WHERE id = 99"), "2");

    // Same for DELETE on an uncommitted row.
    run(
        &mut a,
        "BEGIN; LOCK TABLE t IN ACCESS EXCLUSIVE MODE; INSERT INTO t VALUES (100, 1);",
    );
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        let st = &st;
        sc.spawn(move || {
            let mut b = sess(st);
            run(&mut b, "DELETE FROM t WHERE id = 100");
            tx.send(()).unwrap();
        });
        assert!(rx.recv_timeout(ms(150)).is_err(), "0-row DELETE must wait");
        run(&mut a, "COMMIT");
        rx.recv_timeout(ms(5_000)).unwrap();
    });
    assert_eq!(q(&mut a, "SELECT count(*) FROM t WHERE id = 100"), "0");

    // Same for TRUNCATE on a previously empty table while A inserts uncommitted rows.
    run(&mut a, "TRUNCATE TABLE t");
    run(
        &mut a,
        "BEGIN; LOCK TABLE t IN ACCESS EXCLUSIVE MODE; INSERT INTO t VALUES (101, 1);",
    );
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        let st = &st;
        sc.spawn(move || {
            let mut b = sess(st);
            run(&mut b, "TRUNCATE TABLE t");
            tx.send(()).unwrap();
        });
        assert!(
            rx.recv_timeout(ms(150)).is_err(),
            "empty-table TRUNCATE must wait"
        );
        run(&mut a, "COMMIT");
        rx.recv_timeout(ms(5_000)).unwrap();
    });
    assert_eq!(q(&mut a, "SELECT count(*) FROM t"), "0");
}
