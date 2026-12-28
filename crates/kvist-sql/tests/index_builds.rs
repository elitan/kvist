//! `CREATE INDEX`, `DROP INDEX` and `ALTER TABLE` while others write to the same table.

mod common;

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use common::{code, parallel, rows as q, run, sess, store};
use kvist_store::KvistStore;

const SETUP: &str = "CREATE TABLE p (id INT PRIMARY KEY, v INT DEFAULT 0);
    INSERT INTO p SELECT generate_series(0, 9);
    CREATE TABLE t (id INT PRIMARY KEY, a INT, n INT);
    INSERT INTO t SELECT i, i, 0 FROM generate_series(1, 2000) i;";

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// Run `sql` in a new session while `f` runs, which gets a function to wait for the result.
fn in_background<T>(
    st: &KvistStore,
    sql: &str,
    f: impl FnOnce(&dyn Fn(Duration) -> Option<&'static str>) -> T,
) -> T {
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        sc.spawn(move || {
            let mut s = sess(st);
            run(&mut s, "SET statement_timeout = '30s'");
            let _ = tx.send(code(&mut s, sql));
        });
        f(&|time| rx.recv_timeout(time).ok())
    })
}

/// Before they locked the table, all of these started again whenever someone had written a row, and
/// gave up after 100 times.
#[test]
fn they_finish_while_others_write() {
    for (setup, sql) in [
        ("", "CREATE INDEX t_a ON t (a)"),
        ("", "CREATE UNIQUE INDEX t_a ON t (a, id)"),
        ("", "CREATE INDEX CONCURRENTLY t_a ON t (a)"),
        ("CREATE INDEX t_x ON t (a)", "DROP INDEX t_x"),
        ("CREATE INDEX t_x ON t (a)", "DROP INDEX CONCURRENTLY t_x"),
        ("", "ALTER TABLE t ADD CONSTRAINT t_u UNIQUE (a)"),
        (
            "ALTER TABLE t DROP CONSTRAINT t_pkey",
            "ALTER TABLE t ADD PRIMARY KEY (id)",
        ),
        ("", "ALTER TABLE t ADD FOREIGN KEY (n) REFERENCES p (id)"),
        (
            "ALTER TABLE t ADD CONSTRAINT c CHECK (n >= 0) NOT VALID",
            "ALTER TABLE t VALIDATE CONSTRAINT c",
        ),
        ("", "ALTER TABLE t ALTER COLUMN n SET NOT NULL"),
        ("", "ALTER TABLE t ADD COLUMN x INT DEFAULT 1"),
    ] {
        let st = store();
        let mut s = sess(&st);
        run(&mut s, SETUP);
        run(&mut s, setup);
        let done = AtomicBool::new(false);
        // The first two write until the statement is done.
        parallel(&st, 3, |t, s| {
            if t == 2 {
                run(s, "SET statement_timeout = '60s'");
                let res = s.execute_sql(sql);
                done.store(true, Relaxed);
                res.unwrap_or_else(|e| panic!("{sql}: {e}"));
                return;
            }
            let end = Instant::now() + Duration::from_secs(70);
            for i in 0.. {
                if done.load(Relaxed) || Instant::now() > end {
                    break;
                }
                let id = i * 2 % 2000 + t + 1;
                run(s, &format!("UPDATE t SET n = (n + 1) % 10 WHERE id = {id}"));
                // Also in the table that a new foreign key references.
                run(s, &format!("UPDATE p SET v = v + 1 WHERE id = {}", i % 10));
                run(s, &format!("INSERT INTO p VALUES ({})", 100 + t));
                run(s, &format!("DELETE FROM p WHERE id = {}", 100 + t));
            }
        });
        assert_eq!(
            q(&mut s, "SELECT count(*), sum(a) FROM t"),
            "2000|2001000",
            "{sql}"
        );
        for id in [1, 2, 777, 2000] {
            let row = q(&mut s, &format!("SELECT id FROM t WHERE a = {id}"));
            assert_eq!(row, id.to_string(), "{sql}");
        }
    }
}

#[test]
fn an_index_has_the_rows_it_waited_for() {
    for sql in [
        "CREATE INDEX t_a ON t (a)",
        "ALTER TABLE t ADD CONSTRAINT t_a UNIQUE (a)",
    ] {
        let st = store();
        let mut a = sess(&st);
        run(&mut a, SETUP);
        run(
            &mut a,
            "BEGIN; INSERT INTO t VALUES (5000, 5000, 0); DELETE FROM t WHERE id = 7",
        );
        in_background(&st, sql, |wait| {
            assert_eq!(wait(ms(200)), None, "{sql}");
            run(&mut a, "COMMIT");
            assert_eq!(wait(ms(20_000)), Some("ok"), "{sql}");
        });
        assert_eq!(
            q(
                &mut a,
                "SELECT id FROM t WHERE a IN (6, 7, 5000) ORDER BY id"
            ),
            "6\n5000"
        );
    }
}

#[test]
fn a_transaction_does_not_wait_for_its_own_writes() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(&mut a, SETUP);
    run(
        &mut a,
        "SET lock_timeout = '2s'; BEGIN; INSERT INTO t VALUES (5000, 5000, 0)",
    );
    run(
        &mut a,
        "CREATE INDEX t_a ON t (a); ALTER TABLE t ADD CONSTRAINT t_u UNIQUE (a, n)",
    );
    run(
        &mut a,
        "CREATE INDEX CONCURRENTLY t_n ON t (n); DROP INDEX t_n",
    );
    run(&mut a, "UPDATE t SET n = 1 WHERE id = 5000");

    // Until it ends, others can read and lock rows, but not write.
    run(&mut b, "SET lock_timeout = '50ms'");
    assert_eq!(q(&mut b, "SELECT count(*) FROM t"), "2000");
    assert_eq!(q(&mut b, "SELECT id FROM t WHERE id = 3 FOR UPDATE"), "3");
    assert_eq!(code(&mut b, "UPDATE t SET n = 1 WHERE id = 3"), "55P03");
    assert_eq!(code(&mut b, "INSERT INTO t VALUES (6000, 1, 1)"), "55P03");
    run(&mut b, "INSERT INTO p VALUES (77)");
    run(&mut a, "COMMIT");
    run(&mut b, "UPDATE t SET n = 1 WHERE id = 3");
    assert_eq!(
        q(
            &mut b,
            "SELECT id, n FROM t WHERE a IN (3, 5000) ORDER BY id"
        ),
        "3|1\n5000|1"
    );

    // A rollback lets them go on, too.
    run(&mut a, "BEGIN; SAVEPOINT s; DROP INDEX t_a");
    assert_eq!(code(&mut b, "UPDATE t SET n = 2 WHERE id = 3"), "55P03");
    run(&mut a, "ROLLBACK TO s");
    run(&mut b, "UPDATE t SET n = 2 WHERE id = 3");
    run(&mut a, "ROLLBACK");
}

#[test]
fn two_that_wrote_and_then_create_an_index_are_a_deadlock() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, SETUP);
    let codes = std::sync::Mutex::new(Vec::new());
    let wrote = std::sync::Barrier::new(2);
    parallel(&st, 2, |t, s| {
        run(s, "SET statement_timeout = '30s'; BEGIN");
        run(s, &format!("INSERT INTO t VALUES ({0}, {0}, 0)", 5000 + t));
        wrote.wait();
        let res = code(s, &format!("CREATE INDEX t_{t} ON t (a)"));
        codes.lock().unwrap().push(res);
        run(s, if res == "ok" { "COMMIT" } else { "ROLLBACK" });
    });
    let mut codes = codes.into_inner().unwrap();
    codes.sort_unstable();
    assert_eq!(codes, ["40P01", "ok"]);
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), "2001");
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_indexes WHERE tablename = 't'"
        ),
        "2"
    );
}

#[test]
fn several_indexes_at_the_same_time() {
    let st = store();
    let mut s = sess(&st);
    run(&mut s, SETUP);
    parallel(&st, 4, |t, s| {
        let concurrently = if t == 3 { "CONCURRENTLY" } else { "" };
        run(s, "SET statement_timeout = '60s'");
        run(s, &format!("CREATE INDEX {concurrently} t_{t} ON t (a, n)"));
        run(s, "CREATE INDEX IF NOT EXISTS same ON t (n)");
    });
    assert_eq!(
        q(
            &mut s,
            "SELECT count(*) FROM pg_indexes WHERE tablename = 't'"
        ),
        "6"
    );
    assert_eq!(q(&mut s, "SELECT id FROM t WHERE a = 77"), "77");
}

#[test]
fn waiting_ends_with_a_timeout_or_a_cancel() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(&mut a, SETUP);
    run(
        &mut a,
        "CREATE INDEX t_n ON t (n); BEGIN; UPDATE t SET n = 5 WHERE id = 1",
    );
    let all = [
        "CREATE INDEX t_a ON t (a)",
        "DROP INDEX t_n",
        "ALTER TABLE t ADD CONSTRAINT t_u UNIQUE (a)",
    ];
    for sql in all {
        run(&mut b, "SET lock_timeout = '50ms'");
        assert_eq!(code(&mut b, sql), "55P03", "{sql}");
        run(
            &mut b,
            "SET lock_timeout = 0; SET statement_timeout = '50ms'",
        );
        assert_eq!(code(&mut b, sql), "57014", "{sql}");
        run(&mut b, "SET statement_timeout = 0");
        let handle = b.interrupt();
        let done = AtomicBool::new(false);
        std::thread::scope(|sc| {
            sc.spawn(|| {
                while !done.load(Relaxed) {
                    handle.cancel();
                    std::thread::sleep(ms(10));
                }
            });
            assert_eq!(code(&mut b, sql), "57014", "{sql}");
            done.store(true, Relaxed);
        });
    }
    // None of them has left a lock behind.
    run(
        &mut b,
        "SET lock_timeout = '2s'; UPDATE t SET n = 6 WHERE id = 2",
    );
    run(&mut a, "COMMIT");
    run(&mut b, "CREATE INDEX t_a ON t (a)");
}

#[test]
fn some_do_not_wait_for_writers() {
    let st = store();
    let (mut a, mut b) = (sess(&st), sess(&st));
    run(&mut a, SETUP);
    run(
        &mut a,
        "CREATE INDEX t_n ON t (n); ALTER TABLE t ADD CONSTRAINT c CHECK (n < 99) NOT VALID",
    );
    run(&mut a, "BEGIN; UPDATE t SET n = 5 WHERE id = 1");
    run(&mut b, "SET lock_timeout = '50ms'");
    // The index is there.
    run(&mut b, "CREATE INDEX IF NOT EXISTS t_n ON t (n)");
    run(&mut b, "DROP INDEX IF EXISTS missing");
    assert_eq!(
        code(&mut b, "CREATE INDEX IF NOT EXISTS t_a ON t (a)"),
        "55P03"
    );
    run(
        &mut a,
        "COMMIT; BEGIN; SELECT * FROM t WHERE id = 1 FOR UPDATE",
    );
    run(&mut b, "CREATE INDEX t_a ON t (a); DROP INDEX t_a");
    run(&mut a, "UPDATE t SET n = 6 WHERE id = 1");
    run(&mut b, "ALTER TABLE t VALIDATE CONSTRAINT c");
    run(
        &mut b,
        "CREATE INDEX CONCURRENTLY t_a ON t (a); DROP INDEX CONCURRENTLY t_n",
    );
    // In a transaction, it could not start again at its end.
    run(&mut b, "BEGIN");
    assert_eq!(
        code(&mut b, "CREATE INDEX CONCURRENTLY t_b ON t (a)"),
        "55P03"
    );
    run(&mut b, "ROLLBACK");
}

#[test]
fn a_repeatable_read_transaction_waits_only_at_its_start() {
    let st = store();
    let mut a = sess(&st);
    run(&mut a, SETUP);
    // It has read nothing before the index, so it sees the row that it waited for.
    run(&mut a, "BEGIN; INSERT INTO t VALUES (5000, 5000, 0)");
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        let st = &st;
        sc.spawn(move || {
            let mut b = sess(st);
            run(
                &mut b,
                "SET statement_timeout = '30s'; BEGIN ISOLATION LEVEL REPEATABLE READ",
            );
            run(&mut b, "CREATE INDEX t_a ON t (a)");
            run(&mut b, "COMMIT");
            tx.send(()).unwrap();
        });
        assert!(rx.recv_timeout(ms(200)).is_err());
        run(&mut a, "COMMIT");
        rx.recv_timeout(ms(20_000)).unwrap();
    });
    assert_eq!(q(&mut a, "SELECT id FROM t WHERE a = 5000"), "5000");

    // This one has a snapshot without the new row, so an index of it would be wrong.
    let mut b = sess(&st);
    run(
        &mut b,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM p",
    );
    run(&mut a, "INSERT INTO t VALUES (5001, 5001, 0)");
    let res = b.execute_sql("CREATE INDEX t_b ON t (a, n); COMMIT");
    assert_eq!(res.unwrap_err().sqlstate(), "40001");
    run(&mut b, "ROLLBACK");
}
