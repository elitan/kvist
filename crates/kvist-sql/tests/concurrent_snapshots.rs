//! What sessions see of each other's commits: in functions and triggers, in checks of unique keys,
//! and in `ON CONFLICT`. PostgreSQL 18 gives the same results.

mod common;

use std::sync::mpsc;
use std::time::Duration;

use common::*;
use kvist_sql::Session;
use kvist_store::KvistStore;

/// Rows or the SQLSTATE of the last statement.
fn outcome(s: &mut Session, sql: &str) -> String {
    match s.execute_sql(sql) {
        Ok(results) => match results.last() {
            Some(r) if r.columns.is_empty() => r.command_tag.clone(),
            Some(_) => {
                let rows = &results.last().unwrap().rows;
                let row = |r: &Vec<_>| r.iter().map(ToString::to_string).collect::<Vec<_>>();
                let rows = rows.iter().map(|r| row(r).join("|"));
                rows.collect::<Vec<_>>().join(";")
            }
            None => String::new(),
        },
        Err(e) => e.sqlstate().to_string(),
    }
}

/// `sql` in `b` has to wait until `a` has run `then`. Returns what `sql` gives.
#[track_caller]
fn after_waiting(a: &mut Session, then: &str, b: &mut Session, sql: &str) -> String {
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        sc.spawn(move || tx.send(outcome(b, sql)).unwrap());
        let early = rx.recv_timeout(Duration::from_millis(100));
        assert!(early.is_err(), "`{sql}` did not wait: {early:?}");
        run(a, then);
        rx.recv_timeout(Duration::from_secs(20)).unwrap()
    })
}

fn with(setup: &str) -> (KvistStore, Session, Session) {
    let st = store();
    let (mut a, b) = (sess(&st), sess(&st));
    run(&mut a, setup);
    (st, a, b)
}

const ACCOUNTS: &str = "CREATE TABLE acc (id INT PRIMARY KEY, balance INT);
    INSERT INTO acc VALUES (1, 100);
    CREATE FUNCTION w(n INT) RETURNS TEXT LANGUAGE plpgsql AS $$
    DECLARE b INT;
    BEGIN
        PERFORM pg_advisory_xact_lock(1);
        SELECT balance INTO b FROM acc WHERE id = 1;
        IF b < n THEN RETURN 'insufficient ' || b; END IF;
        UPDATE acc SET balance = b - n WHERE id = 1;
        RETURN 'ok';
    END $$;
    CREATE FUNCTION w_sql(n INT) RETURNS INT LANGUAGE sql AS $$
        SELECT pg_advisory_xact_lock(1);
        UPDATE acc SET balance = balance - n
            WHERE id = 1 AND (SELECT sum(balance) FROM acc) >= n;
        SELECT balance FROM acc WHERE id = 1;
    $$;
    CREATE PROCEDURE w_proc(n INT, INOUT left_over INT) LANGUAGE plpgsql AS $$
    BEGIN
        PERFORM pg_advisory_xact_lock(1);
        left_over := (SELECT balance FROM acc WHERE id = 1);
        IF left_over >= n THEN
            UPDATE acc SET balance = balance - n WHERE id = 1 RETURNING balance INTO left_over;
        END IF;
    END $$;";

#[test]
fn functions_see_commits_made_while_they_waited() {
    for (call, expected) in [
        ("SELECT w(80)", "insufficient 20"),
        ("SELECT w_sql(80)", "20"),
        ("CALL w_proc(80, 0)", "20"),
    ] {
        for block in ["", "BEGIN;", "BEGIN; INSERT INTO acc VALUES (2, 0);"] {
            let (_st, mut a, mut b) = with(ACCOUNTS);
            run(&mut a, &format!("BEGIN; {call}"));
            run(&mut b, block);
            let got = after_waiting(&mut a, "COMMIT", &mut b, call);
            assert_eq!(got, expected, "{block} {call}");
            if !block.is_empty() {
                run(&mut b, "COMMIT");
            }
            assert_eq!(q(&mut a, "SELECT balance FROM acc WHERE id = 1"), "20");
        }
    }
}

#[test]
fn concurrent_withdrawals_never_overdraw() {
    let (st, mut a, _) = with(ACCOUNTS);
    for _ in 0..30 {
        run(&mut a, "UPDATE acc SET balance = 100 WHERE id = 1");
        parallel(&st, 4, |_, s| run(s, "SELECT w(80)"));
        assert_eq!(q(&mut a, "SELECT balance FROM acc"), "20");
    }
}

/// These have no word in them that makes a statement run in a transaction of its own.
#[test]
fn functions_that_only_read_see_new_commits_too() {
    let (_st, mut a, mut b) = with(
        "CREATE TABLE t (n INT); INSERT INTO t VALUES (1);
         CREATE FUNCTION stable_n() RETURNS INT STABLE LANGUAGE sql AS 'SELECT n FROM t';
         CREATE FUNCTION volatile_n() RETURNS INT LANGUAGE sql AS 'SELECT n FROM t';
         CREATE FUNCTION wait_and_read() RETURNS TEXT LANGUAGE plpgsql AS $$
         DECLARE before INT;
         BEGIN
             before := (SELECT n FROM t);
             PERFORM pg_advisory_xact_lock(1);
             RETURN before || ' ' || (SELECT n FROM t) || ' ' || stable_n() || ' ' || volatile_n();
         END $$;
         CREATE FUNCTION stable_wait() RETURNS TEXT STABLE LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(1);
             RETURN (SELECT n FROM t) || ' ' || stable_n() || ' ' || volatile_n() || ' '
                 || (SELECT n FROM t);
         END $$;",
    );
    // The statement around the function keeps its snapshot, and so do STABLE functions.
    let volatile = "SELECT wait_and_read(), n, stable_n() FROM t";
    let stable = "SELECT stable_wait(), n, stable_n() FROM t";
    let levels = [
        ("", "1 2 2 2|1|1", "1 1 2 1|1|1"),
        ("BEGIN;", "1 2 2 2|1|1", "1 1 2 1|1|1"),
        (
            "BEGIN ISOLATION LEVEL REPEATABLE READ;",
            "1 1 1 1|1|1",
            "1 1 1 1|1|1",
        ),
        (
            "SET default_transaction_isolation = 'repeatable read';",
            "1 1 1 1|1|1",
            "1 1 1 1|1|1",
        ),
    ];
    for (level, of_volatile, of_stable) in levels {
        for (sql, expected) in [(volatile, of_volatile), (stable, of_stable)] {
            run(
                &mut a,
                "UPDATE t SET n = 1; BEGIN; SELECT pg_advisory_xact_lock(1); UPDATE t SET n = 2",
            );
            run(&mut b, level);
            let got = after_waiting(&mut a, "COMMIT", &mut b, sql);
            assert_eq!(got, expected, "{level} {sql}");
            run(&mut b, "ROLLBACK");
        }
    }
}

#[test]
fn functions_stay_at_a_pinned_commit() {
    let (_st, mut a, mut b) = with(
        "CREATE TABLE t (n INT); INSERT INTO t VALUES (1);
         CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_lock(1);
             PERFORM pg_advisory_unlock(1);
             RETURN (SELECT n FROM t);
         END $$;",
    );
    for block in ["", "BEGIN READ ONLY;"] {
        run(&mut a, "UPDATE t SET n = 1");
        let commit = q(&mut b, "SELECT kvist_current_commit()");
        run(
            &mut b,
            &format!("SET kvist.as_of_commit = '{commit}'; {block}"),
        );
        run(
            &mut a,
            "BEGIN; SELECT pg_advisory_xact_lock(1); UPDATE t SET n = 2",
        );
        let got = after_waiting(&mut a, "COMMIT", &mut b, "SELECT f()");
        assert_eq!(got, "1");
        run(&mut b, "ROLLBACK; SET kvist.as_of_commit = latest");
        assert_eq!(q(&mut b, &format!("{block} SELECT f()")), "2");
        run(&mut b, "ROLLBACK");
    }
}

#[test]
fn a_trigger_that_locks_its_parent_counts_all_rows() {
    for time in ["BEFORE", "AFTER"] {
        let extra = if time == "BEFORE" { 0 } else { 1 };
        let (st, mut a, mut b) = with(&format!(
            "CREATE TABLE room (id INT PRIMARY KEY, capacity INT);
             CREATE TABLE booking (id SERIAL PRIMARY KEY, room INT);
             CREATE FUNCTION check_room() RETURNS trigger LANGUAGE plpgsql AS $$
             DECLARE c INT;
             BEGIN
                 SELECT capacity INTO c FROM room WHERE id = NEW.room FOR UPDATE;
                 IF (SELECT count(*) FROM booking WHERE room = NEW.room) >= c + {extra} THEN
                     RAISE EXCEPTION 'full';
                 END IF;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER c {time} INSERT ON booking FOR EACH ROW EXECUTE FUNCTION check_room();
             INSERT INTO room VALUES (1, 1), (2, 3);"
        ));
        let book = "INSERT INTO booking (room) VALUES (1)";
        run(&mut a, &format!("BEGIN; {book}"));
        assert_eq!(after_waiting(&mut a, "COMMIT", &mut b, book), "P0001");
        parallel(&st, 6, |_, s| {
            let _ = s.execute_sql("INSERT INTO booking (room) VALUES (2)");
        });
        let count = "SELECT count(*) FROM booking WHERE room = 2";
        assert_eq!(q(&mut a, count), "3", "{time}");
    }
}

const DEFERRED: &str = "CREATE TABLE d (id INT PRIMARY KEY, v INT,
        CONSTRAINT dv UNIQUE (v) DEFERRABLE INITIALLY DEFERRED);
    INSERT INTO d VALUES (1, 0);";

#[test]
fn deferred_unique_checks_see_rows_that_are_gone() {
    let begin = ["BEGIN", "BEGIN ISOLATION LEVEL REPEATABLE READ"];
    let gone = ["DELETE FROM d WHERE id = 1", "UPDATE d SET v = 7"];
    let ends = [
        "COMMIT",
        "SET CONSTRAINTS ALL IMMEDIATE; COMMIT",
        "SET CONSTRAINTS dv IMMEDIATE; COMMIT",
    ];
    for begin in begin {
        for gone in gone {
            for end in ends {
                // Committed before the check, and while it waits.
                let (_st, mut a, mut b) = with(DEFERRED);
                run(&mut a, &format!("{begin}; INSERT INTO d VALUES (2, 0)"));
                run(&mut b, gone);
                assert_eq!(outcome(&mut a, end), "COMMIT", "{begin} {gone} {end}");
                assert_eq!(q(&mut b, "SELECT id FROM d WHERE v = 0"), "2");

                let (_st, mut a, mut b) = with(DEFERRED);
                run(&mut a, &format!("{begin}; INSERT INTO d VALUES (2, 0)"));
                run(&mut b, &format!("BEGIN; {gone}"));
                let got = after_waiting(&mut b, "COMMIT", &mut a, end);
                assert_eq!(got, "COMMIT", "{begin} {gone} {end}");

                let (_st, mut a, mut b) = with(DEFERRED);
                run(&mut a, &format!("{begin}; INSERT INTO d VALUES (2, 0)"));
                run(&mut b, &format!("BEGIN; {gone}"));
                let got = after_waiting(&mut b, "ROLLBACK", &mut a, end);
                assert_eq!(got, "23505", "{begin} {gone} {end}");
                run(&mut a, "ROLLBACK");
                assert_eq!(q(&mut a, "SELECT * FROM d"), "1|0");
            }
        }
    }
    let (_st, mut a, _) = with(DEFERRED);
    run(&mut a, "BEGIN; INSERT INTO d VALUES (2, 0)");
    assert_eq!(outcome(&mut a, "COMMIT"), "23505");
}

/// The key was free when the constraint was checked, but not any more.
#[test]
fn a_deferred_key_that_comes_back_is_a_conflict() {
    let many = "INSERT INTO d SELECT i, i FROM generate_series(100, 1600) i";
    for (level, more) in [
        ("REPEATABLE READ", ""),
        ("SERIALIZABLE", ""),
        ("READ COMMITTED", many),
    ] {
        let (_st, mut a, mut b) = with(DEFERRED);
        let insert = "INSERT INTO d VALUES (2, 0)";
        let insert = match more {
            "" => insert.to_string(),
            _ => format!("{more} UNION ALL SELECT 2, 0"),
        };
        run(
            &mut a,
            &format!("BEGIN ISOLATION LEVEL {level}; SELECT * FROM d; {insert}"),
        );
        run(&mut b, "UPDATE d SET v = 7 WHERE id = 1");
        run(&mut a, "SET CONSTRAINTS ALL IMMEDIATE");
        run(&mut b, "UPDATE d SET v = 0 WHERE id = 1");
        assert_eq!(outcome(&mut a, "COMMIT"), "40001", "{level}");
        assert_eq!(q(&mut b, "SELECT id FROM d WHERE v = 0"), "1", "{level}");
    }
}

const UNIQUE: &str = "CREATE TABLE t (id INT PRIMARY KEY, u INT UNIQUE, p INT, live BOOL,
        x INT UNIQUE DEFERRABLE);
    CREATE UNIQUE INDEX tp ON t (p) WHERE live;
    INSERT INTO t VALUES (1, 1, 1, true, 1), (9, 9, 9, true, 9);";

/// `ON CONFLICT` without columns works only if no key is deferrable.
const NONE_DEFERRABLE: &str = "ALTER TABLE t DROP CONSTRAINT t_x_key";

#[test]
fn unique_checks_wait_for_those_who_change_the_other_row() {
    let writes = [
        // In conflict on the primary key, a unique column, a partial index, a deferrable key.
        "INSERT INTO t VALUES (1, 5, 5, true, 5)",
        "INSERT INTO t VALUES (5, 1, 5, true, 5)",
        "INSERT INTO t VALUES (5, 5, 1, true, 5)",
        "INSERT INTO t VALUES (5, 5, 5, true, 1)",
        "UPDATE t SET id = 1 WHERE id = 9",
        "UPDATE t SET u = 1 WHERE id = 9",
        "INSERT INTO t VALUES (1, 5, 5, true, 5) ON CONFLICT DO NOTHING",
        "INSERT INTO t VALUES (5, 1, 5, true, 5) ON CONFLICT (u) DO NOTHING",
        "INSERT INTO t VALUES (5, 5, 1, true, 5) ON CONFLICT DO NOTHING",
        "INSERT INTO t SELECT i, i + 100, i + 100, true, i + 100 FROM generate_series(1, 8) i",
    ];
    let changes = [
        "DELETE FROM t WHERE id = 1",
        "UPDATE t SET id = 2, u = 2, p = 2, x = 2 WHERE id = 1",
    ];
    for sql in writes {
        let is_ignored = sql.contains("DO NOTHING");
        let is_series = sql.contains("generate_series");
        let setup = match is_ignored {
            true => format!("{UNIQUE} {NONE_DEFERRABLE}"),
            false => UNIQUE.to_string(),
        };
        for block in ["", "BEGIN;"] {
            for change in changes {
                let (_st, mut a, mut b) = with(&setup);
                run(&mut a, &format!("BEGIN; {change}"));
                run(&mut b, block);
                let got = after_waiting(&mut a, "COMMIT", &mut b, sql);
                let is_taken = is_series && change.starts_with("UPDATE");
                let done = match () {
                    () if is_taken => "23505",
                    () if is_series => "INSERT 0 8",
                    () if sql.starts_with("UPDATE") => "UPDATE 1",
                    () => "INSERT 0 1",
                };
                assert_eq!(got, done, "{block} {change} / {sql}");

                let (_st, mut a, mut b) = with(&setup);
                run(&mut a, &format!("BEGIN; {change}"));
                run(&mut b, block);
                let got = after_waiting(&mut a, "ROLLBACK", &mut b, sql);
                let refused = if is_ignored { "INSERT 0 0" } else { "23505" };
                assert_eq!(got, refused, "{block} {change} / {sql}");
            }
        }
    }
}

#[test]
fn unique_checks_do_not_wait_without_a_reason() {
    let (_st, mut a, mut b) = with(&format!("{UNIQUE} {NONE_DEFERRABLE}"));
    let skip = "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING";
    // Who only locks the row will not let go of the key.
    run(&mut a, "BEGIN; SELECT * FROM t WHERE id = 1 FOR UPDATE");
    assert_eq!(outcome(&mut b, "INSERT INTO t VALUES (1)"), "23505");
    assert_eq!(outcome(&mut b, skip), "INSERT 0 0");
    // Now it does change the row, but goes back to before that.
    run(&mut a, "SAVEPOINT s; DELETE FROM t WHERE id = 9");
    let nine = "INSERT INTO t (id) VALUES (9)";
    let got = after_waiting(&mut a, "ROLLBACK TO s", &mut b, nine);
    assert_eq!(got, "23505");
    // The conflict is with a row of the same transaction.
    run(&mut a, "UPDATE t SET p = 3 WHERE id = 1");
    assert_eq!(outcome(&mut a, skip), "INSERT 0 0");
    assert_eq!(outcome(&mut a, "INSERT INTO t VALUES (1)"), "23505");
    run(&mut a, "ROLLBACK");
    let twice = "INSERT INTO t (id) VALUES (3), (3)";
    assert_eq!(outcome(&mut a, twice), "23505");
    // A key that the same transaction has freed.
    run(
        &mut a,
        "BEGIN; DELETE FROM t WHERE id = 1; INSERT INTO t (id, u) VALUES (1, 1); COMMIT",
    );
}

/// The other row keeps its key, whatever else changes in it.
#[test]
fn changes_in_other_columns_do_not_restart_a_unique_check() {
    let setup = "CREATE TABLE t (id INT PRIMARY KEY, u INT UNIQUE, n INT);
        INSERT INTO t VALUES (1, 1, 0);
        CREATE SEQUENCE runs;";
    let row = "SELECT 1, 1, n FROM (SELECT nextval('runs')::int n, pg_advisory_xact_lock(1)) r";
    for (end, expected) in [("", "23505"), (" ON CONFLICT DO NOTHING", "INSERT 0 0")] {
        let (_st, mut a, mut b) = with(setup);
        run(&mut a, "BEGIN; SELECT pg_advisory_xact_lock(1)");
        run(&mut a, "UPDATE t SET n = n + 1");
        let sql = format!("INSERT INTO t {row}{end}");
        assert_eq!(after_waiting(&mut a, "COMMIT", &mut b, &sql), expected);
        assert_eq!(q(&mut b, "SELECT nextval('runs')"), "2", "{end}");
    }
}

/// The lock on the row is older than the savepoint, so it stays. The change does not.
#[test]
fn a_change_that_was_rolled_back_blocks_no_unique_check() {
    let (_st, mut a, mut b) = with(
        "CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1);
         CREATE FUNCTION try() RETURNS VOID LANGUAGE plpgsql AS $$
         BEGIN
             DELETE FROM t;
             RAISE EXCEPTION 'no';
         EXCEPTION WHEN OTHERS THEN NULL;
         END $$;",
    );
    let insert = "SET lock_timeout = '5s'; INSERT INTO t VALUES (1)";
    for change in [
        "SAVEPOINT s; DELETE FROM t; ROLLBACK TO s",
        "SELECT try()",
        "SAVEPOINT s; DELETE FROM t; SAVEPOINT s2; RELEASE s2; ROLLBACK TO s",
    ] {
        run(&mut a, "BEGIN; SELECT * FROM t FOR UPDATE");
        run(&mut a, change);
        assert_eq!(outcome(&mut b, insert), "23505", "{change}");
        // What was changed before the savepoint still counts.
        run(&mut a, "DELETE FROM t");
        run(
            &mut a,
            "SAVEPOINT s; INSERT INTO t VALUES (1); ROLLBACK TO s",
        );
        let got = after_waiting(&mut a, "ROLLBACK", &mut b, insert);
        assert_eq!(got, "23505", "{change}");
    }
}

/// A function may take locks and write, which shows it newer commits. The rest of the statement
/// around it goes on with what it saw.
#[test]
fn the_caller_keeps_its_snapshot_after_a_function_that_writes() {
    let (_st, mut a, mut b) = with(
        "CREATE TABLE t (id INT PRIMARY KEY, n INT); INSERT INTO t VALUES (1, 1), (2, 1);
         CREATE FUNCTION stable_n() RETURNS INT STABLE LANGUAGE sql
             AS 'SELECT n FROM t WHERE id = 1';
         CREATE FUNCTION upd() RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(1);
             UPDATE t SET n = n + 10 WHERE id = 2;
             RETURN 0;
         END $$;
         CREATE FUNCTION lock_t() RETURNS INT LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM pg_advisory_xact_lock(1);
             LOCK TABLE t IN SHARE ROW EXCLUSIVE MODE;
             RETURN 0;
         END $$;",
    );
    for function in ["upd()", "lock_t()"] {
        for block in ["", "BEGIN;", "BEGIN; INSERT INTO t VALUES (3, 1);"] {
            run(
                &mut a,
                "UPDATE t SET n = 1; BEGIN; SELECT pg_advisory_xact_lock(1);
                 UPDATE t SET n = 2 WHERE id = 1",
            );
            run(&mut b, block);
            let sql = format!("SELECT {function}, stable_n()");
            let got = after_waiting(&mut a, "COMMIT", &mut b, &sql);
            assert_eq!(got, "0|1", "{block} {sql}");
            assert_eq!(q(&mut b, "SELECT stable_n()"), "2", "{block} {sql}");
            run(&mut b, "ROLLBACK");
        }
    }
}

#[test]
fn unique_checks_that_wait_for_each_other_end() {
    let (_st, mut a, mut b) = with(UNIQUE);
    run(&mut a, "BEGIN; DELETE FROM t WHERE id = 1");
    run(&mut b, "BEGIN; DELETE FROM t WHERE id = 9");
    let results = std::thread::scope(|sc| {
        let a = sc.spawn(|| {
            let r = outcome(&mut a, "INSERT INTO t (id) VALUES (9)");
            run(&mut a, "ROLLBACK");
            r
        });
        let b = sc.spawn(|| {
            let r = outcome(&mut b, "INSERT INTO t (id) VALUES (1)");
            run(&mut b, "ROLLBACK");
            r
        });
        let mut all = [a.join().unwrap(), b.join().unwrap()];
        all.sort();
        all
    });
    // One is the victim. It rolls back, so the other finds that the row is still there.
    assert_eq!(results, ["23505", "40P01"]);
}

#[test]
fn a_function_can_wait_for_a_key() {
    let (_st, mut a, mut b) = with(
        "CREATE TABLE t (id INT PRIMARY KEY, n INT); INSERT INTO t VALUES (1, 1);
         CREATE FUNCTION add() RETURNS TEXT LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO t VALUES (1, 5);
             RETURN 'added';
         EXCEPTION WHEN unique_violation THEN RETURN 'taken';
         END $$;",
    );
    run(&mut a, "BEGIN; DELETE FROM t");
    let got = after_waiting(&mut a, "ROLLBACK", &mut b, "SELECT add()");
    assert_eq!(got, "taken");
    run(&mut a, "BEGIN; DELETE FROM t");
    let got = after_waiting(&mut a, "COMMIT", &mut b, "SELECT add()");
    assert_eq!(got, "added");
    assert_eq!(q(&mut a, "SELECT * FROM t"), "1|5");
}

const COUNTER: &str = "CREATE TABLE c (id INT PRIMARY KEY, n INT CHECK (n >= 0));
    INSERT INTO c VALUES (1, 0), (2, 0);";

#[test]
fn do_update_locks_the_row_even_if_where_is_false() {
    let skip = "INSERT INTO c VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET n = 5 WHERE false";
    let (_st, mut a, mut b) = with(COUNTER);
    run(&mut a, "BEGIN");
    assert_eq!(outcome(&mut a, skip), "INSERT 0 0");
    run(&mut b, "UPDATE c SET n = 1 WHERE id = 2");
    let update = "UPDATE c SET n = n + 1 WHERE id = 1";
    let got = after_waiting(&mut a, "COMMIT", &mut b, update);
    assert_eq!(got, "UPDATE 1");
    // Without a transaction it waits for the lock, too.
    run(&mut a, &format!("BEGIN; {update}"));
    assert_eq!(after_waiting(&mut a, "COMMIT", &mut b, skip), "INSERT 0 0");
    // Rolling back to a savepoint gives the lock back.
    let (_st, mut a, mut b) = with(COUNTER);
    run(
        &mut a,
        &format!("BEGIN; SAVEPOINT s; {skip}; ROLLBACK TO s"),
    );
    run(&mut b, "UPDATE c SET n = 1 WHERE id = 1");
}

#[test]
fn do_update_looks_at_the_newest_row() {
    let upsert = "INSERT INTO c VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET n = c.n - 1";
    for block in ["", "BEGIN;"] {
        for (cond, expected) in [("", "INSERT 0 1"), (" WHERE c.n > 5", "INSERT 0 1")] {
            let (_st, mut a, mut b) = with(COUNTER);
            run(&mut a, "BEGIN; UPDATE c SET n = 10 WHERE id = 1");
            run(&mut b, block);
            let sql = format!("{upsert}{cond}");
            // With the row as it was, this would violate the CHECK, or do nothing.
            let got = after_waiting(&mut a, "COMMIT", &mut b, &sql);
            assert_eq!(got, expected, "{block} {sql}");
            assert_eq!(q(&mut b, "SELECT n FROM c WHERE id = 1"), "9");
        }
        let (_st, mut a, mut b) = with(COUNTER);
        run(&mut a, "BEGIN; DELETE FROM c WHERE id = 1");
        run(&mut b, block);
        let got = after_waiting(&mut a, "COMMIT", &mut b, upsert);
        assert_eq!(got, "INSERT 0 1");
        assert_eq!(q(&mut b, "SELECT n FROM c WHERE id = 1"), "0");
    }
}

/// Others change one of the rows all the time, and the upsert still gets through.
#[test]
fn large_upserts_end_while_others_change_their_rows() {
    let (st, mut a, _) = with(
        "CREATE TABLE c (id INT PRIMARY KEY, n INT);
         INSERT INTO c SELECT i, 0 FROM generate_series(1, 200) i",
    );
    parallel(&st, 4, |t, s| {
        for i in 0..20 {
            let sql = match t {
                0 => "INSERT INTO c SELECT i, 1 FROM generate_series(1, 200) i
                      ON CONFLICT (id) DO UPDATE SET n = c.n + 1"
                    .to_string(),
                1 => "INSERT INTO c SELECT 201 - i, 1 FROM generate_series(1, 200) i
                      ON CONFLICT (id) DO UPDATE SET n = c.n + 1 WHERE c.id % 2 = 0"
                    .to_string(),
                _ => format!("UPDATE c SET n = n + 1 WHERE id = {}", i * 10 + t),
            };
            run(s, &sql);
        }
    });
    // Twice 20 for even rows, once for the others, and one for each single update.
    let sum = q(&mut a, "SELECT sum(n) FROM c");
    assert_eq!(sum, (20 * 200 + 20 * 100 + 40).to_string());
}

#[test]
fn upserts_in_any_order_do_not_block_each_other() {
    let (st, mut a, _) = with(COUNTER);
    parallel(&st, 4, |t, s| {
        let rows = if t % 2 == 0 {
            "(1, 1), (2, 1)"
        } else {
            "(2, 1), (1, 1)"
        };
        for _ in 0..40 {
            run(
                s,
                &format!("INSERT INTO c VALUES {rows} ON CONFLICT (id) DO UPDATE SET n = c.n + 1"),
            );
        }
    });
    assert_eq!(q(&mut a, "SELECT n FROM c ORDER BY id"), "160;160");
}

#[test]
fn before_triggers_do_not_see_old_generated_values() {
    let (_st, mut a, _) = with(
        "CREATE TABLE g (id INT PRIMARY KEY, a INT, double INT GENERATED ALWAYS AS (a * 2) STORED);
         CREATE TABLE seen (what TEXT, old INT, new INT);
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO seen VALUES (TG_WHEN, OLD.double, NEW.double);
             NEW.a := NEW.a + 1;
             NEW.double := 99;
             RETURN NEW;
         END $$;
         CREATE TRIGGER g1 BEFORE UPDATE ON g FOR EACH ROW EXECUTE FUNCTION note();
         CREATE TRIGGER g2 BEFORE UPDATE ON g FOR EACH ROW EXECUTE FUNCTION note();
         CREATE TRIGGER g3 AFTER UPDATE ON g FOR EACH ROW EXECUTE FUNCTION note();
         INSERT INTO g VALUES (1, 1);",
    );
    for sql in [
        "UPDATE g SET a = 10",
        "INSERT INTO g VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET a = 10",
    ] {
        run(
            &mut a,
            "DELETE FROM seen; DELETE FROM g; INSERT INTO g VALUES (1, 1)",
        );
        run(&mut a, sql);
        let seen = rows(&mut a, "SELECT * FROM seen");
        assert_eq!(seen, "BEFORE|2|~\nBEFORE|2|~\nAFTER|2|24", "{sql}");
        assert_eq!(q(&mut a, "SELECT * FROM g"), "1|12|24");
    }
}

#[test]
fn a_transaction_gets_its_snapshot_with_the_first_query() {
    for level in ["REPEATABLE READ", "SERIALIZABLE"] {
        let (_st, mut a, mut b) = with("CREATE TABLE t (n INT); INSERT INTO t VALUES (1)");
        run(
            &mut a,
            &format!(
                "BEGIN ISOLATION LEVEL {level}; SET LOCAL lock_timeout = 1000; SHOW lock_timeout;
                 SAVEPOINT s; LISTEN c; NOTIFY c; SET CONSTRAINTS ALL DEFERRED"
            ),
        );
        run(&mut b, "UPDATE t SET n = 2; ALTER TABLE t ADD COLUMN m INT");
        assert_eq!(q(&mut a, "SELECT n, m FROM t"), "2|NULL");
        run(&mut b, "UPDATE t SET n = 3");
        assert_eq!(q(&mut a, "SELECT n FROM t"), "2");
        run(&mut a, "ROLLBACK TO s");
        assert_eq!(q(&mut a, "SELECT n FROM t"), "2");
        run(&mut a, "COMMIT");
        // Writes that begin the transaction see what is new as well.
        run(&mut a, &format!("BEGIN ISOLATION LEVEL {level}"));
        run(&mut b, "UPDATE t SET n = 4");
        run(&mut a, "UPDATE t SET n = n + 1; COMMIT");
        assert_eq!(q(&mut a, "SELECT n FROM t"), "5");
        // So does COPY, and it keeps the snapshot.
        run(&mut a, &format!("BEGIN ISOLATION LEVEL {level}"));
        a.exec_copy_from_text("t", None, '\t', "8\t0\n").unwrap();
        run(&mut b, "DELETE FROM t");
        assert_eq!(q(&mut a, "SELECT count(*) FROM t"), "2");
        run(&mut a, "ROLLBACK");
    }
}

#[test]
fn a_session_wide_setting_outlives_a_function_with_a_set_clause() {
    let (_st, mut s, _) = with(
        "CREATE FUNCTION keep(v TEXT) RETURNS TEXT SET lock_timeout = '1' LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM set_config('lock_timeout', v, false);
             RETURN current_setting('lock_timeout');
         END $$;
         CREATE FUNCTION forget(v TEXT) RETURNS TEXT SET lock_timeout = '1' LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM set_config('lock_timeout', v, true);
             RETURN current_setting('lock_timeout');
         END $$;
         CREATE FUNCTION set_twice() RETURNS VOID SET lock_timeout = '1' LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM set_config('lock_timeout', '30', false);
             PERFORM set_config('lock_timeout', '31', true);
         END $$;
         CREATE FUNCTION outside(v TEXT) RETURNS TEXT SET lock_timeout = '2' LANGUAGE sql
             AS 'SELECT keep(v)';
         CREATE FUNCTION fail() RETURNS TEXT SET lock_timeout = '1' LANGUAGE plpgsql AS $$
         BEGIN
             PERFORM set_config('lock_timeout', '40', false);
             RAISE EXCEPTION 'no';
         END $$;
         CREATE FUNCTION caught() RETURNS TEXT LANGUAGE plpgsql AS $$
         BEGIN
             RETURN fail();
         EXCEPTION WHEN OTHERS THEN RETURN current_setting('lock_timeout');
         END $$;
         SET lock_timeout = '9';",
    );
    let now = |s: &mut Session| q(s, "SELECT current_setting('lock_timeout')");
    assert_eq!(q(&mut s, "SELECT forget('10')"), "10");
    assert_eq!(now(&mut s), "9");
    assert_eq!(q(&mut s, "SELECT keep('11')"), "11");
    assert_eq!(now(&mut s), "11");
    assert_eq!(q(&mut s, "SELECT outside('12')"), "12");
    assert_eq!(now(&mut s), "12");
    assert_eq!(q(&mut s, "SELECT caught()"), "12");
    assert_eq!(now(&mut s), "12");
    // ROLLBACK goes back to what was there before the function, not to its own setting.
    run(&mut s, "BEGIN; SELECT outside('13')");
    assert_eq!(now(&mut s), "13");
    run(&mut s, "ROLLBACK");
    assert_eq!(now(&mut s), "12");
    // It wins over an earlier SET LOCAL.
    run(
        &mut s,
        "BEGIN; SET LOCAL lock_timeout = '20'; SELECT forget('21')",
    );
    assert_eq!(now(&mut s), "20");
    run(&mut s, "SELECT keep('22')");
    assert_eq!(now(&mut s), "22");
    run(&mut s, "COMMIT");
    assert_eq!(now(&mut s), "22");
    // SET LOCAL after that ends with the transaction.
    run(&mut s, "BEGIN; SELECT set_twice()");
    assert_eq!(now(&mut s), "31");
    run(&mut s, "COMMIT");
    assert_eq!(now(&mut s), "30");
}
