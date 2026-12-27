//! A read that starts on the thread of its connection gives the same as one that does not, whether it
//! ends there or has to run again elsewhere.

mod common;

use std::cell::Cell;
use std::sync::Arc;

use common::{code, q, run, sess, store};
use kvist_sql::{SHORT_READ_STEPS, Session, SqlResult, Value, parse_one};
use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

thread_local!(static LEFT: Cell<u32> = const { Cell::new(0) });

fn leave(f: &mut dyn FnMut()) {
    LEFT.set(LEFT.get() + 1);
    f();
}

#[derive(Debug, PartialEq, Clone, Copy)]
enum Ran {
    /// Not even tried here.
    Elsewhere,
    Here,
    Twice,
}
use Ran::*;

fn text(res: SqlResult<kvist_sql::QueryResult>) -> String {
    match res {
        Ok(qr) => {
            let row = |r: &Vec<Value>| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|");
            qr.rows.iter().map(row).collect::<Vec<_>>().join(";")
        }
        Err(e) => format!("{} {e}", e.sqlstate()),
    }
}

/// Run a statement as the server does it.
fn start(s: &mut Session, sql: &str, params: &[Value]) -> (String, Ran) {
    let stmt = parse_one(sql).unwrap();
    if !s.may_be_short(&stmt, params) {
        return (text(s.execute_stmt(&stmt, params)), Elsewhere);
    }
    LEFT.set(0);
    let (res, has_left) = s.start_here(leave, |s| match s.can_stream(&stmt) {
        true => {
            let types = params.iter().map(|_| None).collect();
            let res = s.execute_in_parts(&stmt, params, types, |_| Ok(()));
            res.map(|(mut qr, rest)| {
                if let Some((mut stream, _running)) = rest {
                    while !stream.is_done() {
                        qr.rows.extend(s.next_rows(&mut stream).unwrap());
                    }
                }
                qr
            })
        }
        false => s.execute_stmt(&stmt, params),
    });
    assert_eq!(LEFT.get(), u32::from(has_left), "{sql}");
    (text(res), if has_left { Twice } else { Here })
}

fn table(rows: usize) -> KvistStore {
    let st = store();
    run(
        &mut sess(&st),
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY, grp INT, note TEXT, big TEXT);
             INSERT INTO t SELECT i, i % 1000, 'note ' || i, NULL FROM generate_series(1, {rows}) i;
             CREATE INDEX t_grp ON t (grp);
             CREATE VIEW v AS SELECT * FROM t;
             CREATE SEQUENCE seq;
             CREATE TABLE pair (a INT, b INT, PRIMARY KEY (a, b)); INSERT INTO pair VALUES (1, 2)"
        ),
    );
    st
}

#[test]
fn same_results_wherever_it_runs() {
    let st = table(3_000);
    let (mut plain, mut s) = (sess(&st), sess(&st));
    let int = |i: i64| vec![Value::Int64(i)];
    let ids = |n: i64| vec![Value::Array((1..=n).map(Value::Int64).collect())];
    for (sql, params, ran) in [
        ("SELECT 1", vec![], Here),
        ("SELECT $1, 'a', NULL, '5'::int", int(3), Here),
        ("SELECT 1 / 0", vec![], Elsewhere),
        ("SELECT 'x'::int", vec![], Here),
        ("SELECT * FROM t WHERE id = $1", int(7), Here),
        (
            "SELECT * FROM t WHERE id = 7 AND note = 'note 7'",
            vec![],
            Here,
        ),
        ("SELECT * FROM t WHERE id = $1", int(70_000), Here),
        ("SELECT * FROM pair WHERE a = 1 AND b = $1", int(2), Here),
        ("SELECT id, upper(note) FROM t WHERE grp = $1", int(5), Here),
        (
            "SELECT id FROM t WHERE grp = $1 ORDER BY id DESC LIMIT 1",
            int(5),
            Here,
        ),
        (
            "SELECT id FROM t WHERE id > $1 ORDER BY id LIMIT 20",
            int(100),
            Here,
        ),
        (
            "SELECT id FROM t ORDER BY id DESC LIMIT 20 OFFSET 5",
            vec![],
            Here,
        ),
        ("SELECT id FROM t WHERE id BETWEEN 10 AND $1", int(60), Here),
        (
            "SELECT id FROM t WHERE id IN (1, 5, 9, 70000)",
            vec![],
            Here,
        ),
        ("SELECT id FROM t WHERE id = ANY($1)", ids(50), Here),
        (
            "SELECT id FROM t WHERE id = $1 AND 10 / (id - 7) = 1",
            int(7),
            Here,
        ),
        (
            "SELECT id, 10 / (id - 7) FROM t WHERE id = $1",
            int(7),
            Here,
        ),
        ("SELECT nothing FROM t WHERE id = 1", vec![], Here),
        ("SELECT * FROM nowhere", vec![], Here),
        // Too long.
        (
            "SELECT id FROM t WHERE id BETWEEN 10 AND $1",
            int(900),
            Twice,
        ),
        ("SELECT id FROM t", vec![], Twice),
        ("SELECT id FROM t WHERE note = 'note 2999'", vec![], Twice),
        ("SELECT id FROM t WHERE note LIKE '%2999'", vec![], Twice),
        ("SELECT id FROM t ORDER BY note LIMIT 3", vec![], Twice),
        (
            "SELECT id FROM t WHERE grp < 500 ORDER BY id LIMIT 700",
            vec![],
            Twice,
        ),
        ("SELECT id FROM t WHERE 10 / (id - 2000) = 1", vec![], Twice),
        ("SELECT id FROM v WHERE id = 5", vec![], Twice),
        ("SELECT last_value FROM seq", vec![], Twice),
        // Not tried.
        ("SELECT id FROM t WHERE id = ANY($1)", ids(500), Elsewhere),
        ("SELECT count(*) FROM t", vec![], Elsewhere),
        ("SELECT DISTINCT grp FROM t WHERE id < 5", vec![], Elsewhere),
        (
            "SELECT grp FROM t WHERE id < 5 GROUP BY grp",
            vec![],
            Elsewhere,
        ),
        ("SELECT t.id FROM t JOIN pair ON a = id", vec![], Elsewhere),
        ("SELECT id FROM t WHERE id = (SELECT 5)", vec![], Elsewhere),
        (
            "SELECT id FROM t WHERE id = 5 FOR UPDATE",
            vec![],
            Elsewhere,
        ),
        (
            "SELECT id FROM t WHERE length(repeat(note, 1000)) > 1 AND id = 5",
            vec![],
            Elsewhere,
        ),
        (
            "SELECT id FROM t WHERE id = 5 AND note ~ 'n.*'",
            vec![],
            Elsewhere,
        ),
        ("SELECT nextval('seq') IS NULL", vec![], Elsewhere),
        (
            "SELECT id FROM t WHERE id = nextval('seq')",
            vec![],
            Elsewhere,
        ),
        ("SELECT pg_sleep(0)", vec![], Elsewhere),
        (
            "SELECT id FROM t WHERE id = 5 AND pg_sleep(0) IS NULL",
            vec![],
            Elsewhere,
        ),
        ("SELECT pg_try_advisory_lock(1) IS NULL", vec![], Elsewhere),
        (
            "SELECT relname FROM pg_class WHERE relname = 't'",
            vec![],
            Elsewhere,
        ),
        (
            "SELECT table_name FROM information_schema.tables WHERE table_name = 't'",
            vec![],
            Elsewhere,
        ),
        (
            "UPDATE t SET note = note WHERE id = 5 RETURNING id",
            vec![],
            Elsewhere,
        ),
        ("SELECT 1 UNION SELECT 1", vec![], Elsewhere),
        ("SELECT 1 FROM generate_series(1, 3)", vec![], Elsewhere),
    ] {
        let expected = text(plain.execute_stmt(&parse_one(sql).unwrap(), &params));
        // The first time, the definition of the table may not be known yet.
        start(&mut s, sql, &params);
        let (rows, how) = start(&mut s, sql, &params);
        assert_eq!(how, ran, "{sql}");
        assert_eq!(rows, expected, "{sql}");
        // In a transaction, also with a change of its own.
        for change in [
            "",
            "; UPDATE t SET note = 'mine' WHERE id IN (5, 7, 2999); DELETE FROM t WHERE id = 1005",
        ] {
            run(&mut plain, &format!("BEGIN{change}"));
            let expected = text(plain.execute_stmt(&parse_one(sql).unwrap(), &params));
            let state = plain.tx_status_byte();
            run(&mut plain, "ROLLBACK");
            run(&mut s, &format!("BEGIN{change}"));
            assert_eq!(start(&mut s, sql, &params).0, expected, "{sql}{change}");
            assert_eq!(s.tx_status_byte(), state, "{sql}{change}");
            run(&mut s, "ROLLBACK");
        }
    }
}

#[test]
fn it_ends_at_the_limit_and_not_before() {
    let st = table(3_000);
    let mut s = sess(&st);
    let limit = SHORT_READ_STEPS.load(std::sync::atomic::Ordering::Relaxed);
    let ids = |n: usize| (1..=n).map(|i| i.to_string()).collect::<Vec<_>>().join(";");
    let mut has_left = Vec::new();
    for n in (limit / 6..limit * 2).step_by(limit / 12) {
        for sql in [
            format!("SELECT id FROM t WHERE id <= {n}"),
            format!("SELECT id FROM t WHERE id <= {n} ORDER BY id"),
            format!("SELECT id FROM t ORDER BY id LIMIT {n}"),
        ] {
            let (rows, how) = start(&mut s, &sql, &[]);
            assert_eq!(rows, ids(n), "{sql}");
            has_left.push((n, how));
        }
    }
    // Not all plans take the same number of steps for a row.
    assert!(
        has_left
            .iter()
            .all(|&(n, how)| n > limit / 4 || how == Here),
        "{has_left:?}"
    );
    assert!(
        has_left
            .iter()
            .all(|&(n, how)| n <= limit + 1 || how == Twice),
        "{has_left:?}"
    );
}

#[test]
fn a_few_large_values_are_too_long() {
    let st = table(100);
    let mut s = sess(&st);
    run(
        &mut s,
        "UPDATE t SET big = repeat('x', 1000000) WHERE id <= 5; UPDATE t SET big = repeat('y', 9000) WHERE id = 6",
    );
    for (sql, ran) in [
        ("SELECT id, note FROM t WHERE id <= 5", Here),
        ("SELECT length(big) FROM t WHERE id = 6", Here),
        ("SELECT length(big) FROM t WHERE id = 5", Twice),
        ("SELECT id, big FROM t WHERE id <= 5", Twice),
    ] {
        q(&mut s, sql);
        let expected = q(&mut s, sql);
        assert_eq!(start(&mut s, sql, &[]), (expected, ran), "{sql}");
    }
}

/// Steps that take long count as several.
#[test]
fn slow_steps_are_too_long_too() {
    let st = table(100);
    let mut s = sess(&st);
    let columns: Vec<String> = (0..640).map(|i| format!("c{i} INT")).collect();
    run(
        &mut s,
        &format!(
            "CREATE TABLE wide (id INT PRIMARY KEY, {});
             INSERT INTO wide (id) SELECT i FROM generate_series(1, 100) i;
             UPDATE t SET note = repeat('a', 800)",
            columns.join(", ")
        ),
    );
    for (sql, ran) in [
        ("SELECT id FROM t WHERE id <= 40", Here),
        ("SELECT id FROM wide WHERE id <= 100", Twice),
        ("SELECT id FROM wide WHERE id <= 5", Here),
        ("SELECT id FROM t WHERE id <= 40 AND note LIKE '%b'", Here),
        (
            "SELECT id FROM t WHERE id <= 40 AND note LIKE '%aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaab%'",
            Twice,
        ),
    ] {
        let expected = q(&mut s, sql);
        assert_eq!(start(&mut s, sql, &[]), (expected, ran), "{sql}");
    }
    // Far more than all rows of a short read together.
    let long = vec![Value::Text("x".repeat(2_000))];
    let sql = "SELECT id FROM t WHERE note LIKE $1";
    assert_eq!(start(&mut s, sql, &long), (String::new(), Elsewhere));
}

/// Everything is on a disk that nobody may read from on such a thread.
#[test]
fn pages_that_are_not_in_memory_are_not_read_here() {
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    let open = || {
        let clock = Arc::new(SystemClock);
        KvistStore::open_with_io(data.clone(), wal.clone(), clock, StoreConfig::default()).unwrap()
    };
    {
        let st = open();
        run(
            &mut sess(&st),
            "CREATE TABLE t (id INT PRIMARY KEY, note TEXT); INSERT INTO t SELECT i, 'note ' || i FROM generate_series(1, 5000) i",
        );
        st.checkpoint().unwrap();
    }
    let st = open();
    let mut s = sess(&st);
    let sql = "SELECT note FROM t WHERE id = 4000";
    let misses = st.stats().cache_misses;
    assert_eq!(start(&mut s, sql, &[]), ("note 4000".into(), Twice));
    assert!(st.stats().cache_misses > misses);
    let misses = st.stats().cache_misses;
    assert_eq!(start(&mut s, sql, &[]), ("note 4000".into(), Here));
    assert_eq!(st.stats().cache_misses, misses);
}

/// The first statement of the transaction decides what it sees, even if it runs twice.
#[test]
fn a_second_run_keeps_the_snapshot() {
    fn commit_in_between(f: &mut dyn FnMut()) {
        BETWEEN.with_borrow_mut(|s| run(s.as_mut().unwrap(), "UPDATE t SET note = 'new'"));
        leave(f);
    }
    thread_local!(static BETWEEN: std::cell::RefCell<Option<Session>> = const { std::cell::RefCell::new(None) });
    let st = table(1_000);
    BETWEEN.set(Some(sess(&st)));
    let stmt = parse_one("SELECT note FROM t ORDER BY id LIMIT 500").unwrap();
    for (level, sees_new) in [("REPEATABLE READ", false), ("READ COMMITTED", true)] {
        run(&mut sess(&st), "UPDATE t SET note = 'old'");
        let mut s = sess(&st);
        run(&mut s, &format!("BEGIN ISOLATION LEVEL {level}"));
        assert!(s.may_be_short(&stmt, &[]));
        let (res, has_left) = s.start_here(commit_in_between, |s| s.execute_stmt(&stmt, &[]));
        assert!(has_left);
        let note = if sees_new { "new" } else { "old" };
        assert_eq!(text(res), vec![note; 500].join(";"), "{level}");
        assert_eq!(q(&mut s, "SELECT DISTINCT note FROM t"), note, "{level}");
        assert_eq!(code(&mut s, "COMMIT"), "ok");
    }
    BETWEEN.set(None);
    // Nor does anybody else note what it reads.
    let mut s = sess(&st);
    run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
    assert!(!s.may_be_short(&stmt, &[]));
    run(&mut s, "ROLLBACK; SET kvist.track_reads = on");
    assert!(!s.may_be_short(&stmt, &[]));
    run(&mut s, "SET kvist.track_reads = off");
    assert!(s.may_be_short(&stmt, &[]));
    let commit = st.branch_info("main").unwrap().head;
    run(&mut s, &format!("SET kvist.as_of_commit = {}", commit.0));
    assert!(!s.may_be_short(&stmt, &[]));
}

#[test]
fn cancel_and_timeout_reach_the_second_run() {
    fn cancelled(f: &mut dyn FnMut()) {
        INTERRUPT.with_borrow(|i| assert!(i.as_ref().unwrap().cancel()));
        leave(f);
    }
    fn late(f: &mut dyn FnMut()) {
        std::thread::sleep(std::time::Duration::from_millis(60));
        leave(f);
    }
    thread_local!(static INTERRUPT: std::cell::RefCell<Option<Arc<kvist_sql::Interrupt>>> = const { std::cell::RefCell::new(None) });
    let st = table(1_000);
    let mut s = sess(&st);
    INTERRUPT.set(Some(s.interrupt()));
    let stmt = parse_one("SELECT id FROM t").unwrap();
    let (res, _) = s.start_here(cancelled, |s| s.execute_stmt(&stmt, &[]));
    assert_eq!(text(res), "57014 canceling statement due to user request");
    // It does not hit the next one, and the time counts from the first run.
    assert_eq!(start(&mut s, "SELECT 1", &[]), ("1".into(), Here));
    run(&mut s, "SET statement_timeout = 50; BEGIN");
    let (res, _) = s.start_here(late, |s| s.execute_stmt(&stmt, &[]));
    assert_eq!(
        text(res),
        "57014 canceling statement due to statement timeout"
    );
    assert_eq!(s.tx_status_byte(), b'E');
}

/// The next statement does not start on the thread by accident.
#[test]
fn a_statement_that_does_not_run_leaves_nothing_behind() {
    let st = table(1_000);
    let mut s = sess(&st);
    run(&mut s, "BEGIN");
    assert_eq!(code(&mut s, "SELECT 1 / 0"), "22012");
    let (res, how) = start(&mut s, "SELECT id FROM t", &[]);
    assert!(res.starts_with("25P02"), "{res}");
    assert_eq!(how, Here);
    run(&mut s, "ROLLBACK");
    LEFT.set(0);
    q(&mut s, "SELECT id FROM t");
    assert_eq!(LEFT.get(), 0);
}
