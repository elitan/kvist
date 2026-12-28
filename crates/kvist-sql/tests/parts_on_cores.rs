//! Several cores read the next parts of a large result, if they are free. The client gets the same rows
//! in the same order as from one, and no thread is there while it takes them.

mod common;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use kvist_sql::{PART_BYTES, RowStream, Session, SqlError, Value, parse_one};
use kvist_store::busy_cores;
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};

/// The size of a part and the count of cores belong to all tests.
fn alone(part_bytes: usize) -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    let guard = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    PART_BYTES.store(part_bytes, SeqCst);
    assert_eq!(busy_cores(), 0);
    guard
}

fn wait_for(what: &str, is_done: impl Fn() -> bool) {
    let start = Instant::now();
    while !is_done() {
        assert!(start.elapsed() < Duration::from_secs(60), "{what}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Run `f` while so many scans are under way that no core is free, on any machine.
fn without_free_cores<T>(f: impl FnOnce() -> T) -> T {
    const SCANS: usize = 400;
    let st = store();
    st.put("main", "k", "v").unwrap();
    let done = AtomicBool::new(false);
    let scan = || {
        let wait = |_: &mut (), _: &[u8], _: &[u8]| {
            wait_for("the end of the test", || done.load(SeqCst));
            Ok::<_, ()>(true)
        };
        let snapshot = st.read_branch("main").unwrap();
        snapshot.parallel_for_each_prefix(b"", || (), wait).unwrap();
    };
    thread::scope(|s| {
        for _ in 0..SCANS {
            s.spawn(scan);
        }
        wait_for("all scans", || busy_cores() == SCANS);
        let res = catch_unwind(AssertUnwindSafe(f));
        done.store(true, SeqCst);
        res.unwrap()
    })
}

/// The most cores that were at work at a time while `f` ran.
fn cores_of<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let (is_done, most) = (AtomicBool::new(false), AtomicUsize::new(0));
    thread::scope(|s| {
        s.spawn(|| {
            while !is_done.load(SeqCst) {
                most.fetch_max(busy_cores(), SeqCst);
                std::hint::spin_loop();
            }
        });
        let res = catch_unwind(AssertUnwindSafe(f));
        is_done.store(true, SeqCst);
        (res.unwrap(), most.load(SeqCst))
    })
}

type Row = Vec<Value>;

/// The rows of each part, and the error that ended them.
fn parts(s: &mut Session, sql: &str) -> (Vec<Vec<Row>>, Option<SqlError>) {
    let stmt = parse_one(sql).unwrap();
    assert!(s.can_stream(&stmt), "{sql}");
    let (first, rest) = match s.execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(())) {
        Ok(res) => res,
        Err(e) => return (Vec::new(), Some(e)),
    };
    let mut parts = vec![first.rows];
    let Some((mut stream, _running)) = rest else {
        return (parts, None);
    };
    while !stream.is_done() {
        let busy = busy_cores();
        match next(s, &mut stream) {
            Ok(rows) => parts.push(rows),
            Err(e) => return (parts, Some(e)),
        }
        assert_eq!(busy_cores(), busy, "a thread is left");
    }
    (parts, None)
}

fn next(s: &Session, stream: &mut RowStream) -> Result<Vec<Row>, SqlError> {
    s.next_rows(stream)
}

fn show(rows: &[Vec<Row>]) -> Vec<String> {
    rows.iter().flatten().map(|r| format!("{r:?}")).collect()
}

const ROWS: usize = 12_000;

/// `at` finds rows in one place only, `k` everywhere.
fn table(s: &mut Session) {
    run(
        s,
        &format!(
            "CREATE TABLE t (id INT PRIMARY KEY, k INT, at INT, name TEXT, j JSONB, big TEXT);
             INSERT INTO t SELECT i, i * 7919 % 100, i / 1000, 'name ' || i, '{{\"a\": 1}}',
                 repeat('x', CASE WHEN i % 1500 = 700 THEN 9000 WHEN i % 11 = 0 THEN 700 ELSE i % 60 END)
               FROM generate_series(1, {ROWS}) i"
        ),
    );
}

#[test]
fn several_cores_find_the_same_rows_as_one() {
    let _alone = alone(4096);
    let mut s = sess(&store());
    table(&mut s);
    let mut rng = StdRng::seed_from_u64(11);
    let outputs = [
        "*",
        "id",
        "big, id, big AS b",
        "lower(name), j->>'a', id + k",
    ];
    let conditions = [
        "true",
        "k < 10",
        "k < 50",
        "k <> 7",
        "at = 11",
        "at = 0",
        "at IN (3, 9)",
        "at < 6 OR k = 1",
        "length(big) > 600",
        "big <> '' AND name LIKE '%7%'",
        "id > 5000",
        "id < 9000 AND k > 20",
    ];
    let mut most_cores = 0;
    for _ in 0..60 {
        let output = outputs.choose(&mut rng).unwrap();
        let condition = conditions.choose(&mut rng).unwrap();
        let offset = rng.random_range(0..3) * 40;
        let sql = format!("SELECT {output} FROM t WHERE {condition} OFFSET {offset}");
        PART_BYTES.store(usize::MAX, SeqCst);
        let want = show(&parts(&mut s, &sql).0);
        let part_bytes = rng.random_range(1_000..60_000);
        PART_BYTES.store(part_bytes, SeqCst);
        let ((got, failed), cores) = cores_of(|| parts(&mut s, &sql));
        assert!(failed.is_none(), "{sql}: {failed:?}");
        assert!(show(&got) == want, "{sql} in parts of {part_bytes}");
        most_cores = most_cores.max(cores);
    }
    assert!(most_cores > 1, "{most_cores}");

    PART_BYTES.store(8192, SeqCst);
    let sql = "SELECT * FROM t WHERE k < 50";
    let want = show(&parts(&mut s, sql).0);
    assert!(show(&without_free_cores(|| parts(&mut s, sql)).0) == want);
    assert_eq!(busy_cores(), 0);
}

/// The first parts are small, and the later ones no larger than they may be.
#[test]
fn a_round_has_a_limit() {
    let _alone = alone(16 * 1024);
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, body TEXT);
         INSERT INTO t SELECT i, repeat('x', 200) FROM generate_series(1, 20000) i",
    );
    let (found, failed) = parts(&mut s, "SELECT * FROM t WHERE id > 0");
    assert!(failed.is_none());
    let sizes: Vec<usize> = found.iter().map(Vec::len).collect();
    assert_eq!(sizes.iter().sum::<usize>(), 20_000);
    // About 80 rows make up a part. A piece is half of one, and each of the 4 or 8 threads may have one more.
    assert!(sizes[0] <= 85, "{sizes:?}");
    assert!((100..=400).contains(&sizes[1]), "{sizes:?}");
    assert!(sizes.iter().all(|n| *n <= 800), "{sizes:?}");
    assert!(sizes[3] > 250, "{sizes:?}");
}

/// Values with their own pages are not in the size of a piece.
#[test]
fn large_values_are_read_one_by_one() {
    let _alone = alone(16 * 1024);
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, body TEXT);
         INSERT INTO t SELECT i, repeat('x', 100) FROM generate_series(1, 3000) i;
         INSERT INTO t SELECT i, repeat('y', 100000) FROM generate_series(3001, 3100) i;
         INSERT INTO t SELECT i, repeat('z', 100) FROM generate_series(3101, 6000) i",
    );
    let (found, failed) = parts(&mut s, "SELECT id, body FROM t WHERE id > 0");
    assert!(failed.is_none());
    let ids = found.iter().flatten().map(|r| r[0].to_string());
    assert!(ids.eq((1..=6000).map(|i| i.to_string())));
    let is_large = |r: &&Row| matches!(&r[1], Value::Text(t) if t.len() > 1000);
    for part in &found {
        assert!(part.iter().filter(is_large).count() <= 1);
    }
    // Before and after them, several parts come at a time.
    let most = |rows: &[Vec<Row>]| rows.iter().map(Vec::len).max();
    let half = found.len() / 2;
    assert!(most(&found[..half]) > Some(200) && most(&found[half..]) > Some(200));
}

/// An error does not take the place of the rows before it, and only shows if the client goes on.
#[test]
fn an_error_waits_for_its_turn() {
    let _alone = alone(16 * 1024);
    let mut s = sess(&store());
    table(&mut s);
    for (sql, rows) in [
        ("SELECT id FROM t WHERE 10 / (id - 9000) < 5", 8_999),
        ("SELECT id, 10 / (id - 9000) FROM t", 8_999),
        // The later error comes from a thread that is faster.
        (
            "SELECT id FROM t WHERE 1 / (id - 9000) + 1 / (id - 9100) < 9",
            8_999,
        ),
    ] {
        for _ in 0..5 {
            let (found, failed) = parts(&mut s, sql);
            assert_eq!(failed.expect(sql).sqlstate(), "22012", "{sql}");
            let ids = found.iter().flatten().map(|r| r[0].to_string());
            assert!(ids.eq((1..=rows).map(|i| i.to_string())), "{sql}");
        }
        // Also with one thread.
        let (found, failed) = without_free_cores(|| parts(&mut s, sql));
        assert_eq!(failed.expect(sql).sqlstate(), "22012", "{sql}");
        assert_eq!(found.iter().map(Vec::len).sum::<usize>(), rows);
        assert_eq!(busy_cores(), 0);
    }
}

#[test]
fn a_cancel_stops_all_threads() {
    let _alone = alone(4096);
    let mut s = sess(&store());
    table(&mut s);
    // Takes many seconds. The first part does not.
    let sql = "SELECT id FROM t WHERE at < 1 OR length(repeat(name, 100000)) = id";
    let interrupt = s.interrupt();
    let res = thread::scope(|scope| {
        let query = scope.spawn(|| parts(&mut s, sql).1);
        wait_for("several threads", || busy_cores() > 1);
        wait_for("the cancel", || interrupt.cancel());
        query.join().unwrap()
    });
    assert_eq!(res.unwrap().sqlstate(), "57014");
    assert_eq!(busy_cores(), 0);
    assert_eq!(q(&mut s, "SELECT count(*) FROM t"), ROWS.to_string());
}

/// What needs the session, or all rows before, stays on one thread.
#[test]
fn some_queries_stay_on_one_core() {
    let _alone = alone(4096);
    let mut s = sess(&store());
    table(&mut s);
    for sql in [
        "SELECT * FROM t WHERE k < 90 LIMIT 9000",
        "SELECT * FROM t WHERE pg_size_pretty(k::bigint) <> '7 bytes'",
        "SELECT * FROM t WHERE k < 90 ORDER BY id DESC",
    ] {
        // Finding out how to read the table may take several.
        let stmt = parse_one(sql).unwrap();
        let first = s.execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()));
        let (mut stream, _running) = first.unwrap().1.expect(sql);
        let (rounds, cores) = cores_of(|| {
            let mut rounds = 0;
            while !stream.is_done() {
                s.next_rows(&mut stream).unwrap();
                rounds += 1;
            }
            rounds
        });
        assert!(
            rounds > 20 && cores <= 1,
            "{sql}: {rounds} rounds, {cores} cores"
        );
    }
}

/// A client that takes few rows at a time does not make threads read ahead of it. If there are several,
/// they leave half of the cores for short statements.
#[test]
#[allow(clippy::disallowed_methods)]
fn few_rows_at_a_time_are_read_by_one_core() {
    let half = thread::available_parallelism().unwrap().get() / 2;
    let _alone = alone(8192);
    let mut s = sess(&store());
    table(&mut s);
    let sql = "SELECT id FROM t WHERE k < 90";
    let stmt = parse_one(sql).unwrap();
    for (rows, wants_threads) in [(5, false), (2_000, true)] {
        let first = s.execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()));
        let (mut stream, _running) = first.unwrap().1.unwrap();
        let ((), cores) = cores_of(|| {
            while !stream.is_done() {
                stream.needs_only(rows);
                s.next_rows(&mut stream).unwrap();
            }
        });
        assert_eq!(cores > 1, wants_threads, "{rows} rows: {cores} cores");
        assert!(cores <= half.max(2), "{cores} cores");
    }
}
