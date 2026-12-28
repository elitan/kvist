//! Large joins are read in parts, one table of them. The rows must be those that reading all at once
//! gives.

mod common;

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Mutex, MutexGuard, PoisonError};

use common::{run, sess, store};
use kvist_sql::{JOIN_MEMORY, PART_BYTES, RowStream, Session, Value, parse_one};
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};

/// The size of a part and the memory belong to all tests, so they run one by one.
fn alone(part_bytes: usize) -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    let guard = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    PART_BYTES.store(part_bytes, Relaxed);
    JOIN_MEMORY.per_query.store(64 << 20, Relaxed);
    JOIN_MEMORY.per_server.store(256 << 20, Relaxed);
    assert_eq!(JOIN_MEMORY.used.load(Relaxed), 0);
    guard
}

type Rows = Vec<Vec<Value>>;
type Result = std::result::Result<(String, Rows), String>;

fn at_once(s: &mut Session, sql: &str) -> Result {
    let res = s.execute_typed(&parse_one(sql).unwrap(), &[], Vec::new());
    res.map(|r| (format!("{:?}", r.columns), r.rows))
        .map_err(|e| e.sqlstate().to_string())
}

fn begin(
    s: &mut Session,
    sql: &str,
) -> std::result::Result<(String, Rows, Option<Stream>), String> {
    let stmt = parse_one(sql).unwrap();
    if !s.can_stream(&stmt) {
        return at_once(s, sql).map(|(columns, rows)| (columns, rows, None));
    }
    let res = s.execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()));
    let (first, rest) = res.map_err(|e| e.sqlstate().to_string())?;
    let rest = rest.map(|(rows, running)| {
        drop(running);
        Stream(rows)
    });
    Ok((format!("{:?}", first.columns), first.rows, rest))
}

struct Stream(RowStream);

impl Stream {
    fn rest(mut self, s: &Session) -> std::result::Result<Rows, String> {
        let mut rows = Vec::new();
        while !self.0.is_done() {
            let part = s.next_rows(&mut self.0);
            rows.extend(part.map_err(|e| e.sqlstate().to_string())?);
        }
        Ok(rows)
    }
}

/// The result, and whether it took more than one part.
fn in_parts(s: &mut Session, sql: &str) -> (Result, bool) {
    let (columns, mut rows, rest) = match begin(s, sql) {
        Ok(first) => first,
        Err(e) => return (Err(e), false),
    };
    let Some(rest) = rest else {
        return (Ok((columns, rows)), false);
    };
    let more = rest.rest(s);
    let all = more.map(|more| {
        rows.extend(more);
        (columns, rows)
    });
    (all, true)
}

fn sorted(rows: &Rows) -> Vec<String> {
    let mut rows: Vec<String> = rows.iter().map(|r| format!("{r:?}")).collect();
    rows.sort();
    rows
}

const TABLES: &str = "
    CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
    CREATE TABLE big (id INT PRIMARY KEY, small_id INT, tag TEXT, u UUID, n INT, at TIMESTAMPTZ, v TEXT);
    CREATE INDEX big_at ON big (at);
    CREATE INDEX big_n ON big (n);
    CREATE TABLE small (id BIGINT PRIMARY KEY, tag TEXT, u UUID, k INT, name TEXT, m mood, j JSONB);
    CREATE TABLE tags (tag TEXT, part INT, w INT, PRIMARY KEY (tag, part));
    CREATE TABLE none (id INT PRIMARY KEY, name TEXT)";

/// Some values are NULL, some have no match, and some have several.
fn fill(s: &mut Session, rng: &mut StdRng) {
    let mut or_null = |v: String| match rng.random_bool(0.1) {
        true => "NULL".to_string(),
        false => v,
    };
    let uuid = |i: usize| format!("'00000000-0000-0000-0000-0000000000{i:02}'");
    let row = |values: Vec<String>| format!("({})", values.join(", "));
    let mut insert = |table: &str, rows: Vec<String>| {
        run(
            s,
            &format!("INSERT INTO {table} VALUES {}", rows.join(", ")),
        );
    };
    let big = (0..400).map(|i| {
        row(vec![
            i.to_string(),
            or_null((i * 7 % 50).to_string()),
            or_null(format!("'t{}'", i % 13)),
            or_null(uuid(i % 60)),
            or_null((i % 10).to_string()),
            or_null(format!(
                "'2026-01-01'::timestamptz + interval '{} minutes'",
                i / 3 * 5 % 700
            )),
            or_null(format!(
                "'{}'",
                "x".repeat(if i % 40 == 7 { 5_000 } else { i % 3 * 20 })
            )),
        ])
    });
    let big = big.collect();
    let small = (0..40).map(|i| {
        row(vec![
            i.to_string(),
            or_null(format!("'t{}'", i % 17)),
            or_null(uuid(i)),
            or_null((i % 4).to_string()),
            or_null(format!("'name {i}'")),
            format!("'{}'", ["sad", "ok", "happy"][i % 3]),
            or_null(format!("'{{\"a\": {i}}}'")),
        ])
    });
    let small = small.collect();
    let tags = (0..30).map(|i| {
        row(vec![
            format!("'t{}'", i % 10),
            (i / 10).to_string(),
            or_null((i % 5).to_string()),
        ])
    });
    let tags = tags.collect();
    insert("big", big);
    insert("small", small);
    insert("tags", tags);
}

#[test]
fn the_rows_are_the_same_as_at_once() {
    let _alone = alone(1);
    let mut rng = StdRng::seed_from_u64(11);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, TABLES);
    fill(&mut s, &mut rng);
    let joins = [
        "big b JOIN small s ON s.id = b.small_id",
        "small s JOIN big b ON s.id = b.small_id",
        "big b LEFT JOIN small s ON s.id = b.small_id",
        "big b LEFT JOIN small s ON s.id = b.small_id AND s.k > 1",
        "big b LEFT JOIN small s ON length(s.name) > 6 AND s.id = b.small_id AND s.k < 3",
        "big b LEFT JOIN small s ON s.tag = b.tag AND s.k = b.n",
        "big b, small s",
        "big b JOIN small s ON s.u = b.u",
        "small s JOIN big b ON s.u = b.u",
        "big b JOIN small s ON s.tag = b.tag AND s.k < b.n",
        "big b JOIN tags t ON t.tag = b.tag",
        "big b LEFT JOIN tags t ON t.tag = b.tag AND t.part = b.n",
        "big b JOIN small s ON s.id = b.small_id JOIN tags t ON t.tag = s.tag",
        "tags t JOIN small s ON t.w = s.k JOIN big b ON s.id = b.small_id",
        "tags t, small s, big b",
        "big b LEFT JOIN small s ON s.id = b.small_id LEFT JOIN tags t ON t.tag = s.tag AND 10 / t.w > 2",
        "big b LEFT JOIN small s ON s.id = b.small_id JOIN tags t ON t.tag = b.tag",
        "big b LEFT JOIN none s ON s.id = b.small_id",
        "big b JOIN none s ON s.id = b.small_id",
        "big b JOIN small s ON s.id = b.small_id LEFT JOIN tags t ON t.w = s.k AND b.n > t.part",
        "big b JOIN big s ON s.id = b.small_id",
        "big b JOIN small s USING (tag)",
        // `name` is not ambiguous, as `none` comes later. The other two name a later table.
        "big b JOIN small s ON s.id = b.small_id AND name > 'name 2' LEFT JOIN none x ON x.id = s.k",
        "big b JOIN small s ON s.k = t.w JOIN tags t ON t.tag = b.tag",
        "big b LEFT JOIN small s ON s.id = b.small_id AND w = 1 JOIN tags t ON t.tag = b.tag",
        "big b RIGHT JOIN small s ON s.id = b.small_id",
        // Names without a table after a comma
        "tags t, big b JOIN small s ON s.id = small_id AND n = 3",
        "tags t, big b LEFT JOIN small s ON s.id = small_id AND w = 1",
    ];
    let conditions = [
        "true",
        "b.small_id = s.id",
        "s.id = b.small_id AND t.tag = b.tag",
        "b.n > 3",
        "b.n = 4",
        "b.id >= 30 AND b.id < 350",
        "s.name IS NOT NULL",
        "s.name IS NULL",
        "s.k = 2",
        "s.m > 'sad'",
        "s.k + b.n > 4",
        "b.at > '2026-01-01 02:00:00+00'",
        "b.v LIKE 'x%'",
        "10 / (b.n - 9) < 0",
        "10 / (s.k - 3) < 0",
        "10 / (s.k - b.n) < 3",
        "t.w > 1 OR b.n < 5",
        "small_id > 10",
        "tag = 't1'",
        "false",
    ];
    let outputs = [
        "*",
        "b.id, s.name",
        "s.*, b.id",
        "b.v, b.v AS again, s.name",
        "b.id + s.k, s.name || b.tag, b.v",
        "s.j->>'a', b.at, s.m",
        "b.id, t.w, s.id",
        "b.tag, t.part",
        "count(*)",
        "b.id, upper(s.name), CASE WHEN s.k > 1 THEN b.n END",
        "at, small_id",
        "b.id, id",
    ];
    let orders = [
        "",
        "ORDER BY b.id",
        "ORDER BY b.id DESC",
        "ORDER BY b.at",
        "ORDER BY b.at DESC, b.id DESC",
        "ORDER BY s.id, b.id",
        "ORDER BY 1",
        "ORDER BY b.id, s.name",
    ];
    let limits = [
        "",
        "",
        "LIMIT 1500",
        "OFFSET 20",
        "LIMIT 1000 OFFSET 3",
        "LIMIT 5",
    ];
    let (mut parted, mut worked) = (0, 0);
    for round in 0..1_500 {
        if round % 300 == 0 {
            let setup = [
                "SET TimeZone = 'UTC'",
                "BEGIN; UPDATE small SET name = 'mine' WHERE id < 9; DELETE FROM small WHERE id = 11;
                 INSERT INTO small (id, tag, name) VALUES (45, 't2', 'new')",
                "ROLLBACK; BEGIN; UPDATE big SET n = 3 WHERE id = 5",
                "ROLLBACK; BEGIN ISOLATION LEVEL SERIALIZABLE",
                "ROLLBACK; BEGIN ISOLATION LEVEL REPEATABLE READ; ALTER TABLE big ADD COLUMN x INT DEFAULT 5",
            ][round / 300];
            run(&mut s, setup);
        }
        let mut pick = |list: &[&'static str]| *list.choose(&mut rng).unwrap();
        let (join, order, limit) = (pick(&joins), pick(&orders), pick(&limits));
        let (output, a, b) = (pick(&outputs), pick(&conditions), pick(&conditions));
        // All pairs of all rows would take minutes.
        let a = match join {
            "big b, small s" => "b.small_id = s.id",
            "tags t, small s, big b" => "s.id = b.small_id AND t.tag = b.tag",
            _ => a,
        };
        // Most of them would only fail as there is no `t`.
        let needs_tags = [output, a, b]
            .iter()
            .any(|e| e.contains("t.") || *e == "tag = 't1'");
        if needs_tags && !join.contains("tags t") && round % 10 > 0 {
            continue;
        }
        let sql = format!("SELECT {output} FROM {join} WHERE {a} AND {b} {order} {limit}");
        let in_tx = s.tx_status_byte() == b'T';
        if in_tx {
            run(&mut s, "SAVEPOINT a");
        }
        let want = at_once(&mut s, &sql);
        if in_tx {
            run(&mut s, "ROLLBACK TO a");
        }
        PART_BYTES.store(
            *[1, 1_000, 5_000, 20_000].choose(&mut rng).unwrap(),
            Relaxed,
        );
        let (got, is_parted) = in_parts(&mut s, &sql);
        if in_tx {
            run(&mut s, "ROLLBACK TO a");
        }
        assert_eq!(JOIN_MEMORY.used.load(Relaxed), 0, "{sql}");
        parted += usize::from(is_parted);
        match (&want, &got) {
            // A row without a match does not have to fail, and the other way too.
            (Err(e), _) | (_, Err(e)) if e == "22012" && sql.contains("10 / ") => {}
            (Err(want), Err(got)) => assert_eq!(want, got, "{sql}"),
            (Ok(want), Ok(got)) => {
                worked += 1;
                assert_eq!(want.0, got.0, "{sql}");
                if order.contains("b.id") && !order.contains("s.") && limit.is_empty() {
                    // Rows of `big` in order, and its matches in that of the other tables.
                    let first = |rows: &Rows| {
                        rows.iter()
                            .map(|r| format!("{:?}", r[0]))
                            .collect::<Vec<_>>()
                    };
                    if sql.starts_with("SELECT b.id") {
                        assert_eq!(first(&want.1), first(&got.1), "{sql}");
                    }
                }
                // Pages may not depend on how each of them is made.
                if !order.is_empty() && limit.contains("LIMIT") {
                    assert_eq!(want.1, got.1, "{sql}");
                }
                match limit.is_empty() || want.1.len() < 900 && !limit.contains("OFFSET") {
                    true => assert_eq!(sorted(&want.1), sorted(&got.1), "{sql}"),
                    // Which rows are left out depends on their order.
                    false => assert_eq!(want.1.len(), got.1.len(), "{sql}"),
                }
            }
            _ => panic!("{sql}: {want:?} {got:?}"),
        }
    }
    assert!(parted > 40 && worked > 300, "{parted} {worked}");
}

/// 20,000 rows, and tables that match some or all of them.
const LARGE: &str = "
    CREATE TABLE events (id INT PRIMARY KEY, user_id INT, code TEXT, n INT, note TEXT);
    CREATE INDEX events_user ON events (user_id);
    CREATE INDEX events_n ON events (n);
    CREATE TABLE users (id INT PRIMARY KEY, code TEXT, name TEXT);
    CREATE TABLE visits (id INT PRIMARY KEY, user_id INT);
    INSERT INTO events SELECT i, i % 1000, 'c' || i % 1000, i, repeat('x', 50)
        FROM generate_series(0, 19999) i;
    INSERT INTO users SELECT i, 'c' || i, 'user ' || i FROM generate_series(0, 999) i;
    INSERT INTO visits SELECT i, i % 1000 FROM generate_series(0, 14999) i";

const PART: usize = 256 * 1024;

#[test]
fn which_joins_run_in_parts() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    run(
        &mut s,
        "CREATE TABLE nums (num INT PRIMARY KEY); INSERT INTO nums SELECT generate_series(0, 999);
         CREATE SCHEMA old; CREATE TABLE old.users (id INT PRIMARY KEY);
         INSERT INTO old.users SELECT generate_series(0, 999)",
    );
    let on = "events e JOIN users u ON u.id = e.user_id";
    for (rest, want) in [
        (on, true),
        ("users u JOIN events e ON u.id = e.user_id", true),
        ("events e, users u WHERE u.id = e.user_id", true),
        ("events e LEFT JOIN users u ON u.id = e.user_id", true),
        (
            "nums, events e JOIN users u ON u.id = user_id WHERE num = user_id",
            true,
        ),
        // Two tables of the same name
        (
            "events e JOIN users ON public.users.id = e.user_id
                 JOIN old.users ON old.users.id = public.users.id",
            true,
        ),
        ("events e JOIN users u ON u.code = e.code", true),
        (
            "events e JOIN users u ON u.id = e.user_id ORDER BY e.id DESC",
            true,
        ),
        (
            "events e JOIN users u ON u.id = e.user_id ORDER BY e.n",
            true,
        ),
        (
            "events e JOIN users u ON u.id = e.user_id WHERE e.n > 9000 ORDER BY e.n",
            true,
        ),
        (
            "events e JOIN users u ON u.id = e.user_id AND u.id <> e.n LIMIT 15000",
            true,
        ),
        // This would change the order of the rows.
        ("users u JOIN events e ON u.code = e.code", false),
        ("users u LEFT JOIN events e ON u.id = e.user_id", false),
        (
            "events e JOIN users u ON u.id = e.user_id ORDER BY u.name",
            false,
        ),
        (
            "events e JOIN users u ON u.id = e.user_id ORDER BY e.id, u.name",
            false,
        ),
        // Few rows
        ("events e JOIN users u ON u.id = e.user_id LIMIT 10", false),
        (
            "events e JOIN users u ON u.id = e.user_id WHERE e.id = 7",
            false,
        ),
        (
            "events e JOIN users u ON u.id = e.user_id WHERE u.id = 7",
            false,
        ),
        (
            "events e JOIN users u ON u.id = e.user_id WHERE u.name = 'user 7'",
            false,
        ),
        (
            "events e JOIN users u ON u.id = e.user_id WHERE e.note = 'y'",
            false,
        ),
        (
            "events e LEFT JOIN users u ON u.id = e.user_id WHERE u.id IS NULL",
            false,
        ),
        (
            "visits v JOIN users u ON u.id = v.user_id WHERE v.id < 100",
            false,
        ),
        // Not one large table.
        (
            "events e JOIN visits v ON v.user_id = e.user_id AND v.id = e.id",
            false,
        ),
        (
            "events e JOIN users u ON u.id > e.user_id AND e.id < 3",
            false,
        ),
        (
            "events e JOIN (SELECT * FROM users) u ON u.id = e.user_id",
            false,
        ),
        (
            "events e JOIN users u ON u.id = e.user_id AND e.id IN (SELECT 1)",
            false,
        ),
    ] {
        let sql = format!("SELECT e.id FROM {rest}")
            .replace("SELECT e.id FROM visits", "SELECT v.id FROM visits");
        assert_eq!(in_parts(&mut s, &sql).1, want, "{sql}");
    }
    for (setup, want) in [
        ("BEGIN", true),
        ("DELETE FROM users WHERE id = 5", true),
        ("DELETE FROM events WHERE id = 5", false),
        ("ROLLBACK; BEGIN ISOLATION LEVEL SERIALIZABLE", false),
        ("ROLLBACK; SET kvist.track_reads = on", false),
    ] {
        run(&mut s, setup);
        let sql = format!("SELECT e.id FROM {on}");
        assert_eq!(in_parts(&mut s, &sql).1, want, "{setup}");
    }
}

/// Whether many rows are left is known from the first 2,000 of each table and from the first part. The
/// rows are the same if these tell something wrong.
#[test]
fn few_rows_of_a_large_join_are_read_as_usual() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE b (id INT PRIMARY KEY, k INT, pad TEXT);
         INSERT INTO b SELECT i, i, repeat('x', 50) FROM generate_series(0, 19999) i;
         CREATE TABLE f (k INT PRIMARY KEY, v INT);
         INSERT INTO f SELECT i, i FROM generate_series(0, 4999) i;
         CREATE TABLE l (k INT PRIMARY KEY, v INT);
         INSERT INTO l SELECT i, i FROM generate_series(15000, 19999) i",
    );
    for (rest, want, rows) in [
        ("LEFT JOIN f ON f.k = b.k WHERE b.k % 10 = 0", true, 2_000),
        ("LEFT JOIN f ON f.k = b.k WHERE b.k % 11 = 0", false, 1_819),
        ("JOIN f ON f.k = b.k AND f.v % 10 = 0", true, 500),
        ("JOIN f ON f.k = b.k AND f.v % 11 = 0", false, 455),
        // All of them at the start or at the end.
        ("LEFT JOIN f ON f.k = b.k WHERE b.k < 2000", true, 2_000),
        ("LEFT JOIN f ON f.k = b.k WHERE b.k >= 15000", false, 5_000),
        ("JOIN f ON f.k = b.k", true, 5_000),
        ("JOIN l ON l.k = b.k", false, 5_000),
    ] {
        let sql = format!("SELECT b.id, b.pad FROM b {rest}");
        let (got, is_parted) = in_parts(&mut s, &sql);
        let got = got.unwrap().1;
        assert_eq!((is_parted, got.len()), (want, rows), "{sql}");
        assert_eq!(sorted(&got), sorted(&at_once(&mut s, &sql).unwrap().1));
    }
}

/// The usual way has better keys for these, or only looks up the rows for the first ones.
#[test]
fn joins_that_are_faster_as_usual() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    run(
        &mut s,
        "CREATE TABLE sales (id INT PRIMARY KEY, currency TEXT, at TIMESTAMP, part INT, code TEXT);
         INSERT INTO sales SELECT i, 'c' || i % 4, '2026-01-01'::timestamp + i % 100 * interval '1 day', i % 100, 'X' || i % 100
             FROM generate_series(0, 19999) i;
         CREATE TABLE rates (currency TEXT, day DATE, part INT, code TEXT, PRIMARY KEY (currency, day));
         INSERT INTO rates SELECT 'c' || i % 4, '2026-01-01'::date + i / 4, i / 4, 'x' || i / 4
             FROM generate_series(0, 399) i;
         CREATE TABLE many (id INT PRIMARY KEY, name TEXT);
         INSERT INTO many SELECT i, 'many ' || i FROM generate_series(0, 4999) i",
    );
    let on = "sales s JOIN rates r ON r.currency = s.currency";
    let many = "events e JOIN many m ON m.id = e.user_id WHERE e.id > 100 ORDER BY e.id";
    for (sql, want, rows) in [
        (format!("SELECT s.id FROM {on} AND r.part = s.part"), true, 20_000),
        (format!("SELECT s.id FROM {on} AND r.day = s.at"), false, 20_000),
        (format!("SELECT s.id FROM {on} WHERE s.at = r.day"), false, 20_000),
        (format!("SELECT s.id FROM {on} AND r.code = lower(s.code)"), false, 20_000),
        (format!("SELECT s.id FROM {on} AND r.part + 1 = s.part + 1"), false, 20_000),
        (
            "SELECT s.id FROM sales s LEFT JOIN rates r ON r.currency = s.currency AND r.day = s.at".into(),
            false,
            20_000,
        ),
        // Fewer rows are wanted than `many` has.
        (format!("SELECT e.id, m.name FROM {many}"), true, 19_899),
        (format!("SELECT e.id, m.name FROM {many} LIMIT 1000"), false, 1_000),
        (format!("SELECT e.id, m.name FROM {many} LIMIT 1000 OFFSET 1000"), false, 1_000),
        (format!("SELECT e.id, m.name FROM {many} LIMIT 12000"), true, 12_000),
    ] {
        let (got, is_parted) = in_parts(&mut s, &sql);
        let got = got.unwrap().1;
        assert_eq!((is_parted, got.len()), (want, rows), "{sql}");
        assert_eq!(sorted(&got), sorted(&at_once(&mut s, &sql).unwrap().1), "{sql}");
    }
}

/// Some pages are made in parts and some are not. Rows that tie must not be in two of them.
#[test]
fn pages_have_all_rows_once() {
    let _alone = alone(1_000);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE people (id INT PRIMARY KEY, code TEXT);
         INSERT INTO people SELECT i, 'c' || i FROM generate_series(0, 199) i;
         CREATE TABLE posts (id INT PRIMARY KEY, person INT, code TEXT, day INT, note TEXT);
         INSERT INTO posts SELECT i, 199 - i % 200, 'c' || (199 - i % 200), i / 900, 'some text'
             FROM generate_series(0, 4999) i;
         CREATE INDEX posts_day ON posts (day)",
    );
    for (from, order, want) in [
        ("posts e JOIN people p ON p.id = e.person", "e.day", true),
        ("posts e JOIN people p ON p.code = e.code", "e.day", true),
        ("people p JOIN posts e ON p.id = e.person", "e.day", false),
        ("people p JOIN posts e ON p.code = e.code", "e.day", false),
        ("people p JOIN posts e ON p.id = e.person", "e.id", true),
    ] {
        let mut ids = Vec::new();
        let mut parted = 0;
        for offset in (0..5_000).step_by(500) {
            let sql = format!("SELECT e.id FROM {from} ORDER BY {order} LIMIT 500 OFFSET {offset}");
            let (rows, is_parted) = in_parts(&mut s, &sql);
            ids.extend(rows.unwrap().1);
            parted += usize::from(is_parted);
        }
        assert_eq!(parted > 0, want, "{from}");
        let mut ids = sorted(&ids);
        ids.dedup();
        assert_eq!(ids.len(), 5_000, "{from}");
        // Without pages, any order of those that tie is fine.
        let all = format!("SELECT e.id FROM {from} ORDER BY {order}");
        assert!(in_parts(&mut s, &all).1, "{all}");
    }
}

/// The estimate is the size of one page in the middle times the number of pages, and it takes each
/// deleted row for one more. It only decides how the rows are found.
#[test]
fn a_wrong_estimate_does_not_change_the_rows() {
    let _alone = alone(1_000);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE people (id INT PRIMARY KEY, name TEXT);
         INSERT INTO people SELECT i,
           CASE WHEN i BETWEEN 2350 AND 2649 THEN repeat('x', 800) ELSE 'name ' || i END
           FROM generate_series(0, 4999) i;
         CREATE TABLE posts (id INT PRIMARY KEY, person INT);
         INSERT INTO posts SELECT i, i % 5000 FROM generate_series(0, 19999) i",
    );
    let sql = "SELECT e.id, p.name FROM posts e JOIN people p ON p.id = e.person ORDER BY e.id LIMIT 1000";
    for (setup, offset, want) in [
        // Looks like about 1,000 people or fewer, as the pages in the middle have 4 of them, but there
        // are 5,000. With their real number, a page of 2,500 rows would not be read in parts.
        ("BEGIN", 1500, true),
        // Looks like more than 5,000, but there are 100.
        ("DELETE FROM people WHERE id >= 100", 0, false),
    ] {
        run(&mut s, setup);
        for offset in [offset, offset + 100] {
            let sql = format!("{sql} OFFSET {offset}");
            let (rows, is_parted) = in_parts(&mut s, &sql);
            let rows = rows.unwrap().1;
            assert_eq!((is_parted, rows.is_empty()), (want, false), "{setup}");
            assert_eq!(rows, at_once(&mut s, &sql).unwrap().1, "{setup}");
        }
    }
}

/// The row that needs it comes late.
#[test]
fn unknown_names_and_wrong_types_fail_before_the_first_row() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    let on = "events e JOIN users u ON u.id = e.user_id";
    for sql in [
        format!("SELECT e.id FROM {on} WHERE e.id < 19000 OR v.id = 1"),
        format!("SELECT e.id FROM {on} AND (e.id < 19000 OR u.nothing = 1)"),
        format!("SELECT CASE WHEN e.id >= 19000 THEN v.id END FROM {on}"),
        format!("SELECT n FROM {on} ORDER BY v.n"),
        format!("SELECT e.id FROM {on} WHERE e.id < 19000 OR nothing(e.id)"),
        format!("SELECT e.id FROM {on} WHERE e.id < 19000 OR e.note > 5"),
        format!("SELECT e.id FROM {on} AND (e.id < 19000 OR p.id = 1) JOIN users p ON p.id = u.id"),
    ] {
        let want = at_once(&mut s, &sql).unwrap_err();
        assert_eq!(begin(&mut s, &sql).err(), Some(want), "{sql}");
    }
}

/// Also in the threads that read the small table.
#[test]
fn conditions_use_the_time_zone_of_the_session() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    run(
        &mut s,
        "CREATE TABLE days (id INT PRIMARY KEY, seen TEXT);
         INSERT INTO days SELECT i, '2026-07-01 ' || CASE WHEN i < 500 THEN '01:00' ELSE '03:00' END
             FROM generate_series(0, 999) i",
    );
    let sql = "SELECT e.id FROM events e JOIN days d ON d.id = e.user_id
        WHERE d.seen::timestamptz > '2026-07-01 00:00:00+00'";
    for (zone, want) in [("UTC", 20_000), ("Europe/Paris", 10_000)] {
        run(&mut s, &format!("SET TimeZone = '{zone}'"));
        let (rows, is_parted) = in_parts(&mut s, sql);
        assert!(is_parted);
        assert_eq!(rows.unwrap().1.len(), want, "{zone}");
    }
}

/// Like any other query.
#[test]
fn a_transaction_is_in_use_after_a_join() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    run(&mut s, "BEGIN");
    assert!(in_parts(&mut s, USERS).1);
    let sql = "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE";
    assert_eq!(at_once(&mut s, sql).unwrap_err(), "25001");
}

const USERS: &str = "SELECT e.id, u.name FROM events e JOIN users u ON u.id = e.user_id";

#[test]
fn hash_tables_have_a_limit() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    let used = || JOIN_MEMORY.used.load(Relaxed);
    let (_, first, rest) = begin(&mut s, USERS).unwrap();
    let one = used();
    // Two values, a text and the key for each of 1,000 rows.
    assert!((60_000..400_000).contains(&one), "{one} bytes");
    // The tables of all queries count for the server. While one is made, it takes more than after that.
    JOIN_MEMORY.per_server.store(one * 6, Relaxed);
    let mut others = Vec::new();
    while let (_, _, Some(other)) = begin(&mut s, USERS).unwrap() {
        others.push(other);
        assert_eq!(used(), one * (1 + others.len()));
        assert!(others.len() < 6);
    }
    assert!(others.len() > 1);
    let (last, is_parted) = in_parts(&mut s, USERS);
    assert!(!is_parted);
    assert_eq!(last.unwrap().1.len(), 20_000);
    assert_eq!(used(), one * (1 + others.len()));
    drop(others);
    assert!(in_parts(&mut s, USERS).1);
    assert_eq!(first.len() + rest.unwrap().rest(&s).unwrap().len(), 20_000);
    assert_eq!(used(), 0);

    // The number of rows tells that it is too large, or reading them does.
    for (limit, condition, want) in [
        (one * 4, "", true),
        (one - 1, "", false),
        (one / 3, "", false),
        (one / 3, "WHERE u.name LIKE 'user%'", false),
        (one * 4, "WHERE u.name LIKE 'user%'", true),
    ] {
        JOIN_MEMORY.per_query.store(limit, Relaxed);
        let (rows, is_parted) = in_parts(&mut s, &format!("{USERS} {condition}"));
        assert_eq!(is_parted, want, "{limit} {condition}");
        assert_eq!(rows.unwrap().1.len(), 20_000);
        assert_eq!(used(), 0);
    }
}

/// The hash tables and the groups of all threads count. Over the limit, the usual way runs.
#[test]
fn groups_of_joins_have_a_limit() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    let from = "FROM events e JOIN users u ON u.id = e.user_id";
    for sql in [
        // The group follows from the user, or not.
        format!("SELECT u.id, count(*), sum(e.id), max(u.name) {from} GROUP BY 1 ORDER BY 1"),
        format!("SELECT e.id, count(*), max(u.name || e.id) {from} GROUP BY 1 ORDER BY 1"),
        format!("SELECT count(*), min(repeat(u.name, 1000)) {from}"),
    ] {
        let want = at_once(&mut s, &sql).unwrap();
        let rows = want.1.len();
        assert!([1, 1_000, 20_000].contains(&rows), "{rows}: {sql}");
        for limit in [
            0, 10_000, 50_000, 100_000, 200_000, 500_000, 2_000_000, 10_000_000,
        ] {
            JOIN_MEMORY.per_query.store(limit, Relaxed);
            assert_eq!(at_once(&mut s, &sql).unwrap(), want, "{limit}: {sql}");
            assert_eq!(JOIN_MEMORY.used.load(Relaxed), 0, "{limit}: {sql}");
        }
        JOIN_MEMORY.per_query.store(64 << 20, Relaxed);
    }
    // Memory that others hold counts as well.
    let (_, _, rest) = begin(&mut s, USERS).unwrap();
    JOIN_MEMORY
        .per_server
        .store(JOIN_MEMORY.used.load(Relaxed) + 1_000, Relaxed);
    let sql = format!("SELECT count(*) {from}");
    assert_eq!(at_once(&mut s, &sql).unwrap().1, [[Value::Int64(20_000)]]);
    drop(rest);
    assert_eq!(JOIN_MEMORY.used.load(Relaxed), 0);
}

/// One row of the large table can have more matches than fit in a part.
#[test]
fn a_part_can_end_between_the_matches_of_a_row() {
    let _alone = alone(1_000);
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE a (id INT PRIMARY KEY, k INT); INSERT INTO a SELECT i, 1 FROM generate_series(1, 2000) i;
         CREATE TABLE b (id INT PRIMARY KEY, k INT); INSERT INTO b SELECT i, 1 FROM generate_series(1, 1000) i",
    );
    let sql = "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k";
    let (_, first, rest) = begin(&mut s, sql).unwrap();
    assert!(first.len() < 50);
    let mut stream = rest.unwrap().0;
    let mut rows = first;
    while rows.len() < 5_000 {
        let part = s.next_rows(&mut stream).unwrap();
        assert!(part.len() < 50);
        rows.extend(part);
    }
    for (i, row) in rows.iter().enumerate() {
        let want = [i / 1_000 + 1, i % 1_000 + 1].map(|v| Value::Int64(v as i64));
        assert_eq!(row[..], want);
    }
}

#[test]
fn a_late_row_can_fail() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    run(
        &mut s,
        "UPDATE users SET code = '7'; UPDATE events SET code = '7'; UPDATE events SET code = 'x' WHERE id = 19990;
         UPDATE users SET code = 'x' WHERE id = 990",
    );
    for output in ["e.code::int", "u.code::int + 1"] {
        let sql = format!(
            "SELECT {output} FROM events e JOIN users u ON u.id = e.user_id
             WHERE e.user_id <> 990 OR e.id = 19990"
        );
        let (_, first, rest) = begin(&mut s, &sql).unwrap();
        assert!(first.len() > 100, "{sql}");
        assert!(
            matches!(rest.unwrap().rest(&s), Err(e) if e == "22P02"),
            "{sql}"
        );
        assert_eq!(JOIN_MEMORY.used.load(Relaxed), 0);
    }
    // No error if a comparison with a constant leaves out the row, wherever it is written.
    let mut wrong = Vec::new();
    for rest in [
        "AND 1 / (e.id - 19990) < 5 WHERE e.user_id < 990",
        "WHERE 1 / (e.id + u.id - 20980) < 5 AND u.id < 990",
    ] {
        let sql = format!("SELECT e.id FROM events e JOIN users u ON u.id = e.user_id {rest}");
        let (rows, is_parted) = in_parts(&mut s, &sql);
        let count = |res: Result| res.map(|(_, rows)| rows.len());
        let found = (count(rows), is_parted, count(at_once(&mut s, &sql)));
        if found != (Ok(20_000 - 200), true, Ok(20_000 - 200)) {
            wrong.push((sql, found));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    // Nor if it has no match.
    let sql = "SELECT e.id FROM events e JOIN users u ON u.id = e.user_id AND u.id <> 990
        WHERE e.code::int = 7";
    let (rows, is_parted) = in_parts(&mut s, sql);
    assert!(is_parted);
    assert_eq!(rows.unwrap().1.len(), 20_000 - 20);
}

/// Comparisons with a constant are checked first, but each one still belongs to its own `ON` or `WHERE`.
#[test]
fn conditions_of_a_left_join_stay_with_it() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    let sql = "SELECT e.id, u.id, p.id FROM events e
        LEFT JOIN users u ON length(u.name) > 7 AND u.id = e.user_id AND u.id < 500
        LEFT JOIN users p ON upper(p.name) <> 'USER 200' AND p.id = u.id AND p.id > 100
        WHERE abs(e.n) % 7 <> 3 AND e.n >= 100";
    let want = (100..20_000).filter(|i| i % 7 != 3).map(|i| {
        let user = Some(i % 1_000).filter(|u| (100..500).contains(u));
        let other = user.filter(|u| *u > 100 && *u != 200);
        let or_null = |id: Option<i64>| id.map_or(Value::Null, Value::Int64);
        vec![Value::Int64(i), or_null(user), or_null(other)]
    });
    let want = sorted(&want.collect());
    let (rows, is_parted) = in_parts(&mut s, sql);
    assert!(is_parted);
    assert!(sorted(&rows.unwrap().1) == want, "in parts");
    assert!(sorted(&at_once(&mut s, sql).unwrap().1) == want, "at once");
}

/// The condition needs the first two tables, and fails for one of the last rows.
#[test]
fn a_condition_that_fails_early_counts_if_the_row_stays() {
    let _alone = alone(PART);
    let st = store();
    let mut s = sess(&st);
    run(&mut s, LARGE);
    run(
        &mut s,
        "CREATE TABLE more (id INT PRIMARY KEY); INSERT INTO more SELECT i FROM generate_series(0, 999) i",
    );
    let sql =
        "SELECT e.id FROM events e JOIN users u ON u.id = e.user_id JOIN more m ON m.id = u.id
        WHERE 10 / (e.n + u.id - 20980) > -100";
    let (_, first, rest) = begin(&mut s, sql).unwrap();
    assert!(first.len() > 100);
    assert_eq!(rest.unwrap().rest(&s).unwrap_err(), "22012");
    // Now that row has no match in the last table.
    run(&mut s, "DELETE FROM more WHERE id = 990");
    let (rows, is_parted) = in_parts(&mut s, sql);
    assert!(is_parted);
    assert_eq!(rows.unwrap().1.len(), 20_000 - 20);
}

#[test]
fn all_tables_are_read_as_of_one_moment() {
    let _alone = alone(PART);
    let st = store();
    let (mut s, mut other) = (sess(&st), sess(&st));
    run(&mut s, LARGE);
    let want = sorted(&at_once(&mut s, USERS).unwrap().1);
    let (_, mut rows, rest) = begin(&mut s, USERS).unwrap();
    run(
        &mut other,
        "UPDATE users SET name = 'new'; DELETE FROM events WHERE id > 100; DROP TABLE users",
    );
    rows.extend(rest.unwrap().rest(&s).unwrap());
    assert_eq!(sorted(&rows), want);
}
