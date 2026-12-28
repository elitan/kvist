//! Every write that changes the result of a live query must name that query, whatever the write is.

mod common;

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use common::*;
use kvist_sql::Session;
use kvist_store::{KvistStore, RegisterSummary};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const SCHEMA: &str = "
    CREATE TYPE mood AS ENUM ('sad', 'ok');
    CREATE TABLE a (id INT PRIMARY KEY, k INT, v TEXT, m mood);
    CREATE INDEX a_k ON a (k);
    -- So many that it is worth looking up both sides of an OR.
    INSERT INTO a (id) SELECT -g FROM generate_series(1, 300) g;
    CREATE TABLE b (id INT PRIMARY KEY, a_id INT, n INT);
    CREATE INDEX b_a ON b (a_id);
    CREATE TABLE c (x INT, y INT, PRIMARY KEY (x, y));
    CREATE VIEW va AS SELECT a.id, b.n FROM a JOIN b ON b.a_id = a.id;
    CREATE VIEW vk AS SELECT id AS key, k, v FROM a WHERE k < 4;
    CREATE VIEW vg AS SELECT a_id, count(*) AS c FROM b GROUP BY a_id;";

const QUERIES: &[&str] = &[
    "SELECT * FROM a WHERE id = 3",
    "SELECT * FROM a WHERE id IN (1, 5, 40)",
    "SELECT id, v FROM a WHERE k = 2 ORDER BY id",
    "SELECT id FROM a WHERE k IS NULL ORDER BY id",
    "SELECT id FROM a WHERE k IS NULL OR k = 3 ORDER BY id",
    "SELECT id FROM a WHERE k IS NOT NULL ORDER BY id",
    "SELECT id FROM a WHERE k IS NOT NULL ORDER BY k DESC, id LIMIT 2",
    "SELECT id FROM a WHERE id IS NULL",
    "SELECT * FROM a WHERE id = 3 OR k = 9 ORDER BY id",
    "SELECT count(*) FROM a WHERE k = 2 OR id > 40",
    "SELECT * FROM a WHERE id = 7 OR k = 3 ORDER BY v, id LIMIT 2",
    "SELECT id FROM a WHERE k > 2 AND k <= 4 ORDER BY id",
    "SELECT id FROM a WHERE v IS NOT NULL AND v LIKE 'x%' ORDER BY id",
    "SELECT id FROM a ORDER BY k DESC NULLS LAST, id LIMIT 3",
    "SELECT max(id), min(id) FROM a",
    "SELECT count(*) FROM a",
    "SELECT k, count(v) FROM a GROUP BY k HAVING count(*) > 1 ORDER BY k",
    "SELECT m, count(*) FROM a GROUP BY m ORDER BY m",
    "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id ORDER BY 1, 2",
    "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id WHERE a.id = 4 ORDER BY 2",
    "SELECT a.id, b.id FROM a LEFT JOIN b ON b.a_id = a.id WHERE a.k = 1 ORDER BY 1, 2",
    "SELECT b.id, a.v FROM b JOIN a ON a.id = b.a_id WHERE a.k = 2 ORDER BY 1",
    "SELECT a.id FROM a LEFT JOIN b ON b.a_id = a.id WHERE b.id IS NULL ORDER BY 1",
    "SELECT a.id, b.id FROM a FULL JOIN b ON b.a_id = a.id ORDER BY 1, 2",
    "SELECT a.id, b.id FROM a LEFT JOIN b ON b.a_id = a.id WHERE b.n = 2 ORDER BY 1, 2",
    "SELECT a.id, b.id FROM b LEFT JOIN a ON b.a_id = a.id WHERE a.k = 1 ORDER BY 1, 2",
    "SELECT a.id, b.id FROM a FULL JOIN b ON b.a_id = a.id WHERE b.id = 3 ORDER BY 1, 2",
    "SELECT a.id, b.n FROM b LEFT JOIN a ON b.a_id = a.id WHERE a.id > 2 ORDER BY b.n, b.id LIMIT 2",
    "SELECT a.id, c.y FROM a LEFT JOIN b ON b.a_id = a.id LEFT JOIN c ON c.x = b.n WHERE c.y = 1 ORDER BY 1, 2",
    "SELECT a.id, b.id, c.y FROM a, b, c WHERE b.a_id = a.id AND c.x = b.n ORDER BY 1, 2, 3",
    "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.a_id = a.id AND n > 3) ORDER BY id",
    "SELECT id FROM a WHERE id NOT IN (SELECT a_id FROM b) ORDER BY id",
    "SELECT id FROM a WHERE (id = 3 OR k = 2) AND id IN (SELECT a_id FROM b WHERE n > 1) ORDER BY id",
    "SELECT id FROM a WHERE k = ANY (SELECT n FROM b WHERE a_id = 3) ORDER BY id",
    "SELECT id, (SELECT sum(n) FROM b WHERE b.a_id = a.id) FROM a WHERE k = 3 ORDER BY id",
    "SELECT y FROM c WHERE x = 2 ORDER BY y",
    "SELECT id FROM a WHERE k = 1 UNION SELECT x FROM c WHERE y = 1 ORDER BY 1",
    "WITH big AS (SELECT * FROM b WHERE n > 2) SELECT count(*) FROM big JOIN a ON a.id = big.a_id",
    "SELECT * FROM va ORDER BY 1, 2",
    "SELECT * FROM va WHERE id = 4 ORDER BY 1, 2",
    "SELECT * FROM va ORDER BY id DESC, n LIMIT 3",
    "SELECT n FROM va WHERE n < 5 ORDER BY id, n LIMIT 2 OFFSET 1",
    "SELECT * FROM va WHERE n = 2 ORDER BY 1, 2",
    "SELECT * FROM vk WHERE key = 3",
    "SELECT * FROM vk WHERE k = 2 ORDER BY key LIMIT 2",
    "SELECT c FROM vg WHERE a_id = 2",
    "SELECT a.id, vg.c FROM a LEFT JOIN vg ON vg.a_id = a.id WHERE a.k = 1 ORDER BY 1",
    "SELECT id, (SELECT c FROM vg WHERE a_id = a.id) FROM a WHERE k = 3 ORDER BY id",
    "SELECT * FROM extra ORDER BY 1",
];

struct Live {
    place: usize,
    sql: &'static str,
    /// What the client sees. `None` after an error, such as a missing table.
    shown: Option<String>,
    /// Did it ever work? If not, nothing can name it.
    registered: bool,
}

/// Runs a live query as the SDK does. Without a result, the old read set stays.
fn load(s: &mut Session, id: &str, sql: &str) -> (Option<String>, Option<RegisterSummary>) {
    let text = format!(
        "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on; {sql};
         SELECT kvist_register_read_set('{id}'); COMMIT;"
    );
    match s.execute_sql(&text) {
        Ok(res) => (
            Some(format!("{:?} {:?}", res[2].columns, res[2].rows)),
            Some(serde_json::from_str(&res[3].rows[0][0].to_pg_text()).unwrap()),
        ),
        Err(_) => {
            s.execute_sql("ROLLBACK").unwrap();
            (None, None)
        }
    }
}

const PLACES: [(&str, &str); 3] = [("main", "postgres"), ("dev", "postgres"), ("main", "shop")];

fn setup() -> (KvistStore, Arc<Mutex<BTreeSet<String>>>) {
    let st = store();
    run(&mut sess(&st), "CREATE DATABASE shop");
    for db in ["postgres", "shop"] {
        run(
            &mut Session::new_for_database(st.clone(), "main", db),
            SCHEMA,
        );
    }
    st.create_branch("dev", "main").unwrap();
    let named = Arc::new(Mutex::new(BTreeSet::new()));
    let log = named.clone();
    st.on_commit_event_with_store(move |st, ev| {
        log.lock().unwrap().extend(st.reactive().match_commit(ev));
    });
    (st, named)
}

fn row_write(rng: &mut StdRng) -> String {
    let id = rng.random_range(0..12);
    let null_or = |rng: &mut StdRng, n: i32| match rng.random_range(0..4) {
        0 => "NULL".to_string(),
        _ => rng.random_range(0..n).to_string(),
    };
    let k = null_or(rng, 6);
    let v = ["NULL", "'x'", "'xy'", "'z'"][rng.random_range(0..4)];
    let m = ["NULL", "'sad'", "'ok'"][rng.random_range(0..3)];
    match rng.random_range(0..14) {
        0..3 => format!(
            "INSERT INTO a (id, k, v, m) VALUES ({id}, {k}, {v}, {m})
             ON CONFLICT (id) DO UPDATE SET k = excluded.k, v = excluded.v"
        ),
        3 => format!("UPDATE a SET v = {v} WHERE id = {id}"),
        4 => format!("UPDATE a SET k = {k} WHERE k = {}", id % 6),
        5 => format!("UPDATE a SET id = id + 20, m = {m} WHERE id = {id}"),
        6 => format!("DELETE FROM a WHERE id = {id} OR id > 25"),
        7..9 => format!(
            "INSERT INTO b VALUES ({id}, {k}, {}) ON CONFLICT DO NOTHING",
            null_or(rng, 6)
        ),
        9 => format!("UPDATE b SET a_id = {k} WHERE id = {id}"),
        10 => format!("DELETE FROM b WHERE id = {id}"),
        11 => format!(
            "INSERT INTO c VALUES ({}, {}) ON CONFLICT DO NOTHING",
            id % 5,
            id % 3
        ),
        12 => format!("DELETE FROM c WHERE x = {}", id % 5),
        _ => format!("UPDATE a SET v = v WHERE id = {id}"),
    }
}

fn write(rng: &mut StdRng) -> String {
    match rng.random_range(0..100) {
        0..70 => row_write(rng),
        70..80 => {
            let end = ["COMMIT", "ROLLBACK"][rng.random_range(0..2)];
            let [x, y, z] = [(); 3].map(|()| row_write(rng));
            format!("BEGIN; {x}; SAVEPOINT s; {y}; ROLLBACK TO s; {z}; {end}")
        }
        _ => [
            "CREATE TABLE extra (id INT PRIMARY KEY); INSERT INTO extra VALUES (1)",
            "DROP TABLE extra",
            "CREATE VIEW extra AS SELECT id FROM a WHERE k = 1",
            "DROP VIEW extra",
            "ALTER TABLE a ADD COLUMN added INT DEFAULT 7",
            "ALTER TABLE a ADD COLUMN added_null INT",
            "ALTER TABLE a DROP COLUMN added",
            "ALTER TABLE a DROP COLUMN added_null",
            "ALTER TABLE b RENAME TO b2",
            "ALTER TABLE b2 RENAME TO b",
            "ALTER TABLE a RENAME COLUMN v TO w",
            "ALTER TABLE a RENAME COLUMN w TO v",
            "DROP INDEX a_k",
            "CREATE INDEX a_k ON a (k)",
            "DROP INDEX b_a",
            "CREATE INDEX b_a ON b (a_id)",
            "TRUNCATE c",
            "CREATE OR REPLACE VIEW va AS SELECT a.id, b.n FROM a JOIN b ON b.a_id = a.id",
            "CREATE OR REPLACE VIEW va AS SELECT a.id, b.n FROM a LEFT JOIN b ON b.a_id = a.id",
        ][rng.random_range(0..19)]
        .to_string(),
    }
}

#[test]
fn every_write_that_changes_a_result_names_the_query() {
    let (mut changes, mut spared) = (0, 0);
    for seed in 0..4 {
        let mut rng = StdRng::seed_from_u64(seed);
        let (st, named) = setup();
        let mut on = PLACES.map(|(br, db)| Session::new_for_database(st.clone(), br, db));
        let mut live: HashMap<String, Live> = HashMap::new();
        for (place, _) in PLACES.iter().enumerate() {
            for (i, sql) in QUERIES.iter().enumerate() {
                let id = format!("p{place}.q{i}");
                let shown = load(&mut on[place], &id, sql).0;
                let registered = shown.is_some();
                live.insert(
                    id,
                    Live {
                        place,
                        sql,
                        shown,
                        registered,
                    },
                );
            }
        }
        for step in 0..100 {
            named.lock().unwrap().clear();
            let place = rng.random_range(0..PLACES.len());
            let sql = if rng.random_ratio(1, 40) {
                st.reset_branch_to_branch("dev", "main").unwrap();
                "reset dev to main".to_string()
            } else {
                let sql = write(&mut rng);
                // A failed statement must not change anything either.
                if on[place].execute_sql(&sql).is_err() {
                    let _ = on[place].execute_sql("ROLLBACK");
                }
                sql
            };
            let named = std::mem::take(&mut *named.lock().unwrap());
            for (id, q) in &mut live {
                let now = if named.contains(id) {
                    load(&mut on[q.place], id, q.sql).0
                } else {
                    let res = on[q.place].execute_sql(q.sql).ok();
                    res.map(|r| format!("{:?} {:?}", r[0].columns, r[0].rows))
                };
                if now != q.shown {
                    changes += 1;
                    assert!(
                        named.contains(id) || !q.registered,
                        "seed {seed} step {step}: {sql}\nin {:?} changed {} of {:?} from {:?} to {now:?}",
                        PLACES[place],
                        q.sql,
                        PLACES[q.place],
                        q.shown
                    );
                    if !q.registered {
                        load(&mut on[q.place], id, q.sql);
                        q.registered = true;
                    }
                    q.shown = now;
                } else if !named.contains(id) {
                    spared += 1;
                }
            }
        }
    }
    // It is not enough to name every query each time.
    assert!(changes > 300 && spared > 10 * changes, "{changes} {spared}");
}

/// The rows are found by the keys that the subquery gives. A new key counts, and a new row for a key.
#[test]
fn a_permission_check_only_depends_on_the_rows_with_permission() {
    let (st, named) = setup();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE members (org INT, person INT, PRIMARY KEY (org, person));
         CREATE INDEX ON members (person);
         CREATE TABLE docs (id INT PRIMARY KEY, org INT); CREATE INDEX ON docs (org);
         INSERT INTO docs SELECT i, i % 100 FROM generate_series(1, 2000) i;
         INSERT INTO members SELECT i, 1 FROM generate_series(1, 99) i;
         INSERT INTO members VALUES (7, 42)",
    );
    let sql = "SELECT count(*), sum(id) FROM docs d WHERE EXISTS
               (SELECT 1 FROM members m WHERE m.org = d.org AND m.person = 42)";
    let mut shown = load(&mut s, "docs", sql).0;
    for (write, changes) in [
        ("INSERT INTO members VALUES (8, 42)", true),
        ("INSERT INTO docs VALUES (5001, 8)", true),
        ("UPDATE docs SET org = 7 WHERE id = 1", true),
        ("UPDATE docs SET org = 9 WHERE id = 7", true),
        ("DELETE FROM members WHERE org = 8 AND person = 42", true),
        // Now without permission.
        ("INSERT INTO docs VALUES (5002, 8)", false),
        ("UPDATE docs SET org = 10 WHERE id = 9", false),
        ("INSERT INTO members VALUES (8, 43)", false),
        ("DELETE FROM members WHERE person = 42", true),
        ("INSERT INTO docs VALUES (5003, 7)", false),
        ("INSERT INTO members VALUES (100, 42)", false),
        ("INSERT INTO docs VALUES (5004, 100)", true),
    ] {
        named.lock().unwrap().clear();
        run(&mut s, write);
        let is_named = named.lock().unwrap().contains("docs");
        let now = load(&mut s, "docs", sql).0;
        assert_eq!(now != shown, changes, "{write}");
        // A new key can turn out to have no rows.
        let may_be_named = changes || write.contains("(100, 42)");
        assert!(is_named || !changes, "{write} changed the result");
        assert!(!is_named || may_be_named, "{write} changed nothing");
        shown = now;
    }
}

/// The keys that the subquery gives find fewer rows than both sides of the `OR`. Rows that only match
/// the `OR` do not count then.
#[test]
fn a_permission_check_is_better_than_both_sides_of_an_or() {
    let (st, named) = setup();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE members (org INT, person INT, PRIMARY KEY (org, person));
         CREATE INDEX ON members (person);
         CREATE TABLE docs (id INT PRIMARY KEY, org INT, owner INT, reader INT);
         CREATE INDEX ON docs (org); CREATE INDEX ON docs (owner); CREATE INDEX ON docs (reader);
         INSERT INTO docs SELECT i, i % 200, i % 50, i / 100 FROM generate_series(1, 10000) i;
         INSERT INTO members SELECT i, 1 FROM generate_series(1, 99) i;
         INSERT INTO members VALUES (7, 42)",
    );
    let either = "SELECT * FROM docs d WHERE (owner = 1 OR reader = 2)";
    let plan = q(&mut s, &format!("EXPLAIN {either}"));
    assert!(plan.contains("AnyOf"), "{plan}");
    let queries = [
        (
            "in",
            format!("{either} AND org IN (SELECT org FROM members WHERE person = 42)"),
        ),
        (
            "exists",
            format!(
                "{either} AND EXISTS (SELECT 1 FROM members m WHERE m.org = d.org AND m.person = 42)"
            ),
        ),
    ];
    let mut shown = queries.clone().map(|(id, sql)| load(&mut s, id, &sql).0);
    for (write, changes, may_be_named) in [
        ("INSERT INTO members VALUES (8, 42)", true, true),
        ("INSERT INTO docs VALUES (50001, 8, 1, 50)", true, true),
        ("INSERT INTO docs VALUES (50002, 8, 3, 50)", false, true),
        // Both sides match, but without permission.
        ("INSERT INTO docs VALUES (50003, 9, 1, 2)", false, false),
        ("INSERT INTO members VALUES (8, 43)", false, false),
        ("UPDATE docs SET org = 7 WHERE id = 50003", true, true),
        ("UPDATE docs SET owner = 1 WHERE id = 7", true, true),
        ("DELETE FROM members WHERE person = 42", true, true),
        ("INSERT INTO docs VALUES (50004, 7, 1, 2)", false, false),
    ] {
        named.lock().unwrap().clear();
        run(&mut s, write);
        let named = named.lock().unwrap().clone();
        for ((id, sql), shown) in queries.iter().zip(&mut shown) {
            let is_named = named.contains(*id);
            let now = load(&mut s, id, sql).0;
            assert_eq!(now != *shown, changes, "{id}: {write}");
            assert!(is_named || !changes, "{id}: {write} changed the result");
            assert!(!is_named || may_be_named, "{id}: {write} changed nothing");
            *shown = now;
        }
    }
}

/// Queries that run while others write end up with the newest data, although the commit can come
/// between the read and the registration.
#[test]
fn queries_that_load_during_writes_end_up_right() {
    let (st, named) = setup();
    let writing = AtomicBool::new(true);
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..3)
            .map(|w| {
                let st = st.clone();
                scope.spawn(move || {
                    let mut rng = StdRng::seed_from_u64(w);
                    let (branch, db) = PLACES[w as usize];
                    let mut s = Session::new_for_database(st, branch, db);
                    for _ in 0..200 {
                        let _ = s.execute_sql(&row_write(&mut rng));
                    }
                })
            })
            .collect();
        for (reader, (branch, db)) in PLACES.into_iter().enumerate() {
            let (st, named, writing) = (st.clone(), &named, &writing);
            scope.spawn(move || {
                let mut s = Session::new_for_database(st, branch, db);
                // Without `extra`, which does not exist here.
                let queries = &QUERIES[..QUERIES.len() - 1];
                let mut shown = vec![None; queries.len()];
                loop {
                    let last = !writing.load(Ordering::SeqCst);
                    let mut idle = true;
                    for (i, sql) in queries.iter().enumerate() {
                        let id = format!("p{reader}.q{i}");
                        let due = named.lock().unwrap().remove(&id);
                        if due || shown[i].is_none() {
                            idle = false;
                            let (now, summary) = load(&mut s, &id, sql);
                            shown[i] = now;
                            if summary.unwrap().stale {
                                named.lock().unwrap().insert(id);
                            }
                        }
                    }
                    if last && idle {
                        break;
                    }
                }
                for (sql, shown) in queries.iter().zip(shown) {
                    let res = s.execute_sql(sql).unwrap();
                    let now = format!("{:?} {:?}", res[0].columns, res[0].rows);
                    assert_eq!(shown.unwrap(), now, "{sql}");
                }
            });
        }
        for w in writers {
            w.join().unwrap();
        }
        writing.store(false, Ordering::SeqCst);
    });
}

/// The user is read before the orders, though `orders` comes first.
#[test]
fn a_filter_on_the_second_table_is_enough_to_know_what_to_read() {
    let (st, named) = setup();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE users (id INT PRIMARY KEY, email TEXT UNIQUE);
         CREATE TABLE orders (id INT PRIMARY KEY, user_id INT);
         CREATE INDEX ON orders (user_id);
         INSERT INTO users SELECT i, 'u' || i FROM generate_series(1, 500) i;
         INSERT INTO orders SELECT i, 1 + i % 500 FROM generate_series(1, 5000) i",
    );
    let sql = "SELECT o.id, u.email FROM orders o JOIN users u ON u.id = o.user_id
               WHERE u.email = 'wanted' ORDER BY 1";
    let mut shown = load(&mut s, "live", sql).0.unwrap();
    for (write, is_named, changes) in [
        ("INSERT INTO orders VALUES (9001, 8)", false, false),
        ("UPDATE users SET email = 'wanted' WHERE id = 7", true, true),
        ("INSERT INTO orders VALUES (9002, 7)", true, true),
        ("INSERT INTO orders VALUES (9003, 8)", false, false),
        ("UPDATE orders SET user_id = 7 WHERE id = 9003", true, true),
        ("DELETE FROM orders WHERE id = 9002", true, true),
        ("UPDATE users SET email = 'other' WHERE id = 7", true, true),
        ("INSERT INTO users VALUES (900, 'wanted')", true, false),
        ("INSERT INTO orders VALUES (9004, 900)", true, true),
    ] {
        named.lock().unwrap().clear();
        run(&mut s, write);
        assert_eq!(named.lock().unwrap().contains("live"), is_named, "{write}");
        let (now, reads) = load(&mut s, "live", sql);
        let (now, reads) = (now.unwrap(), reads.unwrap());
        assert_eq!(now != shown, changes, "{write}");
        assert!(reads.full_table_scans.is_empty(), "{write}: {reads:?}");
        assert!(reads.keys < 50, "{write}: {reads:?}");
        shown = now;
    }
}

/// Catalog-only `ADD COLUMN` writes no row keys, but live queries on the table still re-run
/// because the catalog key is in their read set.
#[test]
fn add_column_without_rewrite_still_invalidates_live_queries() {
    let (st, named) = setup();
    let mut s = sess(&st);
    let q_star = "SELECT * FROM a WHERE id = 3";
    let q_idx = "SELECT id, v FROM a WHERE k = 2 ORDER BY id";
    let before_star = load(&mut s, "star", q_star).0.unwrap();
    let _before_idx = load(&mut s, "idx", q_idx).0.unwrap();
    named.lock().unwrap().clear();

    run(&mut s, "ALTER TABLE a ADD COLUMN extra INT");
    let invalidated = named.lock().unwrap().clone();
    assert!(invalidated.contains("star"), "SELECT * query must re-run");
    assert!(invalidated.contains("idx"), "indexed query must re-run");

    let after_star = load(&mut s, "star", q_star).0.unwrap();
    assert_ne!(
        before_star, after_star,
        "SELECT * result now includes extra"
    );
}
