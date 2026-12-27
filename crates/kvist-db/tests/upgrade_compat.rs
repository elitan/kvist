//! Databases and backups written by older versions, and catalog entries that are damaged or come
//! from a newer one.
//!
//! `fixtures/first_release.bin` is what the first version (commit f838cdc97) made of
//! `fixtures/first_release.sql`. The last six lines are only in its log.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use kvist_db::{KvistDb, KvistDbManager, LocalObjectStore, StoreConfig};
use kvist_sql::catalog::{encode_row_key, index_prefix};
use kvist_sql::numeric::PgNumeric;
use kvist_sql::types::{Value, encode_row};
use kvist_sql::{PART_BYTES, Session, SqlResult, parse_one};
use kvist_store::{KvistStore, PAGE_SIZE, SimClock, SimIo, WriteBatch};
use rand::prelude::*;
use rand::rngs::StdRng;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const TABLES: &[u8] = b"\x01cat/tbl/";
const VIEWS: &[u8] = b"\x01cat/view/";

/// The data file and the log. Each is packed as literal bytes and runs of zeros in turn, and
/// everything is behind its length.
fn first_release() -> [Vec<u8>; 2] {
    fn len(src: &mut &[u8]) -> usize {
        u32::from_le_bytes(*src.split_off(..4).unwrap().first_chunk().unwrap()) as usize
    }
    let mut src = &include_bytes!("fixtures/first_release.bin")[..];
    [(); 2].map(|()| {
        let size = len(&mut src);
        let mut packed = src.split_off(..size).unwrap();
        let mut out = Vec::new();
        while !packed.is_empty() {
            let literal = len(&mut packed);
            out.extend_from_slice(packed.split_off(..literal).unwrap());
            let zeros = len(&mut packed);
            out.resize(out.len() + zeros, 0);
        }
        out
    })
}

fn old_database() -> (TempDir, KvistDb) {
    let dir = tempfile::tempdir().unwrap();
    let [data, wal] = first_release();
    std::fs::write(dir.path().join("kvist.data"), data).unwrap();
    std::fs::write(dir.path().join("kvist.wal"), wal).unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    (dir, db)
}

/// The rows of the last statement, as `a|b` with a space in between, or the error.
fn on(db: &KvistDb, branch: &str, sql: &str) -> String {
    match db.execute_on(branch, sql) {
        Ok(results) => {
            let row = |r: &Vec<Value>| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|");
            let rows = &results.last().unwrap().rows;
            rows.iter().map(row).collect::<Vec<_>>().join(" ")
        }
        Err(e) => format!("ERROR {e}"),
    }
}

/// The rows of a query that the server can send while it reads them, or the error, and whether it
/// did so. A part ends after `part_bytes`. `setup` runs before it.
fn in_parts(db: &KvistDb, setup: &str, query: &str, part_bytes: usize) -> (String, bool) {
    // The size belongs to all tests.
    static LOCK: Mutex<()> = Mutex::new(());
    let _alone = LOCK.lock().unwrap_or_else(PoisonError::into_inner);
    let mut s = db.session_on("main").unwrap();
    s.execute_sql(setup).unwrap();
    let stmt = parse_one(query).unwrap();
    assert!(s.can_stream(&stmt), "{query}");
    let copy = parse_one(&format!("COPY ({query}) TO STDOUT")).unwrap();
    let mut streams = false;
    let mut read = || -> SqlResult<_> {
        let (first, rest) = s.execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()))?;
        let mut rows = first.rows;
        streams = rest.is_some();
        if let Some((mut stream, _running)) = rest {
            while !stream.is_done() {
                rows.extend(s.next_rows(&mut stream)?);
            }
        }
        let mut copy = s.begin_copy_out(&copy)?;
        let mut copied = Vec::new();
        while let Some(part) = s.copy_out_rows(&mut copy)? {
            copied.extend(part);
        }
        assert_eq!(rows, copied, "{query}");
        Ok(rows)
    };
    let usual = PART_BYTES.swap(part_bytes, Relaxed);
    let rows = read();
    PART_BYTES.store(usual, Relaxed);
    let row = |r: &Vec<Value>| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|");
    let rows = match rows {
        Ok(rows) => rows.iter().map(row).collect::<Vec<_>>().join(" "),
        Err(e) => format!("ERROR {e}"),
    };
    (rows, streams)
}

/// One row for each part, and the usual size.
const PART_SIZES: [usize; 2] = [1, 256 * 1024];

fn sorted(rows: &str) -> String {
    let mut rows: Vec<&str> = rows.split(' ').collect();
    rows.sort_unstable();
    rows.join(" ")
}

#[track_caller]
fn check(db: &KvistDb, branch: &str, expected: &[(&str, &str)]) {
    for (sql, rows) in expected {
        assert_eq!(on(db, branch, sql), *rows, "{branch}: {sql}");
    }
}

/// Reads through every kind of key and index.
const UNCHANGED: &[(&str, &str)] = &[
    ("SELECT email, bio FROM users WHERE id = 2", "b@x|none"),
    ("SELECT id FROM users WHERE email = 'c@x'", "3"),
    ("SELECT a, b FROM keyless WHERE a = 2", "2|two 2|two"),
    (
        "SELECT u, j, r, d, b, arr, tarr, bo FROM types WHERE j @> '{\"a\": 1}'",
        "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11|{\"a\": 1, \"b\": [1, 2.5]}|1.5|2.5|\\x0102|{1,2,3}|{x,\"y z\"}|t",
    ),
    (
        "SELECT id FROM docs ORDER BY emb <-> '[0,0,1]' LIMIT 1",
        "3",
    ),
    (
        "SELECT id FROM docs WHERE body @@ 'quick' ORDER BY id",
        "1 3",
    ),
    ("SELECT c FROM multi WHERE a = 1 AND b = 'y'", "2"),
    ("SELECT a FROM multi WHERE b = 'x' AND c = 1", "1"),
    (
        "SELECT id, due FROM orders WHERE placed < '2025-01-03'",
        "1|2025-02-03",
    ),
];

/// Constraints that the first version stored still hold.
fn check_constraints(db: &KvistDb, branch: &str) {
    for (sql, error) in [
        (
            "INSERT INTO users (email) VALUES ('a@x')",
            "users_email_key",
        ),
        (
            "INSERT INTO users (email, age) VALUES ('z', -1)",
            "check constraint",
        ),
        (
            "INSERT INTO orders (user_id, total) VALUES (99, 1)",
            "foreign key",
        ),
        ("INSERT INTO multi VALUES (1, 'x', 9)", "multi_pkey"),
        ("INSERT INTO multi VALUES (2, 'x', 1)", "multi_b_c_key"),
    ] {
        let found = on(db, branch, sql);
        assert!(
            found.starts_with("ERROR") && found.contains(error),
            "{sql}: {found}"
        );
    }
}

#[test]
fn a_database_of_the_first_release_upgrades() {
    let (dir, db) = old_database();
    db.create_branch("old", "main").unwrap();
    db.restore_snapshot("s1", "old").unwrap();
    for branch in ["main", "dev", "old"] {
        check(&db, branch, UNCHANGED);
        check_constraints(&db, branch);
    }
    let users = "SELECT id, email FROM users WHERE id > 3";
    check(
        &db,
        "main",
        &[(users, "4|main@x"), ("SELECT count(*) FROM keyless", "2")],
    );
    check(
        &db,
        "dev",
        &[
            (users, "4|dev@x"),
            ("SELECT DISTINCT extra FROM users", "5"),
        ],
    );
    check(
        &db,
        "old",
        &[(users, ""), ("SELECT count(*) FROM keyless", "3")],
    );

    // Migrate it.
    check(
        &db,
        "main",
        &[
            ("ALTER TABLE users ADD COLUMN tag TEXT DEFAULT 't'", ""),
            ("ALTER TABLE users ALTER COLUMN age TYPE BIGINT", ""),
            ("ALTER TABLE docs RENAME COLUMN body TO text", ""),
            ("CREATE INDEX users_age ON users (age)", ""),
            (
                "INSERT INTO docs (text, emb) VALUES ('a new fox', '[0,0,2]')",
                "",
            ),
            (
                "INSERT INTO users (email, age) VALUES ('f@x', 7) RETURNING age",
                "7",
            ),
            ("DROP INDEX docs_fts", ""),
        ],
    );
    check(
        &db,
        "main",
        &[
            ("INSERT INTO users (id, email) VALUES (100, 'later@x')", ""),
            ("UPDATE multi SET c = 5 WHERE b = 'y'", ""),
            ("DELETE FROM users WHERE id = 1", ""),
            ("SELECT count(*) FROM orders", "1"),
        ],
    );

    let migrated: &[(&str, &str)] = &[
        (
            "SELECT id, email, age, tag FROM users ORDER BY id",
            "2|b@x|20|t 3|c@x|30|t 4|main@x|55|t 7|f@x|7|t 100|later@x|NULL|t",
        ),
        ("SELECT email FROM users WHERE age = 7", "f@x"),
        ("SELECT id FROM users WHERE email = 'later@x'", "100"),
        (
            "SELECT id FROM docs ORDER BY emb <-> '[0,0,3]' LIMIT 1",
            "4",
        ),
        ("SELECT a FROM multi WHERE b = 'y' AND c = 5", "1"),
        ("SELECT count(*) FROM orders", "1"),
    ];
    check(&db, "main", migrated);
    db.vacuum().unwrap();
    db.gc_pages(true).unwrap();
    drop(db);
    let db = KvistDb::open(dir.path()).unwrap();
    check(&db, "main", migrated);
    check(&db, "dev", UNCHANGED);
    check(&db, "old", UNCHANGED);
    db.store().audit().unwrap();
}

/// A CTE had its query in another field, and could not write.
#[test]
fn views_of_the_first_release_still_work() {
    let (_dir, db) = old_database();
    // These read every view.
    let views = "SELECT count(*) FROM information_schema.tables WHERE table_type = 'VIEW'";
    let counts = "SELECT user_id, n FROM v_cte ORDER BY user_id";
    check(
        &db,
        "main",
        &[
            ("SELECT id, email FROM v_simple WHERE id < 4", "2|b@x 3|c@x"),
            (counts, "1|2"),
            (views, "3"),
            (
                "SELECT count(*) FROM pg_class WHERE relname LIKE 'v\\_%'",
                "3",
            ),
            (
                "CREATE OR REPLACE VIEW v_cte AS WITH a AS (SELECT * FROM orders)
                 SELECT user_id, count(*) AS n FROM a GROUP BY user_id",
                "",
            ),
            (counts, "1|2 2|1"),
            (
                "ALTER TABLE users DROP COLUMN email",
                "ERROR cannot drop column email of table users because other objects depend on it",
            ),
            ("ALTER TABLE users RENAME COLUMN email TO contact", ""),
            ("ALTER TABLE users RENAME TO people", ""),
            ("SELECT id, email FROM v_simple WHERE id < 4", "2|b@x 3|c@x"),
            ("DROP VIEW v_cte", ""),
            (views, "2"),
        ],
    );
    check(&db, "dev", &[(counts, "1|2")]);
}

/// The first version stored `NUMERIC` as a float and `INTERVAL` as text, also in keys. So that is
/// what such a column has, until it gets another type.
#[test]
fn numeric_and_interval_columns_of_the_first_release_find_their_rows() {
    let (_dir, db) = old_database();
    db.create_branch("old", "main").unwrap();
    let find: &[(&str, &str)] = &[
        ("SELECT id FROM orders WHERE total = 10.50", "1"),
        (
            "SELECT id FROM orders WHERE total > 9.5 ORDER BY total",
            "1 2",
        ),
        ("SELECT label FROM prices WHERE amount = 1.5", "low"),
        ("SELECT label FROM prices WHERE amount = 100", "high"),
        (
            "SELECT label FROM prices WHERE amount < 2 ORDER BY amount",
            "neg low",
        ),
        ("SELECT id FROM orders WHERE wait = '1 day'", "1"),
        (
            "SELECT id FROM orders WHERE wait::interval > '1 day' ORDER BY id",
            "3",
        ),
        (
            "SELECT placed + wait::interval FROM orders WHERE id = 1",
            "2025-01-03 03:04:05+00",
        ),
        ("SELECT sum(total) FROM orders", "39.75"),
    ];
    check(&db, "main", find);
    let duplicate = on(&db, "main", "INSERT INTO prices VALUES (1.5, 'again')");
    assert!(duplicate.contains("prices_pkey"), "{duplicate}");
    check(
        &db,
        "main",
        &[
            ("INSERT INTO prices VALUES (7.25, 'new')", ""),
            (
                "UPDATE prices SET label = 'LOW' WHERE amount = 1.5 RETURNING label",
                "LOW",
            ),
            (
                "DELETE FROM prices WHERE amount = 100 RETURNING label",
                "high",
            ),
            (
                "SELECT label FROM prices ORDER BY amount",
                "neg LOW mid new",
            ),
            // Now as they were meant to be.
            (
                "ALTER TABLE orders ALTER COLUMN total TYPE NUMERIC(10,2)",
                "",
            ),
            (
                "ALTER TABLE orders ALTER COLUMN wait TYPE INTERVAL USING wait::interval",
                "",
            ),
            ("ALTER TABLE prices ALTER COLUMN amount TYPE NUMERIC", ""),
            (
                "SELECT id, total, wait FROM orders WHERE total = 10.5",
                "1|10.50|1 day",
            ),
            ("SELECT max(wait) FROM orders", "3 mons"),
            ("SELECT label FROM prices WHERE amount = 7.250", "new"),
            (
                "SELECT label FROM prices ORDER BY amount",
                "neg LOW mid new",
            ),
        ],
    );
    let duplicate = on(&db, "main", "INSERT INTO prices VALUES (1.50, 'again')");
    assert!(duplicate.contains("prices_pkey"), "{duplicate}");
    check(&db, "old", find);
}

/// Old floats and new numbers in one `NUMERIC` column are the same values, also where no key is used.
#[test]
fn numbers_of_the_first_release_are_numeric() {
    let (dir, db) = old_database();
    let content = |db: &KvistDb| {
        let view = db.store().read_branch("main").unwrap();
        view.range(None, None).unwrap()
    };
    let before = content(&db);
    check(
        &db,
        "main",
        &[
            ("SELECT DISTINCT pg_typeof(total) FROM orders", "numeric"),
            ("SELECT DISTINCT pg_typeof(amount) FROM prices", "numeric"),
            ("SELECT total / 4 = 2.625 FROM orders WHERE id = 1", "t"),
            ("SELECT total FROM v_join ORDER BY total", "9 10.5 20.25"),
        ],
    );
    drop(db);
    let db = KvistDb::open(dir.path()).unwrap();
    assert!(
        content(&db) == before,
        "opening and reading changes nothing"
    );
    check(
        &db,
        "main",
        &[
            (
                "INSERT INTO orders (user_id, total) VALUES (1, 10.5), (2, 9), (3, 9.00), (3, 0.1), (3, 0.2)",
                "",
            ),
            (
                "SELECT count(*) FROM (SELECT total FROM orders GROUP BY total) x",
                "5",
            ),
            ("SELECT count(DISTINCT total) FROM orders", "5"),
            (
                "SELECT max(n) FROM (SELECT count(*) OVER (PARTITION BY total) n FROM orders) x",
                "3",
            ),
            (
                "SELECT count(*) FROM (SELECT DISTINCT total FROM orders) x",
                "5",
            ),
            (
                "SELECT count(*) FROM (SELECT total FROM orders UNION SELECT 9) x",
                "5",
            ),
            ("SELECT count(*) FROM orders WHERE total = 9", "3"),
            // 10.5 is there twice, 9 three times, and three others once.
            (
                "SELECT count(*) FROM orders a JOIN orders b ON a.total = b.total",
                "16",
            ),
            ("SELECT sum(total) = 0.3 FROM orders WHERE total < 1", "t"),
            // Expressions that are stored with the table.
            ("ALTER TABLE orders ALTER COLUMN total SET DEFAULT 1.25", ""),
            (
                "ALTER TABLE orders ADD CONSTRAINT some CHECK (total <> 7 AND total > 0)",
                "",
            ),
            (
                "ALTER TABLE orders ADD COLUMN twice NUMERIC GENERATED ALWAYS AS (total * 2) STORED",
                "",
            ),
            (
                "CREATE FUNCTION most() RETURNS NUMERIC LANGUAGE sql AS 'SELECT max(total) FROM orders'",
                "",
            ),
            (
                "CREATE VIEW v_total AS SELECT id, total + 1 AS more FROM orders",
                "",
            ),
            (
                "INSERT INTO orders (user_id) VALUES (3) RETURNING total = 1.25, twice = 2.5",
                "t|t",
            ),
            (
                "SELECT twice = 21, most() = 20.25 FROM orders WHERE id = 1",
                "t|t",
            ),
            ("SELECT more = 11.5 FROM v_total WHERE id = 1", "t"),
            ("SELECT DISTINCT pg_typeof(more) FROM v_total", "numeric"),
        ],
    );
    let found = on(&db, "main", "UPDATE orders SET total = 7 WHERE id = 1");
    assert!(found.contains("some"), "{found}");

    // This is another number than the old 1.5, although both are the same float.
    const NEAR: &str = "1.5000000000000000001";
    let near = |sql: &str| on(&db, "main", &sql.replace("NEAR", NEAR));
    for (sql, rows) in [
        ("SELECT NEAR::float8 = 1.5::float8", "t"),
        ("INSERT INTO prices VALUES (NEAR, 'near')", ""),
        ("SELECT label FROM prices WHERE amount = 1.5", "low"),
        ("SELECT label FROM prices WHERE amount = NEAR", "near"),
        (
            "SELECT count(*) FROM prices a JOIN prices b ON a.amount = b.amount",
            "5",
        ),
        (
            "SELECT b.label FROM prices a JOIN prices b ON a.amount = b.amount WHERE a.label = 'low'",
            "low",
        ),
        (
            "SELECT b.label FROM prices a JOIN prices b ON a.amount = b.amount WHERE a.label = 'near'",
            "near",
        ),
        (
            "SELECT count(*) FROM (SELECT amount FROM prices GROUP BY amount) x",
            "5",
        ),
        ("SELECT count(DISTINCT amount) FROM prices", "5"),
    ] {
        assert_eq!(near(sql), rows, "{sql}");
    }
    for sql in [
        "INSERT INTO prices VALUES (1.50, 'again')",
        "INSERT INTO prices VALUES (NEAR, 'again')",
    ] {
        assert!(near(sql).contains("prices_pkey"), "{sql}");
    }
}

/// Several keys at once are made like the first version made them, or not used.
#[test]
fn lists_and_composite_keys_find_the_rows_of_the_first_release() {
    /// `condition` finds what it finds when every row is checked. Returns how many rows that are.
    #[track_caller]
    fn same(db: &KvistDb, branch: &str, table: &str, condition: &str, by_key: bool) -> usize {
        let rows = format!("SELECT * FROM {table} WHERE");
        let plan = on(db, branch, &format!("EXPLAIN {rows} {condition}"));
        assert_eq!(plan.contains("KeyLookup"), by_key, "{condition}: {plan}");
        let found = on(db, branch, &format!("{rows} {condition} ORDER BY 1, 2"));
        let scan = format!("{rows} CASE WHEN {condition} THEN true ELSE false END ORDER BY 1, 2");
        assert_eq!(found, on(db, branch, &scan), "{branch}: {condition}");
        assert!(!found.starts_with("ERROR"), "{condition}: {found}");
        let count = format!("SELECT count(*) FROM {table} WHERE {condition}");
        let count = on(db, branch, &count).parse().unwrap();
        assert_eq!(count == 0, found.is_empty(), "{branch}: {condition}");
        count
    }

    let (_dir, db) = old_database();
    for branch in ["main", "dev"] {
        let total = if branch == "dev" { "11.75" } else { "10.50" };
        for (table, condition, rows) in [
            // Stored as floats.
            ("prices", "amount IN (1.5, 2.750, 7)", 2),
            ("prices", "amount = ANY('{1.5,-3.25,100}')", 3),
            ("prices", "amount = ANY(ARRAY[[100, 2.75], [8, 9]])", 2),
            ("prices", "(amount = 1.5 OR amount = '100')", 2),
            ("orders", &format!("total IN ({total}, 9)"), 2),
            ("orders", &format!("total = ANY('{{{total},20.25}}')"), 2),
            // Stored with a time zone.
            (
                "orders",
                "local IN ('2025-01-02 03:04:05', '2025-01-04 03:04:05')",
                2,
            ),
            ("orders", "local = ANY('{2025-01-03 03:04:05}')", 1),
            ("multi", "a = 1 AND b = 'y'", 1),
            ("multi", "a IN (1, 2) AND b = ANY('{x,y,z}')", 2),
            ("multi", "b IN ('x', 'z') AND c IN (1, 2)", 1),
            // Rows without the last column, and keys that `DROP COLUMN` left elsewhere.
            ("merged", "id IN (1, 2, 3)", 3),
            ("cut", "c IN ('c1', 'c2', 'x')", 2),
            ("moved", "a IN (1, 2)", 2),
        ] {
            assert_eq!(
                same(&db, branch, table, condition, true),
                rows,
                "{condition}"
            );
        }
        // The index is gone.
        assert_eq!(same(&db, branch, "moved", "u IN (2, 3)", false), 2);
        // Numbers are compared with floats as floats, and several can be equal to one.
        let floats = "amount IN (1.5::float8, 100, NULL)";
        assert_eq!(same(&db, branch, "prices", floats, false), 2);
    }

    let by_index = &[
        ("wait IN ('1 day', '2 hours') AND total IN (10.5, 7)", 1),
        ("wait IN ('1 day', '3 months') AND total IN (10.50, 7)", 1),
        ("wait = ANY('{1 day,3 months}')", 2),
    ];
    check(
        &db,
        "main",
        &[
            ("CREATE INDEX orders_wait_total ON orders (wait, total)", ""),
            ("INSERT INTO prices VALUES (7.25, 'new')", ""),
            (
                "UPDATE prices SET label = 'LOW' WHERE amount IN (1.5, 7.25) RETURNING label",
                "LOW LOW",
            ),
            (
                "DELETE FROM prices WHERE amount = ANY('{100,2.75}') RETURNING amount",
                "2.75 100",
            ),
        ],
    );
    assert_eq!(
        same(&db, "main", "prices", "amount IN (1.5, 7.25)", true),
        2
    );
    for (condition, rows) in by_index {
        assert_eq!(same(&db, "main", "orders", condition, true), *rows);
    }
    // Now as they were meant to be. Equal intervals can have different keys.
    check(
        &db,
        "main",
        &[
            (
                "ALTER TABLE orders ALTER COLUMN total TYPE NUMERIC(10,2)",
                "",
            ),
            (
                "ALTER TABLE orders ALTER COLUMN wait TYPE INTERVAL USING wait::interval",
                "",
            ),
            ("ALTER TABLE prices ALTER COLUMN amount TYPE NUMERIC", ""),
        ],
    );
    assert_eq!(
        same(&db, "main", "prices", "amount IN (1.50, 7.25)", true),
        2
    );
    assert_eq!(same(&db, "main", "orders", "total IN (10.5, 9)", true), 2);
    assert_eq!(same(&db, "main", "orders", by_index[2].0, false), 2);
}

/// `DROP COLUMN` left the keys behind the column where they were, even if there is no such column.
#[test]
fn tables_that_lost_a_column_in_the_first_release_still_work() {
    let (_dir, db) = old_database();
    check(
        &db,
        "main",
        &[
            // The only column that the key can be on.
            ("SELECT * FROM cut ORDER BY a", "1|c1 2|c2"),
            ("SELECT a FROM cut WHERE c = 'c2'", "2"),
            ("INSERT INTO cut VALUES (3, 'c3')", ""),
            ("SELECT a FROM cut WHERE c = 'c3'", "3"),
            // The index was on the column that is gone.
            ("SELECT * FROM cut_last ORDER BY a", "1|x|c1 2|y|c2"),
            ("INSERT INTO cut_last VALUES (3, 'z', 'c3')", ""),
            ("SELECT a FROM cut_last WHERE c = 'c1'", "1"),
            // The key is on `u` now, but its entries are those of `c`.
            ("SELECT a FROM moved WHERE u = 3", "2"),
            ("SELECT a FROM moved WHERE c = 'c1'", "1"),
            ("INSERT INTO moved VALUES (3, 'c3', 2)", ""),
            ("SELECT count(*) FROM information_schema.tables", "14"),
            ("ALTER TABLE cut DROP COLUMN a", ""),
            ("DROP TABLE cut_last", ""),
        ],
    );
    for (sql, error) in [
        ("INSERT INTO cut VALUES ('c1')", "cut_c_key"),
        ("INSERT INTO moved VALUES (4, 'c4', 99)", "foreign key"),
        ("DELETE FROM users WHERE id = 3", "foreign key"),
    ] {
        let found = on(&db, "main", sql);
        assert!(found.contains(error), "{sql}: {found}");
    }
}

/// An index that is gone may have left entries behind. A new one with its id does not have them.
#[test]
fn a_new_index_does_not_have_the_entries_of_an_old_one() {
    let db = KvistDb::open_in_memory().unwrap();
    let create = "CREATE TABLE t (a INT PRIMARY KEY, b TEXT, c TEXT UNIQUE, d TEXT UNIQUE)";
    db.execute(create).unwrap();
    db.execute("INSERT INTO t VALUES (1, 'b1', 'c1', 'd1')")
        .unwrap();
    // Drop `c` and `d` like the first version.
    let view = db.store().read_branch("main").unwrap();
    let (key, raw) = view.scan_prefix(TABLES).unwrap().remove(0);
    let mut table: serde_json::Value = serde_json::from_slice(&raw).unwrap();
    table.as_object_mut().unwrap().remove("schema").unwrap();
    table["columns"].as_array_mut().unwrap().truncate(2);
    let rows = view.scan_prefix(b"\x02").unwrap();
    let mut batch = WriteBatch::new("main");
    batch.put(key, serde_json::to_vec(&table).unwrap());
    let row = [Value::Int64(1), Value::Text("b1".into())];
    batch.put(rows[0].0.clone(), encode_row(&row));
    db.store().commit(batch).unwrap();
    check(
        &db,
        "main",
        &[
            ("CREATE UNIQUE INDEX one ON t (b)", ""),
            ("CREATE UNIQUE INDEX two ON t (b)", ""),
            ("INSERT INTO t VALUES (2, 'c1'), (3, 'd1')", ""),
            ("SELECT a FROM t WHERE b = 'd1'", "3"),
        ],
    );
}

/// Branches could be merged once. A merge only copied keys if no row had changed on both sides, so
/// rows of one side could miss the new columns of the other.
#[test]
fn rows_without_the_last_columns_have_nulls_there() {
    let (_dir, db) = old_database();
    let rows = "SELECT * FROM merged ORDER BY id";
    check(
        &db,
        "main",
        &[
            (rows, "1|a|7 2|b|NULL 3|c|NULL"),
            // These only read some of the columns.
            ("SELECT sum(extra), count(extra) FROM merged", "7|1"),
            ("SELECT extra FROM merged WHERE id = 2", "NULL"),
            ("SELECT id FROM merged WHERE extra = 7", "1"),
            (
                "SELECT x, sum(extra) FROM merged GROUP BY x ORDER BY x",
                "a|7 b|NULL c|NULL",
            ),
            ("UPDATE merged SET x = 'B' WHERE id = 2", ""),
            (rows, "1|a|7 2|B|NULL 3|c|NULL"),
        ],
    );
    check(
        &db,
        "main",
        &[("ALTER TABLE merged ADD COLUMN y INT DEFAULT 1", "")],
    );
    check(&db, "main", &[(rows, "1|a|7|1 2|B|NULL|1 3|c|NULL|1")]);

    // More values than columns are of another table.
    let view = db.store().read_branch("main").unwrap();
    let raw = view.scan_prefix(TABLES).unwrap();
    let raw = &(raw.iter().find(|(k, _)| k.ends_with(b"/merged")).unwrap()).1;
    let id = serde_json::from_slice::<serde_json::Value>(raw).unwrap()["id"].clone();
    let prefix = [&b"\x02"[..], &(id.as_u64().unwrap() as u32).to_be_bytes()].concat();
    let mut batch = WriteBatch::new("main");
    let long = vec![Value::Int64(1); 9];
    let key = view.scan_prefix(&prefix).unwrap()[0].0.clone();
    batch.put(key, encode_row(&long));
    db.store().commit(batch).unwrap();
    for sql in [rows, "SELECT sum(extra) FROM merged"] {
        let found = on(&db, "main", sql);
        assert!(found.contains("columns of its table"), "{sql}: {found}");
    }
}

/// A later version stored real numbers in tables of the first one. A new type for the column makes
/// all keys the same.
#[test]
fn numeric_keys_of_two_versions_can_be_made_the_same() {
    let (_dir, db) = old_database();
    let view = db.store().read_branch("main").unwrap();
    let tables = view.scan_prefix(TABLES).unwrap();
    let raw = &(tables
        .iter()
        .find(|(k, _)| k.ends_with(b"/prices"))
        .unwrap())
    .1;
    let id = serde_json::from_slice::<serde_json::Value>(raw).unwrap()["id"].clone();
    let new = Value::Numeric(PgNumeric::parse("7.25").unwrap());
    let key = encode_row_key(id.as_u64().unwrap() as u32, std::slice::from_ref(&new));
    let mut batch = WriteBatch::new("main");
    batch.put(key, encode_row(&[new, Value::Text("new".into())]));
    db.store().commit(batch).unwrap();
    check(
        &db,
        "main",
        &[
            (
                "SELECT label FROM prices ORDER BY amount",
                "neg low mid new high",
            ),
            ("ALTER TABLE prices ALTER COLUMN amount TYPE NUMERIC", ""),
            ("SELECT label FROM prices WHERE amount = 7.25", "new"),
            ("SELECT label FROM prices WHERE amount = 1.5", "low"),
            (
                "SELECT label FROM prices WHERE amount > 2 ORDER BY amount",
                "mid new high",
            ),
            ("SELECT count(*) FROM prices", "5"),
        ],
    );
}

/// A page must have the first rows of the whole result, whatever keys the indexes have.
fn check_pages(db: &KvistDb, state: &str) {
    for (table, order_by, filters) in [
        (
            "prices",
            "amount",
            &["true", "amount > 2", "label > 'm'"][..],
        ),
        ("prices", "amount DESC", &["true", "amount < 50"]),
        ("orders", "total", &["true", "total > 9.5", "user_id = 2"]),
        ("orders", "total DESC", &["true", "id > 2", "user_id = 2"]),
        // Hours have the same order as text and as intervals.
        ("orders", "wait", &["id > 3", "id > 3 AND total < 40"]),
        ("orders", "wait DESC", &["id > 3", "wait = '2 hours'"]),
        ("orders", "user_id, total", &["true", "user_id < 3"]),
        ("orders", "user_id DESC, total DESC", &["true"]),
        ("orders", "user_id, wait DESC", &["id > 3"]),
        (
            "orders",
            "id",
            &["user_id = 2 AND total = 4.5", "user_id = 2 AND total > 20"],
        ),
    ] {
        for filter in filters {
            // Rows that tie may come in any order, so only look at what decides it. One value can
            // be there as two types.
            let columns = (order_by.replace(" DESC", ""))
                .replace("total", "total::numeric(10,2) AS a")
                .replace("amount", "amount::numeric(10,3) AS b")
                .replace("wait", "wait::text::interval AS c");
            let sql = format!("SELECT {columns} FROM {table} WHERE {filter} ORDER BY {order_by}");
            let all = db.execute(&sql).unwrap().remove(0).rows;
            for limit in [1, 2, 5, 13, 200] {
                let page = db
                    .execute(&format!("{sql} LIMIT {limit}"))
                    .unwrap()
                    .remove(0);
                let first = &all[..limit.min(all.len())];
                assert_eq!(page.rows, first, "{state}: {sql} LIMIT {limit}");
            }
        }
    }
}

/// Changes the types of the numbers in the catalog, but no keys.
fn set_types(db: &KvistDb, numeric: &str) {
    let view = db.store().read_branch("main").unwrap();
    let mut batch = WriteBatch::new("main");
    for (key, raw) in view.scan_prefix(TABLES).unwrap() {
        let mut table: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        if !["orders", "prices"].contains(&table["name"].as_str().unwrap()) {
            continue;
        }
        table["schema"] = "public".into();
        for column in table["columns"].as_array_mut().unwrap() {
            if ["total", "amount"].contains(&column["name"].as_str().unwrap()) {
                column["data_type"] = numeric.into();
            }
        }
        batch.put(key, serde_json::to_vec(&table).unwrap());
    }
    db.store().commit(batch).unwrap();
}

/// Later versions wrote real numbers into the indexes that the first one made with floats. Such an
/// index is not in the order of its values.
#[test]
fn pages_of_tables_with_old_keys_have_the_right_rows() {
    let (_dir, db) = old_database();
    let fill = |from: u32| {
        for sql in [
            format!(
                "INSERT INTO orders (user_id, total, wait)
                 SELECT 2 + i % 2, i % 50 * 0.75, (i % 7) || ' hours'
                 FROM generate_series({from}, {from} + 59) i"
            ),
            format!(
                "INSERT INTO prices SELECT i % 60 * 1.25 + {from} * 0.001, 'p' || i
                 FROM generate_series({from}, {from} + 59) i"
            ),
        ] {
            assert_eq!(on(&db, "main", &sql), "");
        }
    };
    check_pages(&db, "as it was");
    fill(1);
    check_pages(&db, "with more old keys");
    for sql in [
        "CREATE INDEX orders_wait ON orders (wait)",
        "CREATE INDEX orders_user_total ON orders (user_id, total)",
        "CREATE INDEX orders_user_wait ON orders (user_id, wait)",
    ] {
        assert_eq!(on(&db, "main", sql), "");
    }
    check_pages(&db, "with more indexes");
    set_types(&db, "Numeric");
    check_pages(&db, "with old keys of another type");
    fill(61);
    check_pages(&db, "with old and new keys");
    set_types(&db, "Float8");
    check_pages(&db, "with old and new keys, as the old type");
    for sql in [
        "ALTER TABLE orders ALTER COLUMN total TYPE NUMERIC(10,2)",
        "ALTER TABLE orders ALTER COLUMN wait TYPE INTERVAL USING wait::interval",
        "ALTER TABLE prices ALTER COLUMN amount TYPE NUMERIC",
    ] {
        assert_eq!(on(&db, "main", sql), "");
    }
    check_pages(&db, "with new keys");
}

/// Joins find the same rows by key as they do by reading all tables. Returns how many of the queries
/// read by key.
fn check_joins(db: &KvistDb, state: &str) -> usize {
    let mut by_key = 0;
    for (from, filters) in [
        (
            "prices a JOIN orders b ON b.total = a.amount",
            &[
                "a.label = 'p6'",
                "a.label IN ('p6', 'p66', 'q')",
                "a.label = 'low'",
            ][..],
        ),
        (
            "prices a LEFT JOIN orders b ON b.total = a.amount",
            &["a.label = 'p6'", "a.label = 'p66'", "a.label = 'neg'"],
        ),
        (
            "orders a JOIN prices b ON b.amount = a.total",
            &["a.id = 9", "a.id = 69", "a.id IN (9, 69)", "a.user_id = 1"],
        ),
        (
            "orders a LEFT JOIN prices b ON b.amount = a.total",
            &["a.id = 9", "a.id = 69"],
        ),
        (
            "orders a JOIN orders b ON b.wait = a.wait",
            &["a.id = 9", "a.id = 69", "a.id = 1"],
        ),
        (
            "orders a, orders b",
            &["b.user_id = a.user_id AND b.total = a.total AND a.id IN (9, 69)"],
        ),
        (
            "users a JOIN orders b ON b.user_id = a.id",
            &[
                "b.total = 4.5",
                "b.total IN (4.5, 9)",
                "b.wait = '2 hours' AND a.id = 1",
                "b.total = 4.5 AND a.id = 2",
            ],
        ),
        ("users a JOIN prices b ON b.amount = 4.5", &["a.id = 1"]),
    ] {
        let (right, right_key) = match from.contains("prices b") {
            true => ("prices", "b.amount"),
            false => ("orders", "b.id"),
        };
        for filter in filters {
            let sql = format!("SELECT count(*), count({right_key}) FROM {from} WHERE {filter}");
            // Tables are read as a whole if the query uses `ctid`.
            let all = on(db, "main", &format!("{sql} AND a.ctid IS NOT NULL"));
            assert_eq!(on(db, "main", &sql), all, "{state}: {sql}");
            assert!(!all.starts_with("ERROR"), "{state}: {sql}: {all}");
            let tracked = format!(
                "BEGIN; SET LOCAL kvist.track_reads = on; {sql};
                 SELECT kvist_register_read_set('q'); COMMIT"
            );
            let results = db.execute(&tracked).unwrap();
            let reads: serde_json::Value =
                serde_json::from_str(&results[3].rows[0][0].to_string()).unwrap();
            // Left out if there are none.
            let scans = reads["full_table_scans"].as_array();
            by_key += usize::from(scans.is_none_or(|s| !s.contains(&right.into())));
        }
    }
    check_targets(db, state);
    by_key
}

/// The same for the rows that `UPDATE ... FROM`, `DELETE ... USING` and `IN (SELECT ...)` look for.
/// `COALESCE` hides the keys, so that the whole table is read.
fn check_targets(db: &KvistDb, state: &str) {
    let mut found = 0;
    for (start, condition, end) in [
        (
            "UPDATE orders b SET user_id = 1 FROM prices a WHERE",
            "b.total = a.amount AND a.label IN ('p6', 'p66')",
            "RETURNING b.id, a.label",
        ),
        (
            "DELETE FROM prices b USING orders a WHERE",
            "b.amount = a.total AND a.id IN (9, 69)",
            "RETURNING b.label, a.id",
        ),
        (
            "UPDATE orders b SET user_id = 1 FROM orders a WHERE",
            "b.user_id = a.user_id AND b.total = a.total AND a.id IN (9, 69)",
            "RETURNING b.id, a.id",
        ),
        (
            "UPDATE orders SET user_id = 1 WHERE",
            "total IN (SELECT amount FROM prices WHERE label IN ('p6', 'p66'))",
            "RETURNING id",
        ),
        (
            "SELECT id FROM orders WHERE",
            "wait IN (SELECT wait FROM orders WHERE id IN (1, 9, 69))",
            "",
        ),
        (
            "SELECT label FROM prices WHERE",
            "amount IN (SELECT total FROM orders WHERE id IN (9, 69))",
            "",
        ),
    ] {
        let run = |condition: &str| {
            let sql = format!("BEGIN; {start} {condition} {end}; ROLLBACK");
            let results = db.execute(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            format!("{:?}", results[1].rows)
        };
        let all = run(&format!("COALESCE({condition}, false)"));
        assert_eq!(run(condition), all, "{state}: {start} {condition}");
        found += usize::from(all != "[]");
    }
    assert!(found > 4, "{state}: only {found} found rows");
}

/// Joins must not look up only one of the keys that equal values have.
#[test]
fn joins_of_tables_with_old_keys_have_the_right_rows() {
    let (_dir, db) = old_database();
    let fill = |from: u32| {
        for sql in [
            format!(
                "INSERT INTO orders (user_id, total, wait)
                 SELECT 2 + i % 2, i % 60 * 0.75, (i % 30) || ' hours'
                 FROM generate_series({from}, {from} + 59) i"
            ),
            // Keys are unique, so the later ones are for other amounts.
            format!(
                "INSERT INTO prices SELECT i % 60 * 0.75 + ({from} / 60) * 22.5, 'p' || i
                 FROM generate_series({from}, {from} + 29) i ON CONFLICT DO NOTHING"
            ),
        ] {
            assert_eq!(on(&db, "main", &sql), "");
        }
    };
    for sql in [
        "CREATE INDEX orders_wait ON orders (wait)",
        "CREATE INDEX orders_user_total ON orders (user_id, total)",
    ] {
        assert_eq!(on(&db, "main", sql), "");
    }
    fill(1);
    assert!(check_joins(&db, "old keys") > 8);
    set_types(&db, "Numeric");
    check_joins(&db, "old keys of another type");
    fill(61);
    check_joins(&db, "old and new keys");
    set_types(&db, "Float8");
    check_joins(&db, "old and new keys, as the old type");
    for sql in [
        "ALTER TABLE orders ALTER COLUMN total TYPE NUMERIC(10,2)",
        "ALTER TABLE orders ALTER COLUMN wait TYPE INTERVAL USING wait::interval",
        "ALTER TABLE prices ALTER COLUMN amount TYPE NUMERIC",
    ] {
        assert_eq!(on(&db, "main", sql), "");
    }
    assert!(check_joins(&db, "new keys") > 8);
}

/// The keys that are there now tell nothing about those of an old snapshot.
#[test]
fn keys_of_old_snapshots_are_checked_there() {
    let (_dir, db) = old_database();
    for sql in [
        "CREATE INDEX orders_user_total ON orders (user_id, total)",
        "INSERT INTO orders (user_id, total, wait)
         SELECT 2 + i % 2, i % 60 * 0.75, ((i % 30) || ' hours')::text
         FROM generate_series(1, 300) i",
    ] {
        assert_eq!(on(&db, "main", sql), "");
    }
    set_types(&db, "Numeric");
    let tick = || std::thread::sleep(Duration::from_millis(20));
    tick();
    let before = on(&db, "main", "SELECT now()");
    let head = db.store().branch_head("main").unwrap().0;
    tick();
    for sql in [
        "ALTER TABLE orders ALTER COLUMN total TYPE NUMERIC(10,2)",
        "ALTER TABLE prices ALTER COLUMN amount TYPE NUMERIC",
    ] {
        assert_eq!(on(&db, "main", sql), "");
    }
    let mut wrong = Vec::new();
    for (pin, as_of) in [
        (String::new(), format!(" AS OF '{before}'")),
        (format!("SET kvist.as_of_commit = {head};"), String::new()),
    ] {
        for (start, condition) in [
            (
                format!("SELECT id FROM orders{as_of} WHERE"),
                "total IN (SELECT 2.25 UNION SELECT 9)",
            ),
            (
                format!("SELECT id FROM orders{as_of} WHERE"),
                "user_id = 2 AND total IN (SELECT 2.25 UNION SELECT 9)",
            ),
            (
                format!("SELECT label FROM prices{as_of} WHERE"),
                "amount IN (SELECT 1.5 UNION SELECT 100)",
            ),
            (
                format!("SELECT b.id FROM prices a JOIN orders{as_of} b ON"),
                "b.total = a.amount + 0.75 AND a.label = 'low'",
            ),
        ] {
            let all = on(
                &db,
                "main",
                &format!("{pin} {start} COALESCE({condition}, false)"),
            );
            assert!(!all.is_empty(), "{start} {condition}");
            if on(&db, "main", &format!("{pin} {start} {condition}")) != all {
                wrong.push(format!("{pin} {start} {condition}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The first release did not round what it stored in `REAL` columns.
#[test]
fn bounds_find_real_values_with_too_many_digits() {
    let (_dir, db) = old_database();
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY, a INT, f FLOAT8)",
        "INSERT INTO plain VALUES (1, 1, 0.123456789), (2, 1, 0.12345679), (3, 1, 0.1), (4, 1, 7),
         (5, 1, -0.123456789), (6, 1, 0.123456781), (7, 1, 0)",
        "CREATE TABLE indexed (id INT PRIMARY KEY, a INT, f FLOAT8)",
        "INSERT INTO indexed SELECT * FROM plain",
        "CREATE INDEX indexed_f ON indexed (f)",
        "CREATE INDEX indexed_af ON indexed (a, f)",
    ] {
        assert_eq!(on(&db, "main", sql), "");
    }
    let view = db.store().read_branch("main").unwrap();
    let mut batch = WriteBatch::new("main");
    for (key, raw) in view.scan_prefix(TABLES).unwrap() {
        let mut table: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        if ["plain", "indexed"].contains(&table["name"].as_str().unwrap()) {
            table["columns"][2]["data_type"] = "Float4".into();
            batch.put(key, serde_json::to_vec(&table).unwrap());
        }
    }
    db.store().commit(batch).unwrap();
    for bound in ["0.123456789", "0.12345679", "0.123456781", "-0.123456789"] {
        for op in ["=", "<", "<=", ">=", ">"] {
            for value in [bound.to_string(), format!("{bound}::float8")] {
                for end in [
                    "ORDER BY f LIMIT 5",
                    "ORDER BY f DESC LIMIT 5",
                    "ORDER BY f",
                ] {
                    for guard in ["", "a = 1 AND"] {
                        let [found, expected] = ["indexed", "plain"].map(|t| {
                            let sql =
                                format!("SELECT id FROM {t} WHERE {guard} f {op} {value} {end}");
                            on(&db, "main", &sql)
                        });
                        assert_eq!(found, expected, "{guard} f {op} {value} {end}");
                    }
                }
            }
        }
    }
    let sql = "SELECT id FROM indexed WHERE a = 1 AND f >= 0.123456789::float8 ORDER BY f LIMIT 5";
    assert_eq!(on(&db, "main", sql), "1 2 4");
}

/// `timestamp` columns used to have the same values as `timestamptz`.
#[test]
fn old_timestamps_have_no_time_zone() {
    let (_dir, db) = old_database();
    let time = "2025-01-02 03:04:05";
    check(
        &db,
        "main",
        &[
            ("SELECT local FROM orders WHERE id = 1", time),
            (
                "SELECT local, placed FROM orders WHERE id = 1",
                &format!("{time}|{time}+00"),
            ),
            (
                "SELECT id FROM orders WHERE local = '2025-01-02 03:04:05'",
                "1",
            ),
            ("SELECT local::text FROM orders WHERE total = 10.5", time),
            ("SELECT min(local) FROM orders", time),
            (
                "SELECT array_agg(local) FROM orders WHERE id = 1",
                &format!("{{\"{time}\"}}"),
            ),
            (
                "SELECT to_json(local) FROM orders WHERE id = 1",
                "\"2025-01-02T03:04:05\"",
            ),
            (
                "SELECT local FROM orders GROUP BY local ORDER BY local LIMIT 1",
                time,
            ),
            (
                "UPDATE orders SET due = NULL WHERE id = 1 RETURNING local",
                time,
            ),
        ],
    );
}

/// Later versions did the same, also in arrays.
#[test]
fn timestamps_of_later_versions_have_no_time_zone_either() {
    let db = KvistDb::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, at TIMESTAMP, ats TIMESTAMP[], tz TIMESTAMPTZ)",
    )
    .unwrap();
    db.execute("INSERT INTO t VALUES (1, now(), NULL, now())")
        .unwrap();
    let old = Value::Timestamp(1_735_787_045_000_000);
    let row = [
        Value::Int64(1),
        old.clone(),
        Value::Array(vec![old.clone(), Value::Null]),
        old,
    ];
    let rows = db.store().read_branch("main").unwrap().scan_prefix(b"\x02");
    let mut batch = WriteBatch::new("main");
    batch.put(rows.unwrap()[0].0.clone(), encode_row(&row));
    db.store().commit(batch).unwrap();
    let time = "2025-01-02 03:04:05";
    let all = format!("{time}|{{\"{time}\",NULL}}|{time}+00");
    check(
        &db,
        "main",
        &[("SELECT at, ats, tz FROM t WHERE id = 1", &all)],
    );
}

/// A table with a row in which a `timestamp` has the tag of a `tsvector`.
fn add_log_with_wrong_tag(db: &KvistDb) {
    db.execute("CREATE TABLE log (uid INT, at TIMESTAMP, tz TIMESTAMPTZ, note TEXT, n INT)")
        .unwrap();
    db.execute("INSERT INTO log VALUES (1, now(), now(), NULL, 5)")
        .unwrap();
    let view = db.store().read_branch("main").unwrap();
    let us = 1_735_787_045_000_000_i64.to_le_bytes();
    let int = |n: i64| [&[2][..], &n.to_le_bytes()].concat();
    let row = [&[5, 0][..], &int(1), &[14], &us, &[7], &us, &[0], &int(5)].concat();
    // The newest table has the last rows.
    let key = view.scan_prefix(b"\x02").unwrap().pop().unwrap().0;
    let mut batch = WriteBatch::new("main");
    batch.put(key, row);
    db.store().commit(batch).unwrap();
}

/// The fast way to insert `now()` into a table without keys gave a `timestamp` the tag of a
/// `tsvector`.
#[test]
fn timestamps_with_the_tag_of_another_type_can_be_read() {
    let db = KvistDb::open_in_memory().unwrap();
    add_log_with_wrong_tag(&db);
    let time = "2025-01-02 03:04:05";
    check(
        &db,
        "main",
        &[
            ("SELECT * FROM log", &format!("1|{time}|{time}+00|NULL|5")),
            ("SELECT sum(n) FROM log", "5"),
            ("SELECT n FROM log WHERE uid = 1", "5"),
            ("SELECT max(at) FROM log", time),
            ("UPDATE log SET n = 6", ""),
            ("SELECT at, n FROM log", &format!("{time}|6")),
        ],
    );
}

/// Aggregates and the inputs of joins are read on several cores, also in a transaction and at an
/// older commit. With `kvist.track_reads` the general executor reads the same rows one by one.
#[test]
fn parallel_scans_read_old_rows_like_other_queries() {
    fn run(session: &mut Session, sql: &str) -> Result<String, String> {
        let results = session.execute_sql(sql).map_err(|e| e.to_string())?;
        Ok(format!("{:?}", results.last().unwrap().rows))
    }
    let (_dir, db) = old_database();
    add_log_with_wrong_tag(&db);
    db.create_branch("old", "main").unwrap();
    db.restore_snapshot("s1", "old").unwrap();

    for (branch, tables) in [("main", 12), ("dev", 11), ("old", 11)] {
        let columns = "SELECT table_name, column_name FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name NOT LIKE 'v\\_%'
            ORDER BY table_name, ordinal_position";
        let columns = on(&db, branch, columns);
        let mut by_table: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (table, column) in columns.split(' ').filter_map(|c| c.split_once('|')) {
            by_table.entry(table).or_default().push(column);
        }
        assert_eq!(by_table.len(), tables, "{branch}: {columns}");

        let mut queries = Vec::new();
        // These leave rows in the old format next to new ones.
        let mut writes = String::from(
            "BEGIN; DELETE FROM merged WHERE id = 3; INSERT INTO merged VALUES (0, 'new', 1)",
        );
        for (t, columns) in &by_table {
            let (first, last) = (columns[0], columns.last().unwrap());
            writes += &format!(
                "; UPDATE {t} SET {last} = {last} WHERE {first} = (SELECT min({first}) FROM {t})"
            );
            let join = format!("SELECT a.*, b.* FROM {t} a JOIN {t} b ON a.{first} = b.{first}");
            queries.push(format!("{join} ORDER BY a.{first}"));
            for c in columns {
                queries.extend([
                    format!("SELECT count(*), count({c}) FROM {t}"),
                    format!("SELECT min({c}), max({c}) FROM {t}"),
                    format!("SELECT sum({c}) FROM {t}"),
                    format!("SELECT array_agg({c}) FROM {t} WHERE {c} IS NOT NULL"),
                    format!("SELECT {c}, count(*) FROM {t} GROUP BY {c}"),
                    format!("{join} WHERE a.{c} IS NOT NULL ORDER BY a.{first}"),
                ]);
            }
        }

        let head = db.store().branch_head(branch).unwrap().0;
        for setup in [
            "SELECT 1",
            "BEGIN",
            "BEGIN ISOLATION LEVEL REPEATABLE READ",
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
            &format!("SET kvist.as_of_commit = {head}"),
            &writes,
        ] {
            let [fast, general] = ["off", "on"].map(|tracked| {
                let mut session = db.session_on(branch).unwrap();
                run(&mut session, &format!("SET kvist.track_reads = {tracked}")).unwrap();
                run(&mut session, setup).unwrap();
                let results = queries.iter().map(|sql| run(&mut session, sql));
                results.collect::<Vec<_>>()
            });
            for (sql, (fast, general)) in queries.iter().zip(fast.iter().zip(&general)) {
                assert_eq!(fast, general, "{branch}: {setup}: {sql}");
            }
            // A failed query would end the transactions. Some types have no `sum`, for example.
            let mut worked = fast.iter().map(Result::is_ok);
            queries.retain(|_| worked.next().unwrap());
            assert!(queries.len() > 150, "{branch}: {setup}: {}", queries.len());
        }
    }

    let times = "2025-01-02 03:04:05|2025-01-04 03:04:05";
    check(
        &db,
        "main",
        &[
            ("BEGIN; SELECT sum(extra), count(extra) FROM merged", "7|1"),
            (
                "BEGIN; UPDATE merged SET x = 'bb' WHERE id = 2;
                 SELECT x, sum(extra) FROM merged GROUP BY x ORDER BY x",
                "a|7 bb|NULL c|NULL",
            ),
            (
                "BEGIN; SELECT a.id, a.extra FROM merged a JOIN merged b ON a.id = b.id ORDER BY 1",
                "1|7 2|NULL 3|NULL",
            ),
            ("BEGIN; SELECT min(local), max(local) FROM orders", times),
            ("BEGIN; SELECT sum(total) FROM orders", "39.75"),
            ("BEGIN; SELECT max(at) FROM log", "2025-01-02 03:04:05"),
        ],
    );
}

/// Reading only some columns of the rows of `table` gives what reading all of them gives. A derived
/// table with `*` reads all.
fn check_column_reads(db: &KvistDb, branch: &str, table: &str) {
    let columns = on(
        db,
        branch,
        &format!(
            "SELECT column_name FROM information_schema.columns WHERE table_name = '{table}'
             ORDER BY ordinal_position"
        ),
    );
    let columns: Vec<&str> = columns.split(' ').collect();
    assert!(columns.len() > 1, "{table}: {columns:?}");
    for (i, c) in columns.iter().enumerate() {
        let other = columns[(i + 1) % columns.len()];
        for query in [
            format!("SELECT {c} FROM {{t}}"),
            format!("SELECT {c} FROM {{t}} WHERE {other} IS NOT NULL"),
            format!("SELECT * FROM {{t}} WHERE {c} IS NULL"),
            format!("SELECT * FROM {{t}} WHERE {c} IS NOT NULL"),
            format!("SELECT * FROM {{t}} WHERE {c} IS NULL OR {c} = {c}"),
            format!("SELECT count(*), count({c}), max({c}) FROM {{t}}"),
            format!("SELECT {c}, count({other}) FROM {{t}} GROUP BY {c} ORDER BY {c}"),
            format!("SELECT {other} FROM {{t}} ORDER BY {c}, {other}"),
            format!("SELECT a.{other} FROM {{t}} a JOIN {{t}} b ON a.{c} = b.{c} ORDER BY 1"),
        ] {
            let some = on(db, branch, &query.replace("{t}", table));
            let all = (query.replace("{t} a", &format!("(SELECT * FROM {table}) a")))
                .replace("{t} b", &format!("(SELECT * FROM {table}) b"))
                .replace("{t}", &format!("(SELECT * FROM {table}) {table}"));
            assert_eq!(some, on(db, branch, &all), "{branch}: {query} of {table}");
        }
    }
}

#[test]
fn some_columns_of_old_rows_are_read_like_all_of_them() {
    let (_dir, db) = old_database();
    db.create_branch("old", "main").unwrap();
    db.restore_snapshot("s1", "old").unwrap();
    for branch in ["main", "dev", "old"] {
        for table in [
            "users", "orders", "prices", "keyless", "types", "docs", "multi", "moved", "cut",
            "cut_last", "merged",
        ] {
            check_column_reads(&db, branch, table);
        }
    }
}

/// The same for rows of each old kind, also with a value that is stored in pages of its own.
#[test]
fn some_columns_of_large_old_rows_are_read_like_all_of_them() {
    let db = KvistDb::open_in_memory().unwrap();
    db.execute(
        "CREATE TABLE big (id INT PRIMARY KEY, at TIMESTAMP, body TEXT, ats TIMESTAMP[], tz TIMESTAMPTZ, extra INT, note TEXT);
         INSERT INTO big SELECT g FROM generate_series(1, 14) g;
         CREATE TABLE log (uid INT, at TIMESTAMP, tz TIMESTAMPTZ, note TEXT, n INT);
         INSERT INTO log VALUES (1, now(), now(), NULL, 5), (2, now(), now(), 'new', 6);",
    )
    .unwrap();
    let view = db.store().read_branch("main").unwrap();
    let rows = view.scan_prefix(b"\x02").unwrap();
    let us = 1_735_787_045_000_000;
    let old = Value::Timestamp(us);
    let mut batch = WriteBatch::new("main");
    // Without the last 0 to 6 columns.
    for (i, (key, _)) in rows[..14].iter().enumerate() {
        let all = [
            Value::Int64(i as i64 + 1),
            old.clone(),
            Value::Text("x".repeat([10, 20_000][i % 2])),
            Value::Array(vec![old.clone(), Value::Null]),
            old.clone(),
            Value::Int64(7),
            Value::Text("n".into()),
        ];
        batch.put(key.clone(), encode_row(&all[..7 - i / 2]));
    }
    // `now()` with the tag of a `tsvector`.
    let int = |n: i64| [&[2][..], &n.to_le_bytes()].concat();
    let us = us.to_le_bytes();
    let row = [&[5, 0][..], &int(1), &[14], &us, &[7], &us, &[0], &int(5)].concat();
    batch.put(rows[14].0.clone(), row);
    db.store().commit(batch).unwrap();

    for table in ["big", "log"] {
        check_column_reads(&db, "main", table);
    }
    let time = "2025-01-02 03:04:05";
    check(
        &db,
        "main",
        &[
            ("SELECT DISTINCT at FROM big WHERE id < 13", time),
            ("SELECT id FROM big WHERE at IS NULL", "13 14"),
            (
                "SELECT count(extra), count(tz), count(*) FROM big",
                "4|6|14",
            ),
            (
                "SELECT id, note, extra FROM big WHERE id IN (2, 4, 6)",
                "2|n|7 4|NULL|7 6|NULL|NULL",
            ),
            (
                "SELECT count(*) FROM (SELECT * FROM big WHERE at = '2025-01-02 03:04:05') b",
                "12",
            ),
            (
                "SELECT length(b.body) FROM (SELECT * FROM big WHERE note = 'n') b",
                "10 20000",
            ),
            ("SELECT at, n FROM log WHERE uid = 1", &format!("{time}|5")),
        ],
    );
}

/// The mark of a column that was not read is no value of a stored row.
#[test]
fn a_damaged_row_is_not_a_row_without_some_columns() {
    let db = KvistDb::open_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a TEXT, b INT); INSERT INTO t VALUES (1)")
        .unwrap();
    let key = db.store().read_branch("main").unwrap();
    let key = key.scan_prefix(b"\x02").unwrap()[0].0.clone();
    let id = [&[2][..], &1_i64.to_le_bytes()].concat();
    let text = [&[4][..], &20_000_u32.to_le_bytes(), &[b'x'; 20_000]].concat();
    for a in [&[0xFF][..], &text] {
        let mut batch = WriteBatch::new("main");
        batch.put(key.clone(), [&[3, 0][..], &id, a, &[0xFF]].concat());
        db.store().commit(batch).unwrap();
        for sql in [
            "SELECT b FROM t",
            "SELECT * FROM t",
            "SELECT * FROM t WHERE b = 1",
            "SELECT * FROM t WHERE id = 1",
            "SELECT max(b) FROM t",
            "UPDATE t SET id = 2",
        ] {
            let found = on(&db, "main", sql);
            assert!(
                found.contains(" tag") || found.contains("corrupt"),
                "{sql}: {found}"
            );
        }
    }
}

/// Put a data file into a backup vault, like every version did.
fn archive(vault: &Path, id: &str, data: &[u8]) {
    std::fs::create_dir_all(vault.join(id).join("pages")).unwrap();
    let mut pages = Vec::new();
    for (i, page) in data.chunks(PAGE_SIZE).enumerate() {
        let hash: String = Sha256::digest(page)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let key = format!("{id}/pages/{}.pg", &hash[..32]);
        std::fs::write(vault.join(&key), page).unwrap();
        pages.push(serde_json::json!({ "page_id": i, "sha256_hex": hash, "object_key": key }));
    }
    let manifest = serde_json::json!({
        "db_id": id, "generation": 2, "total_pages": pages.len(), "pages": pages,
    });
    let raw = serde_json::to_vec(&manifest).unwrap();
    std::fs::write(vault.join(id).join("manifest.json"), raw).unwrap();
}

/// This copies old tables and rows into a database of this version.
#[tokio::test]
async fn a_backup_of_the_first_release_restores_into_a_new_database() {
    let dir = tempfile::tempdir().unwrap();
    let vault = dir.path().join("vault");
    let [data, _] = first_release();
    archive(&vault, "first", &data);
    let manager = KvistDbManager::new(dir.path().join("root")).unwrap();
    manager.create_root_branch("p", "main").await.unwrap();
    let store = manager.get_or_open_store("p").unwrap();
    let restore = |vault: &Path, id: &str| {
        let prepared = manager.prepare_restore("p", id, vault, "main", None)?;
        manager.publish_restore_in_place(&prepared, "main", None)
    };
    let find = || {
        let mut session = kvist_sql::Session::new(store.clone(), "main");
        let sql = "SELECT id, local FROM orders WHERE total = 10.50";
        let rows = session.execute_sql(sql).unwrap().remove(0).rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][1].to_string(), "2025-01-02 03:04:05");
    };
    restore(&vault, "first").unwrap();
    find();
    store.vacuum().unwrap();
    find();

    // Damaged backups are an error, and change nothing.
    let head = store.branch_head("main").unwrap();
    let mut rng = StdRng::seed_from_u64(7);
    for round in 0..40 {
        let vault = dir.path().join(format!("vault{round}"));
        archive(&vault, "bad", &data);
        // Half of the time the list of pages, and otherwise one of them.
        let mut file = vault.join("bad/manifest.json");
        if round % 2 == 0 {
            let pages = std::fs::read_dir(vault.join("bad/pages")).unwrap();
            let mut pages: Vec<_> = pages.map(|p| p.unwrap().path()).collect();
            pages.sort();
            file = pages.choose(&mut rng).unwrap().clone();
        }
        let mut raw = std::fs::read(&file).unwrap();
        let at = rng.random_range(0..raw.len());
        match round / 2 % 4 {
            // Some of the bits only change the generation, or a space.
            0 => raw[at] = 0xFF,
            1 => raw.truncate(at),
            2 => raw.splice(at..at, vec![b'['; 100_000]).for_each(drop),
            _ => raw.clear(),
        }
        std::fs::write(&file, raw).unwrap();
        restore(&vault, "bad").unwrap_err();
        assert_eq!(store.branch_head("main").unwrap(), head, "round {round}");
        std::fs::remove_dir_all(&vault).unwrap();
    }
    find();
}

/// A list of pages that is not of this file.
#[tokio::test]
async fn a_forged_list_of_pages_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let [data, _] = first_release();
    let vault = dir.path().join("vault");
    archive(&vault, "b", &data);
    let path = vault.join("b/manifest.json");
    let good: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let bucket = LocalObjectStore::new(&vault).unwrap();
    let recover = |manifest: &serde_json::Value| {
        std::fs::write(&path, serde_json::to_vec(manifest).unwrap()).unwrap();
        let target = tempfile::tempdir().unwrap();
        kvist_db::cold_recover_from_object_store("b", &bucket, target.path()).map(drop)
    };
    recover(&good).unwrap();
    let max = serde_json::json!(u64::MAX);
    type Change<'a> = &'a dyn Fn(&mut serde_json::Value);
    let forge: [(&str, Change); 7] = [
        ("huge", &|m| m["total_pages"] = max.clone()),
        ("one more", &|m| {
            m["total_pages"] = (data.len() / PAGE_SIZE + 1).into()
        }),
        ("huge page id", &|m| m["pages"][3]["page_id"] = max.clone()),
        ("twice", &|m| m["pages"][3]["page_id"] = 4.into()),
        ("other hash", &|m| {
            m["pages"][3]["sha256_hex"] = m["pages"][5]["sha256_hex"].clone()
        }),
        ("other object", &|m| {
            m["pages"][3]["object_key"] = m["pages"][5]["object_key"].clone()
        }),
        ("outside", &|m| {
            m["pages"][3]["object_key"] = "../../etc/passwd".into()
        }),
    ];
    for (name, change) in forge {
        let mut manifest = good.clone();
        change(&mut manifest);
        assert!(recover(&manifest).is_err(), "{name}");
    }
}

/// Each of them used to be saved, but not read again. After that, no statement worked anymore.
#[test]
fn long_conditions_in_the_catalog_can_be_read_again() {
    // The parser allows a taller tree in a release build. That has to work with the stack of a
    // Tokio worker, but other builds use far more of it.
    let (terms, stack) = match cfg!(debug_assertions) {
        true => (230, 64 << 20),
        false => (950, 2 << 20),
    };
    let thread = std::thread::Builder::new().stack_size(stack);
    let run = thread.spawn(move || use_long_conditions(terms)).unwrap();
    run.join().unwrap();
}

fn use_long_conditions(terms: usize) {
    let dir = tempfile::tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    let any = |column: &str| {
        let terms: Vec<_> = (0..terms).map(|i| format!("{column} = {i}")).collect();
        terms.join(" OR ")
    };
    let sum = vec!["n"; terms].join(" + ");
    db.execute(&format!(
        "CREATE TABLE t (n INT CHECK ({}), m INT GENERATED ALWAYS AS ({sum}) STORED);
         CREATE INDEX part ON t (n) WHERE {};
         CREATE VIEW v AS SELECT n FROM t WHERE {}",
        any("n"),
        any("n"),
        any("n")
    ))
    .unwrap();
    drop(db);
    let db = KvistDb::open(dir.path()).unwrap();
    let total = terms.to_string();
    check(
        &db,
        "main",
        &[
            ("INSERT INTO t VALUES (1)", ""),
            ("SELECT m FROM t", &total),
            ("SELECT n FROM v", "1"),
            ("ALTER TABLE t RENAME COLUMN n TO k", ""),
            ("ALTER TABLE t ADD COLUMN y INT, DROP COLUMN y", ""),
            ("CREATE TYPE old AS ENUM ('a')", ""),
            ("ALTER TYPE old RENAME TO new", ""),
            (
                "SELECT count(*) FROM pg_class WHERE relname IN ('t', 'v')",
                "2",
            ),
            (
                "SELECT count(*) FROM pg_constraint WHERE pg_get_constraintdef(oid) <> ''",
                "1",
            ),
        ],
    );
    let refused = on(&db, "main", "INSERT INTO t VALUES (100000)");
    assert!(refused.contains("check constraint"), "{refused}");
    check(
        &db,
        "main",
        &[
            ("ALTER TABLE t ADD COLUMN x INT", ""),
            ("SELECT k, x FROM t", "1|NULL"),
            ("DROP TABLE t CASCADE", ""),
        ],
    );
}

/// Change entries of the catalog and rows in any way. Statements may fail, but neither panic nor
/// hang, and other branches stay as they are.
#[test]
fn damaged_catalogs_and_rows_are_errors() {
    let [data, wal] = first_release();
    let io = |bytes: &[u8]| {
        let io = Arc::new(SimIo::new());
        kvist_store::StorageIo::write_at(&*io, 0, bytes).unwrap();
        io
    };
    let clock = Arc::new(SimClock::new(10_000_000_000_000));
    let store =
        KvistStore::open_with_io(io(&data), io(&wal), clock, StoreConfig::default()).unwrap();
    let content = || store.read_branch("main").unwrap().range(None, None);
    let all = content().unwrap();
    let is_catalog = |k: &[u8]| k.starts_with(TABLES) || k.starts_with(VIEWS);
    let (catalog, other): (Vec<_>, Vec<_>) = all.iter().cloned().partition(|(k, _)| is_catalog(k));
    let run = |branch: &str, sql: &str| {
        let mut session = kvist_sql::Session::new(store.clone(), branch);
        session.execute_sql(sql).is_ok()
    };
    let statements = [
        "SELECT * FROM orders WHERE total > 1 ORDER BY id",
        "SELECT sum(id), max(local) FROM orders GROUP BY user_id",
        "SELECT * FROM types WHERE id = 1",
        "SELECT * FROM v_cte",
        "SELECT count(*) FROM information_schema.columns",
        "SELECT id FROM docs ORDER BY emb <-> '[0,0,1]' LIMIT 2",
        "SELECT id FROM docs WHERE body @@ 'quick'",
        "SELECT c FROM multi WHERE b = 'x'",
        "INSERT INTO users (email) VALUES ('new@x')",
        "UPDATE orders SET total = 3, user_id = 2",
        "DELETE FROM users WHERE id = 1",
        "ALTER TABLE users ADD COLUMN z INT DEFAULT 3",
        "DROP TABLE prices",
    ];
    let mut failed = 0;
    let seeds = std::env::var("KVIST_FUZZ_SEEDS").map_or(60, |n| n.parse().unwrap());
    for seed in 0..seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        store.create_branch("damaged", "main").unwrap();
        let mut batch = WriteBatch::new("damaged");
        let from = if rng.random_bool(0.6) {
            &catalog
        } else {
            &other
        };
        let (key, value) = from.choose(&mut rng).unwrap();
        let mut value = value.clone();
        let at = rng.random_range(0..=value.len());
        match rng.random_range(0..6) {
            0 if at < value.len() => value[at] ^= 1 << rng.random_range(0..8),
            1 => value.truncate(at),
            2 => value.splice(at..at, vec![b'['; 200_000]).for_each(drop),
            // Another number, such as the one of a column.
            3 => {
                let digits = |b: &u8| b.is_ascii_digit();
                if let Some(d) = (at..value.len()).find(|&i| digits(&value[i])) {
                    value.splice(d..=d, *b"99").for_each(drop);
                }
            }
            4 => value.clone_from(&from.choose(&mut rng).unwrap().1),
            _ => value.splice(at..at, *b"\0\xFF\xFF\xFF\xFF").for_each(drop),
        }
        batch.put(key.clone(), value);
        store.commit(batch).unwrap();
        for sql in statements {
            failed += usize::from(!run("damaged", sql));
        }
        store.delete_branch("damaged").unwrap();
        assert!(content().unwrap() == all, "seed {seed}");
        assert!(run("main", statements[0]), "seed {seed}");
    }
    assert!(failed > 0);
}

/// Changes the type of the column `n` in all tables, but no keys. The first version stored `NUMERIC`
/// as floats. It had no `INTERVAL`: those columns are `TEXT`, also in later versions.
fn set_key_type(db: &KvistDb, n: &str) {
    let view = db.store().read_branch("main").unwrap();
    let mut batch = WriteBatch::new("main");
    for (key, raw) in view.scan_prefix(TABLES).unwrap() {
        let mut table: serde_json::Value = serde_json::from_slice(&raw).unwrap();
        for column in table["columns"].as_array_mut().unwrap() {
            if column["name"] == "n" {
                column["data_type"] = n.into();
            }
        }
        batch.put(key, serde_json::to_vec(&table).unwrap());
    }
    db.store().commit(batch).unwrap();
}

/// Tables with keys as the first release wrote them, and as a later one did after that.
fn tables_with_both_kinds_of_keys() -> (TempDir, KvistDb) {
    let dir = tempfile::tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
    run("CREATE TABLE plain (id INT PRIMARY KEY, g INT, n FLOAT8, w TEXT);
         CREATE INDEX plain_n ON plain (n); CREATE INDEX plain_w ON plain (w);
         CREATE INDEX plain_gn ON plain (g, n); CREATE INDEX plain_wg ON plain (w, g);
         CREATE TABLE one (n FLOAT8 PRIMARY KEY, v INT);
         CREATE TABLE two (g INT, w TEXT, v INT, PRIMARY KEY (g, w));
         CREATE TABLE uni (id INT PRIMARY KEY, g INT, n FLOAT8 UNIQUE, w TEXT, UNIQUE (g, w));
         CREATE UNIQUE INDEX uni_twice ON uni ((n * 2));
         CREATE TABLE refs (id INT PRIMARY KEY, n FLOAT8 REFERENCES one);
         CREATE TABLE gone (id INT PRIMARY KEY, n FLOAT8 REFERENCES one ON DELETE CASCADE ON UPDATE CASCADE);
         CREATE INDEX gone_n ON gone (n);
         CREATE TABLE empty (id INT PRIMARY KEY, g INT, w TEXT,
             FOREIGN KEY (g, w) REFERENCES two ON DELETE SET NULL);
         CREATE INDEX empty_gw ON empty (g, w)");
    // Half of the values are there twice in `plain`, and never where they have to be unique.
    let fill = |from: u32| {
        let to = from + 29;
        let rows = format!("FROM generate_series({from}, {to}) i");
        run(&format!(
            "INSERT INTO plain SELECT i, i % 2, (i % 30 + {from} / 2) * 0.5,
                 (i % 30 + {from} / 2) || ' hours' {rows};
             INSERT INTO one SELECT i * 0.5, i {rows};
             INSERT INTO two SELECT i % 2, i || ' hours', i {rows};
             INSERT INTO uni SELECT i, i % 2, i * 0.5, i || ' hours' {rows};
             INSERT INTO refs SELECT i, i * 0.5 {rows} WHERE i % 5 = 0;
             INSERT INTO gone SELECT i, i * 0.5 {rows} WHERE i % 5 = 1;
             INSERT INTO empty SELECT i, i % 2, i || ' hours' {rows} WHERE i % 5 = 2"
        ));
    };
    fill(1);
    set_key_type(&db, "Numeric");
    fill(31);
    (dir, db)
}

/// What differs between looking rows up by key and reading whole tables.
fn wrong_lookups(db: &KvistDb, state: &str) -> Vec<String> {
    let mut wrong = Vec::new();
    let mut compare = |case: String, found: String, want: String| {
        assert!(!want.starts_with("ERROR"), "{case}: {want}");
        if found != want {
            wrong.push(format!("{state}: {case}: {found:?}, not {want:?}"));
        }
    };
    for value in ["6 + 4", "4 * 2.5", "'10'::text::int"] {
        let want = on(
            db,
            "main",
            &format!("SELECT id FROM plain WHERE CASE WHEN n = {value} THEN true END ORDER BY 1"),
        );
        assert!(!want.is_empty(), "{state}: {value}");
        let value = value.replace("4 ", "q.four ").replace("+ 4", "+ q.four");
        let value = value.replace("'10'", "q.ten");
        let q = format!(
            "SELECT p.id FROM (VALUES (4, '10')) q(four, ten) JOIN plain p ON p.n = {value} ORDER BY 1"
        );
        compare(q.clone(), on(db, "main", &q), want);
    }
    for (table, id, conditions) in [
        (
            "plain",
            "id",
            &[
                "n = 10",
                "n = '10'",
                "n IN (9, 10, 12)",
                "n = ANY('{9,12}')",
                "(n = 9 OR n = 12)",
                "w = '20 hours'",
                "w IN ('18 hours', '24 hours')",
                "g = 0 AND n = 10",
                "g IN (0, 1) AND n IN (9, 10)",
                "w = '20 hours' AND g = 0",
                "n > 13",
                "n < 2",
                "n >= 9 AND n <= 10",
                "n BETWEEN 9 AND 10",
            ][..],
        ),
        (
            "one",
            "v",
            &[
                "n = 5",
                "n = 20",
                "n = '20'",
                "n IN (5, 20)",
                "n = ANY('{5,20}')",
                "n > 14 AND n < 17",
                "n < 1.5",
                "n > 29",
            ],
        ),
        (
            "two",
            "v",
            &[
                "g = 0 AND w = '10 hours'",
                "g = 0 AND w = '40 hours'",
                "g IN (0, 1) AND w IN ('10 hours', '41 hours')",
                "g = 1",
            ],
        ),
        (
            "uni",
            "id",
            &["n = 5", "n = 20", "g = 0 AND w = '40 hours'"],
        ),
    ] {
        for c in conditions {
            let slow = format!("CASE WHEN {c} THEN true ELSE false END");
            let all = on(
                db,
                "main",
                &format!("SELECT {id} FROM {table} WHERE {slow} ORDER BY 1"),
            );
            assert!(!all.is_empty(), "{state}: {c}");
            for begin in ["", "BEGIN; ", "BEGIN ISOLATION LEVEL SERIALIZABLE; "] {
                let q = format!("{begin}SELECT {id} FROM {table} WHERE {c} ORDER BY 1");
                compare(q.clone(), on(db, "main", &q), all.clone());
                let q = format!("{begin}SELECT {id} FROM {table} WHERE {c} ORDER BY 1 LIMIT 50");
                compare(q.clone(), on(db, "main", &q), all.clone());
                // These are computed while the rows are read.
                let q =
                    format!("{begin}SELECT {id} FROM {table} WHERE {c} GROUP BY {id} ORDER BY 1");
                compare(q.clone(), on(db, "main", &q), all.clone());
                let q = format!("{begin}SELECT count(*) FROM {table} WHERE {c}");
                let count = all.split(' ').count().to_string();
                compare(q.clone(), on(db, "main", &q), count);
                let q = format!(
                    "{begin}SELECT x.{id} FROM {table} x JOIN plain y ON y.id = 1
                     WHERE {} ORDER BY 1",
                    c.replace("n ", "x.n ")
                        .replace("g ", "x.g ")
                        .replace("w ", "x.w ")
                );
                compare(q.clone(), on(db, "main", &q), all.clone());
            }
            for size in PART_SIZES {
                let q = format!("SELECT {id} FROM {table} WHERE {c}");
                let found = in_parts(db, "SELECT 1", &q, size).0;
                compare(
                    format!("in parts of {size}: {q}"),
                    sorted(&found),
                    sorted(&all),
                );
            }
            for write in [
                format!("UPDATE {table} SET {id} = {id} + 1000 WHERE {c}"),
                format!("DELETE FROM {table} WHERE {c}"),
                format!("SELECT {id} FROM {table} WHERE {c} FOR UPDATE"),
            ] {
                if write.starts_with("DELETE") && table != "plain" && table != "uni" {
                    continue; // Others reference it.
                }
                let left = format!("SELECT count(*) FROM {table} WHERE {slow}");
                let write = match write.starts_with("SELECT") {
                    true => format!("BEGIN; SELECT count(*) FROM ({write}) x"),
                    // How many there are after it.
                    false if write.starts_with("DELETE") => format!("BEGIN; {write}; {left}"),
                    false => format!(
                        "BEGIN; {write}; SELECT count(*) FROM {table} WHERE {id} < 1000 AND {slow}"
                    ),
                };
                let n = all.split(' ').count().to_string();
                let want = if write.contains("FOR UPDATE") {
                    n
                } else {
                    "0".into()
                };
                compare(write.clone(), on(db, "main", &write), want);
            }
        }
    }
    // A row that is there already, with an old key and with a new one.
    for (i, half) in [(10, "5"), (40, "20")] {
        let g = i % 2;
        for sql in [
            format!("INSERT INTO one VALUES ({half}, 0)"),
            format!("INSERT INTO one SELECT {half} + i * 1000, 0 FROM generate_series(0, 40) i"),
            format!("INSERT INTO two VALUES ({g}, '{i} hours', 0)"),
            format!(
                "INSERT INTO two SELECT {g} + i * 10, '{i} hours', 0 FROM generate_series(0, 40) i"
            ),
            format!("INSERT INTO uni VALUES (999, 7, {half}, 'x')").replace("'x'", "'99 hours'"),
            format!("INSERT INTO uni VALUES (999, {g}, 777, '{i} hours')"),
            format!("UPDATE one SET n = {half} WHERE v = 1"),
            format!("UPDATE two SET w = '{i} hours', g = {g} WHERE v = 1"),
            format!("UPDATE uni SET n = {half} WHERE id = 1"),
            format!("UPDATE uni SET g = {g}, w = '{i} hours' WHERE id = 1"),
            // The value stays as it is, but not what is next to it.
            format!(
                "UPDATE uni SET w = '{i} hours', g = 5 WHERE id = 1; UPDATE uni SET g = 5 WHERE id = {i}"
            ),
        ] {
            let found = on(db, "main", &format!("BEGIN; {sql}"));
            let is_found = found.contains("duplicate key");
            compare(
                sql,
                if is_found { "duplicate".into() } else { found },
                "duplicate".into(),
            );
        }
        for (sql, want) in [
            (
                format!("INSERT INTO one VALUES ({half}, 0) ON CONFLICT DO NOTHING RETURNING v"),
                "".to_string(),
            ),
            (
                format!(
                    "INSERT INTO one VALUES ({half}, 0) ON CONFLICT (n) DO UPDATE SET v = one.v + 1000 RETURNING v"
                ),
                format!("{}", i + 1000),
            ),
            (
                format!(
                    "INSERT INTO uni VALUES (999, 7, {half}, '99 hours') ON CONFLICT (n) DO UPDATE SET g = 9 RETURNING id"
                ),
                format!("{i}"),
            ),
            (
                format!(
                    "INSERT INTO two VALUES ({g}, '{i} hours', 0) ON CONFLICT (g, w) DO UPDATE SET v = -1 RETURNING v"
                ),
                "-1".into(),
            ),
            // References to it.
            (
                format!("INSERT INTO refs VALUES (999, {half}) RETURNING id"),
                "999".into(),
            ),
            (
                format!("INSERT INTO empty VALUES (999, {g}, '{i} hours') RETURNING id"),
                "999".into(),
            ),
            // Rows that are not changed in their key keep it.
            (
                format!("UPDATE one SET v = 0 WHERE v = {i} RETURNING v"),
                "0".into(),
            ),
            (
                format!("UPDATE uni SET id = 999 WHERE id = {i} RETURNING id"),
                "999".into(),
            ),
        ] {
            compare(sql.clone(), on(db, "main", &format!("BEGIN; {sql}")), want);
        }
        // Now with what references it: 10 and 40 have a row in `refs`.
        for delete in [
            format!("DELETE FROM one WHERE v = {i}"),
            format!("UPDATE one SET n = 7777 WHERE v = {i}"),
            // Now the child always has a new key.
            format!(
                "DELETE FROM refs; INSERT INTO refs VALUES (999, {half}); DELETE FROM one WHERE v = {i}"
            ),
        ] {
            let found = on(db, "main", &format!("BEGIN; {delete}"));
            let is_found = found.contains("violates foreign key constraint \"refs_n_fkey\"");
            compare(
                delete,
                if is_found { "referenced".into() } else { found },
                "referenced".into(),
            );
        }
        // 11 and 41 have one in `gone`, and 12 and 42 in `empty`.
        let (c, e) = (i + 1, i + 2);
        for (sql, want) in [
            (
                format!("DELETE FROM one WHERE v = {c}; SELECT count(*) FROM gone WHERE id = {c}"),
                "0",
            ),
            (
                format!(
                    "DELETE FROM gone; INSERT INTO gone VALUES (999, {c} * 0.5);
                     DELETE FROM one WHERE v = {c}; SELECT count(*) FROM gone"
                ),
                "0",
            ),
            (
                format!("UPDATE one SET n = 7777 WHERE v = {c}; SELECT n FROM gone WHERE id = {c}"),
                "7777",
            ),
            (
                format!(
                    "DELETE FROM two WHERE v = {e}; SELECT count(*) FROM empty WHERE id = {e} AND w IS NULL"
                ),
                "1",
            ),
        ] {
            compare(
                sql.clone(),
                on(db, "main", &format!("BEGIN; {sql}")),
                want.into(),
            );
        }
    }
    // The numbers that are there twice have one key of each kind.
    for column in ["n", "w"] {
        let sql = format!("CREATE UNIQUE INDEX twice ON plain ({column})");
        let found = on(db, "main", &format!("BEGIN; {sql}"));
        let is_found = found.contains("could not create unique index");
        compare(
            sql,
            if is_found { "duplicate".into() } else { found },
            "duplicate".into(),
        );
    }
    let sql = "ALTER TABLE refs DROP CONSTRAINT refs_n_fkey;
         ALTER TABLE refs ADD FOREIGN KEY (n) REFERENCES one";
    let found = on(db, "main", &format!("BEGIN; {sql}"));
    compare(sql.into(), found, "".into());
    wrong
}

/// Every lookup finds the rows with both kinds of keys, whichever type the column has now.
#[test]
fn lookups_find_the_keys_of_all_versions() {
    let (_dir, db) = tables_with_both_kinds_of_keys();
    let mut wrong = wrong_lookups(&db, "NUMERIC");
    // An aggregate does not look up all rows with old keys one by one.
    for (condition, plan) in [("n > 13", "SeqScan"), ("n = 10", "IndexScan")] {
        let sql = format!("EXPLAIN SELECT count(*) FROM plain WHERE {condition}");
        let explained = on(&db, "main", &sql);
        assert!(explained.contains(plan), "{sql}: {explained}");
    }
    set_key_type(&db, "Float8");
    wrong.extend(wrong_lookups(&db, "FLOAT8"));
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Changed and deleted rows leave no index entries behind, whichever key they had.
#[test]
fn old_index_entries_go_away_with_their_rows() {
    for n in ["Numeric", "Float8"] {
        let (_dir, db) = tables_with_both_kinds_of_keys();
        // Rows with old keys and new ones get entries of today.
        let index = "CREATE INDEX uni_some ON uni (g) WHERE n > 3; CREATE INDEX uni_n ON uni (n)";
        set_key_type(&db, n);
        assert_eq!(on(&db, "main", index), "");
        let entries = || {
            let view = db.store().read_branch("main").unwrap();
            let mut found = BTreeMap::new();
            for (_, raw) in view.scan_prefix(TABLES).unwrap() {
                let table: serde_json::Value = serde_json::from_slice(&raw).unwrap();
                let id = table["id"].as_u64().unwrap() as u32;
                let start = &index_prefix(id, 0)[..5];
                let count = view.scan_prefix(start).unwrap().len();
                found.insert(table["name"].as_str().unwrap().to_string(), count);
            }
            found
        };
        let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
        let count = |sql: &str| on(&db, "main", sql).parse::<usize>().unwrap();
        for change in [
            "UPDATE plain SET g = 1 - g; UPDATE uni SET id = -id WHERE id % 2 = 0",
            "UPDATE plain SET n = n + 100 WHERE id % 2 = 0; UPDATE uni SET n = -n WHERE id % 3 = 0",
            "DELETE FROM plain WHERE id % 3 = 0; DELETE FROM uni WHERE id % 5 = 0",
            "DELETE FROM plain; DELETE FROM uni",
        ] {
            run(change);
            let found = entries();
            assert_eq!(found["plain"], 4 * count("SELECT count(*) FROM plain"));
            let some = count("SELECT count(*) FROM uni WHERE n > 3");
            assert_eq!(found["uni"], 4 * count("SELECT count(*) FROM uni") + some);
        }
    }
}

fn float_key(bits: u64) -> Vec<u8> {
    [&[0x03][..], &bits.to_be_bytes()].concat()
}

/// Gives all zeros and NaNs the keys that older versions had for `-0` and for a NaN with a sign.
fn use_old_float_keys(db: &KvistDb) -> usize {
    let mut batch = WriteBatch::new("main");
    let mut moved = 0;
    let all = db.store().read_branch("main").unwrap();
    for (key, value) in all.range(None, None).unwrap() {
        for (new, old) in [
            (float_key(1 << 63), float_key(0x7FFF_FFFF_FFFF_FFFF)),
            (
                float_key(0xFFF8_0000_0000_0000),
                float_key(0x0007_FFFF_FFFF_FFFF),
            ),
        ] {
            if let Some(at) = key.windows(9).position(|w| w == new) {
                batch.delete(key.clone());
                batch.put([&key[..at], &old, &key[at + 9..]].concat(), value.clone());
                moved += 1;
            }
        }
    }
    db.store().commit(batch).unwrap();
    moved
}

fn entries_of_old_zeros(db: &KvistDb) -> Vec<(Vec<u8>, Vec<u8>)> {
    let view = db.store().read_branch("main").unwrap();
    let old = float_key(0x7FFF_FFFF_FFFF_FFFF);
    (view.range(None, None).unwrap().into_iter())
        .filter(|(k, _)| k.windows(9).any(|w| w == old))
        .collect()
}

/// Rows that `sql` changes get a new key, and the old one of `-0` stays in all indexes.
fn change_like_older_versions(db: &KvistDb, sql: &str) {
    let before = entries_of_old_zeros(db);
    assert_eq!(on(db, "main", sql), "", "{sql}");
    let mut batch = WriteBatch::new("main");
    for (key, value) in before {
        batch.put(key, value);
    }
    db.store().commit(batch).unwrap();
}

/// Older versions had another key for `-0`, and for a NaN with a sign. They left the entry of `-0`
/// in an index when the row got another value.
#[test]
fn lookups_find_old_keys_of_zero_and_nan() {
    let dir = tempfile::tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
    run("CREATE TABLE one (f FLOAT8 PRIMARY KEY, id INT);
         CREATE TABLE uni (id INT PRIMARY KEY, g INT, f FLOAT8, UNIQUE (g, f));
         CREATE INDEX uni_f ON uni (f);
         CREATE TABLE refs (id INT PRIMARY KEY, f FLOAT8 REFERENCES one);
         INSERT INTO one VALUES (0, 1), ('NaN', 2), (1, 3);
         INSERT INTO uni VALUES (1, 1, 0), (2, 1, 'NaN'), (3, 1, 1), (4, 2, 0);
         INSERT INTO refs VALUES (1, 0), (2, 'NaN')");
    // Two rows of `one`, and three of `uni` in both indexes.
    assert_eq!(use_old_float_keys(&db), 8);
    change_like_older_versions(&db, "UPDATE uni SET f = 5 WHERE id = 4");
    assert_eq!(entries_of_old_zeros(&db).len(), 5);

    const DUPLICATE: &str = "duplicate key value violates unique constraint";
    const REFERENCED: &str = "violates foreign key constraint";
    for (sql, want) in [
        ("SELECT id FROM one WHERE f = 0", "1"),
        ("SELECT id FROM one WHERE f = 'NaN'", "2"),
        (
            "SELECT id FROM one WHERE f IN (0, 1, 'NaN') ORDER BY 1",
            "1 2 3",
        ),
        ("SELECT id FROM one WHERE f >= 0 AND f < 1", "1"),
        ("SELECT id FROM one WHERE f > 0 ORDER BY 1", "2 3"),
        ("SELECT id FROM uni WHERE f = 0", "1"),
        ("SELECT id FROM uni WHERE f = 5", "4"),
        ("SELECT id FROM uni WHERE f = 'NaN'", "2"),
        ("SELECT id FROM uni WHERE f <= 5 ORDER BY 1", "1 3 4"),
        (
            "SELECT count(*) FROM (SELECT id FROM uni WHERE f <= 5 LIMIT 3) x",
            "3",
        ),
        ("SELECT id FROM uni WHERE g = 1 AND f = 0", "1"),
        ("SELECT sum(id) FROM one WHERE f = 0", "1"),
        ("SELECT sum(id) FROM one WHERE f >= 0 AND f < 1", "1"),
        ("SELECT sum(id) FROM one WHERE f > 0", "5"),
        ("SELECT sum(id) FROM uni WHERE f = 0", "1"),
        ("SELECT sum(id) FROM uni WHERE f <= 5", "8"),
        ("SELECT sum(id) FROM uni WHERE f = 'NaN'", "2"),
        (
            "SELECT id FROM uni WHERE g IN (1, 2) AND f IN (0, 5) ORDER BY 1",
            "1 4",
        ),
        (
            "WITH x AS (SELECT 0::float8 AS f UNION SELECT 'NaN')
             SELECT one.id FROM one JOIN x ON one.f = x.f ORDER BY 1",
            "1 2",
        ),
        (
            "WITH x AS (SELECT 0::float8 AS f UNION SELECT 5)
             SELECT uni.id FROM uni, x WHERE uni.f = x.f ORDER BY 1",
            "1 4",
        ),
        ("UPDATE one SET id = 9 WHERE f = 0 RETURNING id", "9"),
        ("UPDATE uni SET g = 9 WHERE f = 'NaN' RETURNING id", "2"),
        ("INSERT INTO one VALUES (0, 9)", DUPLICATE),
        ("INSERT INTO one VALUES ('NaN', 9)", DUPLICATE),
        ("INSERT INTO uni VALUES (9, 1, 0)", DUPLICATE),
        ("INSERT INTO uni VALUES (9, 1, 'NaN')", DUPLICATE),
        // Only a stale entry has this value.
        ("INSERT INTO uni VALUES (9, 2, 0) RETURNING id", "9"),
        ("INSERT INTO refs VALUES (9, 0) RETURNING id", "9"),
        ("INSERT INTO refs VALUES (9, 'NaN') RETURNING id", "9"),
        ("DELETE FROM one WHERE id = 1", REFERENCED),
        ("DELETE FROM one WHERE id = 2", REFERENCED),
    ] {
        for begin in ["", "BEGIN; "] {
            if begin.is_empty() && !sql.starts_with("SELECT") {
                continue;
            }
            let found = on(&db, "main", &format!("{begin}{sql}"));
            let is_right = match want.starts_with(|c: char| c.is_ascii_digit()) {
                true => found == want,
                false => found.contains(want),
            };
            assert!(is_right, "{begin}{sql}: {found:?}, not {want:?}");
        }
    }
}

/// Older versions left the index entry of `-0` behind when its row got another value. An index that
/// has the float after the columns that are looked up then has two entries for the row.
#[test]
fn rows_with_two_index_entries_are_read_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
    run("CREATE TABLE p (g INT PRIMARY KEY);
         CREATE TABLE t (id INT PRIMARY KEY, g INT, f FLOAT8, n INT);
         CREATE INDEX t_gf ON t (g, f);
         CREATE TABLE c (id INT PRIMARY KEY, g INT REFERENCES p ON DELETE CASCADE ON UPDATE CASCADE, f FLOAT8);
         CREATE INDEX c_gf ON c (g, f);
         CREATE TABLE u (id INT PRIMARY KEY, g INT, f FLOAT8, n INT, UNIQUE (g, f));
         CREATE TABLE log (what TEXT);
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN INSERT INTO log VALUES (TG_TABLE_NAME || TG_OP); RETURN NULL; END $$;
         CREATE TRIGGER t_note AFTER UPDATE OR DELETE ON t FOR EACH ROW EXECUTE FUNCTION note();
         CREATE TRIGGER c_note AFTER UPDATE OR DELETE ON c FOR EACH ROW EXECUTE FUNCTION note();
         INSERT INTO p VALUES (1), (2);
         INSERT INTO t SELECT i, 1 + i % 2, 0, 0 FROM generate_series(1, 6) i;
         CREATE TABLE many (id INT PRIMARY KEY, g INT, f FLOAT8);
         CREATE INDEX many_gf ON many (g, f);
         INSERT INTO many SELECT i, i / 100, 0 FROM generate_series(1, 3000) i;
         INSERT INTO c SELECT i, 1 + i % 2, 0 FROM generate_series(1, 6) i;
         INSERT INTO u VALUES (1, 1, 0, 0), (2, 2, 0, 0)");
    assert!(use_old_float_keys(&db) >= 14);
    let old: Vec<_> = {
        let view = db.store().read_branch("main").unwrap();
        let all = view.range(None, None).unwrap().into_iter();
        all.filter(|(k, _)| k.windows(9).any(|w| w == float_key(0x7FFF_FFFF_FFFF_FFFF)))
            .collect()
    };
    run(
        "UPDATE t SET f = id; UPDATE many SET f = -id; UPDATE c SET f = id; UPDATE u SET f = 5; DELETE FROM log",
    );
    let mut batch = WriteBatch::new("main");
    for (key, value) in old {
        batch.put(key, value);
    }
    db.store().commit(batch).unwrap();

    let mut wrong = Vec::new();
    for (sql, want) in [
        ("SELECT id FROM t WHERE g = 2 ORDER BY id", "1 3 5"),
        ("SELECT count(*), sum(f) FROM t WHERE g = 2", "3|9"),
        ("SELECT count(*), sum(f) FROM t WHERE g > 1", "3|9"),
        (
            "SELECT count(*), sum(t.f) FROM p JOIN t ON t.g = p.g + 0 WHERE p.g = 2",
            "3|9",
        ),
        (
            "SELECT count(*), sum(t.f) FROM p LEFT JOIN t ON t.g = p.g * 1.0",
            "6|21",
        ),
        ("SELECT count(*), sum(f) FROM t WHERE g IN (1, 2)", "6|21"),
        (
            "SELECT g, count(*), sum(f) FROM t WHERE g = 2 GROUP BY g",
            "2|3|9",
        ),
        (
            "SELECT count(*), sum(f) FROM t WHERE g = 2 AND f > 0",
            "3|9",
        ),
        (
            "SELECT id FROM t WHERE g IN (1, 2) ORDER BY id",
            "1 2 3 4 5 6",
        ),
        ("SELECT id FROM t WHERE g > 1 ORDER BY id", "1 3 5"),
        (
            "SELECT id FROM t WHERE g = 2 AND f > 0 ORDER BY id",
            "1 3 5",
        ),
        (
            "SELECT count(*) FROM (SELECT id FROM t WHERE g = 2 LIMIT 5) x",
            "3",
        ),
        (
            "SELECT count(*) FROM (SELECT id FROM t WHERE g > 0 LIMIT 50) x",
            "6",
        ),
        (
            "SELECT count(*) FROM (SELECT id FROM t ORDER BY g LIMIT 50) x",
            "6",
        ),
        (
            "SELECT count(*) FROM (SELECT id FROM t ORDER BY g DESC LIMIT 50) x",
            "6",
        ),
        (
            "SELECT count(DISTINCT id) FROM (SELECT id FROM t ORDER BY g LIMIT 3) x",
            "3",
        ),
        (
            "SELECT count(DISTINCT id) FROM (SELECT id FROM t ORDER BY g DESC LIMIT 5) x",
            "5",
        ),
        ("SELECT f FROM t WHERE g = 2 ORDER BY f LIMIT 5", "1 3 5"),
        (
            "SELECT f FROM t WHERE g = 2 ORDER BY f DESC LIMIT 5",
            "5 3 1",
        ),
        (
            "SELECT p.g, t.id FROM p JOIN t ON t.g = p.g WHERE p.g = 2 ORDER BY 2",
            "2|1 2|3 2|5",
        ),
        (
            "SELECT g, (SELECT count(*) FROM t WHERE t.g = p.g) FROM p ORDER BY 1",
            "1|3 2|3",
        ),
        // These stop early.
        (
            "SELECT id FROM many ORDER BY g DESC, f DESC LIMIT 5",
            "3000 2900 2901 2902 2903",
        ),
        (
            "SELECT id FROM many ORDER BY g, f LIMIT 5",
            "99 98 97 96 95",
        ),
        (
            "SELECT count(DISTINCT id) FROM (SELECT id FROM many ORDER BY g LIMIT 20) x",
            "20",
        ),
        (
            "SELECT count(DISTINCT id) FROM (SELECT id FROM many ORDER BY g DESC LIMIT 20) x",
            "20",
        ),
        (
            "SELECT count(DISTINCT id) FROM (SELECT id FROM many WHERE g > 3 ORDER BY g LIMIT 20) x",
            "20",
        ),
        (
            "SELECT count(DISTINCT id) FROM (SELECT id FROM many WHERE g = 7 LIMIT 20) x",
            "20",
        ),
        (
            "SELECT count(DISTINCT id) FROM (SELECT id FROM many WHERE id > 5 AND g < 9 ORDER BY g DESC LIMIT 20) x",
            "20",
        ),
        ("SELECT id FROM t WHERE g = 2 FOR UPDATE", "1 3 5"),
        (
            "UPDATE t SET n = n + 1 WHERE g = 2 RETURNING id, n",
            "1|1 3|1 5|1",
        ),
        (
            "UPDATE t SET n = n + 1 FROM p WHERE t.g = p.g AND p.g = 2 RETURNING id, n",
            "1|1 3|1 5|1",
        ),
        (
            "UPDATE t SET n = 1 WHERE g = 2; SELECT count(*) FROM log",
            "3",
        ),
        (
            "WITH x AS (UPDATE t SET n = 1 WHERE g = 2 RETURNING id) SELECT count(*) FROM x",
            "3",
        ),
        (
            "UPDATE t SET g = 1 WHERE g = 2; SELECT count(*) FROM t WHERE g = 1",
            "6",
        ),
        ("DELETE FROM t WHERE g = 2 RETURNING id", "1 3 5"),
        ("DELETE FROM t WHERE g = 2; SELECT count(*) FROM log", "3"),
        ("DELETE FROM p WHERE g = 2; SELECT count(*) FROM log", "3"),
        (
            "DELETE FROM p WHERE g = 2; SELECT id FROM c ORDER BY id",
            "2 4 6",
        ),
        (
            "UPDATE p SET g = 3 WHERE g = 2; SELECT count(*) FROM log",
            "3",
        ),
        (
            "UPDATE p SET g = 3 WHERE g = 2; SELECT id FROM c WHERE g = 3 ORDER BY id",
            "1 3 5",
        ),
        (
            "INSERT INTO u VALUES (9, 2, 5, 0) ON CONFLICT (g, f) DO UPDATE SET n = u.n + 1 RETURNING id, n",
            "2|1",
        ),
        (
            "INSERT INTO u VALUES (9, 2, 0, 0) ON CONFLICT (g, f) DO NOTHING RETURNING id",
            "9",
        ),
        (
            "INSERT INTO u VALUES (9, 2, 0, 0) ON CONFLICT DO NOTHING; SELECT id FROM u WHERE g = 2 ORDER BY id",
            "2 9",
        ),
    ] {
        for begin in ["BEGIN; ", "BEGIN ISOLATION LEVEL SERIALIZABLE; ", ""] {
            if begin.is_empty() && !sql.starts_with("SELECT") {
                continue;
            }
            let found = on(&db, "main", &format!("{begin}{sql}"));
            if found != want {
                wrong.push(format!("{begin}{sql}: {found:?}, not {want:?}"));
            }
        }
    }
    for sql in [
        "UPDATE t SET n = 1 WHERE g = 2",
        "DELETE FROM t WHERE g = 2",
    ] {
        let results = db.execute_on("main", &format!("BEGIN; {sql}")).unwrap();
        let tag = &results.last().unwrap().command_tag;
        if !tag.ends_with(" 3") {
            wrong.push(format!("{sql}: {tag}"));
        }
    }

    // Arrays can have a `-0` too.
    run(
        "CREATE TABLE arrays (id INT PRIMARY KEY, g INT, a FLOAT8[]);
         CREATE INDEX arrays_ga ON arrays (g, a);
         INSERT INTO arrays SELECT i, i / 100, '{0}' FROM generate_series(1, 3000) i",
    );
    let entries = || {
        let view = db.store().read_branch("main").unwrap();
        view.range(None, None).unwrap()
    };
    let before = entries();
    run("UPDATE arrays SET a = '{1}'");
    let kept: HashSet<_> = entries().into_iter().map(|(k, _)| k).collect();
    let mut batch = WriteBatch::new("main");
    for (key, value) in before {
        if !kept.contains(&key) {
            batch.put(key, value);
        }
    }
    db.store().commit(batch).unwrap();
    for table in ["many", "arrays"] {
        for rest in [
            "WHERE g = 7",
            "WHERE g > 3",
            "WHERE g > 3 ORDER BY g",
            "WHERE g BETWEEN 3 AND 20 ORDER BY g DESC",
            "ORDER BY g",
            "ORDER BY g DESC",
        ] {
            let query = format!("SELECT id FROM {table} {rest}");
            let mut want = Vec::new();
            for id in 1..=3000 {
                let g = id / 100;
                let is_wanted = match rest {
                    r if r.contains("= 7") => g == 7,
                    r if r.contains("> 3") => g > 3,
                    r if r.contains("BETWEEN") => (3..=20).contains(&g),
                    _ => true,
                };
                if is_wanted {
                    want.push(id);
                }
            }
            let (found, _) = in_parts(&db, "SELECT 1", &query, 1);
            let mut found: Vec<i32> = found.split(' ').map(|id| id.parse().unwrap()).collect();
            found.sort();
            if found != want {
                wrong.push(format!(
                    "{query} in parts: {} rows, not {}",
                    found.len(),
                    want.len()
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Compares queries that read the primary key `key` of `table` in parts with ones that can't use it.
/// Every row has another `v`. What differs goes to `wrong`.
fn check_parts(db: &KvistDb, table: &str, key: &[&str], ranges: &[&str], wrong: &mut Vec<String>) {
    for direction in ["ASC", "DESC"] {
        for columns in 0..=key.len() {
            let order = |by: &dyn Fn(&str) -> String| {
                let keys = key[..columns].iter().map(|c| by(c) + " " + direction);
                match columns {
                    0 => String::new(),
                    _ => format!("ORDER BY {}", keys.collect::<Vec<_>>().join(", ")),
                }
            };
            for range in ["true"].iter().chain(ranges) {
                // Rows that tie can come in any order.
                let output = match columns == key.len() {
                    true => "v".to_string(),
                    false => key[..columns.max(1)].join(", "),
                };
                let slow = format!(
                    "SELECT {output} FROM {table} WHERE CASE WHEN {range} THEN true ELSE false END {}",
                    order(&|c| format!("CASE WHEN true THEN {c} END"))
                );
                let mut want = on(db, "main", &slow);
                assert!(
                    !want.is_empty() && !want.starts_with("ERROR"),
                    "{slow}: {want}"
                );
                let query = format!(
                    "SELECT {output} FROM {table} WHERE {range} {}",
                    order(&|c| c.into())
                );
                for setup in ["SELECT 1", "BEGIN"] {
                    for size in PART_SIZES {
                        let mut found = in_parts(db, setup, &query, size).0;
                        if columns == 0 {
                            (found, want) = (sorted(&found), sorted(&want));
                        }
                        if found != want {
                            wrong
                                .push(format!("{setup}, {size}: {query}: {found:?}, not {want:?}"));
                        }
                    }
                }
            }
        }
    }
}

/// Large results are read in the order of the keys, which is not that of the values if there are
/// keys of several versions.
#[test]
fn results_in_parts_have_the_rows_with_old_keys() {
    let dir = tempfile::tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
    run("CREATE TABLE n1 (n FLOAT8 PRIMARY KEY, v INT);
         CREATE TABLE w1 (w TEXT PRIMARY KEY, v INT);
         CREATE TABLE ng (n FLOAT8, g INT, v INT, PRIMARY KEY (n, g));
         CREATE TABLE gn (g INT, n FLOAT8, v INT, PRIMARY KEY (g, n));
         CREATE TABLE wg (w TEXT, g INT, v INT, PRIMARY KEY (w, g));
         CREATE TABLE gw (g INT, w TEXT, v INT, PRIMARY KEY (g, w));
         CREATE TABLE idx (v INT PRIMARY KEY, g INT, n FLOAT8, w TEXT);
         CREATE INDEX idx_n ON idx (n); CREATE INDEX idx_ng ON idx (n, g);
         CREATE INDEX idx_w ON idx (w); CREATE INDEX idx_wg ON idx (w, g);
         CREATE INDEX idx_gn ON idx (g, n); CREATE INDEX idx_gw ON idx (g, w)");
    // Old and new keys take turns.
    let fill = |rest: u32| {
        let rows = format!("FROM generate_series(1, 24) i WHERE i % 2 = {rest}");
        let w = "right('0' || i, 2) || ':00:00'";
        run(&format!(
            "INSERT INTO n1 SELECT i * 0.5, i {rows}; INSERT INTO w1 SELECT {w}, i {rows};
             INSERT INTO ng SELECT i * 0.5, i % 3, i {rows}; INSERT INTO wg SELECT {w}, i % 3, i {rows};
             INSERT INTO gn SELECT i % 3, i * 0.5, i {rows}; INSERT INTO gw SELECT i % 3, {w}, i {rows};
             INSERT INTO idx SELECT i, i % 3, i * 0.5, {w} {rows}"
        ));
    };
    fill(0);
    set_key_type(&db, "Numeric");
    fill(1);

    let mut wrong = Vec::new();
    for n in ["Numeric", "Float8"] {
        set_key_type(&db, n);
        let ns = &["n > 3", "n <= 4", "n >= 3 AND n < 8"][..];
        let ws = &[
            "w > '05:00:00'",
            "w <= '08:00:00'",
            "w >= '03:00:00' AND w < '09:00:00'",
        ][..];
        let gs = &["g > 0", "g <= 1"][..];
        for (table, key, ranges) in [
            ("n1", &["n"][..], ns),
            ("w1", &["w"], ws),
            ("ng", &["n", "g"], ns),
            ("wg", &["w", "g"], ws),
            ("gn", &["g", "n"], gs),
            ("gw", &["g", "w"], gs),
        ] {
            check_parts(&db, table, key, ranges, &mut wrong);
            // The columns hold values of both types.
            let query = format!("SELECT * FROM {table}");
            let (found, streams) = in_parts(&db, "SELECT 1", &query, 1);
            let want = on(&db, "main", &query);
            if sorted(&found) != sorted(&want) {
                wrong.push(format!("{n}: {query}: {found:?}, not {want:?}"));
            }
            if !streams {
                wrong.push(format!("{n}: {query} was not sent in parts"));
            }
        }
        // Values of the other type in expressions.
        for output in [
            "n + 1",
            "n * 0.5",
            "-n",
            "round(n)",
            "abs(n)",
            "n::text",
            "coalesce(n, 0)",
            "CASE WHEN g > 0 THEN n END",
            "greatest(n, 3)",
            "n > 3",
            "w::text",
            "w || 'x'",
            "coalesce(w, '1 hour')",
            "nullif(w, '08:00:00')",
            "CASE WHEN g > 0 THEN w END",
            "least(w, '05:00:00')",
            "w = '08:00:00'",
            "concat(w, n)",
        ] {
            let query = format!("SELECT {output} FROM idx ORDER BY v");
            let found = in_parts(&db, "SELECT 1", &query, 1).0;
            let want = on(&db, "main", &query);
            if found != want {
                wrong.push(format!("{n}: {query}: {found:?}, not {want:?}"));
            }
        }
        for (key, ranges) in [
            (
                &["n"][..],
                &["n > 3", "n >= 3 AND n < 8", "n = 4", "n = 4.5"][..],
            ),
            (
                &["w"],
                &["w > '05:00:00'", "w <= '08:00:00'", "w = '08:00:00'"],
            ),
            (&["n", "g"], &["n <= 4"]),
            (&["w", "g"], &["w >= '03:00:00' AND w < '09:00:00'"]),
            (&["g", "n"], &["g = 1", "g > 0", "g = 1 AND n > 3"]),
            (
                &["g", "w"],
                &["g = 1", "g <= 1", "g = 1 AND w < '08:00:00'"],
            ),
            (&["n", "v"], &["g = 1", "n > 3"]),
            (&["g", "n", "v"], &["g = 1"]),
        ] {
            check_parts(&db, "idx", key, ranges, &mut wrong);
        }
    }

    // The same for `-0.0` and NaN.
    run("CREATE TABLE f1 (f FLOAT8 PRIMARY KEY, v INT);
         CREATE TABLE fg (f FLOAT8, g INT, v INT, PRIMARY KEY (f, g));
         CREATE TABLE gf (g INT, f FLOAT8, v INT, PRIMARY KEY (g, f));
         INSERT INTO f1 VALUES (0, 1), ('NaN', 2), (1, 3), (-1, 4), ('Infinity', 5);
         INSERT INTO fg SELECT f, g, v + 10 * g FROM f1, generate_series(1, 2) g;
         INSERT INTO gf SELECT g, f, v + 10 * g FROM f1, generate_series(1, 2) g;
         CREATE TABLE fx (v INT PRIMARY KEY, g INT, f FLOAT8);
         CREATE INDEX fx_f ON fx (f); CREATE INDEX fx_fg ON fx (f, g);
         CREATE TABLE gx (v INT PRIMARY KEY, g INT, f FLOAT8); CREATE INDEX gx_gf ON gx (g, f);
         INSERT INTO fx SELECT v, g, f FROM gf; INSERT INTO gx SELECT v, g, f FROM gf");
    assert_eq!(use_old_float_keys(&db), 22);
    change_like_older_versions(&db, "UPDATE fx SET f = 0.5 WHERE f = 0 AND g = 2");
    change_like_older_versions(&db, "UPDATE gx SET f = 0.5 WHERE f = 0 AND g = 2");
    let fs = &[
        "f >= 0",
        "f > 0",
        "f <= 0",
        "f < 1",
        "f >= 'NaN'",
        "f >= 0 AND f < 1",
    ][..];
    check_parts(&db, "f1", &["f"], fs, &mut wrong);
    check_parts(&db, "fg", &["f", "g"], fs, &mut wrong);
    check_parts(&db, "gf", &["g", "f"], &["g > 1"], &mut wrong);
    check_parts(&db, "fx", &["f"], fs, &mut wrong);
    check_parts(&db, "fx", &["f", "g"], fs, &mut wrong);
    let gs = &["g > 1", "g = 2", "g = 2 AND f > 0", "g = 1 AND f <= 0"];
    check_parts(&db, "gx", &["g", "f"], gs, &mut wrong);
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );

    // Without old keys, the order of the first column is that of its values.
    run(
        "CREATE TABLE fresh_n (n NUMERIC, g INT, PRIMARY KEY (n, g));
         CREATE TABLE fresh_w (w TEXT, g INT, PRIMARY KEY (w, g));
         CREATE TABLE fresh_gi (g INT, i INTERVAL, PRIMARY KEY (g, i));
         INSERT INTO fresh_gi SELECT i % 3, i * INTERVAL '1 h' FROM generate_series(1, 9) i;
         INSERT INTO fresh_n SELECT i, i FROM generate_series(1, 9) i;
         INSERT INTO fresh_w SELECT i || ' h', i FROM generate_series(1, 9) i;
         CREATE TABLE fresh_i (v INT PRIMARY KEY, g INT, n NUMERIC, w TEXT, i INTERVAL);
         CREATE INDEX fresh_i_n ON fresh_i (n); CREATE INDEX fresh_i_w ON fresh_i (w);
         CREATE INDEX fresh_i_gi ON fresh_i (g, i);
         INSERT INTO fresh_i SELECT i, 1, -i, i || ' h', (i || ' h')::interval
             FROM generate_series(1, 9) i",
    );
    for query in [
        "SELECT g FROM fresh_n ORDER BY n",
        "SELECT g FROM fresh_n WHERE n > 0 ORDER BY n DESC, g DESC",
        "SELECT g FROM fresh_w WHERE w > '0' ORDER BY w, g",
        "SELECT v FROM gw ORDER BY g, w",
        "SELECT v FROM gw WHERE g > 0 ORDER BY g DESC, w DESC",
        "SELECT i FROM fresh_gi",
        "SELECT g, i FROM fresh_gi ORDER BY g, i",
        "SELECT v FROM gn ORDER BY g",
        "SELECT v FROM gn WHERE g >= 0",
        "SELECT v FROM fresh_i ORDER BY n",
        "SELECT v FROM fresh_i WHERE n > -5 ORDER BY n DESC, v DESC",
        "SELECT v FROM fresh_i WHERE w > '2' ORDER BY w",
        "SELECT v FROM fresh_i WHERE g = 1 AND i > '1 h' ORDER BY i",
    ] {
        assert!(in_parts(&db, "SELECT 1", query, 1).1, "{query}");
    }
}

/// Old floats in a `NUMERIC` column are the numbers that they show, not all that round to them.
#[test]
fn old_numbers_are_only_equal_to_themselves() {
    const OLD: &str = "9007199254740992";
    const NEW: &str = "9007199254740993";
    let dir = tempfile::tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
    run(&format!(
        "CREATE TABLE one (n FLOAT8 PRIMARY KEY, v INT);
         CREATE TABLE uni (id INT PRIMARY KEY, n FLOAT8 UNIQUE);
         CREATE TABLE plain (id INT PRIMARY KEY, n FLOAT8);
         CREATE TABLE refs (id INT PRIMARY KEY, n FLOAT8 REFERENCES one);
         INSERT INTO one VALUES ({OLD}, 1), (0.1, 3); INSERT INTO uni VALUES (1, {OLD}), (3, 0.1);
         INSERT INTO plain VALUES (1, {OLD}), (3, 0.1)"
    ));
    set_key_type(&db, "Numeric");
    let mut wrong = Vec::new();
    let mut compare = |sql: &str, want: &str| {
        let found = on(&db, "main", sql);
        let is_right = match want {
            "foreign key" => found.contains("violates foreign key"),
            "duplicate" => found.contains("duplicate key"),
            want => found == want,
        };
        if !is_right {
            wrong.push(format!("{sql}: {found:?}, not {want:?}"));
        }
    };
    for (table, id) in [("one", "v"), ("uni", "id"), ("plain", "id")] {
        let columns = if table == "one" { "(v, n)" } else { "(id, n)" };
        if table != "plain" {
            let insert = |n: &str| format!("BEGIN; INSERT INTO {table} {columns} VALUES (9, {n})");
            compare(&insert(OLD), "duplicate");
            compare(&insert("0.1"), "duplicate");
            compare(&insert(NEW), "");
            for action in ["NOTHING", &format!("UPDATE SET {id} = 99")] {
                let sql = format!("{} ON CONFLICT (n) DO {action} RETURNING {id}", insert(NEW));
                compare(&sql, "9");
            }
        }
        let both = format!("BEGIN; INSERT INTO {table} {columns} VALUES (2, {NEW});");
        for (n, row) in [(OLD, "1"), (NEW, "2"), ("0.1", "3")] {
            for condition in [
                format!("n = {n}"),
                format!("n IN ({n}, 5)"),
                format!("n >= {n} AND n <= {n}"),
                format!("CASE WHEN n = {n} THEN true ELSE false END"),
            ] {
                compare(
                    &format!("{both} SELECT {id} FROM {table} WHERE {condition}"),
                    row,
                );
                for change in [
                    format!("DELETE FROM {table}"),
                    format!("UPDATE {table} SET {id} = {id}"),
                ] {
                    let sql = format!("{both} {change} WHERE {condition} RETURNING {id}");
                    compare(&sql, row);
                }
                compare(
                    &format!(
                        "{both} SELECT b.id FROM {table} a JOIN plain b ON b.n = a.n WHERE {}",
                        condition.replace("n ", "a.n ")
                    ),
                    if row == "2" && table != "plain" {
                        ""
                    } else {
                        row
                    },
                );
            }
        }
        compare(
            &format!("{both} SELECT count(*) FROM (SELECT n FROM {table} GROUP BY n) x"),
            "3",
        );
    }
    compare(&format!("BEGIN; INSERT INTO refs VALUES (1, {OLD})"), "");
    compare(
        &format!("BEGIN; INSERT INTO refs VALUES (1, {NEW})"),
        "foreign key",
    );
    let both = format!("BEGIN; INSERT INTO one VALUES ({NEW}, 2); INSERT INTO refs VALUES (1,");
    for (child, parent, want) in [
        (OLD, "1", "foreign key"),
        (OLD, "2", ""),
        (NEW, "1", ""),
        (NEW, "2", "foreign key"),
    ] {
        compare(
            &format!("{both} {child}); DELETE FROM one WHERE v = {parent}"),
            want,
        );
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// A join drops rows without a match while it reads the table. Old values match new ones that are
/// stored as another type.
#[test]
fn joins_that_read_whole_tables_match_old_and_new_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
    run("CREATE TABLE big (id INT PRIMARY KEY, n FLOAT8, w TEXT)");
    // Each value is there twice, and in both halves.
    let fill = |from: u32| {
        run(&format!(
            "INSERT INTO big SELECT i, (i % 100) * 0.1, (i % 100) || ' hours'
             FROM generate_series({from}, {from} + 199) i"
        ));
    };
    fill(1);
    set_key_type(&db, "Numeric");
    fill(201);
    for n in ["Numeric", "Float8"] {
        set_key_type(&db, n);
        // Few old rows, few new ones, or both on the left.
        for left in ["a.id <= 30", "a.id > 370", "a.id BETWEEN 186 AND 215"] {
            for join in ["JOIN", "LEFT JOIN"] {
                for on_columns in ["b.n = a.n", "b.w = a.w", "b.w = a.w AND b.n = a.n"] {
                    let sql = format!(
                        "SELECT count(*), count(b.id) FROM big a {join} big b ON {on_columns}
                         WHERE {left}"
                    );
                    let all = on(&db, "main", &format!("{sql} AND a.ctid IS NOT NULL"));
                    assert_eq!(on(&db, "main", &sql), all, "{n}: {sql}");
                    if n == "Numeric" {
                        assert_eq!(all, "120|120", "{sql}");
                    }
                }
            }
        }
    }
}

/// Other sessions must notice a row with old values that is moved to other keys.
#[test]
fn moved_rows_with_old_values_are_seen_by_other_sessions() {
    // What the first session does, what the other one does with a row of an older version, and what
    // to count after that, with how many there may be.
    let cases = [
        (
            "DELETE FROM two WHERE v = 12",
            "UPDATE empty SET g = 1 WHERE id = 12",
            "SELECT count(*) FROM empty e LEFT JOIN two t ON t.g = e.g AND t.n = e.n
             WHERE t.v IS NULL",
            0,
        ),
        (
            "INSERT INTO pair VALUES (999, 5, 2.5)",
            "UPDATE pair SET g = 5 WHERE id = 1",
            "SELECT count(*) FROM pair WHERE g = 5",
            1,
        ),
    ];
    let mut wrong = Vec::new();
    for n in ["Numeric", "Float8"] {
        for (first, other, count, most) in cases {
            for order in [[0, 1], [1, 0]] {
                let dir = tempfile::tempdir().unwrap();
                let db = KvistDb::open(dir.path()).unwrap();
                let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
                run(
                    "CREATE TABLE two (g INT, n FLOAT8, v INT, PRIMARY KEY (g, n));
                     CREATE TABLE pair (id INT PRIMARY KEY, g INT, n FLOAT8, UNIQUE (g, n));
                     CREATE TABLE empty (id INT PRIMARY KEY, g INT, n FLOAT8,
                         FOREIGN KEY (g, n) REFERENCES two)",
                );
                if n == "Float8" {
                    set_key_type(&db, "Numeric");
                }
                run("INSERT INTO two VALUES (0, 1.5, 11), (1, 1.5, 12);
                     INSERT INTO pair VALUES (1, 0, 2.5);
                     INSERT INTO empty VALUES (12, 0, 1.5)");
                set_key_type(&db, n);
                let mut sessions = [0, 1].map(|_| Session::new(db.store().clone(), "main"));
                let mut execute = |i: usize, sql: &str| {
                    let done = sessions[i].execute_sql(sql);
                    done.map(drop).map_err(|e| e.to_string())
                };
                let mut done = Vec::new();
                for (i, sql) in [(0, first), (1, other)] {
                    execute(i, "SET lock_timeout = '50ms'").unwrap();
                    execute(i, "BEGIN").unwrap();
                    done.push(execute(i, sql));
                }
                for i in order {
                    match done[i].is_ok() {
                        true => done[i] = execute(i, "COMMIT"),
                        false => execute(i, "ROLLBACK").unwrap(),
                    }
                }
                let found: i64 = on(&db, "main", count).parse().unwrap();
                if found > most || done.iter().all(Result::is_err) {
                    wrong.push(format!(
                        "{n} {order:?}: {first} / {other}: {found} {done:?}"
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Keys that are checked at the end of a statement or transaction, keys in which `NULL` counts as a
/// value, and foreign keys with a list of columns to another schema.
#[test]
fn deferred_and_other_new_keys_find_old_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
    run("CREATE SCHEMA s;
         CREATE TABLE late (id INT PRIMARY KEY, n FLOAT8 UNIQUE DEFERRABLE INITIALLY DEFERRED,
             w TEXT UNIQUE DEFERRABLE);
         CREATE TABLE late_pk (n FLOAT8 PRIMARY KEY DEFERRABLE, id INT);
         CREATE TABLE nulls (id INT PRIMARY KEY, g INT, n FLOAT8, w TEXT,
             UNIQUE NULLS NOT DISTINCT (g, n), UNIQUE NULLS NOT DISTINCT (w, g));
         CREATE TABLE s.par (g INT, n FLOAT8, id INT, PRIMARY KEY (g, n));
         CREATE TABLE child (id INT PRIMARY KEY, g INT, n FLOAT8,
             FOREIGN KEY (g, n) REFERENCES s.par ON DELETE SET NULL (n))");
    // The first row has old keys, and the second one those of a later version.
    for id in [1, 2] {
        run(&format!(
            "INSERT INTO late VALUES ({id}, {id}, '{id} hours');
             INSERT INTO late_pk VALUES ({id}, {id});
             INSERT INTO nulls VALUES ({id}, NULL, {id}, '{id} hours');
             INSERT INTO s.par VALUES (1, {id}, {id}); INSERT INTO child VALUES ({id}, 1, {id})"
        ));
        set_key_type(&db, "Numeric");
    }
    const DUPLICATE: &str = "duplicate key value violates unique constraint";
    const FOREIGN: &str = "violates foreign key constraint";
    let mut wrong = Vec::new();
    for n in ["Numeric", "Float8"] {
        set_key_type(&db, n);
        for v in [1, 2] {
            let late = format!("INSERT INTO late VALUES (9, {v}, '99 hours')");
            for (sql, want) in [
                (format!("{late}; COMMIT"), DUPLICATE),
                (format!("{late}; SET CONSTRAINTS ALL IMMEDIATE"), DUPLICATE),
                (format!("SET CONSTRAINTS ALL IMMEDIATE; {late}"), DUPLICATE),
                (
                    format!(
                        "{late}; DELETE FROM late WHERE id = {v}; SET CONSTRAINTS ALL IMMEDIATE"
                    ),
                    "",
                ),
                (
                    format!("UPDATE late SET n = {v} WHERE id = 3 - {v}; COMMIT"),
                    DUPLICATE,
                ),
                (
                    "UPDATE late SET n = 3 - n; SET CONSTRAINTS ALL IMMEDIATE".into(),
                    "",
                ),
                (
                    format!("INSERT INTO late VALUES (9, 99, '{v} hours')"),
                    DUPLICATE,
                ),
                (
                    format!("INSERT INTO late VALUES (9, 99, '{v} hours'), (10, 100, '98 hours')"),
                    DUPLICATE,
                ),
                (format!("INSERT INTO late_pk VALUES ({v}, 9)"), DUPLICATE),
                ("UPDATE late_pk SET n = 3 - n".into(), ""),
                (
                    format!("UPDATE late_pk SET n = {v} WHERE id = 3 - {v}"),
                    DUPLICATE,
                ),
                (format!("SELECT id FROM late_pk WHERE n = {v}"), "="),
                (
                    format!("INSERT INTO nulls VALUES (9, NULL, {v}, '99 hours')"),
                    DUPLICATE,
                ),
                (
                    format!("INSERT INTO nulls VALUES (9, NULL, 99, '{v} hours')"),
                    DUPLICATE,
                ),
                (
                    format!("INSERT INTO nulls VALUES (9, 1, {v}, '{v} hours')"),
                    "",
                ),
                (format!("INSERT INTO child VALUES (9, 1, {v})"), ""),
                (format!("INSERT INTO child VALUES (9, 1, {v}.5)"), FOREIGN),
                (
                    format!(
                        "DELETE FROM s.par WHERE id = {v};
                         SELECT id FROM child WHERE g = 1 AND n IS NULL"
                    ),
                    "=",
                ),
            ] {
                let found = on(&db, "main", &format!("BEGIN; {sql}"));
                let is_right = match want {
                    "" => found.is_empty(),
                    "=" => found == v.to_string(),
                    want => found.contains(want),
                };
                if !is_right {
                    wrong.push(format!("{n}: {sql}: {found:?}, not {want:?}"));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Statements do the same with rows of the first version as with new ones, also if they come upon
/// rows that they have changed themselves.
#[test]
fn random_writes_do_the_same_with_old_rows() {
    let tables = |n: &str| {
        format!(
            "CREATE TABLE par (id INT PRIMARY KEY, g INT, n {n} UNIQUE, w TEXT, UNIQUE (g, w));
             CREATE TABLE pair (n {n}, w TEXT, id INT, PRIMARY KEY (w, n));
             CREATE TABLE child (id INT PRIMARY KEY, g INT, w TEXT, n {n}
                 REFERENCES par (n) ON DELETE SET NULL ON UPDATE CASCADE,
                 FOREIGN KEY (g, w) REFERENCES par (g, w) ON DELETE CASCADE ON UPDATE CASCADE);
             INSERT INTO par SELECT i, i % 3, i * 0.5, i || ' hours' FROM generate_series(1, 90) i;
             INSERT INTO pair SELECT i * 0.5, (i % 9) || ' hours', i FROM generate_series(1, 90) i;
             INSERT INTO child SELECT i, i % 3, i || ' hours', i * 0.5
                 FROM generate_series(1, 90) i"
        )
    };
    for seed in 0..12 {
        let mut rng = StdRng::seed_from_u64(seed);
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [old, new] = [0, 1].map(|i| KvistDb::open(dirs[i].path()).unwrap());
        assert_eq!(on(&old, "main", &tables("FLOAT8")), "");
        set_key_type(&old, "Numeric");
        assert_eq!(on(&new, "main", &tables("NUMERIC")), "");
        for step in 0..60 {
            let mut id = 1000 + step * 100;
            let rows: Vec<String> = (0..[1, 3, 30][rng.random_range(0..3)])
                .map(|_| {
                    id += 1;
                    let [n, w] = [0, 1].map(|_| rng.random_range(1..120));
                    format!("({id}, {}, {n} * 0.5, '{w} hours')", w % 3)
                })
                .collect();
            let rows = rows.join(", ");
            let [i, j] = [0, 1].map(|_| rng.random_range(1..100));
            let sql = match rng.random_range(0..10) {
                0 => format!("INSERT INTO par VALUES {rows}"),
                1 => format!("INSERT INTO par VALUES {rows} ON CONFLICT DO NOTHING RETURNING id"),
                2 => format!(
                    "INSERT INTO par VALUES {rows}
                     ON CONFLICT (n) DO UPDATE SET n = par.n + 200, g = 7 RETURNING id"
                ),
                3 => format!(
                    "INSERT INTO par VALUES {rows}
                     ON CONFLICT (g, w) DO UPDATE SET w = 'more ' || par.w RETURNING id"
                ),
                4 => format!(
                    "INSERT INTO pair SELECT n, w, id FROM (VALUES {rows}) x (id, g, n, w)
                     ON CONFLICT (w, n) DO UPDATE SET id = -pair.id RETURNING id"
                ),
                5 => format!("UPDATE par SET n = {j} * 0.5 WHERE id = {i} RETURNING id"),
                6 => format!("UPDATE par SET g = g + 10 WHERE n BETWEEN {i} AND {j} * 0.5"),
                7 => format!("DELETE FROM par WHERE id % 40 = {i} % 40"),
                8 => format!("INSERT INTO child VALUES ({id}, {i} % 3, '{i} hours', {j} * 0.5)"),
                _ => format!("DELETE FROM par WHERE n > {i} * 0.5 AND g < 3 AND id > {j}"),
            };
            for sql in [
                &*sql,
                "SELECT id, g, n::float8, w FROM par ORDER BY id",
                "SELECT id, n::float8, w FROM pair ORDER BY id",
                "SELECT id, g, n::float8, w FROM child ORDER BY id",
            ] {
                let [a, b] = [&old, &new].map(|db| on(db, "main", sql));
                assert_eq!(a, b, "seed {seed}, step {step}: {sql}");
            }
        }
    }
}

/// More deleted parents than are looked up one by one, and children with old values.
#[test]
fn many_parents_find_their_old_children() {
    let dir = tempfile::tempdir().unwrap();
    let db = KvistDb::open(dir.path()).unwrap();
    let run = |sql: &str| assert_eq!(on(&db, "main", sql), "", "{sql}");
    run("CREATE TABLE par (w TEXT, n FLOAT8, PRIMARY KEY (w, n));
         CREATE TABLE child (id INT PRIMARY KEY, w TEXT, n FLOAT8,
             FOREIGN KEY (w, n) REFERENCES par ON DELETE CASCADE);
         INSERT INTO par SELECT i || ' hours', i * 0.5 FROM generate_series(1, 300) i;
         INSERT INTO child SELECT i, i || ' hours', i * 0.5 FROM generate_series(1, 300) i");
    for n in ["Numeric", "Float8"] {
        set_key_type(&db, n);
        let sql = "BEGIN; DELETE FROM par WHERE n <= 100; SELECT count(*), min(id) FROM child";
        assert_eq!(on(&db, "main", sql), "100|201", "{n}");
    }
}

/// Two early versions could merge a branch in which a column got another type, but not its rows. The
/// column then has texts and intervals. It can be read, and `ALTER TABLE` makes all of them the same.
#[test]
fn a_column_with_texts_and_intervals_can_be_repaired() {
    let mut wrong = Vec::new();
    for (now, other) in [("INTERVAL", "TEXT"), ("TEXT", "INTERVAL")] {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [mixed, right] = [0, 1].map(|i| KvistDb::open(dirs[i].path()).unwrap());
        let create = |w: &str| {
            format!(
                "CREATE TABLE plain (id INT PRIMARY KEY, g INT, w {w});
                 CREATE INDEX plain_w ON plain (w); CREATE INDEX plain_gw ON plain (g, w);
                 CREATE TABLE par (w {w} PRIMARY KEY, id INT);
                 CREATE TABLE uni (id INT PRIMARY KEY, g INT, w {w}, UNIQUE (g, w))"
            )
        };
        let fill = |from: u32| {
            let rows = format!(
                "SELECT i, i % 2, i * INTERVAL '1 h' AS w FROM generate_series({from}, {from} + 9) i"
            );
            format!(
                "INSERT INTO plain {rows}; INSERT INTO uni {rows};
                 INSERT INTO par SELECT w, i FROM ({rows}) x"
            )
        };
        assert_eq!(on(&mixed, "main", &create(other)), "");
        assert_eq!(on(&mixed, "main", &fill(1)), "");
        // What the merge did.
        let view = mixed.store().read_branch("main").unwrap();
        let mut batch = WriteBatch::new("main");
        for (key, raw) in view.scan_prefix(TABLES).unwrap() {
            let mut table: serde_json::Value = serde_json::from_slice(&raw).unwrap();
            for column in table["columns"].as_array_mut().unwrap() {
                if column["name"] == "w" {
                    column["data_type"] = if now == "TEXT" { "Text" } else { "Interval" }.into();
                }
            }
            batch.put(key, serde_json::to_vec(&table).unwrap());
        }
        mixed.store().commit(batch).unwrap();
        assert_eq!(on(&mixed, "main", &fill(11)), "");
        for sql in [create(now), fill(1), fill(11)] {
            assert_eq!(on(&right, "main", &sql), "");
        }

        for query in [
            "SELECT * FROM plain",
            "SELECT w FROM par",
            "SELECT w, id FROM uni",
            "SELECT w::text, coalesce(w, '1 h'), CASE WHEN g >= 0 THEN w END FROM plain",
        ] {
            let want = sorted(&on(&right, "main", query));
            assert_eq!(want.split(' ').count(), 20);
            assert_eq!(sorted(&on(&mixed, "main", query)), want, "{now}: {query}");
            for size in PART_SIZES {
                let (found, streams) = in_parts(&mixed, "SELECT 1", query, size);
                assert_eq!(sorted(&found), want, "{now}, {size}: {query}");
                let has_exprs = query.contains("coalesce");
                assert!(streams || size > 1 || has_exprs, "{now}: {query}");
            }
        }

        for table in ["plain", "par", "uni"] {
            let sql = format!("ALTER TABLE {table} ALTER COLUMN w TYPE {now}");
            assert_eq!(on(&mixed, "main", &sql), "");
        }
        // The same keys and rows as in a table that never had others.
        let content = |db: &KvistDb| {
            let view = db.store().read_branch("main").unwrap();
            let mut found = BTreeMap::new();
            for (_, raw) in view.scan_prefix(TABLES).unwrap() {
                let table: serde_json::Value = serde_json::from_slice(&raw).unwrap();
                let id = table["id"].as_u64().unwrap() as u32;
                let rows = [&index_prefix(id, 0)[..5], &encode_row_key(id, &[])[..]]
                    .map(|start| view.scan_prefix(start).unwrap());
                found.insert(table["name"].as_str().unwrap().to_string(), rows);
            }
            found
        };
        let (found, want) = (content(&mixed), content(&right));
        for (table, rows) in &want {
            assert!(rows.iter().map(Vec::len).sum::<usize>() >= 20, "{table}");
            if found[table] != *rows {
                wrong.push(format!("{now}: {table}: {:?}, not {rows:?}", found[table]));
            }
        }
        for sql in [
            "SELECT id FROM plain WHERE w = '05:00:00'",
            "SELECT id FROM plain WHERE g = 1 AND w = '15:00:00'",
            "SELECT id FROM par WHERE w IN ('05:00:00', '15:00:00') ORDER BY id",
            "SELECT id FROM par ORDER BY w",
            "SELECT id FROM plain ORDER BY g, w LIMIT 15",
            "SELECT count(*) FROM plain a JOIN par b ON a.w = b.w",
            "SELECT count(DISTINCT w) FROM uni",
            "INSERT INTO par VALUES ('05:00:00', 99)",
            "INSERT INTO uni VALUES (99, 1, '15:00:00')",
        ] {
            let [found, want] = [&mixed, &right].map(|db| on(db, "main", sql));
            if found != want {
                wrong.push(format!("{now}: {sql}: {found:?}, not {want:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// One statement moves a row with an old key and lets another row reference that key.
#[test]
fn moved_parents_with_old_keys_are_gone() {
    let mut wrong = Vec::new();
    for action in [
        "NO ACTION",
        "RESTRICT",
        "CASCADE",
        "SET NULL",
        "SET DEFAULT",
    ] {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [old, new] = [0, 1].map(|i| KvistDb::open(dirs[i].path()).unwrap());
        for (db, n) in [(&old, "FLOAT8"), (&new, "NUMERIC")] {
            let sql = format!(
                "CREATE TABLE t (n {n} PRIMARY KEY, id INT,
                     p {n} REFERENCES t ON UPDATE {action} ON DELETE {action});
                 INSERT INTO t SELECT i, i FROM generate_series(1, 4) i"
            );
            assert_eq!(on(db, "main", &sql), "");
        }
        set_key_type(&old, "Numeric");
        let all = "SELECT id, n::float8, p::float8 FROM t ORDER BY id, n::float8";
        for [moved, child] in [[1, 2], [2, 1], [4, 1], [1, 4]] {
            for sql in [
                format!(
                    "UPDATE t SET n = CASE id WHEN {moved} THEN 10 ELSE n END,
                         p = CASE id WHEN {child} THEN {moved} END"
                ),
                format!(
                    "INSERT INTO t VALUES ({child}, 7, {moved}),
                         ({moved}, 8, NULL), (30, 9, {moved})
                     ON CONFLICT (n) DO UPDATE SET p = excluded.p,
                         n = CASE WHEN t.id = {moved} THEN 10 ELSE t.n END"
                ),
                format!(
                    "INSERT INTO t VALUES ({moved}, 8, NULL), (30, 9, {moved})
                     ON CONFLICT (n) DO UPDATE SET n = 10"
                ),
            ] {
                let [a, b] = [&old, &new].map(|db| on(db, "main", &format!("BEGIN; {sql}; {all}")));
                if a != b {
                    wrong.push(format!("{action}: {sql}:\n  {a}\n  {b}"));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
