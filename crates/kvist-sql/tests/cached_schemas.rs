//! A `SELECT` takes the definition of its table from the session's cache. It must always be the one
//! that fits the rows that the statement sees.

mod common;

use common::{code, q, run, sess, store};
use kvist_sql::Session;
use kvist_store::KvistStore;

const ALL: &str = "SELECT * FROM t ORDER BY 1";
/// Without the fast path for a primary key.
const ONE: &str = "SELECT * FROM t WHERE id >= 1 AND id < 2";

fn table() -> KvistStore {
    let st = store();
    run(
        &mut sess(&st),
        "CREATE TABLE t (id INT PRIMARY KEY, a TEXT, b INT);
         INSERT INTO t VALUES (1, 'x', 10), (2, 'y', 20)",
    );
    st
}

/// A session that has read the table, so that it knows its definition.
fn reader(st: &KvistStore, branch: &str) -> Session {
    let mut s = Session::new(st.clone(), branch);
    for sql in [ALL, ONE] {
        q(&mut s, sql);
    }
    s
}

/// Pages that a statement looks at when it is run again.
fn pages(s: &mut Session, st: &KvistStore, sql: &str) -> u64 {
    q(s, sql);
    let before = st.stats();
    q(s, sql);
    let after = st.stats();
    after.cache_hits + after.cache_misses - before.cache_hits - before.cache_misses
}

#[test]
fn a_select_does_not_read_the_definition_of_its_table_again() {
    let st = store();
    let mut s = sess(&st);
    // Long enough to need several pages.
    let columns: Vec<String> = (0..400).map(|i| format!("column_{i} INT")).collect();
    run(
        &mut s,
        &format!(
            "CREATE TABLE wide (id INT, k INT, {}, PRIMARY KEY (id, k)); INSERT INTO wide VALUES (1, 1)",
            columns.join(", ")
        ),
    );
    for sql in [
        "SELECT id FROM wide WHERE id = 1 AND k = 1",
        "SELECT w.id FROM public.wide w WHERE w.id = 1 AND w.k = 1",
        "SELECT x.id FROM wide x JOIN wide y ON y.id = x.id AND y.k = x.k",
    ] {
        for begin in ["", "BEGIN", "BEGIN ISOLATION LEVEL SERIALIZABLE"] {
            run(&mut s, begin);
            let n = pages(&mut s, &st, sql);
            assert!(n <= 12, "{begin} {sql}: {n} pages");
            if !begin.is_empty() {
                run(&mut s, "COMMIT");
            }
        }
    }
}

/// What another session does to the table, and the rows after it.
const CHANGES: [(&str, &str); 7] = [
    (
        "ALTER TABLE t ADD COLUMN c INT DEFAULT 7",
        "1|x|10|7;2|y|20|7",
    ),
    ("ALTER TABLE t DROP COLUMN a", "1|10;2|20"),
    (
        "ALTER TABLE t ALTER COLUMN b TYPE TEXT USING b || '!'",
        "1|x|10!;2|y|20!",
    ),
    (
        "DROP TABLE t; CREATE TABLE t (b INT, id INT); INSERT INTO t VALUES (5, 6)",
        "5|6",
    ),
    ("ALTER TABLE t RENAME TO old; CREATE TABLE t (id INT)", ""),
    (
        "DROP TABLE t; CREATE VIEW t AS SELECT 3 AS id, 4 AS z",
        "3|4",
    ),
    (
        "BEGIN; ALTER TABLE t DROP COLUMN b; UPDATE t SET a = 'z'; COMMIT",
        "1|z;2|z",
    ),
];

#[test]
fn changes_of_other_sessions_are_seen_by_the_next_statement() {
    for (change, after) in CHANGES {
        for begin in ["", "BEGIN"] {
            let st = table();
            let mut s = reader(&st, "main");
            run(&mut s, begin);
            assert_eq!(q(&mut s, ALL), "1|x|10;2|y|20");
            run(&mut sess(&st), change);
            assert_eq!(q(&mut s, ALL), after, "{begin} {change}");
        }
    }
}

#[test]
fn a_snapshot_keeps_the_definition_that_fits_its_rows() {
    for (change, after) in CHANGES {
        for level in ["REPEATABLE READ", "SERIALIZABLE"] {
            let st = table();
            let mut s = reader(&st, "main");
            run(&mut s, &format!("BEGIN ISOLATION LEVEL {level}"));
            assert_eq!(q(&mut s, ONE), "1|x|10");
            run(&mut sess(&st), change);
            assert_eq!(q(&mut s, ALL), "1|x|10;2|y|20", "{level} {change}");
            run(&mut s, "COMMIT");
            assert_eq!(q(&mut s, ALL), after, "{level} {change}");
        }
    }
}

/// A serializable transaction that writes what it has read still finds out about `ALTER TABLE`,
/// whichever of the two comes first.
#[test]
fn serializable_transactions_conflict_with_a_changed_table() {
    const ALTER: &str = "ALTER TABLE t DROP COLUMN b";
    let write = "INSERT INTO t SELECT id + 10, a, b FROM t WHERE id = 2 AND b = 20";
    for alter_first in [false, true] {
        let st = table();
        let (mut s, mut other) = (reader(&st, "main"), sess(&st));
        run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        assert_eq!(q(&mut s, ONE), "1|x|10");
        if !alter_first {
            run(&mut s, write);
        }
        run(&mut other, ALTER);
        let mut got = Vec::new();
        if alter_first {
            // Its snapshot is older than the change.
            assert_eq!(q(&mut s, ALL), "1|x|10;2|y|20");
            got.push(code(&mut s, write));
        }
        got.push(code(&mut s, "COMMIT"));
        assert!(got.contains(&"40001"), "{got:?}");
        assert_eq!(q(&mut other, ALL), "1|x;2|y");
        // One that only reads does not mind, before or after.
        assert_eq!(code(&mut s, "ROLLBACK"), "ok");
        run(&mut s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        let before = q(&mut s, ALL);
        run(&mut other, "ALTER TABLE t ADD COLUMN d INT");
        assert_eq!(q(&mut s, ALL), before);
        assert_eq!(code(&mut s, "COMMIT"), "ok");
    }
}

#[test]
fn changes_of_the_own_transaction_are_seen_until_it_rolls_back() {
    let old = "1|x|10;2|y|20";
    for (change, after) in CHANGES {
        if change.starts_with("BEGIN") {
            continue;
        }
        let st = table();
        let mut s = reader(&st, "main");
        run(&mut s, &format!("BEGIN; {change}"));
        assert_eq!(q(&mut s, ALL), after, "{change}");
        // Nobody else sees it.
        assert_eq!(q(&mut reader(&st, "main"), ALL), old, "{change}");
        run(&mut s, "ROLLBACK");
        assert_eq!(q(&mut s, ALL), old, "rolled back: {change}");

        run(
            &mut s,
            &format!("BEGIN; SELECT * FROM t; SAVEPOINT a; {change}"),
        );
        assert_eq!(q(&mut s, ALL), after, "{change}");
        run(&mut s, "ROLLBACK TO a");
        assert_eq!(q(&mut s, ALL), old, "rolled back to a savepoint: {change}");
        run(&mut s, change);
        run(&mut s, "COMMIT");
        assert_eq!(q(&mut s, ALL), after, "committed: {change}");
        assert_eq!(q(&mut sess(&st), ALL), after, "committed: {change}");
    }
}

#[test]
fn each_branch_has_its_own_definition() {
    let st = table();
    st.create_branch("dev", "main").unwrap();
    let (mut main, mut dev) = (reader(&st, "main"), reader(&st, "dev"));
    run(&mut dev, "ALTER TABLE t ADD COLUMN c INT DEFAULT 7");
    run(&mut sess(&st), "ALTER TABLE t DROP COLUMN a");
    assert_eq!(q(&mut main, ALL), "1|10;2|20");
    assert_eq!(q(&mut dev, ALL), "1|x|10|7;2|y|20|7");
    // Another branch of the same name.
    drop(dev);
    st.delete_branch("dev").unwrap();
    st.create_branch("dev", "main").unwrap();
    assert_eq!(q(&mut reader(&st, "dev"), ALL), "1|10;2|20");
}

#[test]
fn a_reset_or_restored_branch_has_its_old_definition_again() {
    type Restore = fn(&KvistStore);
    let restores: [(&str, Restore); 3] = [
        ("reset to a branch", |st| {
            st.reset_branch_to_branch("main", "copy").unwrap()
        }),
        ("reset to a commit", |st| {
            let commit = st.read_branch("copy").unwrap().commit_id();
            st.reset_branch("main", commit).unwrap();
        }),
        ("restore a snapshot", |st| {
            st.restore_snapshot("saved", "main").unwrap();
        }),
    ];
    for (what, restore) in restores {
        for (change, after) in CHANGES {
            let st = table();
            st.create_branch("copy", "main").unwrap();
            st.create_snapshot("saved", "main").unwrap();
            let mut s = reader(&st, "main");
            run(&mut s, change);
            assert_eq!(q(&mut s, ALL), after, "{change}");
            restore(&st);
            assert_eq!(q(&mut s, ALL), "1|x|10;2|y|20", "{what} after {change}");
        }
    }
}

#[test]
fn old_versions_are_read_with_their_old_definition() {
    let st = table();
    let mut s = reader(&st, "main");
    let commit = s.active_commit_id().unwrap().0;
    std::thread::sleep(std::time::Duration::from_millis(20));
    let before = q(&mut s, "SELECT now()");
    std::thread::sleep(std::time::Duration::from_millis(20));
    run(&mut s, "ALTER TABLE t DROP COLUMN a");
    let (old, new) = ("1|x|10;2|y|20", "1|10;2|20");
    let as_of = format!("SELECT * FROM t AS OF '{before}' ORDER BY 1");
    for _ in 0..2 {
        assert_eq!(q(&mut s, ALL), new);
        assert_eq!(q(&mut s, &as_of), old);
        let both =
            format!("SELECT o.a, n.* FROM t n JOIN t AS OF '{before}' o ON o.id = n.id ORDER BY 2");
        assert_eq!(q(&mut s, &both), "x|1|10;y|2|20");
        run(&mut s, &format!("SET kvist.as_of_commit = {commit}"));
        assert_eq!(q(&mut s, ALL), old);
        run(&mut s, "SET kvist.as_of_commit = latest");
        run(
            &mut s,
            &format!("BEGIN; SELECT * FROM t; SET LOCAL kvist.as_of_commit = {commit}"),
        );
        assert_eq!(q(&mut s, ALL), old);
        run(&mut s, "COMMIT");
    }
}

#[test]
fn the_search_path_decides_between_tables_and_views() {
    let st = table();
    let mut s = reader(&st, "main");
    run(
        &mut s,
        "CREATE SCHEMA other; CREATE TABLE other.t (id INT); INSERT INTO other.t VALUES (9);
         CREATE SCHEMA views; CREATE VIEW views.t AS SELECT 8 AS id",
    );
    // As in PostgreSQL, the first one with the name is meant, whether table or view.
    for (path, rows) in [
        ("public", "1|x|10;2|y|20"),
        ("other, public", "9"),
        ("views, public", "8"),
        ("public, views", "1|x|10;2|y|20"),
        ("other, views", "9"),
        ("views, other", "8"),
        ("public, other", "1|x|10;2|y|20"),
    ] {
        run(&mut s, &format!("SET search_path = {path}"));
        assert_eq!(q(&mut s, ALL), rows, "{path}");
        assert_eq!(q(&mut s, "SELECT * FROM other.t"), "9");
        // The same for a live query, which reads the catalog.
        run(&mut s, "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on");
        assert_eq!(q(&mut s, ALL), rows, "live, {path}");
        run(&mut s, "COMMIT");
    }
}
