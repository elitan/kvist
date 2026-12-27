//! Checks of deferrable keys find their tables without decoding all of them.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

use super::*;
use crate::catalog::DECODED_TABLES;

fn store() -> KvistStore {
    let (data, wal) = (Arc::new(SimIo::new()), Arc::new(SimIo::new()));
    KvistStore::open_with_io(data, wal, Arc::new(SystemClock), StoreConfig::default()).unwrap()
}

fn run(s: &mut Session, sql: &str) {
    s.execute_sql(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
}

fn message(s: &mut Session, sql: &str) -> String {
    let e = s.execute_sql(sql).unwrap_err();
    format!("{} {e}", e.sqlstate())
}

const TABLES: &str = "CREATE SCHEMA app;
    CREATE TABLE p (id INT PRIMARY KEY);
    CREATE TABLE now (id INT PRIMARY KEY DEFERRABLE, p INT UNIQUE DEFERRABLE REFERENCES p ON UPDATE CASCADE);
    CREATE TABLE later (id INT PRIMARY KEY, u INT UNIQUE DEFERRABLE INITIALLY DEFERRED);
    CREATE TABLE app.later (id INT PRIMARY KEY, u INT UNIQUE DEFERRABLE INITIALLY DEFERRED);";

#[test]
fn checks_decode_no_other_tables() {
    let mut s = Session::new(store(), "main");
    run(&mut s, TABLES);
    for i in 0..50 {
        run(&mut s, &format!("CREATE TABLE t{i} (id INT)"));
    }
    for sql in [
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO now VALUES (1, 1), (2, 2)",
        "UPDATE now SET id = 3 - id",
        "UPDATE p SET id = id + 10",
        "INSERT INTO later VALUES (1, 1), (2, 2)",
        "BEGIN",
        "UPDATE later SET u = 1",
        "INSERT INTO app.later VALUES (1, 1), (2, 1)",
        "UPDATE later SET u = id",
        "UPDATE app.later SET u = id",
        "SET CONSTRAINTS ALL IMMEDIATE",
        "SET CONSTRAINTS ALL DEFERRED",
        "UPDATE later SET u = u + 1",
        "COMMIT",
    ] {
        let before = DECODED_TABLES.get();
        run(&mut s, sql);
        let decoded = DECODED_TABLES.get() - before;
        assert!(decoded < 12, "{decoded} tables decoded: {sql}");
    }
    let before = DECODED_TABLES.get();
    s.exec_copy_from_text("now", None, '\t', "5\t11\n6\t12\n")
        .unwrap_err();
    s.exec_copy_from_text("later", None, '\t', "5\t11\n6\t12\n")
        .unwrap();
    assert!(DECODED_TABLES.get() - before < 12);
}

/// The checks of `COMMIT` are for tables that may have been renamed or dropped in the meantime.
#[test]
fn tables_are_found_after_they_changed() {
    let rename = "ALTER TABLE later RENAME TO renamed";
    let swap = "ALTER TABLE later RENAME TO other; ALTER TABLE p RENAME TO later";
    let replace = "ALTER TABLE later RENAME TO other;
        CREATE TABLE later (id INT, u INT, CONSTRAINT k UNIQUE (u) DEFERRABLE INITIALLY DEFERRED);
        INSERT INTO later VALUES (1, 5), (2, 6)";
    let column = "ALTER TABLE later ADD COLUMN more INT DEFAULT 3";
    for change in ["", rename, swap, replace, column] {
        for check in ["COMMIT", "SET CONSTRAINTS ALL IMMEDIATE"] {
            let mut s = Session::new(store(), "main");
            run(&mut s, TABLES);
            run(&mut s, "BEGIN; INSERT INTO app.later VALUES (1, 7)");
            run(&mut s, "INSERT INTO later VALUES (1, 7), (2, 7)");
            run(&mut s, change);
            assert_eq!(
                message(&mut s, check),
                "23505 duplicate key value violates unique constraint \"later_u_key\"",
                "{change}"
            );
        }
    }
    for change in [
        "DROP TABLE later",
        "DROP TABLE later; CREATE TABLE later (id INT PRIMARY KEY)",
        "ALTER TABLE later DROP CONSTRAINT later_u_key",
        "ALTER TABLE later RENAME TO other; DELETE FROM other WHERE id = 2",
        "SAVEPOINT s; ALTER TABLE later RENAME TO other; ROLLBACK TO s; DELETE FROM later",
    ] {
        let mut s = Session::new(store(), "main");
        run(&mut s, TABLES);
        run(&mut s, "BEGIN; INSERT INTO app.later VALUES (1, 7)");
        run(&mut s, "INSERT INTO later VALUES (1, 7), (2, 7)");
        run(&mut s, change);
        run(&mut s, "COMMIT");
    }
}
