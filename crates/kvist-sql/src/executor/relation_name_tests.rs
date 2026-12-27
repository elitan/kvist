//! Finding out whether a name is taken gives the same answer as decoding every table.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};

use super::*;
use crate::composite::CompositeSchema;

fn store() -> KvistStore {
    KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap()
}

const SCHEMAS: [&str; 2] = ["public", "app"];

/// As they are in SQL. Some are only equal without case, and some are also written with escapes.
const NAMES: [&str; 18] = [
    "a",
    "A",
    "\"A\"",
    "b",
    "id",
    "name",
    "a_id_seq",
    "b_id_seq",
    "\"A_id_seq\"",
    "a_id_key",
    "b_id_key",
    "a_pkey",
    "b_id_idx",
    "\"it's\"",
    "\"say \"\"hi\"\"\"",
    "\"back\\slash\"",
    "\"tab\there\"",
    "\"Ångström\"",
];

fn unquoted(name: &str) -> String {
    match name.strip_prefix('"').and_then(|n| n.strip_suffix('"')) {
        Some(quoted) => quoted.replace("\"\"", "\""),
        None => name.to_ascii_lowercase(),
    }
}

/// Everything that has a name, decoded.
struct Everything {
    tables: Vec<TableSchema>,
    views: Vec<ViewSchema>,
    sequences: Vec<SequenceSchema>,
    types: Vec<CompositeSchema>,
}

impl Everything {
    fn read(s: &Session) -> Self {
        s.with_view(|v| {
            Ok(Self {
                tables: list_tables(v)?,
                views: list_views(v)?,
                sequences: list_sequences(v)?,
                types: list_composites(v)?,
            })
        })
        .unwrap()
    }

    fn kind(&self, schema: &str, name: &str) -> Option<&'static str> {
        let same =
            |s: &str, n: &str| s.eq_ignore_ascii_case(schema) && n.eq_ignore_ascii_case(name);
        let has_index = |t: &TableSchema| t.indexes.iter().any(|i| same(&t.schema, &i.name));
        if self.tables.iter().any(|t| same(&t.schema, &t.name)) {
            Some("table")
        } else if self.views.iter().any(|v| same(&v.schema, &v.name)) {
            Some("view")
        } else if self.sequences.iter().any(|q| same(&q.schema, &q.name)) {
            Some("sequence")
        } else if self.tables.iter().any(has_index) {
            Some("index")
        } else if self.types.iter().any(|t| same(&t.schema, &t.name)) {
            Some("type")
        } else {
            None
        }
    }
}

fn check_names(s: &Session, about: &str) {
    let all = Everything::read(s);
    for (schema, name) in (SCHEMAS.iter()).flat_map(|s| NAMES.map(|n| (*s, unquoted(n)))) {
        let found = s.with_view(|v| relation_kind(v, schema, &name)).unwrap();
        assert_eq!(found, all.kind(schema, &name), "{schema}.{name} {about}");
    }
}

/// A statement that makes something new, with the schema and the name of it.
fn creation(rng: &mut StdRng) -> (String, &'static str, &'static str) {
    let schema = *SCHEMAS.choose(rng).unwrap();
    let (name, other) = (*NAMES.choose(rng).unwrap(), *NAMES.choose(rng).unwrap());
    let sql = match rng.random_range(0..11) {
        0 => format!("CREATE TABLE {schema}.{name} (id INT, name TEXT)"),
        1 => format!("CREATE TABLE {schema}.{name} (id SERIAL PRIMARY KEY)"),
        2 => format!("CREATE TABLE {schema}.{name} (id INT UNIQUE, name TEXT)"),
        3 | 4 => format!("CREATE INDEX {name} ON {schema}.{other} (id)"),
        5 => format!("ALTER TABLE {schema}.{other} ADD CONSTRAINT {name} UNIQUE (id)"),
        6 => format!("CREATE VIEW {schema}.{name} AS SELECT 1 AS id"),
        7 => format!("CREATE SEQUENCE {schema}.{name}"),
        8 => format!("CREATE TYPE {schema}.{name} AS (id INT, name TEXT)"),
        9 => format!("CREATE TABLE {schema}.{name} (id INT PRIMARY KEY DEFERRABLE)"),
        _ => format!("ALTER TABLE {schema}.{other} RENAME TO {name}"),
    };
    (sql, schema, name)
}

fn other_change(rng: &mut StdRng) -> String {
    let schema = *SCHEMAS.choose(rng).unwrap();
    let name = *NAMES.choose(rng).unwrap();
    match rng.random_range(0..13) {
        0 | 1 => "BEGIN".into(),
        2 => "COMMIT".into(),
        3 => "ROLLBACK".into(),
        4 | 5 => "SAVEPOINT s".into(),
        6 => "ROLLBACK TO SAVEPOINT s".into(),
        7 => format!("CREATE INDEX ON {schema}.{name} (id)"),
        8 => format!("DROP TABLE {schema}.{name} CASCADE"),
        9 => format!("DROP INDEX {schema}.{name}"),
        10 => format!("DROP VIEW {schema}.{name}"),
        11 => format!("DROP TYPE {schema}.{name}"),
        _ => format!("DROP SEQUENCE {schema}.{name} CASCADE"),
    }
}

fn leave_failed_transaction(s: &mut Session) {
    if s.check_not_aborted().is_err() && s.execute_sql("ROLLBACK TO SAVEPOINT s").is_err() {
        s.execute_sql("ROLLBACK").unwrap();
    }
}

#[test]
fn names_are_found_as_if_every_table_was_decoded() {
    let mut refused = HashMap::new();
    let mut made = 0;
    for seed in 0..12 {
        let mut rng = StdRng::seed_from_u64(seed);
        let st = store();
        let mut s = Session::new(st.clone(), "main");
        s.execute_sql("CREATE SCHEMA app").unwrap();
        let mut old = Vec::new();
        for step in 0..120 {
            let about = |sql: &str| format!("after step {step} of seed {seed}: {sql}");
            if rng.random_bool(0.45) {
                let sql = other_change(&mut rng);
                _ = s.execute_sql(&sql);
                leave_failed_transaction(&mut s);
                check_names(&s, &about(&sql));
                continue;
            }
            let (sql, schema, name) = creation(&mut rng);
            let taken = Everything::read(&s).kind(schema, &unquoted(name));
            match s.execute_sql(&sql) {
                Ok(_) => {
                    assert_eq!(taken, None, "{}", about(&sql));
                    made += 1;
                }
                Err(e) => {
                    if let Some(kind) = taken.filter(|_| e.sqlstate() == "42P07") {
                        *refused.entry(kind).or_insert(0) += 1;
                    }
                    leave_failed_transaction(&mut s);
                }
            }
            check_names(&s, &about(&sql));
            if step % 40 == 0 && s.tx.is_none() {
                old.push(st.branch_info("main").unwrap().head.0);
            }
        }
        if s.tx.is_some() {
            s.execute_sql("ROLLBACK").unwrap();
        }
        for commit in old {
            s.execute_sql(&format!("SET kvist.as_of_commit = {commit}"))
                .unwrap();
            check_names(&s, &format!("in commit {commit} of seed {seed}"));
        }
        st.create_branch("other", "main").unwrap();
        let mut branch = Session::new(st.clone(), "other");
        _ = branch.execute_sql("DROP TABLE a CASCADE");
        branch
            .execute_sql("CREATE TABLE IF NOT EXISTS a_id_key (id INT)")
            .unwrap();
        check_names(&branch, "on a branch");
        check_names(&Session::new(st, "main"), "next to a branch");
    }
    assert!(made > 200, "only {made} statements worked");
    for kind in ["table", "view", "sequence", "index", "type"] {
        assert!(refused.get(kind) > Some(&5), "{kind}: {refused:?}");
    }
}

/// Before there were schemas and sequences.
#[test]
fn names_in_tables_of_older_versions_are_found() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    s.execute_sql(
        "CREATE SCHEMA app; CREATE TABLE old (id INT PRIMARY KEY, name TEXT UNIQUE);
         CREATE INDEX \"Old Index\" ON old (name)",
    )
    .unwrap();
    let mut table = s
        .with_view(|v| load_table_in_schema(v, "public", "old"))
        .unwrap();
    let table = table.as_mut().unwrap();
    table.columns[0].auto_increment = true;
    let mut json = serde_json::to_value(&*table).unwrap();
    json.as_object_mut().unwrap().remove("schema").unwrap();
    let mut wb = WriteBatch::new("main");
    wb.put(table.catalog_key(), serde_json::to_vec(&json).unwrap());
    st.commit(wb).unwrap();

    let mut s = Session::new(st, "main");
    for (name, kind) in [
        ("old", Some("table")),
        ("old_id_seq", Some("sequence")),
        ("OLD_ID_SEQ", Some("sequence")),
        ("old_name_key", Some("index")),
        ("old index", Some("index")),
        ("old_name_seq", None),
        ("name", None),
    ] {
        let find = |schema| s.with_view(|v| relation_kind(v, schema, name)).unwrap();
        assert_eq!(find("public"), kind, "{name}");
        assert_eq!(find("app"), None, "{name}");
        assert_eq!(Everything::read(&s).kind("public", name), kind, "{name}");
    }
    for name in ["old_id_seq", "old_name_key", "\"OLD INDEX\""] {
        let err = s.execute_sql(&format!("CREATE TABLE {name} (id INT)"));
        assert_eq!(err.unwrap_err().sqlstate(), "42P07", "{name}");
        s.execute_sql(&format!("CREATE TABLE app.{name} (id INT)"))
            .unwrap();
    }
}

#[test]
fn a_new_name_does_not_decode_the_other_tables() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    // Decoding this one would fail.
    let mut wb = WriteBatch::new("main");
    wb.put(
        table_catalog_key("broken"),
        b"{\"name\":\"broken\"".to_vec(),
    );
    st.commit(wb).unwrap();
    for sql in [
        "CREATE TABLE t (id SERIAL PRIMARY KEY, name TEXT UNIQUE)",
        "CREATE INDEX ON t (name)",
        "CREATE INDEX i ON t (id)",
        "CREATE VIEW v AS SELECT 1 AS one",
        "CREATE SEQUENCE q",
        "CREATE TYPE pair AS (a INT, b INT)",
        "CREATE TABLE IF NOT EXISTS t (id INT)",
        "DROP VIEW v",
        "DROP INDEX IF EXISTS nothing",
    ] {
        s.execute_sql(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
    }
    for (sql, code) in [
        ("CREATE TABLE t_name_idx (id INT)", "42P07"),
        ("DROP TABLE t_name_idx", "42809"),
        ("CREATE TABLE pair (id INT)", "42P07"),
        ("CREATE TYPE t AS (id INT)", "42P07"),
        ("DROP TABLE pair", "42809"),
        ("DROP INDEX t", "42809"),
        ("DROP INDEX t_name_key", "2BP01"),
        ("DROP INDEX nothing", "42704"),
        ("DROP VIEW nothing", "42P01"),
    ] {
        assert_eq!(s.execute_sql(sql).unwrap_err().sqlstate(), code, "{sql}");
    }
}

#[test]
fn one_of_many_sessions_gets_a_name() {
    let st = store();
    for round in 0..20 {
        let wins: usize = std::thread::scope(|scope| {
            let sessions: Vec<_> = (0..6)
                .map(|_| {
                    let mut s = Session::new(st.clone(), "main");
                    let sql =
                        format!("CREATE TABLE t{round} (id SERIAL PRIMARY KEY, a INT UNIQUE)");
                    scope.spawn(move || match s.execute_sql(&sql) {
                        Ok(_) => 1,
                        Err(e) => {
                            assert_eq!(e.sqlstate(), "42P07", "{e}");
                            0
                        }
                    })
                })
                .collect();
            sessions.into_iter().map(|t| t.join().unwrap()).sum()
        });
        assert_eq!(wins, 1);
    }
}

/// Functions and procedures share names with each other, but not with tables.
#[test]
fn procedures_can_have_the_name_of_a_table() {
    let mut s = Session::new(store(), "main");
    let body = "LANGUAGE plpgsql AS 'BEGIN n := 1; END'";
    let procedure = |name: &str| format!("CREATE PROCEDURE {name}(INOUT n INT) {body}");
    for sql in [
        "CREATE TABLE t (id INT UNIQUE)",
        &procedure("t"),
        &procedure("t_id_key"),
        &procedure("later"),
        "CREATE TABLE later (id INT)",
    ] {
        s.execute_sql(sql).unwrap_or_else(|e| panic!("{e}: {sql}"));
    }
    for sql in [
        &procedure("t"),
        "CREATE FUNCTION t(n INT) RETURNS INT LANGUAGE sql AS 'SELECT 1'",
    ] {
        assert_eq!(s.execute_sql(sql).unwrap_err().sqlstate(), "42723", "{sql}");
    }
}
