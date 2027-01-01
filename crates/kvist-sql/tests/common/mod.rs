//! Helpers shared by the integration tests.
#![allow(dead_code)]

pub mod pg;
pub mod sqlgen;

use std::sync::{Arc, Barrier};

use kvist_sql::{Session, Value};
use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

pub fn store() -> KvistStore {
    KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap()
}

pub fn sess(s: &KvistStore) -> Session {
    Session::new(s.clone(), "main")
}

pub fn run(s: &mut Session, sql: &str) {
    s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Run statements separated by `;`, starting on `main`. Besides SQL, understands `CREATE BRANCH a`
/// (from `main`) and `USE BRANCH a`. Returns the last session.
pub fn script(st: &KvistStore, text: &str) -> Session {
    let mut s = sess(st);
    for stmt in text.split(';').map(str::trim) {
        if let Some(name) = stmt.strip_prefix("CREATE BRANCH ") {
            st.create_branch(name, "main").unwrap();
        } else if let Some(name) = stmt.strip_prefix("USE BRANCH ") {
            s = Session::new(st.clone(), name);
        } else {
            run(&mut s, stmt);
        }
    }
    s
}

/// Store views of the schema `public` as older versions did: without what they read, and also those
/// that read themselves.
pub fn store_views(st: &KvistStore, views: &[(&str, &str)]) {
    for (name, query) in views {
        let kvist_sql::ast::Statement::Query(query) = kvist_sql::parse_one(query).unwrap() else {
            panic!("{query}: not a query");
        };
        let view = kvist_sql::catalog::ViewSchema {
            comment: None,
            column_comments: Default::default(),
            schema: "public".into(),
            name: name.to_string(),
            query,
            triggers: Vec::new(),
            reads: None,
            has_offsets: false,
        };
        let key = kvist_sql::catalog::view_catalog_key(name);
        st.put("main", key, serde_json::to_vec(&view).unwrap())
            .unwrap();
    }
}

/// Rows of the last statement, rendered as `a|b;c|d`.
pub fn q(s: &mut Session, sql: &str) -> String {
    let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    res.last()
        .unwrap()
        .rows
        .iter()
        .map(|r| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|"))
        .collect::<Vec<_>>()
        .join(";")
}

/// Rows of the last statement as PostgreSQL shows them, one per line, with `~` for NULL.
#[track_caller]
pub fn rows(s: &mut Session, sql: &str) -> String {
    let results = s.execute_sql(sql).unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let text = |v: &Value| match v.is_null() {
        true => "~".into(),
        false => v.to_pg_text(),
    };
    let rows = results.last().unwrap().rows.iter();
    let rows = rows.map(|r| r.iter().map(text).collect::<Vec<_>>().join("|"));
    rows.collect::<Vec<_>>().join("\n")
}

pub fn code(s: &mut Session, sql: &str) -> &'static str {
    s.execute_sql(sql).map_or_else(|e| e.sqlstate(), |_| "ok")
}

/// Run `f(thread, session)` on `n` threads that start together.
pub fn parallel(s: &KvistStore, n: usize, f: impl Fn(usize, &mut Session) + Send + Sync) {
    let gate = Barrier::new(n);
    std::thread::scope(|sc| {
        for t in 0..n {
            let (gate, f) = (&gate, &f);
            sc.spawn(move || {
                let mut se = sess(s);
                gate.wait();
                f(t, &mut se);
            });
        }
    });
}
