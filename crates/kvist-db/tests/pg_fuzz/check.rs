//! Runs a script and compares the answers in three ways.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use kvist_db::KvistDb;
use kvist_sql::{Session, SqlError, Value};
use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};
use tokio::runtime::Handle;

use crate::both_servers::{Client, Kvist};
use crate::generate::Statement;
use crate::known::works;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Oracle {
    /// PostgreSQL finds no mistake in a statement, and queries do not fail. If not, fix the
    /// generator, as two equal errors would hide all that it was to test.
    Generator,
    /// PostgreSQL gives the same answer.
    Postgres,
    /// The answer is the same without any index.
    Index,
    /// The answer is the same on a new branch, and after opening the database again.
    Restart,
}

/// An answer that is not as it should be.
#[derive(Clone, Debug)]
pub struct Difference {
    pub oracle: Oracle,
    /// The statement in the script.
    pub at: usize,
    pub kvist: String,
    pub expected: String,
}

impl Difference {
    /// The same for differences that probably have the same cause.
    pub fn kind(&self, script: &[Statement]) -> String {
        let sql = &script[self.at].sql;
        let verb = sql.split(' ').next().unwrap_or_default();
        // An unexpected error says more than the statement.
        let what = match outcome(&self.kvist) {
            "ok" => verb.to_string(),
            code => {
                let error = self.kvist.lines().next().unwrap_or_default();
                let message = error.split(code).nth(1).unwrap_or_default();
                let digits = |c: char| if c.is_ascii_digit() { '0' } else { c };
                code.chars().chain(message.chars().map(digits)).collect()
            }
        };
        format!("{:?}: {what}, not {}", self.oracle, outcome(&self.expected))
    }
}

/// `ok` or the SQLSTATE.
fn outcome(answer: &str) -> &str {
    match answer.lines().find(|l| l.starts_with("ERROR ")) {
        Some(error) => error.split(' ').nth(1).unwrap(),
        None if answer.starts_with("LOST") => "LOST",
        None => "ok",
    }
}

/// The last line of an answer in a transaction.
fn transaction(answer: &str) -> Option<&str> {
    (answer.lines().last()).filter(|l| l.starts_with("in transaction") || l.starts_with("LOST"))
}

/// If two answers are equal: the same SQLSTATE, or the same rows, in any order if the query does
/// not give one.
fn same(got: &str, expected: &str, ordered: bool) -> bool {
    let codes = [outcome(got), outcome(expected)];
    if codes != ["ok", "ok"] {
        // With several bad rows, it depends on their order which error comes first.
        let data = codes
            .iter()
            .all(|c| c.starts_with("22") || c.starts_with("23"));
        return (data || codes[0] == codes[1]) && transaction(got) == transaction(expected);
    }
    let [mut got, mut expected] = [got, expected].map(|a| a.lines().collect::<Vec<_>>());
    if let ([names, ..], [expected_names, ..]) = (&got[..], &expected[..])
        && same_names(names, expected_names)
    {
        got.remove(0);
        expected.remove(0);
    }
    if !ordered {
        got.sort_unstable();
        expected.sort_unstable();
    }
    got == expected
}

/// If the names and types of columns are the same, but for the bugs in `known.rs`.
fn same_names(got: &str, expected: &str) -> bool {
    let (got, expected) = (got.split('|'), expected.split('|'));
    got.clone().count() == expected.clone().count()
        && got.zip(expected).all(|(got, expected)| {
            let said = |bug, own: &str, instead: &str| {
                let name = expected.strip_suffix(own);
                !works(bug) && name.is_some_and(|name| got.strip_suffix(instead) == Some(name))
            };
            got == expected
                || said("types of enums", ":own", ":25")
                || said("types of enums", ":own", ":1009")
                || said("types of varchar", ":1043", ":25")
                || said("types of varchar", ":1015", ":1009")
        })
}

fn answer(client: &mut Client, sql: &str) -> String {
    let mut out = String::new();
    if let Err(e) = client.run(sql, &[], &mut out) {
        out = format!("LOST {e}");
    }
    out
}

/// A database in PostgreSQL that every script starts empty in.
pub struct Postgres(Client);

impl Postgres {
    pub fn new(port: u16, name: &str) -> Self {
        let mut admin = Client::connect(port, "postgres");
        let create = format!(
            "CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C' \
             LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'"
        );
        let created = answer(&mut admin, &create);
        assert_eq!(created, "CREATE DATABASE\n");
        let mut client = Client::connect(port, name);
        client.exact = true;
        answer(&mut client, "SET timezone = 'UTC'");
        answer(&mut client, "SET client_min_messages = 'error'");
        Self(client)
    }

    fn clear(&mut self) {
        answer(&mut self.0, "ROLLBACK");
        answer(&mut self.0, "DROP SCHEMA public CASCADE");
        assert_eq!(
            answer(&mut self.0, "CREATE SCHEMA public"),
            "CREATE SCHEMA\n"
        );
    }
}

/// The files of a database, in memory.
struct Files {
    data: Arc<SimIo>,
    wal: Arc<SimIo>,
}

impl Files {
    fn open(&self) -> KvistStore {
        KvistStore::open_with_io(
            self.data.clone(),
            self.wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .expect("the database opens")
    }
}

/// What came out of a script.
#[derive(Default)]
pub struct Outcome {
    pub differences: Vec<Difference>,
    /// How many statements ran without an error.
    pub succeeded: usize,
}

/// Runs a script. Stops at the first difference after which the tables or transactions may be
/// different too. Compares with PostgreSQL only if there is one.
pub fn check(
    runtime: &Handle,
    script: &[Statement],
    mut postgres: Option<&mut Postgres>,
) -> Outcome {
    let mut out = Outcome::default();
    // Such as when the database does not open again.
    let run = AssertUnwindSafe(|| run(runtime, script, postgres.as_deref_mut(), &mut out));
    if std::panic::catch_unwind(run).is_err() {
        out.differences.push(Difference {
            oracle: Oracle::Restart,
            at: script.len() - 1,
            kvist: "LOST by a panic, see above\n".into(),
            expected: "no panic\n".into(),
        });
    }
    out
}

fn run(
    runtime: &Handle,
    script: &[Statement],
    mut postgres: Option<&mut Postgres>,
    out: &mut Outcome,
) {
    let files = Files {
        data: Arc::new(SimIo::new()),
        wal: Arc::new(SimIo::new()),
    };
    let db = files.open();
    let kvist = runtime.block_on(Kvist::serve(db.clone()));
    let mut client = Client::connect(kvist.port, "postgres");
    client.exact = true;
    if let Some(postgres) = &mut postgres {
        postgres.clear();
    }
    for (at, statement) in script.iter().enumerate() {
        let got = answer(&mut client, &statement.sql);
        let expected = match &mut postgres {
            Some(postgres) => answer(&mut postgres.0, &statement.sql),
            // Without PostgreSQL, still look for crashes and for what Kvist does not understand.
            None => match outcome(&got) {
                "LOST" | "XX000" | "0A000" => "another answer\n".into(),
                code if code.starts_with("42") => "another answer\n".into(),
                _ => got.clone(),
            },
        };
        let code = outcome(&expected);
        out.succeeded += usize::from(code == "ok");
        let mistake =
            code.starts_with("42") || (statement.reads && !["ok", "25P02"].contains(&code));
        if !mistake && same(&got, &expected, statement.ordered) {
            continue;
        }
        let stop = mistake || !statement.reads || transaction(&got) != transaction(&expected);
        out.differences.push(Difference {
            oracle: if mistake {
                Oracle::Generator
            } else {
                Oracle::Postgres
            },
            at,
            kvist: got,
            expected,
        });
        if stop {
            return;
        }
    }
    drop(client);
    without_postgres(&files, &db, script, &mut out.differences);
}

/// What Kvist and PostgreSQL say to the last line of a script, without error messages.
pub fn last_answers(
    runtime: &Handle,
    script: &str,
    postgres: Option<&mut Postgres>,
) -> (String, Option<String>) {
    let last = |client: &mut Client| {
        let answers = script.lines().map(|sql| answer(client, sql.trim()));
        let last = answers.last().unwrap();
        match outcome(&last) {
            "ok" => last,
            code => code.into(),
        }
    };
    let store = KvistDb::open_in_memory().unwrap().store().clone();
    let kvist = runtime.block_on(Kvist::serve(store));
    let mut client = Client::connect(kvist.port, "postgres");
    client.exact = true;
    let got = last(&mut client);
    let expected = postgres.map(|postgres| {
        postgres.clear();
        last(&mut postgres.0)
    });
    (got, expected)
}

/// The answers to the queries of the script on this branch.
fn answers(db: &KvistStore, branch: &str, script: &[Statement]) -> Vec<(usize, String)> {
    let mut session = Session::new(db.clone(), branch);
    (script.iter().enumerate())
        .filter(|(_, statement)| statement.reads)
        .map(|(at, statement)| {
            let out = match session.execute_sql(&statement.sql) {
                Ok(results) => (results.iter().flat_map(|r| &r.rows))
                    .map(|row| {
                        let text = |v: &Value| match v {
                            Value::Null => "\\N".into(),
                            v => v.to_pg_text(),
                        };
                        format!(" {}\n", row.iter().map(text).collect::<Vec<_>>().join("|"))
                    })
                    .collect(),
                Err(e) => format!("ERROR {} {e}\n", e.sqlstate()),
            };
            (at, out)
        })
        .collect()
}

fn without_postgres(
    files: &Files,
    db: &KvistStore,
    script: &[Statement],
    found: &mut Vec<Difference>,
) {
    let mut compare = |oracle, got: Vec<(usize, String)>, expected: &[(usize, String)]| {
        for ((at, got), (_, expected)) in got.into_iter().zip(expected) {
            if !same(&got, expected, script[at].ordered) {
                found.push(Difference {
                    oracle,
                    at,
                    kvist: got,
                    expected: expected.clone(),
                });
            }
        }
    };
    let main = answers(db, "main", script);
    db.create_branch("scan", "main").unwrap();
    drop_indexes(db, "scan").expect("the indexes can be dropped");
    compare(Oracle::Index, main.clone(), &answers(db, "scan", script));

    db.create_branch("copy", "main").unwrap();
    compare(Oracle::Restart, answers(db, "copy", script), &main);
    // First from the log, then from the pages. What was not synced is gone, as in a power loss.
    for _ in 0..2 {
        files.data.drop_unsynced();
        files.wal.drop_unsynced();
        let db = files.open();
        for branch in ["main", "copy"] {
            compare(Oracle::Restart, answers(&db, branch, script), &main);
        }
        db.checkpoint().unwrap();
    }
}

/// Also those of constraints.
fn drop_indexes(db: &KvistStore, branch: &str) -> Result<(), SqlError> {
    let mut session = Session::new(db.clone(), branch);
    for (list, drop) in [
        (
            "SELECT conrelid::regclass::text, conname FROM pg_constraint \
             WHERE contype IN ('p', 'u', 'f') ORDER BY contype",
            "ALTER TABLE $1 DROP CONSTRAINT $2",
        ),
        (
            "SELECT tablename, indexname FROM pg_indexes WHERE schemaname = 'public'",
            "DROP INDEX $2",
        ),
    ] {
        for row in &session.execute_sql(list)?[0].rows {
            let sql = drop.replace("$1", &row[0].to_pg_text());
            session.execute_sql(&sql.replace("$2", &row[1].to_pg_text()))?;
        }
    }
    let left = session.execute_sql("SELECT 1 FROM pg_indexes WHERE schemaname = 'public'")?;
    assert!(left[0].rows.is_empty(), "there are still indexes");
    Ok(())
}
