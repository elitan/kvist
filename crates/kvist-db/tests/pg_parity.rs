//! Runs the scripts in `pg_parity/*.sql` and compares every answer, with all fields of its errors,
//! to the one PostgreSQL 18 gave, which is in the `.out` file next to it.
//!
//! Each line of a script is one simple query, which goes on in the lines after it that start with a
//! space. Lines after it that start with `<` are what the client sends for a
//! `COPY ... FROM STDIN`, one message each. Lines with `--` are comments. If the first one is
//! `-- exact`, the answers have the types of columns and tell NULL from the text `NULL`.
//!
//! With PostgreSQL 18 or later installed, this also checks that the expected answers are right.
//! To record them again: `KVIST_RECORD_PG=1 cargo test -p kvist-db --test pg_parity`.

use std::fmt::Write as _;
use std::path::Path;

use kvist_db::KvistDb;
use tokio_postgres::NoTls;

#[path = "common/both_servers.rs"]
mod both_servers;
use both_servers::{Client, Kvist, postgres};

fn unescape(line: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rest = line.as_bytes();
    while let [c, tail @ ..] = rest {
        rest = tail;
        if *c != b'\\' {
            out.push(*c);
            continue;
        }
        rest = &tail[1..];
        out.push(match tail[0] {
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'\\' => b'\\',
            b'x' => {
                rest = &tail[3..];
                u8::from_str_radix(std::str::from_utf8(&tail[1..3]).unwrap(), 16).unwrap()
            }
            other => panic!("unknown escape \\{}", other as char),
        });
    }
    out
}

/// The script, with the answers of a server after each query.
fn run_script(script: &str, port: u16, database: &str) -> String {
    let mut c = Client::connect(port, database);
    c.exact = script.starts_with("-- exact\n");
    let mut out = String::new();
    let mut lines = script.lines().peekable();
    while let Some(line) = lines.next() {
        if line.is_empty() || line.starts_with("--") {
            writeln!(out, "{line}").unwrap();
            continue;
        }
        let mut sql = line.to_string();
        while let Some(line) = lines.next_if(|l| l.starts_with(' ')) {
            sql.push('\n');
            sql.push_str(line);
        }
        writeln!(out, "# {sql}").unwrap();
        let mut input = Vec::new();
        while let Some(line) = lines.next_if(|l| l.starts_with('<')) {
            input.push(unescape(line.strip_prefix("< ").unwrap_or_default()));
        }
        c.run(&sql, &input, &mut out).unwrap();
    }
    out
}

async fn start_kvist() -> Kvist {
    Kvist::serve(KvistDb::open_in_memory().unwrap().store().clone()).await
}

/// Describes all queries with another answer than expected.
fn differences(what: &str, got: &str, expected: &str) -> String {
    let mut out = String::new();
    let (got, expected) = (got.split("\n# "), expected.split("\n# "));
    assert_eq!(
        got.clone().count(),
        expected.clone().count(),
        "{what}: record it again"
    );
    for (got, expected) in got.zip(expected).filter(|(g, e)| g != e) {
        let expected = expected.split_once('\n').map_or("", |(_, answer)| answer);
        writeln!(out, "{what}: {got}\n--- expected\n{expected}\n").unwrap();
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scripts_give_the_same_answers_as_postgresql_18() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/pg_parity");
    let mut scripts: Vec<_> = (std::fs::read_dir(&dir).unwrap())
        .map(|f| f.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "sql"))
        .collect();
    scripts.sort();
    assert!(!scripts.is_empty());
    let pg = postgres(18);
    let record = std::env::var_os("KVIST_RECORD_PG").is_some();
    assert!(pg.is_some() || !record, "needs PostgreSQL 18");
    let mut wrong = String::new();
    for path in scripts {
        let name = path.file_stem().unwrap().to_str().unwrap().to_string();
        let script = std::fs::read_to_string(&path).unwrap();
        let expected = path.with_extension("out");
        if let Some(pg) = &pg {
            let mut admin = Client::connect(pg.port, "postgres");
            let create = format!("CREATE DATABASE {name}");
            admin.run(&create, &[], &mut String::new()).unwrap();
            let answers = run_script(&script, pg.port, &name);
            if record {
                std::fs::write(&expected, answers).unwrap();
            } else {
                let expected = std::fs::read_to_string(&expected).unwrap();
                wrong += &differences(&format!("{name}.sql on PostgreSQL"), &answers, &expected);
            }
        }
        let kvist = start_kvist().await;
        let port = kvist.port;
        let answers = tokio::task::spawn_blocking(move || run_script(&script, port, "postgres"));
        let expected = std::fs::read_to_string(&expected).unwrap();
        wrong += &differences(&format!("{name}.sql"), &answers.await.unwrap(), &expected);
    }
    assert!(wrong.is_empty(), "{wrong}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drivers_see_what_an_error_is_about() {
    let kvist = start_kvist().await;
    let url = format!("host=127.0.0.1 port={} user=postgres", kvist.port);
    let (client, conn) = tokio_postgres::connect(&url, NoTls).await.unwrap();
    tokio::spawn(conn);
    client
        .batch_execute(
            "CREATE SCHEMA app;
             CREATE TABLE app.teams (id INT PRIMARY KEY);
             CREATE TABLE app.users (
                id INT PRIMARY KEY,
                email TEXT NOT NULL CONSTRAINT users_email_key UNIQUE,
                age INT CONSTRAINT adult CHECK (age >= 18),
                team INT REFERENCES app.teams
             );
             INSERT INTO app.users VALUES (1, 'a@b.c', 20, NULL)",
        )
        .await
        .unwrap();
    // Code, constraint, column and detail.
    let cases = [
        (
            "INSERT INTO app.users VALUES (2, $1, 20, NULL)",
            Some("a@b.c"),
            ("23505", Some("users_email_key"), None),
            "Key (email)=(a@b.c) already exists.",
        ),
        (
            "INSERT INTO app.users VALUES (2, $1, 20, NULL)",
            None,
            ("23502", None, Some("email")),
            "Failing row contains (2, null, 20, null).",
        ),
        (
            "INSERT INTO app.users VALUES (2, $1, 7, NULL)",
            Some("x"),
            ("23514", Some("adult"), None),
            "Failing row contains (2, x, 7, null).",
        ),
        (
            "INSERT INTO app.users VALUES (2, $1, 20, 9)",
            Some("x"),
            ("23503", Some("users_team_fkey"), None),
            "Key (team)=(9) is not present in table \"teams\".",
        ),
    ];
    for (sql, email, (code, constraint, column), detail) in cases {
        let e = client.execute(sql, &[&email]).await.unwrap_err();
        let e = e.as_db_error().unwrap();
        assert_eq!(e.code().code(), code);
        assert_eq!(
            (e.schema(), e.table()),
            (Some("app"), Some("users")),
            "{code}"
        );
        assert_eq!((e.constraint(), e.column()), (constraint, column), "{code}");
        assert_eq!(e.detail(), Some(detail));
    }
}
