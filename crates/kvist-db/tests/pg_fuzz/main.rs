//! Runs random SQL on Kvist and compares the answers in three ways:
//!
//! 1. PostgreSQL 17 or later gives the same rows or SQLSTATE, if it is installed.
//! 2. A query finds the same rows on a branch without any index.
//! 3. A new branch, and the database after opening it again, have the same rows.
//!
//! A seed always gives the same script. For each difference, this prints the seed and the smallest
//! script that it can find. To look for new ones:
//!
//! `KVIST_FUZZ_SEEDS=100 cargo test -p kvist-db --test pg_fuzz -- --ignored --nocapture`
//!
//! `KVIST_FUZZ_SEEDS=20..30` runs these seeds, `KVIST_FUZZ_STATEMENTS` sets how long each script is
//! and `KVIST_FUZZ_JOBS` how many run at the same time.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

#[path = "../common/both_servers.rs"]
mod both_servers;
mod check;
mod expressions;
mod generate;
mod known;
mod query;
mod random;
mod shrink;
mod types;

use check::{Difference, Postgres};
use generate::Statement;
use tokio::runtime::Handle;

/// Differences of the same kind to shrink. The others are only counted.
const SHRINK_EACH: usize = 2;
const SHRINK_TIME: Duration = Duration::from_secs(30);

fn setting(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

/// Kinds of differences, with the seeds that show them.
type Found = BTreeMap<String, Vec<u64>>;

/// Runs the scripts of these seeds. Prints the differences, and lists their kinds.
fn fuzz(seeds: Range<u64>, statements: usize, jobs: usize) -> Found {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let server = both_servers::postgres(17);
    if server.is_none() {
        eprintln!("PostgreSQL 17 or later is not installed: only comparing Kvist with itself");
    }
    let next = AtomicU64::new(seeds.start);
    let ran = AtomicUsize::new(0);
    let found = Mutex::new(Found::new());
    std::thread::scope(|scope| {
        for job in 0..jobs {
            let mut postgres =
                (server.as_ref()).map(|s| Postgres::new(s.port, &format!("fuzz_{job}")));
            let (runtime, next, ran, found, seeds) =
                (runtime.handle(), &next, &ran, &found, &seeds);
            scope.spawn(move || {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if !seeds.contains(&seed) {
                        return;
                    }
                    let script = generate::script(seed, statements);
                    let outcome = check::check(runtime, &script, postgres.as_mut());
                    ran.fetch_add(outcome.succeeded, Ordering::Relaxed);
                    for difference in outcome.differences {
                        let kind = difference.kind(&script);
                        let times = {
                            let mut found = found.lock().unwrap();
                            let seeds = found.entry(kind.clone()).or_default();
                            seeds.push(seed);
                            seeds.len()
                        };
                        if times <= SHRINK_EACH {
                            let report = smallest(runtime, &script, postgres.as_mut(), difference);
                            eprintln!("## {kind}\n-- seed {seed}\n{report}");
                        }
                    }
                }
            });
        }
    });
    eprintln!("ran {} statements that did not fail", ran.into_inner());
    found.into_inner().unwrap()
}

/// The smallest script with this difference, and both answers.
fn smallest(
    runtime: &Handle,
    script: &[Statement],
    mut postgres: Option<&mut Postgres>,
    difference: Difference,
) -> String {
    let kind = difference.kind(script);
    let mut again = |script: &[_]| {
        let outcome = check::check(runtime, script, postgres.as_deref_mut());
        (outcome.differences.into_iter()).find(|d| d.kind(script) == kind)
    };
    let small = shrink::shrink(script.to_vec(), difference.at, SHRINK_TIME, |s| {
        again(s).is_some()
    });
    let sql = &script[difference.at].sql;
    let shown = again(&small).unwrap_or_else(|| difference.clone());
    let mut out = String::new();
    for statement in &small {
        writeln!(out, "{};", statement.sql).unwrap();
    }
    let Difference {
        kvist, expected, ..
    } = shown;
    write!(
        out,
        "-- Kvist:\n{kvist}-- expected:\n{expected}-- before making it smaller:\n{sql};\n"
    )
    .unwrap();
    out
}

/// Seeds that have to pass.
#[test]
fn random_sql_gives_the_same_answers() {
    let wrong = fuzz(0..8, 60, 2);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn known_bugs_are_still_there() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut postgres = both_servers::postgres(17).map(|s| (Postgres::new(s.port, "known"), s));
    let mut wrong = String::new();
    for bug in known::BUGS {
        let (got, checked) = check::last_answers(
            runtime.handle(),
            bug.script,
            postgres.as_mut().map(|p| &mut p.0),
        );
        if let Some(checked) = checked.filter(|c| c != bug.expected) {
            writeln!(wrong, "PostgreSQL on {}: {checked:?}", bug.name).unwrap();
        }
        if got == bug.expected {
            writeln!(wrong, "{} works: delete it in known.rs", bug.name).unwrap();
        }
    }
    assert!(wrong.is_empty(), "{wrong}");
}

#[test]
#[ignore = "looks for new differences, see the top of this file"]
fn look_for_differences() {
    let seeds = setting("KVIST_FUZZ_SEEDS", "50");
    let (from, to) = seeds.split_once("..").unwrap_or(("0", &seeds));
    let statements = setting("KVIST_FUZZ_STATEMENTS", "80").parse().unwrap();
    let jobs = setting("KVIST_FUZZ_JOBS", "2").parse().unwrap();
    let wrong = fuzz(from.parse().unwrap()..to.parse().unwrap(), statements, jobs);
    assert!(wrong.is_empty(), "{wrong:#?}");
}
