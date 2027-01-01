//! A partial index must only be used if it has all rows that a query asks for. Then the query must
//! find what a scan finds, and read little more than those rows.

mod common;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{code, q, rows, run, sess, store};
use kvist_sql::{Session, Value, parse_one};
use kvist_store::KvistStore;
use rand::prelude::*;
use rand::rngs::StdRng;

/// The rows, or the error.
fn outcome(s: &mut Session, sql: &str, ordered: bool) -> Result<Vec<String>, &'static str> {
    let in_tx = s.tx_status_byte() != b'I';
    if in_tx {
        run(s, "SAVEPOINT before");
    }
    let res = s.execute_sql(sql).map_err(|e| e.sqlstate());
    if in_tx && res.is_err() {
        run(s, "ROLLBACK TO before");
    }
    let row = |r: &Vec<Value>| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|");
    let mut rows: Vec<_> = res?.last().unwrap().rows.iter().map(row).collect();
    if !ordered {
        rows.sort();
    }
    Ok(rows)
}

fn explain(s: &mut Session, sql: &str) -> String {
    outcome(s, &format!("EXPLAIN {sql}"), true)
        .unwrap_or_default()
        .join("\n")
}

/// The pages of tables and indexes that a query visits.
fn pages(st: &KvistStore, s: &mut Session, sql: &str) -> u64 {
    let visited = || st.stats().cache_hits + st.stats().cache_misses;
    // The first time also reads the catalog.
    run(s, sql);
    let before = visited();
    run(s, sql);
    visited() - before
}

/// `few` and `copy` have the same rows. Nearly all have only an `id`.
fn few_values(s: &mut Session) {
    let columns = "id INT PRIMARY KEY, k INT, i INT, b BIGINT, n NUMERIC, f FLOAT8, r REAL, t TEXT, c CHAR(4),
        v VARCHAR(4), a BOOL, d DATE, ts TIMESTAMPTZ";
    run(
        s,
        &format!(
            "CREATE TABLE few ({columns}); CREATE TABLE copy ({columns});
             INSERT INTO few (id) SELECT i FROM generate_series(1, 400) i;
             INSERT INTO few SELECT 400 + i, i, i % 4, 9007199254740990 + i, (i % 5) / 2.0,
                 (ARRAY['NaN', '-0', '0', '0.1', '1', 'Infinity', '-1'])[i % 7 + 1]::float8, i / 10.0,
                 (ARRAY['a', 'b', 'a ', 'A', ''])[i % 5 + 1], (ARRAY['a', 'b', 'a '])[i % 3 + 1],
                 (ARRAY['a', 'b', 'a '])[i % 3 + 1], i % 2 = 0, '2025-01-01'::date + i % 3,
                 '2025-01-01 00:00+00'::timestamptz + i * interval '6 hours'
                 FROM generate_series(1, 12) i;
             INSERT INTO copy SELECT * FROM few"
        ),
    );
}

#[test]
fn on_conflict_infers_partial_unique_indexes() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE jobs (id INT PRIMARY KEY, kind TEXT NOT NULL, key TEXT NOT NULL,
                            status TEXT NOT NULL, deleted_at TIMESTAMPTZ);
         CREATE UNIQUE INDEX active ON jobs (kind, key)
            WHERE (status = ANY (ARRAY['pending'::text, 'running'::text]));",
    );
    let insert = |id, pred: &str| {
        format!(
            "INSERT INTO jobs (id, kind, key, status) VALUES ({id}, 'sync', 'k1', 'pending')
             ON CONFLICT (kind, key) WHERE {pred} DO NOTHING RETURNING id"
        )
    };
    let active = "status IN ('pending', 'running')";
    assert_eq!(q(&mut s, &insert(1, active)), "1");
    for pred in [
        "status = ANY (ARRAY['pending', 'running'])",
        "status = ANY (ARRAY['pending', 'running']::text[])",
        "status = ANY ('{pending,running}'::text[])",
        "(status = ANY (ARRAY['pending'::text, 'running'::text]))",
        "((status::varchar)::text IN ('running'::character varying, 'pending', 'pending'))",
    ] {
        assert_eq!(q(&mut s, &insert(1, pred)), "", "{pred}");
    }
    let stmt = parse_one(&insert(2, "status = $1")).unwrap();
    for (status, expected) in [("running", "ok"), ("done", "42P10")] {
        let result = s.execute_stmt(&stmt, &[Value::Text(status.into())]);
        assert_eq!(result.map_or_else(|e| e.sqlstate(), |_| "ok"), expected);
    }
    run(
        &mut s,
        &format!("DROP INDEX active;
                  CREATE UNIQUE INDEX active ON jobs (kind, key) WHERE deleted_at IS NULL AND {active}"),
    );
    assert_eq!(
        q(
            &mut s,
            &insert(2, &format!("{active} AND deleted_at IS NULL"))
        ),
        ""
    );
    assert_eq!(code(&mut s, &insert(2, active)), "42P10");
    run(
        &mut s,
        &format!("CREATE UNIQUE INDEX in_idx ON jobs (kind, key) WHERE {active}"),
    );
    for pred in [
        "status IN ('running', 'pending')",
        "status = ANY (ARRAY['pending', 'running'])",
        "status = 'pending' OR status = 'running'",
        "status = 'pending'",
        "'pending' = jobs.status AND deleted_at IS NULL",
    ] {
        assert_eq!(q(&mut s, &insert(3, pred)), "", "{pred}");
    }
    // The target selects indexes. Their predicates still decide which rows conflict.
    run(
        &mut s,
        "INSERT INTO jobs VALUES (4, 'sync', 'k1', 'done', NULL)",
    );
    assert_eq!(
        q(
            &mut s,
            "INSERT INTO jobs VALUES (5, 'sync', 'k1', 'running', NULL)
                   ON CONFLICT (kind, key) WHERE status = 'pending'
                   DO UPDATE SET status = excluded.status RETURNING id, status"
        ),
        "1|running"
    );
    assert_eq!(q(&mut s, "SELECT id FROM jobs ORDER BY id"), "1;4");
}

#[test]
fn conflict_target_must_imply_index_predicate() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TYPE state AS ENUM ('running', 'pending');
         CREATE TABLE jobs (k INT, status TEXT, a INT, b INT, x state, y state)",
    );
    let cases: &[(&str, &[&str], &[&str])] = &[
        (
            "status = 'pending'",
            &[
                "status IN ('pending', 'pending')",
                "status = 'pending' AND a = 1",
            ],
            &[
                "status IN ('pending', 'running')",
                "status IN ('pending', NULL)",
                "status = ANY (ARRAY['pending', 'running'])",
                "status = ANY (ARRAY['pending', NULL])",
                "status = ANY ('{pending,NULL}'::text[])",
                "status = 'pending' OR status IS NULL",
                "status::varchar(7) = 'pending'",
                "status = 'pending'::varchar(3)",
                "status = 'pending'::state",
                "status IS NOT NULL",
            ],
        ),
        (
            "status = 'pending' OR status = 'running'",
            &[
                "status IN ('running', 'pending')",
                "status = ANY (ARRAY['pending'::text])",
                "status = ANY ('{pending,running}'::text[])",
            ],
            &[
                "status IN ('running', 'done')",
                "status IN ('pending', NULL)",
                "status = ANY (ARRAY['pending', NULL])",
                "status = ANY ('{pending,NULL}'::text[])",
                "status <> ALL (ARRAY['pending', 'running'])",
            ],
        ),
        (
            "status = ANY ('{pending,running}'::text[])",
            &[
                "status IN ('pending', 'running')",
                "status = 'pending'",
                "status = ANY (ARRAY['running'::text, 'pending'::text])",
            ],
            &[
                "status IN ('pending', 'done')",
                "status IN ('pending', NULL)",
                "status = ANY ('{pending,NULL}'::text[])",
            ],
        ),
        (
            "status NOT IN ('done', 'failed')",
            &[
                "status <> ALL (ARRAY['failed'::text, 'done'::text])",
                "status != ALL (ARRAY['done', 'failed'])",
                "status <> ALL ('{done,failed}'::text[])",
                "status <> 'done' AND status <> 'failed'",
                "status NOT IN ('failed', 'cancelled', 'done')",
            ],
            &[
                "status NOT IN ('done')",
                "status NOT IN ('done', 'failed', NULL)",
                "status <> ALL (ARRAY['failed'])",
                "status <> ALL (ARRAY['done', 'failed', NULL])",
                "status <> ALL ('{done,failed,NULL}'::text[])",
                "status <> 'done' OR status <> 'failed'",
                "status != ANY (ARRAY['done', 'failed'])",
                "status IN ('pending', 'done')",
            ],
        ),
        (
            "status NOT IN ('done')",
            &[
                "status NOT IN ('done', 'failed')",
                "status <> ALL ('{done}'::text[])",
            ],
            &[
                "status NOT IN ('done', NULL)",
                "status <> ALL (ARRAY['done', NULL])",
                "status <> ALL ('{done,NULL}'::text[])",
            ],
        ),
        (
            "status NOT IN ('done', NULL)",
            &["status NOT IN ('done', NULL)"],
            &[
                "status NOT IN ('done')",
                "status <> 'done'",
                "status <> ALL (ARRAY['done'])",
            ],
        ),
        (
            "status IN ('pending', NULL)",
            &["status IN ('pending', NULL)"],
            &["status = 'pending'", "status IN ('pending', 'running')"],
        ),
        (
            "status <> ALL (ARRAY['done'::text, 'failed'::text])",
            &[
                "status NOT IN ('failed', 'done')",
                "status <> ALL ('{failed,done}'::text[])",
                "status = 'pending'",
            ],
            &[
                "status NOT IN ('failed')",
                "status NOT IN ('done', 'failed', NULL)",
                "status <> ALL (ARRAY['done', 'failed', NULL])",
                "status IS NULL",
            ],
        ),
        (
            "status <> ALL ('{done,failed}'::text[])",
            &[
                "status NOT IN ('done', 'failed')",
                "status <> 'done' AND status <> 'failed'",
            ],
            &[
                "status NOT IN ('done')",
                "status <> ALL ('{done,failed,NULL}'::text[])",
            ],
        ),
        (
            "status <> 'done' AND status <> 'failed'",
            &["status NOT IN ('done', 'failed')"],
            &["status <> 'done'"],
        ),
        (
            "status IS NOT NULL",
            &[
                "status <> ALL (ARRAY['done'])",
                "status <> ALL ('{done}'::text[])",
                "status IN ('pending')",
                "status < 'z'",
            ],
            &[
                "status IS NULL",
                "status <> ALL (ARRAY[]::text[])",
                "status <> ALL ('{}'::text[])",
            ],
        ),
        (
            "a = 1",
            &["a = 1 AND b = 2", "1 = a"],
            &["a = 1 OR b = 2", "a::text = '1'"],
        ),
        ("a = 1 AND b = 2", &["b = 2 AND 1 = a"], &["a = 1"]),
        (
            "(a = 1 AND b = 2) OR a = 3",
            &["b = 2 AND a = 1", "a = 3 OR (b = 2 AND a = 1)"],
            &["a = 1", "a = 3 OR b = 2"],
        ),
        (
            "lower(status) = 'pending'",
            &["lower(status) = 'pending'::text"],
            &["lower(status) = 'pending'::varchar(3)"],
        ),
        ("a < b", &["b > a"], &["b >= a", "b < a"]),
        ("a = b", &["b = a"], &["b <> a", "a = 1"]),
        ("x < y", &["x < y"], &["x::text < y::text"]),
        (
            "status::int = 1",
            &["status::int = 1"],
            &["status = '1'", "status::text = '1'"],
        ),
    ];
    for (condition, allowed, others) in cases {
        run(
            &mut s,
            &format!("CREATE UNIQUE INDEX arb ON jobs (k) WHERE {condition}"),
        );
        for (filters, expected) in [(allowed, "ok"), (others, "42P10")] {
            for filter in *filters {
                let sql = format!(
                    "INSERT INTO jobs SELECT * FROM jobs WHERE false
                                   ON CONFLICT (k) WHERE {filter} DO NOTHING"
                );
                assert_eq!(
                    code(&mut s, &sql),
                    expected,
                    "{filter} with index WHERE {condition}"
                );
            }
        }
        run(&mut s, "DROP INDEX arb");
    }
}

#[test]
fn on_conflict_validates_target_where() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE DOMAIN non_pending AS TEXT CHECK (VALUE <> 'pending');
         CREATE TABLE jobs (k INT, status TEXT, a INT, d non_pending)",
    );

    run(
        &mut s,
        "CREATE UNIQUE INDEX arb_status ON jobs (k) WHERE status = 'pending'",
    );
    let insert = |pred: &str| {
        format!(
            "INSERT INTO jobs SELECT * FROM jobs WHERE false
             ON CONFLICT (k) WHERE {pred} DO NOTHING"
        )
    };
    assert_eq!(
        code(
            &mut s,
            &insert("status = 'pending' AND nonexistent_col = 1")
        ),
        "42703"
    );
    assert_eq!(
        code(&mut s, &insert("status = 'pending'::non_pending::text")),
        "42P10"
    );
    assert_eq!(
        code(&mut s, &insert("status = 'pending'::non_pending")),
        "42P10"
    );
    assert_eq!(
        code(&mut s, &insert("status = 'pending'::no_such_type::text")),
        "42704"
    );
    assert_eq!(
        code(
            &mut s,
            &insert("status = ANY (ARRAY['pending'::non_pending]::text[])")
        ),
        "42P10"
    );
    assert_eq!(code(&mut s, &insert("a")), "42804");
    assert_eq!(
        code(&mut s, &insert("status = 'pending' AND EXISTS (SELECT 1)")),
        "0A000"
    );
    run(&mut s, "DROP INDEX arb_status");

    run(&mut s, "CREATE UNIQUE INDEX arb_a ON jobs (k) WHERE a = 1");
    assert_eq!(code(&mut s, &insert("a = +('1'::text)")), "42883");
    assert_eq!(code(&mut s, &insert("a = '1'::text")), "42883");
    run(&mut s, "DROP INDEX arb_a");

    run(
        &mut s,
        "CREATE UNIQUE INDEX arb_nn ON jobs (k) WHERE a IS NOT NULL",
    );
    assert_eq!(code(&mut s, &insert("a = '1'::text")), "42883");
    assert_eq!(code(&mut s, &insert("a = status")), "42883");
    assert_eq!(code(&mut s, &insert("a = +('1'::text)")), "42883");
    run(&mut s, "DROP INDEX arb_nn");

    run(
        &mut s,
        "CREATE UNIQUE INDEX arb_dom ON jobs (k) WHERE d = 'ok'",
    );
    assert_eq!(code(&mut s, &insert("d = 'ok'::non_pending")), "42P10");
    assert_eq!(code(&mut s, &insert("d = 'ok'")), "ok");
}

#[test]
fn enum_casts_in_partial_indexes_and_on_conflict() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE state AS ENUM ('running', 'pending', 'done');
         CREATE TYPE other_state AS ENUM ('running', 'pending', 'done');
         CREATE DOMAIN state_dom AS state CHECK (VALUE <> 'done');
         CREATE TABLE jobs (id INT PRIMARY KEY, k INT, status TEXT, x state, d state_dom);
         CREATE TABLE copy (id INT PRIMARY KEY, k INT, status TEXT, x state, d state_dom);
         INSERT INTO jobs (id, k) SELECT i, i FROM generate_series(1, 400) i;
         INSERT INTO jobs SELECT 400 + i, i,
             (ARRAY['running', 'pending', 'done'])[i % 3 + 1],
             (ARRAY['running', 'pending', 'done'])[i % 3 + 1]::state,
             (ARRAY['running', 'pending'])[i % 2 + 1]::state_dom
             FROM generate_series(1, 12) i;
         INSERT INTO copy SELECT * FROM jobs",
    );

    let cases: &[(&str, &[&str], &[&str])] = &[
        (
            "x = 'pending'::state",
            &[
                "x = 'pending'",
                "x = 'pending'::state",
                "x = 'pending'::public.state",
            ],
            &[
                "x = 'running'",
                "x = 'pending'::other_state",
                "x = 'pending'::state_dom",
            ],
        ),
        (
            "x = 'pending'",
            &[
                "x = 'pending'::state",
                "x = 'pending'::public.state",
                "x IN ('pending'::state)",
            ],
            &[
                "x = 'pending'::other_state",
                "x = 'pending'::state_dom",
                "x = 'pending'::text",
            ],
        ),
        (
            "(x = ANY (ARRAY['pending'::state, 'running'::state]))",
            &[
                "x IN ('pending', 'running')",
                "x IN ('running'::state, 'pending'::state)",
                "x = 'pending'",
                "x = 'pending'::state",
                "x = ANY (ARRAY['pending', 'running']::state[])",
                "x = ANY ('{pending,running}'::state[])",
            ],
            &[
                "x IN ('pending', 'done')",
                "x = 'pending'::other_state",
                "x = ANY (ARRAY['pending'::other_state, 'running'::other_state])",
                "x IS NOT NULL",
            ],
        ),
        (
            "x IN ('pending', 'running')",
            &[
                "(x = ANY (ARRAY['pending'::state, 'running'::state]))",
                "x = ANY (ARRAY['pending', 'running']::state[])",
                "x = ANY ('{pending,running}'::state[])",
                "x = 'pending'::state",
            ],
            &[
                "x = ANY (ARRAY['pending'::other_state])",
                "x = ANY ('{pending,done}'::state[])",
            ],
        ),
        (
            "x <> ALL (ARRAY['done'::state])",
            &[
                "x NOT IN ('done')",
                "x <> ALL ('{done}'::state[])",
                "x = 'pending'::state",
            ],
            &["x NOT IN ('done', NULL)", "x <> ALL (ARRAY['done', NULL])"],
        ),
        (
            "x < 'pending'",
            &["x < 'pending'::state", "x < 'pending'::public.state"],
            &["x < 'pending'::other_state"],
        ),
        (
            "status = 'pending'",
            &["status = 'pending'"],
            &[
                "status = 'pending'::state",
                "status = ANY (ARRAY['pending'::state])",
            ],
        ),
    ];

    for (condition, allowed, others) in cases {
        run(
            &mut s,
            &format!("CREATE UNIQUE INDEX part ON jobs (k) WHERE {condition}"),
        );
        for (filters, ok) in [(allowed, true), (others, false)] {
            for filter in *filters {
                // ON CONFLICT
                let oc = format!(
                    "INSERT INTO jobs (id, k, status, x) SELECT id, k, status, x FROM jobs WHERE false
                     ON CONFLICT (k) WHERE {filter} DO NOTHING"
                );
                assert_eq!(
                    code(&mut s, &oc),
                    if ok { "ok" } else { "42P10" },
                    "ON CONFLICT {filter} with index WHERE {condition}"
                );
                // SELECT partial-index scan + result parity
                let plan = explain(&mut s, &format!("SELECT * FROM jobs WHERE {filter}"));
                assert_eq!(
                    plan.contains("using part"),
                    ok,
                    "SELECT {filter} with index WHERE {condition}: {plan}"
                );
                let [found, scanned] = ["jobs", "copy"].map(|t| {
                    outcome(&mut s, &format!("SELECT * FROM {t} WHERE {filter}"), false).unwrap()
                });
                assert_eq!(
                    found, scanned,
                    "SELECT parity for {filter} with index WHERE {condition}"
                );
            }
        }
        run(&mut s, "DROP INDEX part");
    }

    // Enum column with explicit `::text[]` cast is rejected for ON CONFLICT arbiter inference.
    run(
        &mut s,
        "CREATE UNIQUE INDEX part_enum_arr ON jobs (k)
         WHERE (x = ANY (ARRAY['pending'::state, 'running'::state]))",
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO jobs (id, k, status, x) SELECT id, k, status, x FROM jobs WHERE false
             ON CONFLICT (k) WHERE x = ANY (ARRAY['pending', 'running']::text[]) DO NOTHING"
        ),
        "42P10"
    );
    run(&mut s, "DROP INDEX part_enum_arr");

    // Schema-qualified enum: search_path resolution and shadowing against public.state.
    run(
        &mut s,
        "CREATE SCHEMA app;
         CREATE TYPE app.state AS ENUM ('running', 'pending', 'done');
         CREATE TABLE app.jobs (id INT PRIMARY KEY, k INT, x app.state);
         CREATE TABLE app.copy (id INT PRIMARY KEY, k INT, x app.state);
         INSERT INTO app.jobs (id, k) SELECT i, i FROM generate_series(1, 400) i;
         INSERT INTO app.jobs SELECT 400 + i, i, (ARRAY['running', 'pending', 'done'])[i % 3 + 1]::app.state
             FROM generate_series(1, 12) i;
         INSERT INTO app.copy SELECT * FROM app.jobs;
         CREATE UNIQUE INDEX part_app ON app.jobs (k)
             WHERE (x = ANY (ARRAY['pending'::app.state, 'running'::app.state]))",
    );

    // With search_path = public, app: unqualified `::state` refers to public.state, NOT app.state!
    run(&mut s, "SET search_path = public, app");
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO app.jobs SELECT * FROM app.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::app.state DO NOTHING"
        ),
        "ok"
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO app.jobs SELECT * FROM app.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::state DO NOTHING"
        ),
        "42P10"
    );
    assert!(
        explain(
            &mut s,
            "SELECT * FROM app.jobs WHERE x = 'pending'::app.state"
        )
        .contains("using part_app")
    );
    assert!(
        !explain(&mut s, "SELECT * FROM app.jobs WHERE x = 'pending'::state")
            .contains("using part_app")
    );

    // With search_path = app, public: unqualified `::state` resolves to app.state!
    run(&mut s, "SET search_path = app, public");
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO app.jobs SELECT * FROM app.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::state DO NOTHING"
        ),
        "ok"
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO app.jobs SELECT * FROM app.jobs WHERE false
             ON CONFLICT (k) WHERE x = ANY (ARRAY['pending'::state, 'running'::state]) DO NOTHING"
        ),
        "ok"
    );
    assert!(
        explain(&mut s, "SELECT * FROM app.jobs WHERE x = 'pending'::state")
            .contains("using part_app")
    );
    let [found, scanned] = ["app.jobs", "app.copy"].map(|t| {
        outcome(
            &mut s,
            &format!("SELECT * FROM {t} WHERE x = 'pending'::state"),
            false,
        )
        .unwrap()
    });
    assert_eq!(found, scanned);
}

#[test]
fn enum_search_path_shadowing_and_unresolved_casts() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE public.state AS ENUM ('running', 'pending', 'done');
         CREATE SCHEMA app;
         CREATE TYPE app.state AS ENUM ('running', 'pending', 'done');
         CREATE TABLE app.jobs (id INT PRIMARY KEY, k INT, x app.state);
         INSERT INTO app.jobs (id, k) SELECT i, i FROM generate_series(1, 400) i;
         INSERT INTO app.jobs SELECT 400 + i, i, (ARRAY['running', 'pending', 'done'])[i % 3 + 1]::app.state
             FROM generate_series(1, 12) i;",
    );

    // 1. CREATE INDEX with unqualified `::state` under `search_path = app, public` must bind to
    // `app.state` (not `public.state`), matching ON CONFLICT and SELECT.
    run(&mut s, "SET search_path = app, public");
    run(
        &mut s,
        "CREATE UNIQUE INDEX part_app_unqual ON app.jobs (k) WHERE x = 'pending'::state",
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO app.jobs SELECT * FROM app.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::state DO NOTHING"
        ),
        "ok"
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO app.jobs SELECT * FROM app.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::app.state DO NOTHING"
        ),
        "ok"
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO app.jobs SELECT * FROM app.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::public.state DO NOTHING"
        ),
        "42P10"
    );
    assert!(
        explain(&mut s, "SELECT * FROM app.jobs WHERE x = 'pending'::state")
            .contains("using part_app_unqual")
    );
    assert!(
        explain(
            &mut s,
            "SELECT * FROM app.jobs WHERE x = 'pending'::app.state"
        )
        .contains("using part_app_unqual")
    );
    assert!(
        !explain(
            &mut s,
            "SELECT * FROM app.jobs WHERE x = 'pending'::public.state"
        )
        .contains("using part_app_unqual")
    );

    // 2. Cross-kind search_path shadowing: a domain in an earlier schema (`dom_schema.state`)
    // shadows `public.state` enum and must not match the public enum index.
    run(
        &mut s,
        "SET search_path = public;
         CREATE TABLE public.jobs (id INT PRIMARY KEY, k INT, x public.state);
         INSERT INTO public.jobs (id, k) SELECT i, i FROM generate_series(1, 400) i;
         INSERT INTO public.jobs SELECT 400 + i, i, (ARRAY['running', 'pending', 'done'])[i % 3 + 1]::public.state
             FROM generate_series(1, 12) i;
         CREATE UNIQUE INDEX part_pub ON public.jobs (k) WHERE x = 'pending'::public.state;
         CREATE UNIQUE INDEX part_pub_lt ON public.jobs (k) WHERE x < 'pending'::public.state;
         CREATE SCHEMA dom_schema;
         CREATE DOMAIN dom_schema.state AS TEXT CHECK (VALUE <> 'pending');",
    );
    run(&mut s, "SET search_path = dom_schema, public");
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO public.jobs SELECT * FROM public.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::state DO NOTHING"
        ),
        "42P10"
    );
    assert!(
        !explain(
            &mut s,
            "SELECT * FROM public.jobs WHERE x = 'pending'::state"
        )
        .contains("using part_pub")
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT * FROM public.jobs WHERE x = 'pending'::state"
        ),
        "23514"
    );
    // Explicit `::public.state` still resolves to the public enum and matches `part_pub`.
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO public.jobs SELECT * FROM public.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::public.state DO NOTHING"
        ),
        "ok"
    );
    assert!(
        explain(
            &mut s,
            "SELECT * FROM public.jobs WHERE x = 'pending'::public.state"
        )
        .contains("using part_pub")
    );

    // 3. Unresolved unqualified cast when `public` is absent from `search_path` must NOT match
    // `public.state` (and ON CONFLICT / CREATE INDEX fail cleanly with 42704).
    run(&mut s, "CREATE SCHEMA empty_schema");
    run(&mut s, "SET search_path = empty_schema");
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO public.jobs SELECT * FROM public.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::state DO NOTHING"
        ),
        "42704"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE UNIQUE INDEX part_missing ON public.jobs (k) WHERE x = 'pending'::state"
        ),
        "42704"
    );
    assert!(
        !explain(
            &mut s,
            "SELECT * FROM public.jobs WHERE x = 'pending'::state"
        )
        .contains("using part_pub")
    );
    assert!(
        !explain(
            &mut s,
            "SELECT * FROM public.jobs WHERE x < 'pending'::state"
        )
        .contains("using part_pub_lt")
    );
    // Explicit `::public.state` still works even when `public` is excluded from `search_path`.
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO public.jobs SELECT * FROM public.jobs WHERE false
             ON CONFLICT (k) WHERE x = 'pending'::public.state DO NOTHING"
        ),
        "ok"
    );
    assert!(
        explain(
            &mut s,
            "SELECT * FROM public.jobs WHERE x = 'pending'::public.state"
        )
        .contains("using part_pub")
    );
    assert!(
        explain(
            &mut s,
            "SELECT * FROM public.jobs WHERE x < 'pending'::public.state"
        )
        .contains("using part_pub_lt")
    );

    // 4. Nested/non-normalized casts (e.g. `('pending'::state)::text` and `x < ANY (ARRAY[...])`)
    // must also reject unresolved unqualified casts when `public` is absent from `search_path`.
    run(
        &mut s,
        "SET search_path = public;
         CREATE TABLE public.t1 (id INT PRIMARY KEY, k INT, t TEXT, x public.state);
         INSERT INTO public.t1 (id, k) SELECT i, i FROM generate_series(1, 400) i;
         INSERT INTO public.t1 VALUES (500, 500, 'pending', 'running');
         CREATE UNIQUE INDEX p_nested_cast ON public.t1 (k) WHERE t = ('pending'::public.state)::text;
         CREATE UNIQUE INDEX p_any_lt ON public.t1 (k) WHERE x < ANY (ARRAY['pending'::public.state]);",
    );
    run(&mut s, "SET search_path = empty_schema");
    assert!(
        !explain(
            &mut s,
            "SELECT * FROM public.t1 WHERE t = ('pending'::state)::text"
        )
        .contains("using p_nested_cast")
    );
    assert!(
        !explain(
            &mut s,
            "SELECT * FROM public.t1 WHERE x < ANY (ARRAY['pending'::state])"
        )
        .contains("using p_any_lt")
    );
    // Explicitly qualified `::public.state` still matches both indexes.
    assert!(
        explain(
            &mut s,
            "SELECT * FROM public.t1 WHERE t = ('pending'::public.state)::text"
        )
        .contains("using p_nested_cast")
    );
    assert!(
        explain(
            &mut s,
            "SELECT * FROM public.t1 WHERE x < ANY (ARRAY['pending'::public.state])"
        )
        .contains("using p_any_lt")
    );

    // 5. Domain over composite in CREATE INDEX must keep the domain name (not clobber to base type),
    // and SELECT partial-index scans must still match unqualified composite and domain-over-composite casts.
    run(
        &mut s,
        "SET search_path = public;
         CREATE TYPE public.pt AS (x INT);
         CREATE DOMAIN app.pt_dom AS public.pt CHECK ((VALUE).x > 0);
         CREATE DOMAIN public.pt_dom AS public.pt CHECK ((VALUE).x > 0);
         CREATE TABLE public.t2 (id INT PRIMARY KEY, k INT, c public.pt);
         INSERT INTO public.t2 (id, k) SELECT i, i FROM generate_series(1, 400) i;
         INSERT INTO public.t2 VALUES (500, 500, '(1)');
         CREATE UNIQUE INDEX p_comp_dom ON public.t2 (k) WHERE c = '(1)'::app.pt_dom;
         CREATE UNIQUE INDEX p_comp ON public.t2 (k) WHERE c = '(1)'::pt;
         CREATE UNIQUE INDEX p_pub_comp_dom ON public.t2 (k) WHERE c = '(1)'::pt_dom;",
    );
    let def = q(
        &mut s,
        "SELECT pg_get_indexdef('public.p_comp_dom'::regclass)",
    );
    assert!(
        def.contains("app.pt_dom"),
        "expected domain name preserved in pg_get_indexdef, got: {def}"
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO public.t2 SELECT * FROM public.t2 WHERE false
             ON CONFLICT (k) WHERE c = '(1)'::app.pt_dom DO NOTHING"
        ),
        "ok"
    );
    assert!(
        explain(&mut s, "SELECT * FROM public.t2 WHERE c = '(1)'::pt").contains("using p_comp")
    );
    assert!(
        explain(&mut s, "SELECT * FROM public.t2 WHERE c = '(1)'::pt_dom")
            .contains("using p_pub_comp_dom")
    );

    // 6. Composite containing an enum: Walk::rank() synthesized casts must still be schema-qualified
    // so both ON CONFLICT and SELECT use the partial index.
    run(
        &mut s,
        "CREATE TYPE public.st AS ENUM ('a', 'b', 'c');
         CREATE TYPE public.pair AS (s public.st, n INT);
         CREATE TABLE public.t3 (id INT PRIMARY KEY, k INT, p public.pair);
         INSERT INTO public.t3 (id, k) SELECT i, i FROM generate_series(1, 400) i;
         INSERT INTO public.t3 VALUES (500, 500, '(a,1)');
         CREATE UNIQUE INDEX p_pair ON public.t3 (k) WHERE p < '(b,1)';",
    );
    assert_eq!(
        code(
            &mut s,
            "INSERT INTO public.t3 SELECT * FROM public.t3 WHERE false
             ON CONFLICT (k) WHERE p < '(b,1)' DO NOTHING"
        ),
        "ok"
    );
    assert!(explain(&mut s, "SELECT * FROM public.t3 WHERE p < '(b,1)'").contains("using p_pair"));

    // 7. Built-in `::jsonpath` and `::jsonpath[]` casts remain accepted in CREATE INDEX and ON CONFLICT WHERE.
    run(
        &mut s,
        "CREATE TABLE public.jdocs (k INT, doc JSONB);
         CREATE UNIQUE INDEX p_jpath ON public.jdocs (k)
             WHERE jsonb_path_exists(doc, '$.a'::jsonpath);
         CREATE UNIQUE INDEX p_jpath_arr ON public.jdocs (k)
             WHERE doc @? ANY(ARRAY['$.a']::jsonpath[]);",
    );
    for sql in [
        "INSERT INTO public.jdocs SELECT * FROM public.jdocs WHERE false
         ON CONFLICT (k) WHERE jsonb_path_exists(doc, '$.a'::jsonpath) DO NOTHING",
        "INSERT INTO public.jdocs SELECT * FROM public.jdocs WHERE false
         ON CONFLICT (k) WHERE jsonb_path_exists(doc, '$.a'::pg_catalog.jsonpath) DO NOTHING",
        "INSERT INTO public.jdocs SELECT * FROM public.jdocs WHERE false
         ON CONFLICT (k) WHERE doc @? ANY(ARRAY['$.a']::jsonpath[]) DO NOTHING",
        "INSERT INTO public.jdocs SELECT * FROM public.jdocs WHERE false
         ON CONFLICT (k) WHERE doc @? ANY(ARRAY['$.a']::pg_catalog.jsonpath[]) DO NOTHING",
    ] {
        assert_eq!(code(&mut s, sql), "ok", "{sql}");
    }
}

#[test]
fn alternating_and_or_partial_index_does_not_hang() {
    let mut s = sess(&store());
    run(&mut s, "CREATE TABLE t (k INT, a INT, b INT)");
    // `AND` binds tighter than `OR`, so wrapping only the `OR` levels produces 18 alternating
    // AND/OR levels while staying within the debug-build parser nesting limit (depth 25+ is also
    // covered directly by `partial_index::tests::implies_bounds_alternating_and_or_without_hang`).
    let build = |offset: i32| {
        let mut expr = format!("a = {}", offset + 18);
        for d in (0..18).rev() {
            let leaf = format!("b = {}", offset + d);
            expr = if d % 2 == 0 {
                format!("{leaf} AND ({expr})")
            } else {
                format!("{leaf} OR {expr}")
            };
        }
        expr
    };
    let pred_a = build(0);
    let pred_b = build(100);
    run(
        &mut s,
        &format!("CREATE UNIQUE INDEX arb ON t (k) WHERE {pred_a}"),
    );
    let start = std::time::Instant::now();
    assert_eq!(
        code(
            &mut s,
            &format!(
                "INSERT INTO t SELECT * FROM t WHERE false ON CONFLICT (k) WHERE {pred_a} DO NOTHING"
            )
        ),
        "ok"
    );
    assert_eq!(
        code(
            &mut s,
            &format!(
                "INSERT INTO t SELECT * FROM t WHERE false ON CONFLICT (k) WHERE {pred_b} DO NOTHING"
            )
        ),
        "42P10"
    );
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "alternating AND/OR ON CONFLICT took {:?}",
        start.elapsed()
    );
}

#[test]
fn only_an_index_with_all_rows_is_used() {
    let st = store();
    let mut s = sess(&st);
    few_values(&mut s);
    // The condition of the index, those that allow no other rows, and those that do.
    let cases: &[(&str, &[&str], &[&str])] = &[
        (
            "n = 1",
            &[
                "n = 1",
                "n = 1.0",
                "1.00 = n",
                "n = '1'",
                "n IN (1.0)",
                "n = 1 AND k > 3",
                "few.n = 1",
            ],
            &[
                "n = 2",
                "n >= 1",
                "n = 1 OR k = 3",
                "NOT n = 1",
                "n IN (1, 2)",
                "k = 1",
                "n = NULL",
                "n = k",
            ],
        ),
        (
            "n > 1",
            &[
                "n > 1",
                "n > 1.5",
                "n = 2",
                "n >= 1.01",
                "n IN (2, 1.5)",
                "n BETWEEN 1.5 AND 9",
                "2 < n",
                "n = 'NaN'",
                "n = 1.5 OR n = 2",
                "n > 1 AND n < 9",
                "(n > 2 OR n = 2) AND k > 0",
            ],
            &[
                "n >= 1",
                "n > 0.5",
                "n = 1",
                "n < 5",
                "n IN (1, 2)",
                "n BETWEEN 1 AND 9",
                "n <> 1",
                "n = 2 OR k = 1",
                "n IS NOT NULL",
                "NOT n > 1",
                "n NOT BETWEEN -5 AND 9",
                "n NOT IN (0, 1)",
            ],
        ),
        (
            "n BETWEEN 1 AND 2",
            &[
                "n BETWEEN 1 AND 2",
                "n = 1.5",
                "n >= 1 AND n <= 2",
                "n IN (1, 2)",
                "n BETWEEN 1.1 AND 1.9",
            ],
            &["n >= 1", "n <= 2", "n BETWEEN 1 AND 3", "n BETWEEN 0 AND 2"],
        ),
        (
            "f >= 0",
            &[
                "f = 0",
                "f = '-0'::float8",
                "f > 0",
                "f = 'NaN'",
                "f >= '-0'",
            ],
            &["f > -1", "f < 5"],
        ),
        (
            "f > 0",
            &["f > 0", "f = 'NaN'", "f = 1"],
            &["f = 0", "f = '-0'", "f >= '-0'"],
        ),
        (
            "f < 5",
            &["f < 5", "f = 1", "f < 0"],
            &["f = 'NaN'", "f <= 5", "f < 'NaN'"],
        ),
        (
            "i <> 1",
            &["i <> 1", "i = 2", "i > 1", "i < 1", "i IN (0, 2)"],
            &["i > 0", "i IN (0, 1)", "i IS NOT NULL", "i >= 1"],
        ),
        (
            "i > 1",
            &["i > 1", "i = 2", "i > 2"],
            &["i > 0.5", "i >= 1", "i > 1 OR true"],
        ),
        // More digits than a `FLOAT` has.
        (
            "b > 9007199254740992",
            &["b > 9007199254740992", "b = 9007199254740993"],
            &["b > 9007199254740992::float8", "b > 9007199254740991"],
        ),
        (
            "t = 'a'",
            &[
                "t = 'a'",
                "'a' = t",
                "t IN ('a')",
                "t = 'a' AND lower(t) = 'a'",
            ],
            &[
                "t = 'a '",
                "t = 'A'",
                "lower(t) = 'a'",
                "t LIKE 'a'",
                "t > 'a'",
            ],
        ),
        (
            "t IN ('a', 'b')",
            &["t = 'a'", "t IN ('b', 'a')", "t = 'a' OR t = 'b'"],
            &[
                "t IN ('a', 'c')",
                "t = 'c'",
                "t = 'a' OR k = 1",
                "t NOT IN ('a', 'b')",
            ],
        ),
        (
            "t = ANY (ARRAY['a'::text, 'b'::text])",
            &[
                "t = 'a'",
                "t IN ('b', 'a', 'a')",
                "t = 'b' OR t = 'a'",
                "t::varchar = 'a'",
                "t = ANY ('{a,b}'::text[])",
            ],
            &[
                "t IN ('a', 'c')",
                "t IN ('a', NULL)",
                "t = ANY (ARRAY['a', NULL])",
                "t = ANY ('{a,NULL}'::text[])",
                "t::varchar(1) = 'a'",
                "t = 'a '",
                "t IS NOT NULL",
            ],
        ),
        (
            "t = 'a' OR t = 'b'",
            &[
                "t IN ('b', 'a')",
                "t = ANY (ARRAY['b', 'a'])",
                "t = ANY ('{b,a}'::text[])",
            ],
            &["t = ANY (ARRAY['a', 'c'])", "t <> ALL (ARRAY['a', 'b'])"],
        ),
        (
            "t <> ALL (ARRAY['b'::text, 'a'::text])",
            &[
                "t NOT IN ('a', 'b')",
                "t NOT IN ('a', 'b', 'c')",
                "t <> ALL ('{a,b}'::text[])",
                "t <> 'a' AND t <> 'b'",
            ],
            &[
                "t NOT IN ('a')",
                "t NOT IN ('a', 'b', NULL)",
                "t <> ALL (ARRAY['a', 'b', NULL])",
                "t <> ALL ('{a,b,NULL}'::text[])",
                "t <> 'a' OR t <> 'b'",
                "t <> ALL (ARRAY[]::text[])",
                "t <> ALL ('{}'::text[])",
            ],
        ),
        (
            "t NOT IN ('a', 'b')",
            &[
                "t != ALL (ARRAY['b', 'a'])",
                "t <> ALL ('{b,a}'::text[])",
                "t = 'c'",
            ],
            &[
                "t != ALL (ARRAY['b'])",
                "t NOT IN ('a', 'b', NULL)",
                "t <> ALL (ARRAY['a', 'b', NULL])",
                "t <> ANY (ARRAY['b', 'a'])",
            ],
        ),
        ("i < k", &["k > i"], &["k >= i", "i > k"]),
        (
            "t = 'a' OR i = 2",
            &["t = 'a'", "i = 2", "i = 2 OR t = 'a'", "t = 'a' AND k = 5"],
            &["i = 3", "t = 'a' OR i = 3"],
        ),
        (
            "t = 'a' AND i > 0",
            &["i = 2 AND t = 'a'", "t = 'a' AND k > 1 AND i > 0"],
            &["t = 'a'", "i > 0", "t = 'a' OR i > 0"],
        ),
        (
            "t IS NOT NULL",
            &[
                "t IS NOT NULL",
                "t = 'a'",
                "t > ''",
                "t LIKE 'a%'",
                "t IN ('a', 'b')",
                "t BETWEEN 'a' AND 'b'",
                "t <> 'a'",
                "t = v",
            ],
            &[
                "t IS NULL",
                "t IS DISTINCT FROM 'a'",
                "coalesce(t, 'a') = 'a'",
                "k = 1",
                "t = 'a' OR k = 1",
                "(t = 'a') IS NOT TRUE",
            ],
        ),
        (
            "i IS NOT NULL",
            &["i = 1", "i < 5", "i > 1.5"],
            &["i IS NOT DISTINCT FROM NULL", "i + 1 IS NULL"],
        ),
        (
            "t = 'a' AND i IS NULL",
            &["i IS NULL AND t = 'a'"],
            &[
                "t = 'a'",
                "t = 'a' AND i IS NOT NULL",
                "t = 'a' AND k IS NULL",
            ],
        ),
        (
            "a",
            &["a", "a = true", "a AND k > 1"],
            &["NOT a", "a = false", "a IS NOT TRUE", "a IS NOT NULL"],
        ),
        (
            "NOT a",
            &["NOT a", "a = false"],
            &["a", "a IS NOT TRUE", "a IS NULL"],
        ),
        ("a = false", &["NOT a", "a = false"], &["a"]),
        ("a IS NOT NULL", &["a", "NOT a", "a = true"], &["a IS NULL"]),
        (
            "lower(t) = 'a'",
            &["lower(t) = 'a'", "k > 3 AND lower(t) = 'a'"],
            &[
                "t = 'a'",
                "upper(t) = 'a'",
                "lower(t) = 'b'",
                "lower(v) = 'a'",
            ],
        ),
        (
            "c > 'a'",
            &["c > 'a'", "c = 'b'", "c > 'b'"],
            &["c = 'a'", "c >= 'a'", "c > 'A'"],
        ),
        (
            "c > 'a '",
            &["c > 'a '", "c = 'b'"],
            &["c = 'a'", "c >= 'a'", "c > 'a'"],
        ),
        ("c = 'a '", &["c = 'a '"], &["c = 'a'", "c = 'a  '"]),
        (
            "v > 'a '",
            &["v > 'a '", "v = 'b'"],
            &["v = 'a'", "v = 'a '", "v > 'a'"],
        ),
        (
            "d > '2025-01-01'",
            &[
                "d > '2025-01-01'",
                "d = '2025-01-02'",
                "d > '2025-01-01'::date",
            ],
            &["d >= '2025-01-01'", "d > '2024-12-31'"],
        ),
        (
            "ts > '2025-01-02 00:00+00'",
            &["ts > '2025-01-02 00:00+00'", "ts > '2025-01-02 02:00+01'"],
            &["ts > '2025-01-02 02:00+03'"],
        ),
    ];
    let mut wrong = Vec::new();
    for (condition, allowed, others) in cases {
        run(
            &mut s,
            &format!("CREATE INDEX part ON few (k) WHERE {condition}"),
        );
        for (filters, is_used) in [(allowed, true), (others, false)] {
            for filter in *filters {
                let plan = explain(&mut s, &format!("SELECT * FROM few WHERE {filter}"));
                if plan.contains("using part") != is_used {
                    wrong.push(format!("{filter} with an index WHERE {condition}: {plan}"));
                }
                let [found, scanned] = ["few", "copy"].map(|t| {
                    let filter = filter.replace("few.", &format!("{t}."));
                    outcome(&mut s, &format!("SELECT * FROM {t} WHERE {filter}"), false).unwrap()
                });
                if found != scanned {
                    wrong.push(format!(
                        "{filter} with an index WHERE {condition} finds {found:?}, not {scanned:?}"
                    ));
                }
            }
        }
        run(&mut s, "DROP INDEX part");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The labels of an enum are stored as text, but are in the order of the type.
#[test]
fn labels_have_an_order_of_their_own() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
         CREATE TABLE few (id INT PRIMARY KEY, k INT, m mood); CREATE TABLE copy (id INT PRIMARY KEY, k INT, m mood);
         INSERT INTO few SELECT i, i, CASE WHEN i <= 9 THEN (ARRAY['sad', 'ok', 'happy'])[i % 3 + 1]::mood END
             FROM generate_series(1, 400) i;
         INSERT INTO copy SELECT * FROM few",
    );
    let conditions = [
        "m > 'ok'",
        "m >= 'ok'",
        "m < 'ok'",
        "m <= 'ok'",
        "m = 'ok'",
        "m = 'sad'",
        "m = 'happy'",
        "m <> 'ok'",
        "m <> 'sad'",
        "m IN ('sad', 'happy')",
        "m IN ('ok', 'sad')",
        "m BETWEEN 'sad' AND 'ok'",
        "'ok' < m",
        "m IS NOT NULL",
        "m > 'sad' AND m < 'happy'",
    ];
    for (i, condition) in conditions.iter().enumerate() {
        run(
            &mut s,
            &format!("CREATE INDEX few_{i} ON few (k) WHERE {condition}"),
        );
    }
    let mut used = 0;
    for (change, ok) in [
        ("SELECT 1", "ok"),
        ("ALTER TYPE mood ADD VALUE 'angry' BEFORE 'sad'", "ok"),
        (
            "INSERT INTO TBL VALUES (501, 1, 'angry'), (502, 2, 'happy')",
            "ok",
        ),
        ("UPDATE TBL SET m = 'angry' WHERE id = 3", "ok"),
        ("ALTER TYPE mood RENAME VALUE 'ok' TO 'zen'", "zen"),
        ("UPDATE TBL SET m = 'zen' WHERE id IN (4, 501)", "zen"),
    ] {
        for table in ["few", "copy"]
            .iter()
            .take(if change.contains("TBL") { 2 } else { 1 })
        {
            run(&mut s, &change.replace("TBL", table));
        }
        // Only one index at a time, so that each one is tried.
        for (i, index) in conditions.iter().enumerate() {
            run(&mut s, "BEGIN");
            for other in (0..conditions.len()).filter(|other| *other != i) {
                run(&mut s, &format!("DROP INDEX few_{other}"));
            }
            for condition in conditions {
                let condition = condition.replace("'ok'", &format!("'{ok}'"));
                let sql = format!("SELECT id, m FROM TBL WHERE {condition}");
                let [found, scanned] = ["few", "copy"]
                    .map(|t| outcome(&mut s, &sql.replace("TBL", t), false).unwrap());
                assert_eq!(
                    found, scanned,
                    "{condition} with an index WHERE {index} after {change}"
                );
                used += usize::from(explain(&mut s, &sql.replace("TBL", "few")).contains("few_"));
            }
            run(&mut s, "ROLLBACK");
        }
    }
    assert!(used > 60, "{used} plans used an index");
}

/// Something to compare a column with, often of another type.
fn value(rng: &mut StdRng, column: &str) -> &'static str {
    let values: &[&str] = match column {
        "k" => &["1", "3", "5.5", "7", "'9'", "12", "NULL", "4::float8"],
        "i" => &["0", "1", "2", "1.0", "1.5", "2::float8", "'3'"],
        "b" => &[
            "9007199254740992",
            "9007199254740993",
            "9007199254740992::float8",
            "9007199254740994.0",
            "'9007199254740995'",
        ],
        "n" => &[
            "0",
            "1",
            "1.0",
            "1.5",
            "2.00",
            "0.5::float8",
            "'NaN'",
            "'NaN'::float8",
            "1::float8",
        ],
        "f" => &[
            "0",
            "'-0'",
            "-0.0::float8",
            "'NaN'",
            "0.1",
            "0.1::float8",
            "1",
            "'Infinity'",
            "'NaN'::numeric",
            "0.1::real",
        ],
        "r" => &[
            "0.1",
            "0.1::real",
            "0.1::float8",
            "0.3",
            "1",
            "'0.7'",
            "0.7::real",
        ],
        "t" | "c" | "v" => &[
            "'a'",
            "'b'",
            "'a '",
            "'a  '",
            "'A'",
            "''",
            "'a'::char(3)",
            "'b'::varchar",
            "'ab'::char(1)",
        ],
        "d" | "ts" => &[
            "'2025-01-01'",
            "'2025-01-02'",
            "'2025-01-02'::date",
            "'2025-01-02 00:00'::timestamp",
            "'2025-01-01 12:00+00'::timestamptz",
            "'2025-01-03 00:00+00'",
            "'infinity'",
        ],
        _ => &["true", "false", "'t'"],
    };
    values.choose(rng).unwrap()
}

const COLUMNS: [&str; 11] = ["k", "i", "b", "n", "f", "r", "t", "c", "v", "d", "ts"];

fn part(rng: &mut StdRng, column: &str) -> String {
    let op = ["=", "=", "=", "<", "<=", ">", ">=", "<>"]
        .choose(rng)
        .unwrap();
    let [x, y] = [(); 2].map(|()| value(rng, column));
    match rng.random_range(0..16) {
        0 => format!("{column} IS NULL"),
        1 | 2 => format!("{column} IS NOT NULL"),
        3 => format!("{column} IN ({x}, {y})"),
        4 => format!("{column} BETWEEN {x} AND {y}"),
        5 => format!("{x} {op} {column}"),
        6 => format!("NOT {column} {op} {x}"),
        7 => format!("({column} {op} {x} OR {column} = {y})"),
        8 => format!("{column} IS DISTINCT FROM {x}"),
        9 => [
            "a",
            "NOT a",
            "a = true",
            "a IS NOT NULL",
            "a = false",
            "a IS TRUE",
        ]
        .choose(rng)
        .unwrap()
        .to_string(),
        10 | 11 => [
            "lower(t) = 'a'",
            "'a ' = lower(t)",
            "lower(t) IS NOT NULL",
            "k % 3 = 1",
            "k % 3 = 1.5",
            "k % 3 = NULL",
            "coalesce(n, 0) = 0",
            "coalesce(n, 0) = 'NaN'",
            "abs(f) = '-0'",
            "abs(f) = 1",
            "(k % 3 = 1 AND lower(t) = 'a')",
            "(coalesce(n, 0) = 1 AND k = '9')",
            "(k = 5.5 AND coalesce(n, 0) = 1)",
            "(coalesce(n, 0) = 0.5 AND NULL = k)",
        ]
        .choose(rng)
        .unwrap()
        .to_string(),
        _ => format!("{column} {op} {x}"),
    }
}

fn condition(rng: &mut StdRng, columns: &[&str]) -> String {
    let mut parts = Vec::new();
    for _ in 0..rng.random_range(1..4) {
        let column = columns.choose(rng).unwrap();
        parts.push(part(rng, column));
    }
    let is_or = rng.random_range(0..5) == 0;
    parts.join(if is_or { " OR " } else { " AND " })
}

fn find_what_a_scan_finds(seed: u64) {
    let st = store();
    let mut s = sess(&st);
    few_values(&mut s);
    let mut rng = StdRng::seed_from_u64(seed);
    let (mut used, mut failed) = (0, 0);
    for round in 0..40 {
        // Few columns, so that a query often has the condition of an index.
        let columns: Vec<_> = COLUMNS.choose_multiple(&mut rng, 2).copied().collect();
        let mut conditions = Vec::new();
        for i in 0..4 {
            let condition = condition(&mut rng, &columns);
            let key = [
                "k",
                "n, id",
                "t, k",
                "id DESC",
                "f",
                "i, ts",
                "ts DESC NULLS LAST",
                "lower(t)",
                "(k % 3), lower(t)",
                "coalesce(n, 0), k",
                "abs(f)",
            ]
            .choose(&mut rng)
            .unwrap();
            let sql = format!("CREATE INDEX part{i} ON few ({key}) WHERE {condition}");
            if outcome(&mut s, &sql, true).is_ok() {
                conditions.push(condition);
            }
        }
        if round % 3 > 0 {
            let level = ["READ COMMITTED", "SERIALIZABLE"][round % 2];
            run(&mut s, &format!("BEGIN ISOLATION LEVEL {level}"));
            for t in ["few", "copy"] {
                run(
                    &mut s,
                    &format!(
                        "INSERT INTO {t} SELECT id + 50, k, i, b, n, f, r, t, c, v, a, d, ts FROM {t} WHERE id > 400;
                         UPDATE {t} SET i = i + 1, t = 'a', n = NULL, f = 0, a = NOT a WHERE id % 5 = 0 AND id > 400;
                         DELETE FROM {t} WHERE id % 7 = 0"
                    ),
                );
            }
        }
        for _ in 0..12 {
            let mut filter = condition(&mut rng, &columns);
            if !conditions.is_empty() && rng.random_range(0..3) == 0 {
                let known = conditions.choose(&mut rng).unwrap();
                filter = format!("({known}) AND ({filter})");
            }
            let order = ["id", "k, id", "n DESC, id", "ts, id DESC", "f, t, id"]
                .choose(&mut rng)
                .unwrap();
            let limit = [3, 20, 1000].choose(&mut rng).unwrap();
            for (sql, ordered) in [
                (format!("SELECT * FROM TBL WHERE {filter}"), false),
                (
                    format!("SELECT id FROM TBL WHERE {filter} ORDER BY {order} LIMIT {limit}"),
                    true,
                ),
                (
                    format!("SELECT count(*), max(k), min(ts) FROM TBL WHERE {filter}"),
                    false,
                ),
                (
                    format!("SELECT count(*) FROM (SELECT id FROM TBL WHERE {filter} LIMIT 5) l"),
                    false,
                ),
                (
                    format!("BEGIN; UPDATE TBL SET k = 5, a = true WHERE {filter} RETURNING id"),
                    false,
                ),
                (
                    format!("BEGIN; DELETE FROM TBL WHERE {filter} RETURNING id"),
                    false,
                ),
            ] {
                let in_tx = s.tx_status_byte() != b'I';
                let change = sql.strip_prefix("BEGIN; ");
                if change.is_some() {
                    run(&mut s, if in_tx { "SAVEPOINT change" } else { "BEGIN" });
                }
                let sql = change.unwrap_or(&sql);
                let [found, scanned] =
                    ["few", "copy"].map(|t| outcome(&mut s, &sql.replace("TBL", t), ordered));
                if change.is_some() {
                    run(
                        &mut s,
                        if in_tx {
                            "ROLLBACK TO change"
                        } else {
                            "ROLLBACK"
                        },
                    );
                }
                failed += usize::from(scanned.is_err());
                assert_eq!(found, scanned, "{sql}\n{conditions:?}");
            }
            let plan = explain(&mut s, &format!("SELECT * FROM few WHERE {filter}"));
            used += usize::from(plan.contains("using part"));
        }
        if round % 3 > 0 {
            run(&mut s, "ROLLBACK");
        }
        for i in 0..4 {
            run(&mut s, &format!("DROP INDEX IF EXISTS part{i}"));
        }
    }
    assert!(used > 60, "{used} plans used a partial index");
    assert!(failed < 600, "{failed} queries failed");
}

#[test]
fn queries_find_what_a_scan_finds() {
    std::thread::scope(|sc| {
        for seed in 0..3 {
            sc.spawn(move || find_what_a_scan_finds(seed));
        }
    });
}

/// `sN` is NULL in N permille of the rows, spread evenly. `late` is NULL in the last 20 rows.
fn shipments(st: &KvistStore, rows: u64) -> Session {
    let mut s = sess(st);
    run(
        &mut s,
        &format!(
            "CREATE TABLE ship (id INT PRIMARY KEY, org INT NOT NULL, status TEXT NOT NULL, at INT NOT NULL,
                 s1 INT, s10 INT, s100 INT, s900 INT, late INT, note TEXT);
             INSERT INTO ship SELECT i, i % 50, CASE WHEN i % 1000 = 7 THEN 'failed' WHEN i % 10 = 0 THEN 'open' ELSE 'paid' END, i,
                 CASE WHEN i % 1000 > 0 THEN i END, CASE WHEN i % 100 > 0 THEN i END, CASE WHEN i % 10 > 0 THEN i END,
                 CASE WHEN i % 10 = 0 THEN i END, CASE WHEN i <= {rows} - 20 THEN i END, 'a longer note for row ' || i
                 FROM generate_series(1, {rows}) i;
             CREATE INDEX ship_s1 ON ship (id) WHERE s1 IS NULL;
             CREATE INDEX ship_s10 ON ship (id) WHERE s10 IS NULL;
             CREATE INDEX ship_s100 ON ship (id) WHERE s100 IS NULL;
             CREATE INDEX ship_s900 ON ship (id) WHERE s900 IS NULL;
             CREATE INDEX ship_late ON ship (at) WHERE late IS NULL;
             CREATE INDEX ship_failed ON ship (org) WHERE status = 'failed';
             CREATE INDEX ship_paid ON ship (org, at) WHERE status = 'paid'"
        ),
    );
    s
}

#[test]
fn few_rows_take_few_pages() {
    let st = store();
    let mut s = shipments(&st, 20_000);
    let scan = pages(&st, &mut s, "SELECT * FROM ship");
    assert!(scan > 200, "{scan}");
    for begin in ["", "BEGIN", "BEGIN ISOLATION LEVEL SERIALIZABLE"] {
        run(&mut s, begin);
        for (query, max) in [
            ("SELECT * FROM ship WHERE s1 IS NULL", scan / 2),
            (
                "SELECT * FROM ship WHERE s1 IS NULL AND note LIKE '%7'",
                scan / 2,
            ),
            ("SELECT count(*) FROM ship WHERE s1 IS NULL", scan / 2),
            ("SELECT * FROM ship WHERE late IS NULL", scan / 2),
            (
                "SELECT * FROM ship WHERE late IS NULL ORDER BY id LIMIT 20",
                scan / 2,
            ),
            ("SELECT * FROM ship WHERE late IS NULL LIMIT 20", scan / 2),
            (
                "SELECT * FROM ship WHERE late IS NULL ORDER BY at DESC LIMIT 5",
                scan / 4,
            ),
            ("SELECT * FROM ship WHERE status = 'failed'", scan / 2),
            (
                "SELECT * FROM ship WHERE status = 'failed' AND org = 7",
                scan / 2,
            ),
            (
                "SELECT * FROM ship WHERE status = 'paid' AND org = 7 ORDER BY at DESC LIMIT 20",
                scan / 2,
            ),
            (
                "SELECT * FROM ship WHERE status = 'paid' AND org = 7 AND at > 19000",
                scan / 2,
            ),
            (
                "SELECT * FROM ship WHERE s10 IS NULL ORDER BY id LIMIT 20",
                scan / 2,
            ),
            // Enough rows are near the start of the table.
            (
                "SELECT * FROM ship WHERE s100 IS NULL ORDER BY id LIMIT 20",
                scan / 2,
            ),
            (
                "SELECT * FROM ship WHERE s900 IS NULL ORDER BY id LIMIT 20",
                scan / 4,
            ),
            ("SELECT * FROM ship WHERE s900 IS NULL LIMIT 20", scan / 4),
            ("SELECT * FROM ship WHERE id > 100 AND s1 IS NULL", scan / 2),
            (
                "SELECT * FROM ship WHERE id > 100 AND s100 IS NULL ORDER BY id LIMIT 20",
                scan / 2,
            ),
            (
                "SELECT * FROM ship WHERE id > 100 AND s900 IS NULL ORDER BY id LIMIT 20",
                scan / 4,
            ),
            (
                "SELECT * FROM ship WHERE id > 100 AND s900 IS NULL",
                scan + 30,
            ),
            // Many rows are read by a scan.
            ("SELECT * FROM ship WHERE s900 IS NULL", scan + 30),
            ("SELECT count(note) FROM ship WHERE s900 IS NULL", scan + 30),
            ("SELECT * FROM ship WHERE status = 'paid'", scan + 30),
            (
                "SELECT * FROM ship WHERE status = 'paid' ORDER BY id LIMIT 20",
                scan / 4,
            ),
        ] {
            let stops_in_index = !query.contains("late IS NULL") || query.contains("ORDER BY at");
            if begin.contains("SERIALIZABLE") && query.contains("LIMIT") && !stops_in_index {
                // A limit then stays with the scan, whatever the index.
                continue;
            }
            let n = pages(&st, &mut s, query);
            assert!(n <= max, "{begin} {query}: {n} pages, not {max}");
        }
        if !begin.is_empty() {
            run(&mut s, "ROLLBACK");
        }
    }
    for change in [
        "UPDATE ship SET note = 'x' WHERE status = 'failed'",
        "DELETE FROM ship WHERE status = 'failed'",
    ] {
        let n = pages(&st, &mut s, &format!("BEGIN; {change}; ROLLBACK"));
        assert!(n < scan * 3 / 2, "{change}: {n} pages, not {scan}");
    }
}

/// A range of the primary key, or of an index of all rows on the same column, finds more rows than a
/// partial index has.
#[test]
fn a_range_does_not_hide_a_smaller_partial_index() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE jobs (id INT PRIMARY KEY, k INT, done_at DATE, note TEXT);
         INSERT INTO jobs SELECT i, i * 7919 % 20000, CASE WHEN i % 1000 > 0 THEN '2025-01-01'::date END, repeat('x', 100)
             FROM generate_series(1, 20000) i;
         CREATE INDEX jobs_k ON jobs (k);
         CREATE INDEX open_k ON jobs (k) WHERE done_at IS NULL",
    );
    for (range, count) in [
        ("id > 1000", 19),
        ("k > 1000", 18),
        ("k > 1000 AND id > 1000", 17),
    ] {
        let sql = format!("SELECT count(*), min(note) FROM jobs WHERE {range} AND done_at IS NULL");
        let plan = explain(&mut s, &sql);
        assert!(plan.contains("open_k"), "{sql}: {plan}");
        assert!(
            q(&mut s, &sql).starts_with(&format!("{count}|")),
            "{sql}: {}",
            q(&mut s, &sql)
        );
        assert!(pages(&st, &mut s, &sql) < 100, "{sql}");
    }
}

/// A function of the user may fail for the rows that the partial index leaves out, so a range of
/// another index does not replace it, even if that has fewer rows.
#[test]
fn a_range_does_not_replace_a_partial_index_if_a_function_may_fail() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE jobs (id INT PRIMARY KEY, org INT, at INT, done INT);
         INSERT INTO jobs SELECT i, i % 4, i, CASE WHEN i % 100 > 3 THEN 1 END FROM generate_series(1, 20000) i;
         CREATE INDEX open_org ON jobs (org) WHERE done IS NULL;
         CREATE INDEX jobs_org_at ON jobs (org, at);
         CREATE FUNCTION is_open(done INT) RETURNS BOOL LANGUAGE plpgsql AS $$
             BEGIN IF done IS NOT NULL THEN RAISE EXCEPTION 'done'; END IF; RETURN true; END $$",
    );
    let sql = "SELECT id FROM jobs WHERE is_open(done) AND org = 2 AND at > 19890 AND done IS NULL";
    assert_eq!(q(&mut s, sql), "19902", "{}", explain(&mut s, sql));
}

/// In a small table, reading all of it is about as good.
#[test]
fn small_tables_take_no_more_pages_than_before() {
    let st = store();
    let mut s = shipments(&st, 1_000);
    let scan = pages(&st, &mut s, "SELECT * FROM ship");
    for column in ["s1", "s10", "s900", "late"] {
        for end in ["", " ORDER BY id LIMIT 20", " LIMIT 20", " ORDER BY note"] {
            let sql = format!("SELECT * FROM ship WHERE {column} IS NULL{end}");
            let n = pages(&st, &mut s, &sql);
            assert!(n <= scan + 30, "{sql}: {n} pages, not {scan}");
        }
    }
}

/// The value decides at each run if the index has all rows.
#[test]
fn parameters_decide_at_each_run() {
    let st = store();
    let mut s = shipments(&st, 5_000);
    let sql = "SELECT count(*), min(id) FROM ship WHERE status = $1";
    let [query, plan] = [
        sql.to_string(),
        format!("EXPLAIN {}", sql.replace("count(*), min(id)", "*")),
    ]
    .map(|sql| parse_one(&sql).unwrap());
    for _ in 0..3 {
        for (status, found, index) in [
            ("failed", "5|7", true),
            ("paid", "4495|1", false),
            ("open", "500|10", false),
            ("", "0|NULL", false),
        ] {
            let params = [Value::Text(status.into())];
            let rows = |s: &mut Session, stmt| {
                let rows = s.execute_stmt(stmt, &params).unwrap().rows;
                let row =
                    |r: Vec<Value>| r.iter().map(Value::to_string).collect::<Vec<_>>().join("|");
                rows.into_iter().map(row).collect::<Vec<_>>().join("\n")
            };
            assert_eq!(rows(&mut s, &query), found, "{status}");
            let plan = rows(&mut s, &plan);
            assert_eq!(
                plan.contains("using ship_failed"),
                index,
                "{status}: {plan}"
            );
        }
        let plan = s.execute_stmt(&plan, &[Value::Null]).unwrap().rows;
        assert!(!format!("{plan:?}").contains("ship_failed"), "{plan:?}");
    }
}

/// Half of the rows are deleted. `kind` has 100 values, and `size` is `L` in most rows.
fn people(st: &KvistStore, rows: u64) -> Session {
    let mut s = sess(st);
    run(
        &mut s,
        &format!(
            "CREATE TABLE people (id INT PRIMARY KEY, email TEXT NOT NULL, org INT, gone INT, data JSONB, size TEXT, note TEXT);
             INSERT INTO people SELECT i, 'User' || i / 2 || '.x', i % 10, CASE WHEN i % 2 = 0 THEN i END,
                 jsonb_build_object('kind', 'k' || i / 2 % 100), CASE WHEN i % 20 = 1 THEN 'S' ELSE 'L' END, 'a longer note for row ' || i
                 FROM generate_series(1, {rows}) i;
             CREATE INDEX by_org ON people (org, lower(email)) WHERE gone IS NULL;
             CREATE UNIQUE INDEX by_email ON people (lower(email)) WHERE gone IS NULL;
             CREATE INDEX by_kind ON people ((data->>'kind')) WHERE gone IS NULL;
             CREATE INDEX by_size ON people (lower(size)) WHERE gone IS NULL"
        ),
    );
    s
}

#[test]
fn expressions_are_looked_up_in_partial_indexes() {
    let st = store();
    let mut s = people(&st, 20_000);
    let scan = pages(&st, &mut s, "SELECT * FROM people");
    assert!(scan > 200, "{scan}");
    for begin in ["", "BEGIN", "BEGIN ISOLATION LEVEL SERIALIZABLE"] {
        run(&mut s, begin);
        for (filter, index, found, max) in [
            (
                "lower(email) = 'user70.x' AND gone IS NULL",
                "by_email",
                1,
                40,
            ),
            (
                "gone IS NULL AND 'user70.x' = lower(people.email) AND id > 0",
                "by_email",
                1,
                40,
            ),
            (
                "lower(email) = 'user70.x' AND org = 1 AND gone IS NULL",
                "by_email",
                1,
                40,
            ),
            (
                "lower(email) = 'user70.x' AND gone IS NULL LIMIT 1",
                "by_email",
                1,
                40,
            ),
            (
                "lower(email) = 'User70.x' AND gone IS NULL",
                "by_email",
                0,
                40,
            ),
            (
                "data->>'kind' = 'k7' AND gone IS NULL",
                "by_kind",
                100,
                scan * 2,
            ),
            (
                "lower(size) = 's' AND gone IS NULL",
                "by_size",
                1_000,
                scan * 8,
            ),
            // The index does not have all of them.
            ("lower(email) = 'user70.x'", "SeqScan", 2, scan + 30),
            (
                "lower(email) = 'user70.x' AND gone = 140",
                "SeqScan",
                1,
                scan + 30,
            ),
            (
                "lower(email) = 'user70.x' OR gone IS NULL",
                "SeqScan",
                10_001,
                scan + 30,
            ),
            (
                "data->>'kind' = 'k7' AND gone > 0",
                "SeqScan",
                100,
                scan + 30,
            ),
            // Another expression.
            (
                "upper(email) = 'USER70.X' AND gone IS NULL",
                "SeqScan",
                1,
                scan + 30,
            ),
            // Reading the table is better, or a part of it.
            (
                "lower(size) = 'l' AND gone IS NULL",
                "SeqScan",
                9_000,
                scan + 30,
            ),
            (
                "lower(size) = 'l' AND gone IS NULL LIMIT 20",
                "SeqScan",
                20,
                scan / 4,
            ),
            (
                "lower(size) = 'l' AND gone IS NULL ORDER BY id LIMIT 20",
                "",
                20,
                scan / 4,
            ),
            (
                "lower(size) = 's' AND gone IS NULL ORDER BY id LIMIT 5",
                "",
                5,
                scan / 4,
            ),
            (
                "lower(size) = 's' AND gone IS NULL LIMIT 5",
                "",
                5,
                scan / 4,
            ),
        ] {
            let sql = format!("SELECT * FROM people WHERE {filter}");
            assert_eq!(outcome(&mut s, &sql, false).unwrap().len(), found, "{sql}");
            let plan = explain(&mut s, &sql);
            assert!(plan.contains(index), "{begin} {sql}: {plan}");
            let n = pages(&st, &mut s, &sql);
            assert!(n <= max, "{begin} {sql}: {n} pages, not {max}");
        }
        if !begin.is_empty() {
            run(&mut s, "ROLLBACK");
        }
    }
    for change in ["UPDATE people SET note = 'x'", "DELETE FROM people"] {
        let sql =
            format!("BEGIN; {change} WHERE lower(email) = 'user70.x' AND gone IS NULL; ROLLBACK");
        let n = pages(&st, &mut s, &sql);
        assert!(n < 200, "{sql}: {n} pages");
    }
}

/// Not if a partial one has values for more of its keys.
#[test]
fn an_index_with_all_rows_is_still_used() {
    let st = store();
    let mut s = people(&st, 5_000);
    run(
        &mut s,
        "DROP INDEX by_email; CREATE INDEX whole ON people (lower(email))",
    );
    for (filter, index) in [("", "whole"), (" AND org = 1", "by_org")] {
        let sql = format!(
            "SELECT id FROM people WHERE lower(email) = 'user70.x' AND gone IS NULL{filter}"
        );
        assert_eq!(q(&mut s, &sql), "141");
        let plan = explain(&mut s, &sql);
        assert!(plan.contains(&format!("using {index}")), "{sql}: {plan}");
    }
}

/// Each key makes the part of the index that is read smaller, whether or not it has all rows.
#[test]
fn all_keys_of_an_index_on_expressions_are_used() {
    let st = store();
    let mut s = people(&st, 20_000);
    run(
        &mut s,
        "DROP INDEX by_email; DROP INDEX by_kind; CREATE INDEX whole ON people (lower(note), (id % 7), size)",
    );
    run(&mut s, "UPDATE people SET note = 'Same' WHERE id % 2 = 1");
    let few = 60;
    for (filter, index, found, max) in [
        (
            "lower(email) = 'user70.x' AND org = 1 AND gone IS NULL",
            "by_org",
            1,
            few,
        ),
        (
            "org = 1 AND gone IS NULL AND lower(email) = 'User70.x'",
            "by_org",
            0,
            few,
        ),
        (
            "lower(note) = 'same' AND id % 7 = 3 AND size = 'M'",
            "whole",
            0,
            few,
        ),
        ("lower(note) = 'same' AND id % 7 = 3.5", "", 0, 40_000),
        ("lower(note) = 'same' AND id % 7 = NULL", "", 0, 40_000),
        (
            "lower(note) = 'same' AND id % 7 = '3' AND size = 'S'",
            "whole",
            143,
            1_000,
        ),
        // Nothing is known about the key in the middle.
        (
            "lower(note) = 'a longer note for row 8' AND size = 'L'",
            "whole",
            1,
            few,
        ),
    ] {
        let sql = format!("SELECT id FROM people WHERE {filter}");
        assert_eq!(outcome(&mut s, &sql, false).unwrap().len(), found, "{sql}");
        let plan = explain(&mut s, &sql);
        assert!(plan.contains(index), "{sql}: {plan}");
        let n = pages(&st, &mut s, &sql);
        assert!(n <= max, "{sql}: {n} pages, not {max}");
    }
}

/// [`people`] with `by_org`, whose second key is an expression, as the best index.
fn people_by_org(st: &KvistStore, rows: u64) -> Session {
    let mut s = people(st, rows);
    run(&mut s, "DROP INDEX by_email");
    let plan = explain(
        &mut s,
        "SELECT * FROM people WHERE org = 1 AND lower(email) = 'user70.x' AND gone IS NULL",
    );
    assert!(plan.contains("using by_org"), "{plan}");
    s
}

/// The plan has the value of the second key in it, so it must not be used for another value.
#[test]
fn each_run_looks_up_its_own_values() {
    let st = store();
    let mut s = people_by_org(&st, 5_000);
    let find = "SELECT id FROM people WHERE org = $1 AND lower(email) = $2 AND gone IS NULL";
    run(
        &mut s,
        "CREATE FUNCTION find(o int, e text) RETURNS int LANGUAGE plpgsql AS $$ DECLARE r int; BEGIN
             SELECT id INTO r FROM people WHERE org = o AND lower(email) = e AND gone IS NULL; RETURN r; END $$;
         CREATE FUNCTION find_all() RETURNS SETOF int LANGUAGE plpgsql AS $$ DECLARE i int; r int; BEGIN
             FOR i IN 70..73 LOOP
                 SELECT id INTO r FROM people WHERE org = (2 * i + 1) % 10 AND lower(email) = 'user' || i || '.x' AND gone IS NULL;
                 RETURN NEXT r;
             END LOOP; END $$;
         CREATE TABLE wanted (n INT PRIMARY KEY, o INT, e TEXT);
         INSERT INTO wanted VALUES (1, 1, 'user70.x'), (2, 3, 'user71.x'), (3, 3, 'user70.x'), (4, 1, NULL), (5, 1, 'user75.x'), (6, 1, 'user70.x')",
    );
    let stmt = parse_one(find).unwrap();
    let want = ["141", "143", "", "", "151", "141"];
    for _ in 0..2 {
        for (n, want) in want.iter().enumerate() {
            let row = |s: &mut Session, column: &str| {
                let sql = format!("SELECT {column} FROM wanted WHERE n = {}", n + 1);
                s.execute_sql(&sql).unwrap()[0].rows[0][0].clone()
            };
            let params = [row(&mut s, "o"), row(&mut s, "e")];
            let found = s.execute_stmt(&stmt, &params).unwrap().rows;
            let found: Vec<_> = found.iter().map(|r| r[0].to_string()).collect();
            assert_eq!(found.join(";"), *want, "{params:?}");
        }
        let all = want
            .map(|w| if w.is_empty() { "NULL" } else { w })
            .join(";");
        for sql in [
            "SELECT find(o, e) FROM wanted ORDER BY n",
            "SELECT (SELECT id FROM people WHERE org = o AND lower(email) = e AND gone IS NULL) FROM wanted ORDER BY n",
            "SELECT p.id FROM wanted LEFT JOIN LATERAL (SELECT id FROM people WHERE org = o AND lower(email) = e AND gone IS NULL) p ON true ORDER BY n",
        ] {
            assert_eq!(q(&mut s, sql), all, "{sql}");
        }
        assert_eq!(q(&mut s, "SELECT * FROM find_all()"), "141;143;145;147");
    }
}

/// Others may add or change rows with the values that were looked up, also if there were none.
#[test]
fn a_lookup_by_all_keys_is_tracked() {
    let [taken, free] = ["user70.x", "new.x"].map(|email| {
        format!("SELECT id FROM people WHERE org = 1 AND lower(email) = '{email}' AND gone IS NULL")
    });
    let insert = |email: &str, org: i32| {
        format!("INSERT INTO people (id, email, org) VALUES (ID, '{email}', {org})")
    };
    for (sql, change, matters) in [
        (&free, insert("NEW.x", 1), true),
        (&free, insert("NEW.x", 2), false),
        (&free, insert("Newer.x", 1), false),
        (&free, "UPDATE people SET email = 'New.x' WHERE id = ID - 9000 + 200".into(), true),
        (&taken, insert("USER70.x", 1), true),
        (&taken, "UPDATE people SET gone = NULL WHERE id = 140 AND ID > 0; UPDATE people SET org = 1 WHERE id = 140".into(), true),
        (&taken, "UPDATE people SET gone = ID WHERE id = 141".into(), true),
        (&taken, "UPDATE people SET email = 'ID' WHERE id = 141".into(), true),
        (&taken, "UPDATE people SET org = ID WHERE id = 141".into(), true),
    ] {
        let st = store();
        let mut a = people_by_org(&st, 5_000);
        // Rows that are free to change into those of `free`.
        run(&mut a, "UPDATE people SET org = 1 WHERE id IN (201, 202); UPDATE people SET gone = NULL WHERE id = 202");
        let mut b = sess(&st);
        for s in [&mut a, &mut b] {
            run(s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
            run(s, sql);
        }
        run(&mut a, &change.replace("ID", "9001"));
        run(&mut b, &change.replace("ID", "9002"));
        run(&mut a, "COMMIT");
        let end = b.execute_sql("COMMIT").map_or_else(|e| e.sqlstate(), |_| "ok");
        assert_eq!(end, if matters { "40001" } else { "ok" }, "{sql}: {change}");

        let told = Arc::new(Mutex::new(0));
        let count = told.clone();
        let st = store();
        let mut s = people_by_org(&st, 5_000);
        run(&mut s, "UPDATE people SET org = 1 WHERE id = 201");
        st.on_commit_event_with_store(move |st, ev| {
            *count.lock().unwrap() += st.reactive().match_commit(ev).len();
        });
        run(
            &mut s,
            &format!("BEGIN READ ONLY; SET LOCAL kvist.track_reads = on; {sql}; SELECT kvist_register_read_set('q'); COMMIT"),
        );
        run(&mut s, &change.replace("ID", "9001"));
        assert_eq!(*told.lock().unwrap() > 0, matters, "{sql}: {change}");
    }
}

/// Rows that the same transaction moves into the index, out of it, or to another place in it.
#[test]
fn a_transaction_finds_its_own_changes() {
    for by_org in [false, true] {
        let st = store();
        let mut s = people(&st, 5_000);
        if by_org {
            run(&mut s, "DROP INDEX by_email");
        }
        let check = |s: &mut Session, at: &str| {
            let mut found = Vec::new();
            for email in ["user70.x", "user71.x", "moved.x"] {
                let sql = |key: &str| {
                    format!(
                        "SELECT id FROM people WHERE lower({key}) = '{email}' AND org IN (1) AND org = 1 AND gone IS NULL ORDER BY id"
                    )
                };
                assert!(!explain(s, &sql("email")).contains("SeqScan"));
                let [index, scan] = ["email", "email || ''"].map(|key| q(s, &sql(key)));
                assert_eq!(index, scan, "{at}: {email}, by_org: {by_org}");
                found.push(index);
            }
            found.join("|")
        };
        assert_eq!(check(&mut s, "start"), "141||");
        for end in ["ROLLBACK", "COMMIT"] {
            run(&mut s, "BEGIN");
            for (change, want) in [
                (
                    "UPDATE people SET gone = 1 WHERE lower(email) = 'user70.x' AND org = 1 AND gone IS NULL",
                    "||",
                ),
                ("UPDATE people SET gone = NULL WHERE id = 141", "141||"),
                (
                    "SAVEPOINT a; UPDATE people SET email = 'Moved.x' WHERE lower(email) = 'user70.x' AND org = 1 AND gone IS NULL",
                    "||141",
                ),
                ("UPDATE people SET org = 1 WHERE id = 143", "|143|141"),
                ("ROLLBACK TO a", "141||"),
                (
                    "DELETE FROM people WHERE lower(email) = 'user70.x' AND org = 1 AND gone IS NULL",
                    "||",
                ),
                (
                    "UPDATE people SET gone = NULL, org = 1 WHERE id = 140",
                    "140||",
                ),
                (
                    "INSERT INTO people (id, email, org) VALUES (9001, 'MOVED.x', 1)",
                    "140||9001",
                ),
                (
                    "UPDATE people SET email = upper(email) WHERE id = 140",
                    "140||9001",
                ),
            ] {
                run(&mut s, change);
                assert_eq!(check(&mut s, change), want, "{change}");
            }
            run(&mut s, end);
            let want = if end == "COMMIT" {
                "140||9001"
            } else {
                "141||"
            };
            assert_eq!(check(&mut s, end), want);
        }
    }
}

#[test]
fn a_unique_partial_index_on_an_expression_finds_conflicts() {
    let st = store();
    let mut s = people(&st, 2_000);
    let taken = "INSERT INTO people (id, email) VALUES (9001, 'USER70.x')";
    let other = &mut sess(&st);
    for (begin, end) in [("", ""), ("BEGIN", "ROLLBACK")] {
        run(&mut s, begin);
        assert_eq!(outcome(&mut s, taken, false), Err("23505"));
        let change = "UPDATE people SET gone = NULL WHERE lower(email) = 'user70.x' AND gone = 140";
        assert_eq!(outcome(&mut s, change, false), Err("23505"));
        let change =
            "UPDATE people SET email = 'USER71.x' WHERE lower(email) = 'user70.x' AND gone IS NULL";
        assert_eq!(outcome(&mut s, change, false), Err("23505"));
        run(&mut s, end);
    }
    run(&mut s, &format!("{taken} ON CONFLICT DO NOTHING"));
    let found = "SELECT id, email FROM people WHERE lower(email) = 'user70.x' AND gone IS NULL";
    assert_eq!(q(&mut s, found), "141|User70.x");
    let upsert = "INSERT INTO people (id, email) VALUES (141, 'USER70.x'), (143, 'USER70.x')
        ON CONFLICT (id) DO UPDATE SET email = excluded.email";
    assert_eq!(outcome(&mut s, upsert, false), Err("23505"));
    // A deleted row does not count, and one that comes back does.
    run(
        &mut s,
        "UPDATE people SET gone = 1 WHERE lower(email) = 'user70.x' AND gone IS NULL",
    );
    assert_eq!(q(&mut s, found), "");
    run(&mut s, &format!("{taken} ON CONFLICT DO NOTHING"));
    assert_eq!(q(other, found), "9001|USER70.x");
    assert_eq!(
        outcome(other, "UPDATE people SET gone = NULL WHERE id = 141", false),
        Err("23505")
    );
}

/// Its result may change without a change of the row, so the entries say nothing.
#[test]
fn functions_of_the_user_can_change() {
    let st = store();
    let mut s = shipments(&st, 5_000);
    run(
        &mut s,
        "CREATE FUNCTION f(i INT) RETURNS BOOL IMMUTABLE LANGUAGE sql AS 'SELECT i = 5';
         CREATE INDEX ship_f ON ship (org) WHERE f(id);
         CREATE OR REPLACE FUNCTION f(i INT) RETURNS BOOL IMMUTABLE LANGUAGE sql AS 'SELECT i = 6'",
    );
    assert_eq!(q(&mut s, "SELECT id FROM ship WHERE f(id)"), "6");
}

#[test]
fn write_skew_through_a_partial_index_fails() {
    for (filter, change, conflict) in [
        (
            "status = 'failed'",
            "INSERT INTO ship (id, org, at, status) VALUES (ID, 1, 1, 'failed')",
            true,
        ),
        (
            "status = 'failed'",
            "INSERT INTO ship (id, org, at, status) VALUES (ID, 1, 1, 'new')",
            false,
        ),
        // Rows that enter and leave.
        (
            "status = 'failed'",
            "UPDATE ship SET status = 'failed' WHERE id = ID - 9000",
            true,
        ),
        (
            "status = 'failed'",
            "UPDATE ship SET status = 'open' WHERE id = (ID - 9000) * 1000 + 7",
            true,
        ),
        (
            "status = 'failed'",
            "DELETE FROM ship WHERE id = (ID - 9000) * 1000 + 7",
            true,
        ),
        (
            "status = 'failed'",
            "UPDATE ship SET note = 'x' WHERE id = (ID - 9000) * 1000 + 7",
            true,
        ),
        (
            "s1 IS NULL",
            "UPDATE ship SET s1 = NULL WHERE id = ID - 9000",
            true,
        ),
        (
            "s1 IS NULL",
            "UPDATE ship SET s1 = 5 WHERE id = (ID - 9000) * 1000",
            true,
        ),
        (
            "status = 'failed' AND org = 7",
            "INSERT INTO ship (id, org, at, status) VALUES (ID, 7, 1, 'failed')",
            true,
        ),
    ] {
        for what in ["*", "count(*)"] {
            let st = store();
            let mut a = shipments(&st, 5_000);
            let mut b = sess(&st);
            let sql = format!("SELECT {what} FROM ship WHERE {filter}");
            let plan = explain(&mut a, &format!("SELECT * FROM ship WHERE {filter}"));
            assert!(plan.contains("using ship_"), "{plan}");
            for s in [&mut a, &mut b] {
                run(s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
                run(s, &sql);
            }
            run(&mut a, &change.replace("ID", "9001"));
            run(&mut b, &change.replace("ID", "9002"));
            run(&mut a, "COMMIT");
            let end = b
                .execute_sql("COMMIT")
                .map_or_else(|e| e.sqlstate(), |_| "ok");
            // `count(*)` reads only the index entries, so changing an unindexed column (`note`)
            // does not affect the count and need not conflict.
            let expect_conflict =
                conflict && !(what == "count(*)" && change.contains("SET note ="));
            assert_eq!(
                end,
                if expect_conflict { "40001" } else { "ok" },
                "{what} / {filter}: {change}"
            );
        }
    }
}

/// A live query must be told of all rows that come into the index, leave it or change in it.
#[test]
fn live_queries_are_told_of_every_change() {
    let st = store();
    let mut s = shipments(&st, 3_000);
    let named = Arc::new(Mutex::new(BTreeSet::new()));
    let log = named.clone();
    st.on_commit_event_with_store(move |st, ev| {
        log.lock().unwrap().extend(st.reactive().match_commit(ev));
    });
    let queries = [
        "SELECT * FROM ship WHERE status = 'failed' ORDER BY id",
        "SELECT id, note FROM ship WHERE status = 'failed' AND org = 7 ORDER BY id",
        "SELECT count(*) FROM ship WHERE s1 IS NULL",
        "SELECT id FROM ship WHERE s1 IS NULL AND note <> 'x' ORDER BY id",
        "SELECT id FROM ship WHERE s10 IS NULL ORDER BY id LIMIT 4",
        "SELECT id FROM ship WHERE status = 'paid' AND org = 7 ORDER BY at DESC LIMIT 3",
        "SELECT max(note) FROM ship WHERE late IS NULL",
    ];
    let load = |s: &mut Session, i: usize| {
        let sql = queries[i];
        let text = format!(
            "BEGIN READ ONLY; SET LOCAL kvist.track_reads = on; {sql};
             SELECT kvist_register_read_set('{i}'); COMMIT;"
        );
        format!("{:?}", s.execute_sql(&text).unwrap()[2].rows)
    };
    let mut shown: Vec<_> = (0..queries.len()).map(|i| load(&mut s, i)).collect();
    let mut rng = StdRng::seed_from_u64(5);
    let mut changed = 0;
    for _ in 0..300 {
        let (id, org) = (
            rng.random_range(1..40) * 100 + [0, 7, 57].choose(&mut rng).unwrap(),
            rng.random_range(6..9),
        );
        let status = ["failed", "paid", "open"].choose(&mut rng).unwrap();
        let column = ["s1", "s10", "late"].choose(&mut rng).unwrap();
        let sql = match rng.random_range(0..8) {
            0 => format!("DELETE FROM ship WHERE id = {id}"),
            1 | 2 => format!(
                "INSERT INTO ship (id, org, status, at) VALUES ({id}, {org}, '{status}', {id}) ON CONFLICT (id) DO UPDATE SET status = '{status}'"
            ),
            3 => format!("UPDATE ship SET {column} = NULL WHERE id = {id}"),
            4 => format!("UPDATE ship SET {column} = 1 WHERE id = {id}"),
            5 => format!("UPDATE ship SET note = 'x' || {org} WHERE id = {id}"),
            6 => format!("UPDATE ship SET org = {org}, at = at + 1000 WHERE id = {id}"),
            _ => format!("UPDATE ship SET status = '{status}' WHERE id = {id}"),
        };
        named.lock().unwrap().clear();
        run(&mut s, &sql);
        let told = named.lock().unwrap().clone();
        for (i, shown) in shown.iter_mut().enumerate() {
            let now = load(&mut s, i);
            if now != *shown {
                assert!(
                    told.contains(&i.to_string()),
                    "{sql} changed {}",
                    queries[i]
                );
                changed += 1;
                *shown = now;
            }
        }
    }
    assert!(changed > 100, "{changed}");
}

#[test]
fn a_change_waits_and_looks_again() {
    let st = store();
    let mut a = shipments(&st, 5_000);
    run(
        &mut a,
        "BEGIN; UPDATE ship SET status = 'open' WHERE id = 1007",
    );
    let other = {
        let st = st.clone();
        std::thread::spawn(move || {
            let mut b = sess(&st);
            run(&mut b, "SET lock_timeout = '20s'");
            rows(
                &mut b,
                "WITH u AS (UPDATE ship SET note = 'b' WHERE status = 'failed' RETURNING id) SELECT id FROM u ORDER BY id",
            )
        })
    };
    std::thread::sleep(Duration::from_millis(300));
    run(&mut a, "COMMIT");
    // One of the rows is no longer in the index.
    assert_eq!(other.join().unwrap(), "7\n2007\n3007\n4007");
}

#[test]
fn branches_and_the_past_have_their_own_rows() {
    let st = store();
    let mut s = shipments(&st, 5_000);
    st.create_branch("b", "main").unwrap();
    let pause = || std::thread::sleep(Duration::from_millis(20));
    pause();
    let before = q(&mut s, "SELECT clock_timestamp()::text");
    pause();
    run(
        &mut s,
        "UPDATE ship SET status = 'failed' WHERE id = 9; UPDATE ship SET status = 'paid' WHERE id = 7",
    );
    let mut b = Session::new(st.clone(), "b");
    run(
        &mut b,
        "DELETE FROM ship WHERE id = 1007; DROP INDEX ship_s1",
    );
    let find = |s: &mut Session, from: &str| {
        q(
            s,
            &format!("SELECT id FROM {from} WHERE status = 'failed' AND at < 3000 ORDER BY id"),
        )
    };
    assert_eq!(find(&mut s, "ship"), "9;1007;2007");
    assert_eq!(find(&mut b, "ship"), "7;2007");
    assert_eq!(
        find(&mut s, &format!("ship AS OF '{before}'")),
        "7;1007;2007"
    );
    assert_eq!(q(&mut b, "SELECT count(*) FROM ship WHERE s1 IS NULL"), "5");
}
