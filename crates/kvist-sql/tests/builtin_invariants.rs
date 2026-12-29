//! Built-in function registry & catalog-diff structural invariants:
//! - Every volatile built-in (plus every `provolatile = 'v'` entry in `pg_catalog.pg_proc`) is
//!   classified as volatile, rejected by `can_stream`, rejected by `is_pure_stream_function`,
//!   flagged by `find_mutable_call`, and never constant-folded or eliminated by `LIMIT 0` in the planner.
//! - Every `is_pure_stream_function` entry is a known non-volatile built-in.
//! - Every `pg_catalog.pg_proc` built-in resolves cleanly via `regproc`/`regprocedure` and executes
//!   without panicking on sample and NULL arguments.
//! - Every `PREFIX_CAT_*` catalog prefix in `catalog.rs` and `extensions.rs` is accounted for in
//!   `diff.rs` (`CATALOG_DIFF_KINDS` or `CATALOG_DIFF_IGNORED`), and `branch_diff`/`schema_differs`
//!   detects every diffable catalog object kind end-to-end.

use std::collections::BTreeSet;
use std::sync::Arc;

use kvist_sql::ast::Expr;
use kvist_sql::catalog::{
    PREFIX_CAT_COMPOSITE, PREFIX_CAT_DB, PREFIX_CAT_DOMAIN, PREFIX_CAT_ENUM, PREFIX_CAT_FUNCTION,
    PREFIX_CAT_META, PREFIX_CAT_SCHEMA, PREFIX_CAT_SEQ, PREFIX_CAT_SEQUENCE, PREFIX_CAT_STAT,
    PREFIX_CAT_TABLE, PREFIX_CAT_VIEW,
};
use kvist_sql::diff::{
    CATALOG_DIFF_IGNORED, CATALOG_DIFF_KINDS, DiffOptions, branch_diff, schema_differs,
};
use kvist_sql::executor::{contains_volatile, find_mutable_call, is_pure_stream_function};
use kvist_sql::extensions::PREFIX_CAT_EXTENSION;
use kvist_sql::{Session, Value, is_builtin, parse_one};
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};

fn test_session() -> Session {
    let store = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        Arc::new(SimClock::new(1_700_000_000_000)),
        StoreConfig::default(),
    )
    .unwrap();
    Session::new(store, "main")
}

fn fn_expr(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function {
        name: name.to_string(),
        function_id: None,
        args,
        distinct: false,
        over: None,
        filter: None,
        order_by: Vec::new(),
    }
}

/// Known volatile / side-effecting built-in functions that must NEVER be constant-folded or streamed.
const VOLATILE_FUNCTIONS: &[(&str, &str)] = &[
    ("random", ""),
    ("gen_random_uuid", ""),
    ("uuid_generate_v4", ""),
    ("uuidv7", ""),
    ("gen_uuid_v7", ""),
    ("gen_random_bytes", "4"),
    ("pg_sleep", "0"),
    ("nextval", "'inv_seq'"),
    ("setval", "'inv_seq', 10"),
    ("currval", "'inv_seq'"),
    ("lastval", ""),
    ("clock_timestamp", ""),
    ("timeofday", ""),
    ("txid_current", ""),
    ("pg_current_xact_id", ""),
    ("set_config", "'app.inv', '1', false"),
    ("set_limit", "0.3"),
    ("pg_advisory_lock", "1"),
    ("pg_advisory_xact_lock", "1"),
    ("pg_try_advisory_lock", "1"),
    ("pg_try_advisory_xact_lock", "1"),
    ("pg_advisory_unlock", "1"),
    ("pg_advisory_unlock_all", ""),
    ("kvist_register_read_set", "'sub'"),
    ("kvist_unregister_read_set", "'sub'"),
    ("kvist_unregister_read_sets_by_prefix", "'sub'"),
];

#[test]
fn volatile_functions_are_never_streamed_or_folded() {
    let mut sess = test_session();
    sess.execute_sql(
        "CREATE TABLE t (id INT8 PRIMARY KEY, v TEXT);
         INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');
         CREATE SEQUENCE inv_seq;",
    )
    .unwrap();

    // Collect every volatile function from our canonical list + dynamically from pg_catalog.pg_proc.
    let mut volatile_names: BTreeSet<String> = VOLATILE_FUNCTIONS
        .iter()
        .map(|(name, _)| (*name).to_string())
        .collect();
    let pg_proc_volatile = sess
        .execute_sql("SELECT proname FROM pg_catalog.pg_proc WHERE provolatile = 'v'")
        .unwrap();
    for row in &pg_proc_volatile[0].rows {
        volatile_names.insert(row[0].to_pg_text().to_ascii_lowercase());
    }

    for name in &volatile_names {
        let call = fn_expr(name, vec![]);
        assert!(
            contains_volatile(&call),
            "volatile function `{name}` MUST satisfy contains_volatile()"
        );
        assert!(
            !is_pure_stream_function(name),
            "volatile function `{name}` MUST NOT be in is_pure_function()"
        );
        if is_builtin(name) {
            assert!(
                find_mutable_call(&call).is_some(),
                "built-in volatile function `{name}` MUST be flagged by find_mutable_call()"
            );
        }

        // Neither projection nor WHERE may stream when a volatile function is called.
        for sql in [
            format!("SELECT {name}() FROM t"),
            format!("SELECT id FROM t WHERE {name}() IS NOT NULL"),
        ] {
            let stmt = parse_one(&sql).unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
            assert!(
                !sess.can_stream(&stmt),
                "query with volatile function `{name}` MUST NOT be streamable: {sql}"
            );
        }
    }

    // Planner must NEVER optimize away a volatile WHERE clause into `NoRows` on `LIMIT 0` (#276).
    for (name, args) in VOLATILE_FUNCTIONS {
        if *name == "timeofday" {
            continue;
        }
        let sql = format!("EXPLAIN SELECT id FROM t WHERE {name}({args}) IS NOT NULL LIMIT 0");
        let exp = sess
            .execute_sql(&sql)
            .unwrap_or_else(|e| panic!("EXPLAIN failed for `{sql}`: {e}"));
        let plan: String = exp[0]
            .rows
            .iter()
            .map(|r| r[0].to_pg_text())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            !plan.contains("NoRows"),
            "volatile function `{name}` must not be eliminated into NoRows on LIMIT 0:\n{plan}"
        );
    }

    // End-to-end runtime non-folding checks: each row gets a fresh evaluation.
    let uuids = sess
        .execute_sql("SELECT COUNT(DISTINCT gen_random_uuid()) FROM generate_series(1, 5)")
        .unwrap();
    assert_eq!(uuids[0].rows[0][0], Value::Int64(5));

    let rands = sess
        .execute_sql("SELECT COUNT(DISTINCT random()) FROM generate_series(1, 5)")
        .unwrap();
    assert!(rands[0].rows[0][0].as_i64().unwrap().unwrap() > 1);

    let seq_vals = sess
        .execute_sql("SELECT COUNT(DISTINCT nextval('inv_seq')) FROM generate_series(1, 5)")
        .unwrap();
    assert_eq!(seq_vals[0].rows[0][0], Value::Int64(5));

    // Volatile predicate in WHERE must NOT constant-fold into a single index lookup key.
    sess.execute_sql("CREATE SEQUENCE where_seq;").unwrap();
    let matched = sess
        .execute_sql("SELECT id FROM t WHERE id = nextval('where_seq') ORDER BY id")
        .unwrap();
    assert_eq!(
        matched[0].rows,
        vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)],
        ],
        "WHERE id = nextval(...) must evaluate nextval per row, not fold to a single key"
    );
}

#[test]
fn pure_stream_functions_are_consistent_with_builtins_and_volatility() {
    let source = include_str!("../src/executor/stream.rs");
    let start = source
        .find("fn is_pure_function(")
        .expect("is_pure_function in stream.rs");
    let end = start + source[start..].find("\n}\n").unwrap();
    let mut pure_names = Vec::new();
    for line in source[start..end].lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with(['"', '|']) {
            continue;
        }
        for part in trimmed.split('|') {
            let name = part.trim().trim_matches('"');
            if !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                pure_names.push(name.to_string());
            }
        }
    }
    assert!(
        pure_names.len() >= 30,
        "expected >= 30 pure stream functions, found {}",
        pure_names.len()
    );
    for name in pure_names {
        assert!(
            is_pure_stream_function(&name),
            "`{name}` extracted from stream.rs must return true"
        );
        assert!(
            is_builtin(&name),
            "pure stream function `{name}` must be listed in builtins::is_builtin"
        );
        assert!(
            !contains_volatile(&fn_expr(&name, vec![])),
            "pure stream function `{name}` must not be volatile"
        );
    }
}

fn sample_sql_arg_for_oid(oid: i64) -> &'static str {
    match oid {
        16 => "true",
        17 => "'\\x01'::bytea",
        18 => "'A'",
        19 | 25 | 1043 => "'abc'",
        20 | 21 | 23 | 26 | 2205 | 2206 => "1",
        114 => "'{}'::json",
        650 => "'10.0.0.0/8'::cidr",
        700 | 701 => "1.5",
        869 => "'10.0.0.1'::inet",
        1007 | 2277 => "ARRAY[1]",
        1009 => "ARRAY['a']",
        1022 => "ARRAY[0.5]",
        1082 => "'2024-01-01'::date",
        1083 => "'12:00:00'::time",
        1114 => "'2024-01-01 00:00:00'::timestamp",
        1184 => "'2024-01-01 00:00:00+00'::timestamptz",
        1186 => "'1 day'::interval",
        1187 => "ARRAY['1 day'::interval]",
        1266 => "'12:00:00+00'::timetz",
        1700 => "1.5::numeric",
        2249 => "ROW(1)",
        2276 | 2283 | 2776 => "1",
        2950 => "'00000000-0000-0000-0000-000000000000'::uuid",
        3614 => "'a'::tsvector",
        3615 => "'a'::tsquery",
        3734 => "'english'::regconfig",
        3802 => "'{}'::jsonb",
        _ => "'abc'",
    }
}

#[test]
fn pg_catalog_advertised_builtins_resolve_without_panicking() {
    let mut sess = test_session();
    let procs = sess
        .execute_sql(
            "SELECT oid, proname, prokind, provolatile, pronargs, proargtypes
             FROM pg_catalog.pg_proc
             WHERE pronamespace = 11
             ORDER BY oid",
        )
        .unwrap();
    let rows = &procs[0].rows;
    assert!(
        rows.len() >= 100,
        "expected built-in rows in pg_catalog.pg_proc, got {}",
        rows.len()
    );

    for row in rows {
        let oid = row[0].as_i64().unwrap().unwrap();
        let name = row[1].to_pg_text();
        let prokind = row[2].to_pg_text();
        let provolatile = row[3].to_pg_text();
        let arg_oids: Vec<i64> = match &row[5] {
            Value::Array(items) => items.iter().map(|v| v.as_i64().unwrap().unwrap()).collect(),
            _ => vec![],
        };

        assert!(
            is_builtin(&name),
            "pg_catalog.pg_proc built-in `{name}` must be recognized by is_builtin()"
        );
        if provolatile == "v" {
            assert!(
                contains_volatile(&fn_expr(&name, vec![])),
                "pg_proc marks `{name}` as volatile ('v'), so contains_volatile must be true"
            );
        }

        // OID -> regproc / regprocedure resolution and regprocedure -> OID round-trip must succeed.
        let regproc = sess
            .execute_sql(&format!("SELECT {oid}::regproc, {oid}::regprocedure"))
            .unwrap_or_else(|e| panic!("OID {oid} (`{name}`) regproc resolution failed: {e}"));
        assert!(
            regproc[0].rows[0][0].to_pg_text().contains(&name),
            "OID {oid} resolved to {:?}",
            regproc[0].rows[0][0]
        );
        let regproc_sig = regproc[0].rows[0][1].to_pg_text().replace('\'', "''");
        let roundtrip = sess
            .execute_sql(&format!("SELECT '{regproc_sig}'::regprocedure::oid::int8"))
            .unwrap_or_else(|e| panic!("regprocedure round-trip failed for `{regproc_sig}`: {e}"));
        assert_eq!(
            roundtrip[0].rows[0][0].as_i64().unwrap().unwrap(),
            oid,
            "regprocedure `{regproc_sig}` did not round-trip to OID {oid}"
        );

        // Name -> regproc must either resolve or cleanly return 42725 (ambiguous overloaded).
        if let Err(err) = sess.execute_sql(&format!("SELECT '{name}'::regproc")) {
            assert_eq!(
                err.sqlstate(),
                "42725",
                "'{name}'::regproc failed unexpectedly: {err}"
            );
        }

        // Calling the advertised built-in with typed sample args and with NULL args must never
        // panic or fail with 42883 (undefined function).
        let is_ordered_set = matches!(
            name.as_str(),
            "percentile_cont" | "percentile_disc" | "mode"
        );
        let call_sqls = if is_ordered_set {
            let (direct, order_arg) = arg_oids.split_at(arg_oids.len() - 1);
            let direct_sample = direct
                .iter()
                .map(|&aoid| {
                    if aoid == 701 {
                        "0.5"
                    } else {
                        sample_sql_arg_for_oid(aoid)
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            let direct_null = vec!["NULL"; direct.len()].join(", ");
            let order_sample = sample_sql_arg_for_oid(order_arg[0]);
            [
                format!("SELECT {name}({direct_sample}) WITHIN GROUP (ORDER BY {order_sample})"),
                format!("SELECT {name}({direct_null}) WITHIN GROUP (ORDER BY NULL)"),
            ]
        } else {
            let sample_args = if name == "pg_sleep" {
                "0".to_string()
            } else {
                arg_oids
                    .iter()
                    .map(|&aoid| sample_sql_arg_for_oid(aoid))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            let null_args = vec!["NULL"; arg_oids.len()].join(", ");
            let suffix = if prokind == "w" { " OVER ()" } else { "" };
            [
                format!("SELECT {name}({sample_args}){suffix}"),
                format!("SELECT {name}({null_args}){suffix}"),
            ]
        };
        for call_sql in call_sqls {
            if let Err(err) = sess.execute_sql(&call_sql) {
                assert_ne!(
                    err.sqlstate(),
                    "42883",
                    "pg_catalog advertised built-in `{name}` returned undefined function for `{call_sql}`: {err}"
                );
            }
        }
    }
}

fn extract_prefix_cat_constants(source: &str) -> Vec<String> {
    let mut out = Vec::new();
    for line in source.lines() {
        let trimmed = line.trim();
        if let Some((_, after)) = trimmed.split_once("const PREFIX_CAT_")
            && let Some(ident) = after.split(':').next()
        {
            out.push(format!("PREFIX_CAT_{}", ident.trim()));
        }
    }
    out
}

fn prefix_bytes_for_const_name(name: &str) -> &'static [u8] {
    match name {
        "PREFIX_CAT_TABLE" => PREFIX_CAT_TABLE,
        "PREFIX_CAT_VIEW" => PREFIX_CAT_VIEW,
        "PREFIX_CAT_ENUM" => PREFIX_CAT_ENUM,
        "PREFIX_CAT_COMPOSITE" => PREFIX_CAT_COMPOSITE,
        "PREFIX_CAT_DOMAIN" => PREFIX_CAT_DOMAIN,
        "PREFIX_CAT_FUNCTION" => PREFIX_CAT_FUNCTION,
        "PREFIX_CAT_SCHEMA" => PREFIX_CAT_SCHEMA,
        "PREFIX_CAT_DB" => PREFIX_CAT_DB,
        "PREFIX_CAT_META" => PREFIX_CAT_META,
        "PREFIX_CAT_SEQUENCE" => PREFIX_CAT_SEQUENCE,
        "PREFIX_CAT_SEQ" => PREFIX_CAT_SEQ,
        "PREFIX_CAT_STAT" => PREFIX_CAT_STAT,
        "PREFIX_CAT_EXTENSION" => PREFIX_CAT_EXTENSION,
        other => panic!(
            "New catalog prefix `{other}` was added without registering it in diff.rs & builtin_invariants.rs! \
             Add `{other}` to diff::KINDS (or diff::CATALOG_DIFF_IGNORED with justification) and update this match."
        ),
    }
}

#[test]
fn every_catalog_prefix_is_accounted_for_in_branch_diff() {
    let mut found = extract_prefix_cat_constants(include_str!("../src/catalog.rs"));
    found.extend(extract_prefix_cat_constants(include_str!(
        "../src/extensions.rs"
    )));
    assert!(
        found.len() >= 10,
        "expected >= 10 PREFIX_CAT_* constants, found {found:?}"
    );

    let tracked: BTreeSet<&[u8]> = CATALOG_DIFF_KINDS.iter().map(|(p, _)| *p).collect();
    let ignored: BTreeSet<&[u8]> = CATALOG_DIFF_IGNORED.iter().copied().collect();

    for name in &found {
        let bytes = prefix_bytes_for_const_name(name);
        let in_tracked = tracked.contains(bytes);
        let in_ignored = ignored.contains(bytes);
        assert!(
            in_tracked ^ in_ignored,
            "catalog prefix `{name}` ({bytes:?}) must be in EXACTLY ONE of diff::CATALOG_DIFF_KINDS or diff::CATALOG_DIFF_IGNORED (tracked={in_tracked}, ignored={in_ignored})"
        );
    }

    // End-to-end check: EVERY kind in `CATALOG_DIFF_KINDS` is actually detected by `schema_differs` and `branch_diff`.
    let mut main = test_session();
    let store = main.store().clone();
    // Touch main so it has an initial commit.
    main.execute_sql("CREATE TABLE _seed (id INT PRIMARY KEY)")
        .unwrap();

    let kind_ddls: &[(&str, &str)] = &[
        ("table", "CREATE TABLE diff_tbl (id INT PRIMARY KEY)"),
        ("view", "CREATE VIEW diff_view AS SELECT 1 AS x"),
        (
            "function",
            "CREATE FUNCTION diff_fn(a INT) RETURNS INT LANGUAGE sql AS 'SELECT a + 1'",
        ),
        ("enum", "CREATE TYPE diff_enum AS ENUM ('a', 'b')"),
        ("composite type", "CREATE TYPE diff_comp AS (a INT, b TEXT)"),
        ("domain", "CREATE DOMAIN diff_dom AS INT CHECK (VALUE > 0)"),
        ("sequence", "CREATE SEQUENCE diff_seq"),
        ("schema", "CREATE SCHEMA diff_schema"),
        ("extension", "CREATE EXTENSION pg_trgm"),
        ("database", "CREATE DATABASE diff_db"),
    ];

    // Ensure our end-to-end test list covers every single kind in CATALOG_DIFF_KINDS.
    let expected_kinds: BTreeSet<&str> = CATALOG_DIFF_KINDS.iter().map(|(_, k)| *k).collect();
    let tested_kinds: BTreeSet<&str> = kind_ddls.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        tested_kinds, expected_kinds,
        "end-to-end diff test must cover every kind in CATALOG_DIFF_KINDS"
    );

    for (i, (kind, ddl)) in kind_ddls.iter().enumerate() {
        let bname = format!("diff_kind_{i}");
        store.create_branch(&bname, "main").unwrap();
        let before = store.branch_head(&bname).unwrap();
        let mut s = Session::new(store.clone(), &bname);
        s.execute_sql(ddl)
            .unwrap_or_else(|e| panic!("DDL for kind `{kind}` failed: {e}"));
        let after = store.branch_head(&bname).unwrap();

        assert!(
            schema_differs(&store, before, after).unwrap(),
            "schema_differs must return true for kind `{kind}` ({ddl})"
        );
        let diff = branch_diff(&store, "main", &bname, DiffOptions::default()).unwrap();
        assert!(
            !diff.identical,
            "branch_diff must not be identical after `{ddl}`"
        );
        assert!(
            diff.schema.iter().any(|c| c.kind == *kind),
            "branch_diff missing schema change for kind `{kind}`: {:?}",
            diff.schema
        );
    }
}
