//! Tests for streaming and zero-read DDL validation (`SET NOT NULL`, `ALTER TYPE`, `CHECK`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock};

use super::ddl::SCAN_ALL_ON_DDL;
use super::savepoint_tests::{Rng, run, store};
use super::*;
use crate::diff::{DiffOptions, branch_diff};

struct ForceFullScanGuard(bool);

impl ForceFullScanGuard {
    fn set(full: bool) -> Self {
        Self(SCAN_ALL_ON_DDL.replace(full))
    }
}

impl Drop for ForceFullScanGuard {
    fn drop(&mut self) {
        SCAN_ALL_ON_DDL.set(self.0);
    }
}

#[derive(Default)]
struct CountingIo {
    disk: SimIo,
    reads: AtomicU64,
    writes: AtomicU64,
}

impl StorageIo for CountingIo {
    fn read_at(&self, o: u64, b: &mut [u8]) -> kvist_store::Result<usize> {
        let n = self.disk.read_at(o, b)?;
        self.reads
            .fetch_add(n.div_ceil(kvist_store::PAGE_SIZE) as u64, Ordering::SeqCst);
        Ok(n)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> kvist_store::Result<()> {
        self.writes.fetch_add(
            b.len().div_ceil(kvist_store::PAGE_SIZE) as u64,
            Ordering::SeqCst,
        );
        self.disk.write_at(o, b)
    }
    fn sync(&self) -> kvist_store::Result<()> {
        self.disk.sync()
    }
    fn len(&self) -> kvist_store::Result<u64> {
        self.disk.len()
    }
    fn truncate(&self, len: u64) -> kvist_store::Result<()> {
        self.disk.truncate(len)
    }
}

fn format_exact(res: SqlResult<Vec<QueryResult>>) -> Result<String, (String, String)> {
    res.map(|list| {
        list.iter()
            .map(|r| {
                let cols: Vec<_> = r
                    .columns
                    .iter()
                    .map(|c| format!("{}:{:?}", c.name, c.data_type))
                    .collect();
                format!("{} [{}] {:?}", r.command_tag, cols.join(","), r.rows)
            })
            .collect::<Vec<_>>()
            .join("; ")
    })
    .map_err(|e| {
        let msg = match e.fields().and_then(|f| f.detail.as_deref()) {
            Some(detail) => format!("{e} | {detail}"),
            None => e.to_string(),
        };
        (e.sqlstate().to_string(), msg)
    })
}

type KvEntries = Vec<(Vec<u8>, Vec<u8>)>;

fn dump_table_kv(st: &KvistStore, table_id: u32) -> (KvEntries, KvEntries) {
    let snap = st.read_branch("main").unwrap();
    let rows = snap.scan_prefix(&row_prefix(table_id)).unwrap();
    let mut idx_prefix = vec![PREFIX_IDX];
    idx_prefix.extend_from_slice(&table_id.to_be_bytes());
    let idxs = snap.scan_prefix(&idx_prefix).unwrap();
    (rows, idxs)
}

fn table_id_of(s: &Session, name: &str) -> u32 {
    s.require_table(None, name).unwrap().id
}

/// Proof test for every type pair in `is_identity_widening`:
/// - Raw stored row bytes AND index entry bytes (regular, DESC, UNIQUE, INCLUDE) are byte-for-byte
///   identical between the zero-read path and the full-scan path.
/// - Re-creating indexes after the ALTER produces the exact same index entry bytes as the existing
///   indexes kept without rewriting.
#[test]
fn identity_widening_preserves_row_and_index_bytes() {
    struct Case {
        name: &'static str,
        col_type: &'static str,
        target_type: &'static str,
        values: &'static [&'static str],
        can_btree_index: bool,
    }
    let cases = [
        Case {
            name: "varchar50_to_text",
            col_type: "varchar(50)",
            target_type: "text",
            values: &[
                "NULL",
                "''",
                "'   '",
                "'abc'",
                "'abc   '",
                "'åäö🦀'",
                "'12345678901234567890123456789012345678901234567890'",
            ],
            can_btree_index: true,
        },
        Case {
            name: "varchar50_to_varchar100",
            col_type: "varchar(50)",
            target_type: "varchar(100)",
            values: &["NULL", "''", "'hello   '", "'utf8-é'"],
            can_btree_index: true,
        },
        Case {
            name: "varchar50_to_varchar50",
            col_type: "varchar(50)",
            target_type: "varchar(50)",
            values: &["NULL", "'a'", "'b  '"],
            can_btree_index: true,
        },
        Case {
            name: "text_to_text",
            col_type: "text",
            target_type: "text",
            values: &["NULL", "''", "'long text value'"],
            can_btree_index: true,
        },
        Case {
            name: "int2_to_int4",
            col_type: "smallint",
            target_type: "int",
            values: &["NULL", "-32768", "-1", "0", "1", "32767"],
            can_btree_index: true,
        },
        Case {
            name: "int2_to_int8",
            col_type: "smallint",
            target_type: "bigint",
            values: &["NULL", "-32768", "0", "32767"],
            can_btree_index: true,
        },
        Case {
            name: "int4_to_int8",
            col_type: "int",
            target_type: "bigint",
            values: &["NULL", "-2147483648", "-1", "0", "1", "2147483647"],
            can_btree_index: true,
        },
        Case {
            name: "int8_to_int8",
            col_type: "bigint",
            target_type: "bigint",
            values: &["NULL", "-9223372036854775808", "0", "9223372036854775807"],
            can_btree_index: true,
        },
        Case {
            name: "oid_to_int8",
            col_type: "oid",
            target_type: "bigint",
            values: &["NULL", "0", "1", "2147483647", "2147483648", "4294967295"],
            can_btree_index: true,
        },
        Case {
            name: "float4_to_float8",
            col_type: "real",
            target_type: "double precision",
            values: &[
                "NULL",
                "0.0",
                "'-0.0'::real",
                "'NaN'::real",
                "'Infinity'::real",
                "'-Infinity'::real",
                "0.1::real",
                "-1.5::real",
                "3.4028235e38::real",
                "-3.4028235e38::real",
                "1.1754944e-38::real",
                "1.4e-45::real",
            ],
            can_btree_index: true,
        },
        Case {
            name: "float4_to_float4",
            col_type: "real",
            target_type: "real",
            values: &["NULL", "0.0", "'-0.0'::real", "'NaN'::real", "0.1::real"],
            can_btree_index: true,
        },
        Case {
            name: "float8_to_float8",
            col_type: "double precision",
            target_type: "double precision",
            values: &[
                "NULL",
                "0.0",
                "'-0.0'::float8",
                "'NaN'::float8",
                "'Infinity'::float8",
                "'-Infinity'::float8",
            ],
            can_btree_index: true,
        },
        Case {
            name: "vector3_to_vector",
            col_type: "vector(3)",
            target_type: "vector",
            values: &["NULL", "'[0,0,0]'", "'[-1.5,0.25,3.5]'"],
            can_btree_index: false,
        },
        Case {
            name: "bool_to_bool",
            col_type: "boolean",
            target_type: "boolean",
            values: &["NULL", "true", "false"],
            can_btree_index: true,
        },
        Case {
            name: "bytea_to_bytea",
            col_type: "bytea",
            target_type: "bytea",
            values: &["NULL", "E'\\\\x'", "E'\\\\x00ffab'"],
            can_btree_index: true,
        },
        Case {
            name: "uuid_to_uuid",
            col_type: "uuid",
            target_type: "uuid",
            values: &[
                "NULL",
                "'00000000-0000-0000-0000-000000000000'",
                "'550e8400-e29b-41d4-a716-446655440000'",
            ],
            can_btree_index: true,
        },
        Case {
            name: "date_to_date",
            col_type: "date",
            target_type: "date",
            values: &["NULL", "'1970-01-01'", "'2026-12-28'"],
            can_btree_index: true,
        },
        Case {
            name: "timestamp_to_timestamp",
            col_type: "timestamp",
            target_type: "timestamp",
            values: &["NULL", "'2025-01-01 00:00:00'", "'2025-06-15 12:34:56.789'"],
            can_btree_index: true,
        },
        Case {
            name: "timestamptz_to_timestamptz",
            col_type: "timestamptz",
            target_type: "timestamptz",
            values: &["NULL", "'2025-01-01 00:00:00+00'"],
            can_btree_index: true,
        },
        Case {
            name: "inet_to_inet",
            col_type: "inet",
            target_type: "inet",
            values: &["NULL", "'192.168.1.1/24'", "'::1'"],
            can_btree_index: true,
        },
        Case {
            name: "jsonb_to_jsonb",
            col_type: "jsonb",
            target_type: "jsonb",
            values: &["NULL", "'{}'", "'{\"a\":1,\"b\":[true,null]}'"],
            can_btree_index: false,
        },
    ];

    for case in cases {
        let mut setup = format!(
            "CREATE TABLE t (id int PRIMARY KEY, v {}, tag text);",
            case.col_type
        );
        for (i, val) in case.values.iter().enumerate() {
            setup.push_str(&format!(
                "INSERT INTO t VALUES ({}, {val}, 'row{i}');",
                i + 1
            ));
        }
        if case.can_btree_index {
            setup.push_str("CREATE INDEX idx_asc ON t (v);");
            setup.push_str("CREATE INDEX idx_desc ON t (v DESC);");
            setup.push_str("CREATE INDEX idx_inc ON t (id) INCLUDE (v);");
            // Unique index on (v, id) so duplicate values like -0.0/0.0 still fit uniquely.
            setup.push_str("CREATE UNIQUE INDEX idx_uniq ON t (v, id);");
        }
        let alter = format!("ALTER TABLE t ALTER COLUMN v TYPE {};", case.target_type);

        let fast_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        run(&mut fast, &setup);
        {
            let _g = ForceFullScanGuard::set(false);
            run(&mut fast, &alter);
        }

        let old_store = store();
        let mut old = Session::new(old_store.clone(), "main");
        run(&mut old, &setup);
        {
            let _g = ForceFullScanGuard::set(true);
            run(&mut old, &alter);
        }

        let tid = table_id_of(&fast, "t");
        assert_eq!(tid, table_id_of(&old, "t"), "{}", case.name);
        let (fast_rows, fast_idxs) = dump_table_kv(&fast_store, tid);
        let (old_rows, old_idxs) = dump_table_kv(&old_store, tid);
        assert_eq!(fast_rows, old_rows, "row bytes differ for {}", case.name);
        assert_eq!(fast_idxs, old_idxs, "index bytes differ for {}", case.name);

        // Also prove freshly built indexes after ALTER have the exact same key payloads as the
        // pre-existing indexes kept without a rewrite.
        if case.can_btree_index {
            let before_schema = fast.require_table(None, "t").unwrap();
            let old_idx_id = before_schema
                .indexes
                .iter()
                .find(|i| i.name == "idx_asc")
                .unwrap()
                .id;
            run(&mut fast, "CREATE INDEX idx_asc_fresh ON t (v);");
            let after_schema = fast.require_table(None, "t").unwrap();
            let new_idx_id = after_schema
                .indexes
                .iter()
                .find(|i| i.name == "idx_asc_fresh")
                .unwrap()
                .id;
            let snap = fast_store.read_branch("main").unwrap();
            let strip = |id: u32| -> Vec<(Vec<u8>, Vec<u8>)> {
                snap.scan_prefix(&index_prefix(tid, id))
                    .unwrap()
                    .into_iter()
                    .map(|(k, v)| (k[INDEX_PREFIX_LEN..].to_vec(), v))
                    .collect()
            };
            assert_eq!(
                strip(old_idx_id),
                strip(new_idx_id),
                "existing vs freshly built index entries differ for {}",
                case.name
            );
        }

        let fast_out = format_exact(fast.execute_sql("SELECT id, v, tag FROM t ORDER BY id"));
        let old_out = format_exact(old.execute_sql("SELECT id, v, tag FROM t ORDER BY id"));
        assert_eq!(fast_out, old_out, "query output differs for {}", case.name);
    }
}

#[test]
fn alter_type_dependencies_and_errors_match_old_path() {
    let scenarios: &[(&str, &str)] = &[
        // Partial index using altered column (must rebuild).
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int);
             INSERT INTO t VALUES (1, 10), (2, -5);
             CREATE INDEX t_part ON t (id) WHERE a > 0;",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // Expression index using altered column.
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int);
             INSERT INTO t VALUES (1, 10), (2, 20);
             CREATE INDEX t_expr ON t ((a * 2));",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // CHECK constraint with arithmetic overflow semantics.
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int CHECK (a * 2 > 0));
             INSERT INTO t VALUES (1, 10), (2, 20);",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // Narrowing int -> smallint (passes).
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int);
             INSERT INTO t VALUES (1, -32768), (2, 0), (3, 32767), (4, NULL);",
            "ALTER TABLE t ALTER COLUMN a TYPE smallint;",
        ),
        // Narrowing int -> smallint (out of range error).
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int);
             INSERT INTO t VALUES (1, 10), (2, 40000), (3, 50000);",
            "ALTER TABLE t ALTER COLUMN a TYPE smallint;",
        ),
        // Narrowing text -> varchar(5) with trailing spaces (must trim and rewrite).
        (
            "CREATE TABLE t (id int PRIMARY KEY, s text);
             INSERT INTO t VALUES (1, 'hi'), (2, 'abc     '), (3, NULL);",
            "ALTER TABLE t ALTER COLUMN s TYPE varchar(5);",
        ),
        // Narrowing text -> varchar(5) with non-space overflow AND earlier trailing spaces.
        (
            "CREATE TABLE t (id int PRIMARY KEY, s text);
             INSERT INTO t VALUES (1, 'abc     '), (2, 'abcdef');",
            "ALTER TABLE t ALTER COLUMN s TYPE varchar(5);",
        ),
        // Narrowing text -> varchar(5) with all fitting (no rewrite).
        (
            "CREATE TABLE t (id int PRIMARY KEY, s text);
             INSERT INTO t VALUES (1, 'a'), (2, '12345'), (3, NULL);",
            "ALTER TABLE t ALTER COLUMN s TYPE varchar(5);",
        ),
        // Numeric widening & narrowing (no change vs rounding vs overflow).
        (
            "CREATE TABLE t (id int PRIMARY KEY, n numeric(10, 2));
             INSERT INTO t VALUES (1, 12.34), (2, 0.00), (3, -99.90), (4, NULL);",
            "ALTER TABLE t ALTER COLUMN n TYPE numeric;",
        ),
        (
            "CREATE TABLE t (id int PRIMARY KEY, n numeric(10, 4));
             INSERT INTO t VALUES (1, 12.3456), (2, 1.0000);",
            "ALTER TABLE t ALTER COLUMN n TYPE numeric(10, 2);",
        ),
        (
            "CREATE TABLE t (id int PRIMARY KEY, n numeric);
             INSERT INTO t VALUES (1, 12.34), (2, 999999.99);",
            "ALTER TABLE t ALTER COLUMN n TYPE numeric(5, 2);",
        ),
        // Invalid default after narrowing.
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int DEFAULT 100000);
             INSERT INTO t VALUES (1, 10);",
            "ALTER TABLE t ALTER COLUMN a TYPE smallint;",
        ),
        // Row error takes precedence over invalid default on narrowing.
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int DEFAULT 100000);
             INSERT INTO t VALUES (1, 70000);",
            "ALTER TABLE t ALTER COLUMN a TYPE smallint;",
        ),
        // Foreign key from another table (compatible int -> bigint).
        (
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id));
             INSERT INTO c VALUES (1, 1);",
            "ALTER TABLE p ALTER COLUMN id TYPE bigint;",
        ),
        // View depending on column (must reject identically).
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int);
             CREATE VIEW v AS SELECT a FROM t;",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // Generated column depending on altered column (must reject identically).
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (a + 1) STORED);
             INSERT INTO t (id, a) VALUES (1, 5);",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // Trigger depending on altered column.
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int);
             CREATE FUNCTION tr() RETURNS trigger AS $$ BEGIN RETURN NEW; END; $$ LANGUAGE plpgsql;
             CREATE TRIGGER tg BEFORE UPDATE OF a ON t FOR EACH ROW EXECUTE FUNCTION tr();",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
    ];

    for (i, (setup, alter)) in scenarios.iter().enumerate() {
        let fast_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        run(&mut fast, setup);
        let fast_res = {
            let _g = ForceFullScanGuard::set(false);
            format_exact(fast.execute_sql(alter))
        };

        let old_store = store();
        let mut old = Session::new(old_store.clone(), "main");
        run(&mut old, setup);
        let old_res = {
            let _g = ForceFullScanGuard::set(true);
            format_exact(old.execute_sql(alter))
        };

        assert_eq!(fast_res, old_res, "scenario {i} ({alter}) result mismatch");
        if fast_res.is_ok() {
            let tbl = if fast.require_table(None, "t").is_ok() {
                "t"
            } else {
                "p"
            };
            let tid = table_id_of(&fast, tbl);
            assert_eq!(
                dump_table_kv(&fast_store, tid),
                dump_table_kv(&old_store, tid),
                "scenario {i} ({alter}) stored bytes mismatch"
            );
            assert_eq!(
                format_exact(fast.execute_sql(&format!("SELECT * FROM {tbl} ORDER BY id"))),
                format_exact(old.execute_sql(&format!("SELECT * FROM {tbl} ORDER BY id"))),
                "scenario {i} ({alter}) query mismatch"
            );
        }
    }
}

#[test]
fn set_not_null_and_check_edge_cases() {
    // 1. Large enough table (>2500 rows) to exercise multi-threaded parallel scans and first-in-key-order errors.
    let compare = |setup: &str, sql: &str| {
        let fast_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        run(&mut fast, setup);
        let fast_res = {
            let _g = ForceFullScanGuard::set(false);
            format_exact(fast.execute_sql(sql))
        };

        let old_store = store();
        let mut old = Session::new(old_store.clone(), "main");
        run(&mut old, setup);
        let old_res = {
            let _g = ForceFullScanGuard::set(true);
            format_exact(old.execute_sql(sql))
        };
        assert_eq!(fast_res, old_res, "mismatch for: {sql}");
        fast_res
    };

    // Error on earlier row (div by zero) vs check violation on later row.
    let setup_order_err_first = "
        CREATE TABLE t (id int PRIMARY KEY, a int, b int);
        INSERT INTO t SELECT g, CASE WHEN g = 50 THEN 0 ELSE 1 END,
            CASE WHEN g = 2500 THEN -1 ELSE 1 END
        FROM generate_series(1, 3000) g;";
    let r = compare(
        setup_order_err_first,
        "ALTER TABLE t ADD CONSTRAINT c1 CHECK (100 / a > 0 AND b > 0);",
    );
    assert_eq!(r.unwrap_err().0, "22012");

    // Check violation on earlier row vs div by zero on later row.
    let setup_order_chk_first = "
        CREATE TABLE t (id int PRIMARY KEY, a int, b int);
        INSERT INTO t SELECT g, CASE WHEN g = 2500 THEN 0 ELSE 1 END,
            CASE WHEN g = 50 THEN -1 ELSE 1 END
        FROM generate_series(1, 3000) g;";
    let r = compare(
        setup_order_chk_first,
        "ALTER TABLE t ADD CONSTRAINT c1 CHECK (b > 0 AND 100 / a > 0);",
    );
    assert_eq!(r.unwrap_err().0, "23514");

    // Multiple actions in one ALTER TABLE: first failing constraint wins.
    let r = compare(
        setup_order_chk_first,
        "ALTER TABLE t ADD CONSTRAINT c_b CHECK (b > 0), ADD CONSTRAINT c_a CHECK (a > 0);",
    );
    assert_eq!(r.unwrap_err().0, "23514");

    // CHECK giving NULL passes; CHECK (x IS NOT NULL) fails on non-empty table, passes on empty.
    let r = compare(
        "CREATE TABLE t (id int PRIMARY KEY, a int); INSERT INTO t VALUES (1, 10), (2, NULL);",
        "ALTER TABLE t ADD COLUMN x int CHECK (x > 0);",
    );
    assert!(r.is_ok());

    let r = compare(
        "CREATE TABLE t (id int PRIMARY KEY, a int); INSERT INTO t VALUES (1, 10);",
        "ALTER TABLE t ADD COLUMN x int CHECK (x IS NOT NULL);",
    );
    assert_eq!(r.unwrap_err().0, "23514");

    let r = compare(
        "CREATE TABLE t (id int PRIMARY KEY, a int);",
        "ALTER TABLE t ADD COLUMN x int CHECK (x IS NOT NULL);",
    );
    assert!(r.is_ok());

    // Short rows after #387: ADD COLUMN without default, then SET NOT NULL / CHECK / VALIDATE.
    let r = compare(
        "CREATE TABLE t (id int PRIMARY KEY, a int);
         INSERT INTO t VALUES (1, 10), (2, 20);
         ALTER TABLE t ADD COLUMN extra int;",
        "ALTER TABLE t ALTER COLUMN extra SET NOT NULL;",
    );
    assert_eq!(r.unwrap_err().0, "23502");

    let r = compare(
        "CREATE TABLE t (id int PRIMARY KEY, a int);
         INSERT INTO t VALUES (1, 10), (2, 20);
         ALTER TABLE t ADD COLUMN extra int;",
        "ALTER TABLE t ADD CONSTRAINT chk_extra CHECK (extra > 0 OR a > 0);",
    );
    assert!(r.is_ok());

    // Multi-action ALTER: ADD COLUMN DEFAULT 5 then SET NOT NULL in one statement.
    let r = compare(
        "CREATE TABLE t (id int PRIMARY KEY, a int); INSERT INTO t VALUES (1, 1), (2, 2);",
        "ALTER TABLE t ADD COLUMN x int DEFAULT 5, ALTER COLUMN x SET NOT NULL;",
    );
    assert!(r.is_ok());

    // Multi-action ALTER: ADD COLUMN without default then SET NOT NULL fails.
    let r = compare(
        "CREATE TABLE t (id int PRIMARY KEY, a int); INSERT INTO t VALUES (1, 1), (2, 2);",
        "ALTER TABLE t ADD COLUMN x int, ALTER COLUMN x SET NOT NULL;",
    );
    assert_eq!(r.unwrap_err().0, "23502");

    // User-defined function in CHECK (including reading another table) runs single-threaded streaming.
    let setup_udf = "
        CREATE TABLE allowed (v int PRIMARY KEY);
        INSERT INTO allowed VALUES (1), (2), (3);
        CREATE FUNCTION is_allowed(x int) RETURNS boolean AS $$
            SELECT EXISTS (SELECT 1 FROM allowed WHERE v = x);
        $$ LANGUAGE sql;
        CREATE TABLE t (id int PRIMARY KEY, a int);
        INSERT INTO t VALUES (1, 1), (2, 2), (3, 3);";
    assert!(
        compare(
            setup_udf,
            "ALTER TABLE t ADD CONSTRAINT c_udf CHECK (is_allowed(a));"
        )
        .is_ok()
    );
    let setup_udf_fail = format!("{setup_udf} INSERT INTO t VALUES (4, 99);");
    assert_eq!(
        compare(
            &setup_udf_fail,
            "ALTER TABLE t ADD CONSTRAINT c_udf CHECK (is_allowed(a));"
        )
        .unwrap_err()
        .0,
        "23514"
    );

    // NOT VALID + VALIDATE CONSTRAINT (both passing and failing, including with UDF).
    let setup_nv = "
        CREATE TABLE t (id int PRIMARY KEY, a int);
        INSERT INTO t SELECT g, g FROM generate_series(1, 2500) g;
        ALTER TABLE t ADD CONSTRAINT c_pos CHECK (a > 0) NOT VALID;";
    assert!(compare(setup_nv, "ALTER TABLE t VALIDATE CONSTRAINT c_pos;").is_ok());

    let setup_nv_fail = "
        CREATE TABLE t (id int PRIMARY KEY, a int);
        INSERT INTO t SELECT g, CASE WHEN g = 1234 THEN -1 ELSE g END
        FROM generate_series(1, 2500) g;
        ALTER TABLE t ADD CONSTRAINT c_pos CHECK (a > 0) NOT VALID;";
    assert_eq!(
        compare(setup_nv_fail, "ALTER TABLE t VALIDATE CONSTRAINT c_pos;")
            .unwrap_err()
            .0,
        "23514"
    );

    // Uncommitted rows, updates, deletes, and savepoints in an open transaction.
    let tx_script = "
        CREATE TABLE t (id int PRIMARY KEY, note text);
        INSERT INTO t SELECT g, 'ok' FROM generate_series(10, 2600) g;
        BEGIN;
        INSERT INTO t VALUES (1, NULL);
        SAVEPOINT sp1;
        UPDATE t SET note = 'fixed' WHERE id = 1;
        ALTER TABLE t ALTER COLUMN note SET NOT NULL;
        ROLLBACK TO SAVEPOINT sp1;
        DELETE FROM t WHERE id = 1;
        ALTER TABLE t ALTER COLUMN note SET NOT NULL;
        COMMIT;
        SELECT count(*) FROM t;";
    assert!(compare("", tx_script).is_ok());

    // Uncommitted row at key 1 fails BEFORE committed row at key 500.
    let tx_err_order = "
        CREATE TABLE t (id int PRIMARY KEY, a int, b int);
        INSERT INTO t SELECT g, 1, CASE WHEN g = 500 THEN -1 ELSE 1 END
        FROM generate_series(10, 2600) g;
        BEGIN;
        INSERT INTO t VALUES (1, 0, 1);
        ALTER TABLE t ADD CONSTRAINT c1 CHECK (100 / a > 0 AND b > 0);";
    assert_eq!(compare("", tx_err_order).unwrap_err().0, "22012");

    // Interrupt / timeout is honored on SET NOT NULL, CHECK, VALIDATE, and ALTER TYPE.
    for sql in [
        "ALTER TABLE t ALTER COLUMN note SET NOT NULL",
        "ALTER TABLE t ADD CONSTRAINT c1 CHECK (a > 0)",
        "ALTER TABLE t VALIDATE CONSTRAINT c_nv",
        "ALTER TABLE t ALTER COLUMN a TYPE smallint",
    ] {
        let st = store();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            "CREATE TABLE t (id int PRIMARY KEY, a int, note text);
             INSERT INTO t SELECT g, g % 100 + 1, 'ok' FROM generate_series(1, 500) g;
             ALTER TABLE t ADD CONSTRAINT c_nv CHECK (a > 0) NOT VALID;",
        );
        s.interrupt().terminate();
        let err = s.execute_sql(sql).unwrap_err();
        assert_eq!(
            err.sqlstate(),
            "57P01",
            "expected interrupt for {sql}, got {err}"
        );
    }

    // Statement timeout (57014) is honored during parallel CHECK scan.
    {
        let st = store();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            "CREATE TABLE t (id int PRIMARY KEY, note text);
             INSERT INTO t SELECT g, repeat('a', 100) FROM generate_series(1, 4000) g;
             SET statement_timeout = '5ms';",
        );
        let err = s
            .execute_sql(
                "ALTER TABLE t ADD CONSTRAINT c_slow CHECK (length(md5(repeat(note, 500))) > 0)",
            )
            .unwrap_err();
        assert_eq!(
            err.sqlstate(),
            "57014",
            "expected statement_timeout, got {err}"
        );
    }
}

/// Scaling and projection test: fails without our changes.
/// 1. No-read widenings, already-NOT-NULL, and `ADD COLUMN x int CHECK (x > 0)` read O(1) pages
///    on 10,000 rows vs 100 rows.
/// 2. Large overflow columns are NOT read when validating a different column.
#[test]
fn ddl_validation_skips_unneeded_reads() {
    let measure_reads = |rows: usize, alter: &str| -> u64 {
        let data = Arc::new(CountingIo::default());
        let wal = Arc::new(CountingIo::default());
        let st = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            &format!(
                "CREATE TABLE t (id int PRIMARY KEY, a int NOT NULL, kind varchar(50) NOT NULL, note text);
                 INSERT INTO t SELECT g, g % 100, 'k' || (g % 10), 'n' || g
                 FROM generate_series(1, {rows}) g;"
            ),
        );
        st.checkpoint().unwrap();
        drop(s);
        drop(st);

        let st2 = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s2 = Session::new(st2.clone(), "main");
        let before = data.reads.load(Ordering::SeqCst);
        run(&mut s2, alter);
        data.reads.load(Ordering::SeqCst) - before
    };

    for alter in [
        "ALTER TABLE t ALTER COLUMN kind TYPE text",
        "ALTER TABLE t ALTER COLUMN kind TYPE varchar(100)",
        "ALTER TABLE t ALTER COLUMN a TYPE bigint",
        "ALTER TABLE t ALTER COLUMN a SET NOT NULL",
        "ALTER TABLE t ADD COLUMN x int CHECK (x > 0)",
    ] {
        let small = measure_reads(100, alter);
        let large = measure_reads(10_000, alter);
        assert!(
            large <= small + 10,
            "{alter}: page reads scaled with rows (100 rows: {small}, 10000 rows: {large})"
        );
    }

    // Large overflow column at the end must NOT be read when validating earlier columns.
    let measure_overflow_reads = |full_scan: bool, alter: &str| -> u64 {
        let data = Arc::new(CountingIo::default());
        let wal = Arc::new(CountingIo::default());
        let st = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            "CREATE TABLE t (id int PRIMARY KEY, a int, big text);
             INSERT INTO t SELECT g, g % 100 + 1, repeat('x', 20000) FROM generate_series(1, 80) g;
             ALTER TABLE t ADD CONSTRAINT c_nv CHECK (a > 0) NOT VALID;",
        );
        st.checkpoint().unwrap();
        drop(s);
        drop(st);

        let st2 = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s2 = Session::new(st2.clone(), "main");
        let before = data.reads.load(Ordering::SeqCst);
        let _g = ForceFullScanGuard::set(full_scan);
        run(&mut s2, alter);
        data.reads.load(Ordering::SeqCst) - before
    };

    for alter in [
        "ALTER TABLE t ALTER COLUMN a SET NOT NULL",
        "ALTER TABLE t ADD CONSTRAINT c_pos CHECK (a > 0)",
        "ALTER TABLE t VALIDATE CONSTRAINT c_nv",
        "ALTER TABLE t ALTER COLUMN a TYPE smallint",
    ] {
        let fast = measure_overflow_reads(false, alter);
        let full = measure_overflow_reads(true, alter);
        assert!(
            fast * 3 < full,
            "{alter}: expected overflow pages to be skipped (fast={fast}, full={full})"
        );
    }
}

/// Compare streaming/zero-read DDL validation against forced `table_rows` under random DML,
/// transactions, savepoints, and ALTER TABLE statements.
#[test]
fn ddl_validation_matches_full_scan_under_random_workload() {
    for seed in 0..8u64 {
        let mut rng = Rng(seed + 701, 1);
        let setup = "
            CREATE TABLE t (
                id int PRIMARY KEY,
                a int,
                b int NOT NULL,
                s varchar(12),
                note text
            );
            INSERT INTO t VALUES
                (1, 10, 1, 'alpha', 'n1'),
                (2, 20, 2, 'beta', NULL),
                (3, -5, 3, 'gamma   ', 'n3');";

        let fast_store = store();
        let old_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        let mut old = Session::new(old_store.clone(), "main");
        run(&mut fast, setup);
        run(&mut old, setup);

        let mut next_id = 4i32;
        let mut next_col = 0usize;
        let mut next_chk = 0usize;
        let mut in_tx = false;
        let mut has_sp = false;

        for step in 0..55 {
            let sql = match rng.below(18) {
                0 => {
                    let id = next_id;
                    next_id += 1;
                    let a = match rng.below(5) {
                        0 => "NULL".to_string(),
                        1 => (rng.below(60_000) as i64 - 10_000).to_string(),
                        _ => (rng.below(100) as i64 - 10).to_string(),
                    };
                    let s = match rng.below(5) {
                        0 => "NULL",
                        1 => "'hi'",
                        2 => "'pad     '",
                        3 => "'1234567890'",
                        _ => "'z'",
                    };
                    let note = if rng.below(3) == 0 { "NULL" } else { "'ok'" };
                    format!(
                        "INSERT INTO t (id, a, b, s, note) VALUES ({id}, {a}, {}, {s}, {note})",
                        rng.below(50) + 1
                    )
                }
                1 => {
                    let id = rng.below(next_id.max(2) as u64) + 1;
                    let note = if rng.below(2) == 0 { "NULL" } else { "'upd'" };
                    format!("UPDATE t SET note = {note} WHERE id = {id}")
                }
                2 => {
                    let id = rng.below(next_id.max(2) as u64) + 1;
                    format!("DELETE FROM t WHERE id = {id}")
                }
                3 => "ALTER TABLE t ALTER COLUMN note SET NOT NULL".into(),
                4 => "ALTER TABLE t ALTER COLUMN note DROP NOT NULL".into(),
                5 => "ALTER TABLE t ALTER COLUMN b SET NOT NULL".into(),
                6 => "ALTER TABLE t ALTER COLUMN s TYPE text".into(),
                7 => "ALTER TABLE t ALTER COLUMN s TYPE varchar(20)".into(),
                8 => "ALTER TABLE t ALTER COLUMN s TYPE varchar(5)".into(),
                9 => "ALTER TABLE t ALTER COLUMN a TYPE bigint".into(),
                10 => "ALTER TABLE t ALTER COLUMN a TYPE smallint".into(),
                11 => "ALTER TABLE t ALTER COLUMN a TYPE int".into(),
                12 => {
                    next_chk += 1;
                    let expr = match rng.below(4) {
                        0 => "b > 0",
                        1 => "a > 0",
                        2 => "note IS NOT NULL",
                        _ => "a IS NULL OR a >= -100",
                    };
                    let nv = if rng.below(2) == 0 { " NOT VALID" } else { "" };
                    format!("ALTER TABLE t ADD CONSTRAINT chk_{next_chk} CHECK ({expr}){nv}")
                }
                13 if next_chk > 0 => {
                    let k = rng.below(next_chk as u64) + 1;
                    format!("ALTER TABLE t VALIDATE CONSTRAINT chk_{k}")
                }
                14 => {
                    next_col += 1;
                    match rng.below(3) {
                        0 => format!(
                            "ALTER TABLE t ADD COLUMN c{next_col} int CHECK (c{next_col} > 0)"
                        ),
                        1 => format!(
                            "ALTER TABLE t ADD COLUMN c{next_col} int CHECK (c{next_col} IS NOT NULL)"
                        ),
                        _ => format!(
                            "ALTER TABLE t ADD COLUMN c{next_col} int DEFAULT 7, ALTER COLUMN c{next_col} SET NOT NULL"
                        ),
                    }
                }
                15 if !in_tx => {
                    in_tx = true;
                    has_sp = false;
                    "BEGIN".into()
                }
                16 if in_tx && !has_sp => {
                    has_sp = true;
                    "SAVEPOINT sp".into()
                }
                17 if in_tx => {
                    let cmd = if has_sp && rng.below(2) == 0 {
                        has_sp = false;
                        "ROLLBACK TO SAVEPOINT sp"
                    } else {
                        in_tx = false;
                        has_sp = false;
                        if rng.below(2) == 0 {
                            "COMMIT"
                        } else {
                            "ROLLBACK"
                        }
                    };
                    cmd.into()
                }
                _ => "SELECT id, a, b, s, note FROM t ORDER BY id".into(),
            };

            let fast_res = {
                let _g = ForceFullScanGuard::set(false);
                format_exact(fast.execute_sql(&sql))
            };
            let old_res = {
                let _g = ForceFullScanGuard::set(true);
                format_exact(old.execute_sql(&sql))
            };
            assert_eq!(fast_res, old_res, "seed={seed} step={step} sql={sql}");
            // If a statement failed inside a transaction, PG aborts the tx block; keep both clean.
            if in_tx && fast_res.is_err() {
                let _ = fast.execute_sql("ROLLBACK");
                let _ = old.execute_sql("ROLLBACK");
                in_tx = false;
                has_sp = false;
            }
        }

        if in_tx {
            let _ = fast.execute_sql("COMMIT");
            let _ = old.execute_sql("COMMIT");
        }

        let tid = table_id_of(&fast, "t");
        assert_eq!(
            dump_table_kv(&fast_store, tid),
            dump_table_kv(&old_store, tid),
            "seed={seed}: stored row/index bytes diverged"
        );
        assert_eq!(
            format_exact(fast.execute_sql("SELECT * FROM t ORDER BY id")),
            format_exact(old.execute_sql("SELECT * FROM t ORDER BY id")),
            "seed={seed}: final table contents diverged"
        );
        let diff_fast = branch_diff(&fast_store, "main", "main", DiffOptions::default()).unwrap();
        let diff_old = branch_diff(&old_store, "main", "main", DiffOptions::default()).unwrap();
        assert_eq!(diff_fast.tables.len(), diff_old.tables.len());
    }
}

/// Verify `fold_rows_until` with `single_core = true` stops immediately on `Ok(false)` across
/// base rows, overlay rows before/at/between base rows, deleted rows, and trailing overlay rows.
#[test]
fn fold_rows_until_single_core_early_stop_with_pending_writes() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    run(
        &mut s,
        "CREATE TABLE t (id int PRIMARY KEY, v int);
         INSERT INTO t VALUES (10, 10), (20, 20), (30, 30), (40, 40);",
    );
    let tbl = s.require_table(None, "t").unwrap();
    let snap = st.read_branch("main").unwrap();
    let start = row_prefix(tbl.id);
    let end = next_prefix(&start);

    // Pending writes: insert before first (5), update (20 -> 200), delete (30), insert between (35),
    // and two inserts after the last base row (50, 60).
    let mut overlay = Overlay::new();
    let rk = |id: i64| encode_row_key(tbl.id, &[Value::Int64(id)]);
    let rv = |id: i64, v: i64| encode_row(&[Value::Int64(id), Value::Int64(v)]);
    let mut wb = WriteBatch::new("main");
    wb.put(rk(5), rv(5, 5));
    wb.put(rk(20), rv(20, 200));
    wb.delete(rk(30));
    wb.put(rk(35), rv(35, 35));
    wb.put(rk(50), rv(50, 50));
    wb.put(rk(60), rv(60, 60));
    overlay.apply_batch_ref(&wb);

    let all_expected = vec![
        (5, 5),
        (10, 10),
        (20, 200),
        (35, 35),
        (40, 40),
        (50, 50),
        (60, 60),
    ];
    let decoder = RowDecoder::new(&tbl);
    let scan_until = |stop_at: Option<i64>| -> Vec<(i64, i64)> {
        let parts = overlay
            .fold_rows_until(
                &snap,
                (Some(&start), end.as_deref()),
                None,
                1,
                true,
                Vec::new,
                |acc, _, raw| {
                    let row = decoder.decode(raw)?;
                    let (Value::Int64(id), Value::Int64(v)) = (&row[0], &row[1]) else {
                        unreachable!();
                    };
                    acc.push((*id, *v));
                    Ok(stop_at != Some(*id))
                },
            )
            .unwrap();
        assert_eq!(parts.len(), 1);
        parts.into_iter().next().unwrap()
    };

    // Full scan sees all merged rows in order, skipping deleted key 30.
    assert_eq!(scan_until(None), all_expected);
    // Stop on overlay row before first base row (5) — must not visit base or trailing overlay rows.
    assert_eq!(scan_until(Some(5)), all_expected[..1]);
    // Stop on base row (10).
    assert_eq!(scan_until(Some(10)), all_expected[..2]);
    // Stop on updated overlay row (20).
    assert_eq!(scan_until(Some(20)), all_expected[..3]);
    // Stop on overlay row between base rows after deleted key 30 (35).
    assert_eq!(scan_until(Some(35)), all_expected[..4]);
    // Stop on last base row (40) — must not visit trailing overlay rows 50 or 60.
    assert_eq!(scan_until(Some(40)), all_expected[..5]);
    // Stop on first trailing overlay row after last base row (50) — must not visit 60.
    assert_eq!(scan_until(Some(50)), all_expected[..6]);
}

/// Same-type `ALTER COLUMN .. TYPE TEXT` and `TYPE INTERVAL` must still scan and repair columns
/// that hold mixed `Text` and `Interval` values from older versions.
#[test]
fn same_type_alter_repairs_mixed_text_and_interval_rows() {
    for (target_sql, bad_val) in [
        (
            "TEXT",
            Value::Interval(crate::interval::PgInterval::new(0, 0, 3_600_000_000)),
        ),
        ("INTERVAL", Value::Text("01:00:00".into())),
    ] {
        let st = store();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            &format!("CREATE TABLE t (id int PRIMARY KEY, w {target_sql});"),
        );
        let tbl = s.require_table(None, "t").unwrap();
        let mut wb = WriteBatch::new("main");
        let rk = encode_row_key(tbl.id, &[Value::Int64(1)]);
        wb.put(rk.clone(), encode_row(&[Value::Int64(1), bad_val]));
        st.commit(wb).unwrap();

        let _g = ForceFullScanGuard::set(false);
        run(
            &mut s,
            &format!("ALTER TABLE t ALTER COLUMN w TYPE {target_sql};"),
        );

        let snap = st.read_branch("main").unwrap();
        let raw = snap.get(&rk).unwrap().unwrap();
        let decoded = tbl.decode_row(&raw).unwrap();
        match target_sql {
            "TEXT" => assert!(matches!(decoded[1], Value::Text(_)), "{decoded:?}"),
            "INTERVAL" => assert!(matches!(decoded[1], Value::Interval(_)), "{decoded:?}"),
            _ => unreachable!(),
        }
    }
}

#[test]
fn fk_validation_parity_and_edge_cases() {
    let compare = |setup: &str, sql: &str| {
        let fast_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        run(&mut fast, setup);
        let fast_res = {
            let _g = ForceFullScanGuard::set(false);
            format_exact(fast.execute_sql(sql))
        };

        let old_store = store();
        let mut old = Session::new(old_store.clone(), "main");
        run(&mut old, setup);
        let old_res = {
            let _g = ForceFullScanGuard::set(true);
            format_exact(old.execute_sql(sql))
        };
        assert_eq!(fast_res, old_res, "FK mismatch for: {sql}");
        fast_res
    };

    // 1. Single-column integer PK (int->int, int->bigint, bigint->int overflow & in-range, int->oid negative).
    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p SELECT g FROM generate_series(1, 50) g;
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c SELECT g, CASE WHEN g % 10 = 0 THEN NULL ELSE (g % 50) + 1 END
             FROM generate_series(1, 3000) g;",
            "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);"
        )
        .is_ok()
    );

    assert!(
        compare(
            "CREATE TABLE p (id bigint PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c VALUES (1, 1), (2, 2), (3, NULL);",
            "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);"
        )
        .is_ok()
    );

    assert_eq!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1);
             CREATE TABLE c (id int PRIMARY KEY, pid bigint);
             INSERT INTO c VALUES (1, 1), (2, 5000000000);",
            "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);"
        )
        .unwrap_err()
        .0,
        "22003"
    );

    // Negative int referencing oid PK: cast_to wraps, is_exact is false -> 23503.
    assert_eq!(
        compare(
            "CREATE TABLE p (id oid PRIMARY KEY);
             INSERT INTO p VALUES (1);
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c VALUES (1, 1), (2, -1);",
            "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);"
        )
        .unwrap_err()
        .0,
        "23503"
    );

    // 2. Non-integer PK (text, uuid), parent unique index, composite FK with partial NULLs,
    //    reordered composite columns, and fractional numeric -> int.
    assert!(
        compare(
            "CREATE TABLE p (code text PRIMARY KEY);
             INSERT INTO p VALUES ('a'), ('b'), ('åäö');
             CREATE TABLE c (id int PRIMARY KEY, code text);
             INSERT INTO c VALUES (1, 'a'), (2, 'åäö'), (3, NULL);",
            "ALTER TABLE c ADD CONSTRAINT fk_code FOREIGN KEY (code) REFERENCES p (code);"
        )
        .is_ok()
    );

    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY, k1 int NOT NULL, k2 text NOT NULL, UNIQUE (k1, k2));
             INSERT INTO p VALUES (1, 10, 'x'), (2, 20, 'y');
             CREATE TABLE c (id int PRIMARY KEY, b text, a int);
             INSERT INTO c VALUES (1, 'x', 10), (2, 'y', 20), (3, NULL, 999), (4, 'missing', NULL), (5, NULL, NULL);",
            "ALTER TABLE c ADD CONSTRAINT fk_comp FOREIGN KEY (b, a) REFERENCES p (k2, k1);"
        )
        .is_ok()
    );

    assert_eq!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY, n numeric(10, 2));
             INSERT INTO c VALUES (1, 1.00), (2, 1.50);",
            "ALTER TABLE c ADD CONSTRAINT fk_num FOREIGN KEY (n) REFERENCES p (id);"
        )
        .unwrap_err()
        .0,
        "42804"
    );

    assert_eq!(
        compare(
            "CREATE TABLE p (n numeric PRIMARY KEY);
             INSERT INTO p VALUES (1.00), (2.00);
             CREATE TABLE c (id int PRIMARY KEY, n numeric(10, 2));
             INSERT INTO c VALUES (1, 1.00), (2, 1.50);",
            "ALTER TABLE c ADD CONSTRAINT fk_num FOREIGN KEY (n) REFERENCES p (n);"
        )
        .unwrap_err()
        .0,
        "23503"
    );

    // 3. Multi-threaded first-in-key-order error precedence (>2500 rows).
    let setup_order = "
        CREATE TABLE p (id int PRIMARY KEY);
        INSERT INTO p SELECT g FROM generate_series(1, 100) g;
        CREATE TABLE c (id int PRIMARY KEY, pid bigint);
        INSERT INTO c SELECT g,
            CASE WHEN g = 50 THEN 999 WHEN g = 2500 THEN 888 ELSE (g % 100) + 1 END
        FROM generate_series(1, 3000) g;";
    let err = compare(
        setup_order,
        "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);",
    )
    .unwrap_err();
    assert_eq!(err.0, "23503");
    assert!(
        err.1.contains("(999)"),
        "expected first failing key 999, got: {}",
        err.1
    );

    // Overflow (22003) on row 50 vs missing key (23503) on row 2500 -> 22003 wins.
    let setup_ovf_first = "
        CREATE TABLE p (id int PRIMARY KEY);
        INSERT INTO p SELECT g FROM generate_series(1, 100) g;
        CREATE TABLE c (id int PRIMARY KEY, pid bigint);
        INSERT INTO c SELECT g,
            CASE WHEN g = 50 THEN 5000000000 WHEN g = 2500 THEN 888 ELSE (g % 100) + 1 END
        FROM generate_series(1, 3000) g;";
    assert_eq!(
        compare(
            setup_ovf_first,
            "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);"
        )
        .unwrap_err()
        .0,
        "22003"
    );

    // Missing key (23503) on row 50 vs overflow (22003) on row 2500 -> 23503 wins.
    let setup_fk_first = "
        CREATE TABLE p (id int PRIMARY KEY);
        INSERT INTO p SELECT g FROM generate_series(1, 100) g;
        CREATE TABLE c (id int PRIMARY KEY, pid bigint);
        INSERT INTO c SELECT g,
            CASE WHEN g = 50 THEN 777 WHEN g = 2500 THEN 5000000000 ELSE (g % 100) + 1 END
        FROM generate_series(1, 3000) g;";
    let err = compare(
        setup_fk_first,
        "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);",
    )
    .unwrap_err();
    assert_eq!(err.0, "23503");
    assert!(err.1.contains("(777)"), "{}", err.1);

    // Uncommitted orphan inserted at key 1 beats committed orphan at key 500.
    let err = compare(
        "CREATE TABLE p (id int PRIMARY KEY);
         INSERT INTO p SELECT g FROM generate_series(1, 100) g;
         CREATE TABLE c (id int PRIMARY KEY, pid int);
         INSERT INTO c SELECT g, CASE WHEN g = 500 THEN 888 ELSE (g % 100) + 1 END
         FROM generate_series(10, 2600) g;",
        "BEGIN;
         INSERT INTO c VALUES (1, 777);
         ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);",
    )
    .unwrap_err();
    assert_eq!(err.0, "23503");
    assert!(err.1.contains("(777)"), "{}", err.1);

    // 4. NOT VALID + VALIDATE, ADD COLUMN with REFERENCES, and fallback paths (self-FK,
    //    parent modified in same tx, SERIALIZABLE).
    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c VALUES (1, 1), (2, 2);
             ALTER TABLE c ADD CONSTRAINT fk_nv FOREIGN KEY (pid) REFERENCES p (id) NOT VALID;",
            "ALTER TABLE c VALIDATE CONSTRAINT fk_nv;"
        )
        .is_ok()
    );

    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c VALUES (1, 1), (2, 2);",
            "ALTER TABLE c ADD COLUMN x int REFERENCES p (id), ADD CONSTRAINT fk_pid FOREIGN KEY (pid) REFERENCES p (id);"
        )
        .is_ok()
    );

    // Self-referencing FK (fallback path).
    assert!(
        compare(
            "CREATE TABLE n (id int PRIMARY KEY, parent_id int);
             INSERT INTO n VALUES (1, NULL), (2, 1), (3, 2);",
            "ALTER TABLE n ADD CONSTRAINT fk_self FOREIGN KEY (parent_id) REFERENCES n (id);"
        )
        .is_ok()
    );

    // Parent inserted in same tx (fallback path).
    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c VALUES (1, 42);",
            "BEGIN;
             INSERT INTO p VALUES (42);
             ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);
             COMMIT;"
        )
        .is_ok()
    );

    // SERIALIZABLE tx (fallback path).
    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1);
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c VALUES (1, 1);",
            "BEGIN ISOLATION LEVEL SERIALIZABLE;
             ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);
             COMMIT;"
        )
        .is_ok()
    );

    // Uncommitted child fix + savepoint rollback.
    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c SELECT g, (g % 2) + 1 FROM generate_series(10, 2600) g;",
            "BEGIN;
             INSERT INTO c VALUES (1, 999);
             SAVEPOINT sp1;
             UPDATE c SET pid = 1 WHERE id = 1;
             ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);
             ROLLBACK TO SAVEPOINT sp1;
             DELETE FROM c WHERE id = 1;
             ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id);
             COMMIT;"
        )
        .is_ok()
    );

    // Interrupt honored on ADD CONSTRAINT FK and VALIDATE CONSTRAINT FK.
    for sql in [
        "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id)",
        "ALTER TABLE c VALIDATE CONSTRAINT fk_nv",
    ] {
        let st = store();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p SELECT g FROM generate_series(1, 50) g;
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c SELECT g, (g % 50) + 1 FROM generate_series(1, 500) g;
             ALTER TABLE c ADD CONSTRAINT fk_nv FOREIGN KEY (pid) REFERENCES p (id) NOT VALID;",
        );
        s.interrupt().terminate();
        let err = s.execute_sql(sql).unwrap_err();
        assert_eq!(
            err.sqlstate(),
            "57P01",
            "expected interrupt for {sql}, got {err}"
        );
    }

    // 7. Combined UNIQUE + FOREIGN KEY (ADD COLUMN and multi-action ALTER TABLE) with violations:
    // verify the exact same first error as full scan, including on parallel-sized tables.
    let setup_uq_fk = "
        CREATE TABLE p (id int PRIMARY KEY);
        INSERT INTO p SELECT g FROM generate_series(1, 3000) g;
        CREATE TABLE c (id int PRIMARY KEY, pid int);
        INSERT INTO c SELECT g,
            CASE WHEN g = 100 THEN 1 WHEN g = 2500 THEN 99999 ELSE g END
        FROM generate_series(1, 3000) g;";
    assert!(
        compare(
            setup_uq_fk,
            "ALTER TABLE c ADD COLUMN x int UNIQUE REFERENCES p (id);"
        )
        .is_ok()
    );
    assert_eq!(
        compare(
            setup_uq_fk,
            "ALTER TABLE c ADD COLUMN x int DEFAULT 99999 UNIQUE REFERENCES p (id);"
        )
        .unwrap_err()
        .0,
        "23505"
    );
    assert_eq!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1);
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c VALUES (1, 1);",
            "ALTER TABLE c ADD COLUMN x int DEFAULT 99999 UNIQUE REFERENCES p (id);"
        )
        .unwrap_err()
        .0,
        "23503"
    );
    assert_eq!(
        compare(
            setup_uq_fk,
            "ALTER TABLE c ADD UNIQUE (pid), ADD FOREIGN KEY (pid) REFERENCES p (id);"
        )
        .unwrap_err()
        .0,
        "23505"
    );
    assert_eq!(
        compare(
            setup_uq_fk,
            "ALTER TABLE c ADD FOREIGN KEY (pid) REFERENCES p (id), ADD UNIQUE (pid);"
        )
        .unwrap_err()
        .0,
        "23503"
    );
}

/// Prove `effects.parents` holds the exact referenced parent keys so a concurrent DELETE of a
/// referenced parent fails commit (40001), while deleting an unreferenced parent succeeds.
#[test]
fn fk_validation_concurrent_parent_delete_fails_commit() {
    let ddl = "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id)";
    // Case 1: concurrent delete of referenced parent id=2 must abort s1's commit with 40001.
    {
        let st = store();
        let mut s1 = Session::new(st.clone(), "main");
        let mut s2 = Session::new(st.clone(), "main");
        run(
            &mut s1,
            "CREATE TABLE p (id int PRIMARY KEY, label text);
             INSERT INTO p VALUES (1, 'one'), (2, 'two'), (99, 'unused');
             CREATE TABLE c (id int PRIMARY KEY, pid int);
             INSERT INTO c VALUES (10, 1), (20, 2);",
        );
        run(&mut s1, "BEGIN");
        {
            let _g = ForceFullScanGuard::set(false);
            run(&mut s1, ddl);
        }
        run(&mut s2, "DELETE FROM p WHERE id = 2");
        let err = s1.execute_sql("COMMIT").unwrap_err();
        assert_eq!(
            err.sqlstate(),
            "40001",
            "expected serialization failure on concurrent delete of referenced parent, got {err}"
        );
    }

    // Case 2: concurrent delete of unreferenced parent id=99 allows both ADD CONSTRAINT and
    // VALIDATE CONSTRAINT to commit.
    for (setup_extra, stmt) in [
        ("", ddl),
        (
            "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id) NOT VALID;",
            "ALTER TABLE c VALIDATE CONSTRAINT fk_p",
        ),
    ] {
        let st = store();
        let mut s1 = Session::new(st.clone(), "main");
        let mut s2 = Session::new(st.clone(), "main");
        run(
            &mut s1,
            &format!(
                "CREATE TABLE p (id int PRIMARY KEY, label text);
                 INSERT INTO p VALUES (1, 'one'), (2, 'two'), (99, 'unused');
                 CREATE TABLE c (id int PRIMARY KEY, pid int);
                 INSERT INTO c VALUES (10, 1), (20, 2);
                 {setup_extra}"
            ),
        );
        run(&mut s1, "BEGIN");
        {
            let _g = ForceFullScanGuard::set(false);
            run(&mut s1, stmt);
        }
        run(&mut s2, "DELETE FROM p WHERE id = 99");
        run(&mut s1, "COMMIT");
    }
}

/// Fails without PR B: streaming FK validation skips large overflow columns on BOTH child and
/// parent tables (both integer PK and text PK).
#[test]
fn fk_validation_skips_overflow_pages_on_child_and_parent() {
    let measure = |full_scan: bool, setup: &str, alter: &str| -> u64 {
        let data = Arc::new(CountingIo::default());
        let wal = Arc::new(CountingIo::default());
        let st = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(st.clone(), "main");
        run(&mut s, setup);
        st.checkpoint().unwrap();
        drop(s);
        drop(st);

        let st2 = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s2 = Session::new(st2.clone(), "main");
        let before = data.reads.load(Ordering::SeqCst);
        let _g = ForceFullScanGuard::set(full_scan);
        run(&mut s2, alter);
        data.reads.load(Ordering::SeqCst) - before
    };

    let setup_int = "
        CREATE TABLE p (id int PRIMARY KEY, pbig text);
        INSERT INTO p SELECT g, repeat('p', 20000) FROM generate_series(1, 40) g;
        CREATE TABLE c (id int PRIMARY KEY, pid int, cbig text);
        INSERT INTO c SELECT g, (g % 40) + 1, repeat('c', 20000) FROM generate_series(1, 80) g;
        ALTER TABLE c ADD CONSTRAINT fk_nv FOREIGN KEY (pid) REFERENCES p (id) NOT VALID;";
    for alter in [
        "ALTER TABLE c ADD CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES p (id)",
        "ALTER TABLE c VALIDATE CONSTRAINT fk_nv",
    ] {
        let fast = measure(false, setup_int, alter);
        let full = measure(true, setup_int, alter);
        assert!(
            fast * 3 < full,
            "{alter}: expected overflow pages to be skipped (fast={fast}, full={full})"
        );
    }

    let setup_text = "
        CREATE TABLE p (code text PRIMARY KEY, pbig text);
        INSERT INTO p SELECT 'k' || g, repeat('p', 20000) FROM generate_series(1, 40) g;
        CREATE TABLE c (id int PRIMARY KEY, code text, cbig text);
        INSERT INTO c SELECT g, 'k' || ((g % 40) + 1), repeat('c', 20000) FROM generate_series(1, 80) g;";
    let fast = measure(
        false,
        setup_text,
        "ALTER TABLE c ADD CONSTRAINT fk_code FOREIGN KEY (code) REFERENCES p (code)",
    );
    let full = measure(
        true,
        setup_text,
        "ALTER TABLE c ADD CONSTRAINT fk_code FOREIGN KEY (code) REFERENCES p (code)",
    );
    assert!(
        fast * 3 < full,
        "text PK FK: expected overflow pages to be skipped (fast={fast}, full={full})"
    );
}

/// Compare streaming FK validation against forced `table_rows` under random parent/child DML,
/// transactions, savepoints, ADD CONSTRAINT, VALIDATE CONSTRAINT, and ADD COLUMN .. REFERENCES.
#[test]
fn fk_validation_matches_full_scan_under_random_workload() {
    for seed in 0..8u64 {
        let mut rng = Rng(seed + 901, 1);
        let setup = "
            CREATE TABLE p (id int PRIMARY KEY, code text UNIQUE);
            INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c');
            CREATE TABLE c (id int PRIMARY KEY, pid int, code text);
            INSERT INTO c VALUES (1, 1, 'a'), (2, 2, NULL), (3, NULL, 'b');";

        let fast_store = store();
        let old_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        let mut old = Session::new(old_store.clone(), "main");
        run(&mut fast, setup);
        run(&mut old, setup);

        let mut next_cid = 4i32;
        let mut next_fk = 0usize;
        let mut next_col = 0usize;
        let mut in_tx = false;
        let mut has_sp = false;

        for step in 0..50 {
            let sql = match rng.below(13) {
                0 => {
                    let id = next_cid;
                    next_cid += 1;
                    let pid = match rng.below(5) {
                        0 => "NULL".to_string(),
                        1 => "99".to_string(),
                        _ => (rng.below(4) + 1).to_string(),
                    };
                    let code = match rng.below(5) {
                        0 => "NULL",
                        1 => "'a'",
                        2 => "'b'",
                        3 => "'c'",
                        _ => "'missing'",
                    };
                    format!("INSERT INTO c (id, pid, code) VALUES ({id}, {pid}, {code})")
                }
                1 => {
                    let id = rng.below(next_cid.max(2) as u64) + 1;
                    let pid = if rng.below(2) == 0 { "1" } else { "NULL" };
                    format!("UPDATE c SET pid = {pid} WHERE id = {id}")
                }
                2 => {
                    let id = rng.below(next_cid.max(2) as u64) + 1;
                    format!("DELETE FROM c WHERE id = {id}")
                }
                3 => {
                    let id = rng.below(4) + 1;
                    format!("INSERT INTO p VALUES ({id}, 'k{id}') ON CONFLICT DO NOTHING")
                }
                4 => {
                    let id = rng.below(3) + 1;
                    format!("DELETE FROM p WHERE id = {id}")
                }
                5 | 6 => {
                    next_fk += 1;
                    let nv = if rng.below(2) == 0 { " NOT VALID" } else { "" };
                    if rng.below(2) == 0 {
                        format!(
                            "ALTER TABLE c ADD CONSTRAINT fk_{next_fk} FOREIGN KEY (pid) REFERENCES p (id){nv}"
                        )
                    } else {
                        format!(
                            "ALTER TABLE c ADD CONSTRAINT fk_{next_fk} FOREIGN KEY (code) REFERENCES p (code){nv}"
                        )
                    }
                }
                7 if next_fk > 0 => {
                    let k = rng.below(next_fk as u64) + 1;
                    format!("ALTER TABLE c VALIDATE CONSTRAINT fk_{k}")
                }
                8 => {
                    next_col += 1;
                    format!("ALTER TABLE c ADD COLUMN r{next_col} int REFERENCES p (id)")
                }
                9 if !in_tx => {
                    in_tx = true;
                    has_sp = false;
                    "BEGIN".into()
                }
                10 if in_tx && !has_sp => {
                    has_sp = true;
                    "SAVEPOINT sp".into()
                }
                11 if in_tx => {
                    if has_sp && rng.below(2) == 0 {
                        has_sp = false;
                        "ROLLBACK TO SAVEPOINT sp".into()
                    } else {
                        in_tx = false;
                        has_sp = false;
                        if rng.below(2) == 0 {
                            "COMMIT"
                        } else {
                            "ROLLBACK"
                        }
                        .into()
                    }
                }
                _ => "SELECT id, pid, code FROM c ORDER BY id".into(),
            };

            let fast_res = {
                let _g = ForceFullScanGuard::set(false);
                format_exact(fast.execute_sql(&sql))
            };
            let old_res = {
                let _g = ForceFullScanGuard::set(true);
                format_exact(old.execute_sql(&sql))
            };
            assert_eq!(fast_res, old_res, "seed={seed} step={step} sql={sql}");
            if in_tx && fast_res.is_err() {
                let _ = fast.execute_sql("ROLLBACK");
                let _ = old.execute_sql("ROLLBACK");
                in_tx = false;
                has_sp = false;
            }
        }

        if in_tx {
            let _ = fast.execute_sql("COMMIT");
            let _ = old.execute_sql("COMMIT");
        }

        let tid = table_id_of(&fast, "c");
        assert_eq!(
            dump_table_kv(&fast_store, tid),
            dump_table_kv(&old_store, tid),
            "seed={seed}: stored child bytes diverged"
        );
    }
}

/// Regression test for unrelated enum, domain, generated column, and ANALYZE+FK stats:
/// widening and streaming ALTER COLUMN TYPE must stay O(1) / 1-column instead of loading all rows.
#[test]
fn alter_type_skips_unrelated_row_rules_reads() {
    let measure_reads = |rows: usize, alter: &str| -> u64 {
        let data = Arc::new(CountingIo::default());
        let wal = Arc::new(CountingIo::default());
        let st = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            &format!(
                "CREATE TYPE status_t AS ENUM ('open', 'closed');
                 CREATE DOMAIN pos_int AS int CHECK (VALUE > 0);
                 CREATE TABLE parent_ref (id int PRIMARY KEY);
                 INSERT INTO parent_ref SELECT g FROM generate_series(1, 20) g;
                 CREATE TABLE t (
                     id int PRIMARY KEY,
                     pid int REFERENCES parent_ref (id),
                     a int NOT NULL,
                     kind varchar(50) NOT NULL,
                     st status_t NOT NULL,
                     qty pos_int NOT NULL,
                     g int GENERATED ALWAYS AS (id * 2) STORED,
                     CONSTRAINT chk_id CHECK (id > 0)
                 );
                 CREATE TABLE child_ref (id int PRIMARY KEY, tid int REFERENCES t (id));
                 CREATE INDEX idx_part ON t (id) WHERE st = 'open';
                 CREATE VIEW v_other AS SELECT id, st, qty, g FROM t;
                 ALTER TABLE t ENABLE ROW LEVEL SECURITY;
                 CREATE POLICY p_other ON t USING (id > 0);
                 INSERT INTO t (id, pid, a, kind, st, qty)
                 SELECT g, (g % 20) + 1, g % 100, 'k' || (g % 10),
                        CASE WHEN g % 2 = 0 THEN 'open'::status_t ELSE 'closed'::status_t END,
                        (g % 50) + 1
                 FROM generate_series(1, {rows}) g;
                 INSERT INTO child_ref VALUES (1, 1);
                 ANALYZE t;"
            ),
        );
        st.checkpoint().unwrap();
        drop(s);
        drop(st);

        let st2 = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s2 = Session::new(st2.clone(), "main");
        let before = data.reads.load(Ordering::SeqCst);
        run(&mut s2, alter);
        data.reads.load(Ordering::SeqCst) - before
    };

    for alter in [
        "ALTER TABLE t ALTER COLUMN a TYPE bigint",
        "ALTER TABLE t ALTER COLUMN kind TYPE text",
        "ALTER TABLE t ALTER COLUMN kind TYPE varchar(100)",
        "ALTER TABLE t ALTER COLUMN a SET NOT NULL",
        "ALTER TABLE t ADD COLUMN added int DEFAULT 7",
        "ALTER TABLE t ALTER COLUMN pid TYPE bigint",
    ] {
        let small = measure_reads(100, alter);
        let large = measure_reads(10_000, alter);
        assert!(
            large <= small + 10,
            "{alter}: page reads scaled with rows despite unrelated row rules (100 rows: {small}, 10000 rows: {large})"
        );
    }

    // Stream-validated narrowing (`int -> smallint`) with unrelated enum, domain, and generated
    // column must still skip unrelated 20KB overflow pages.
    let measure_overflow_reads = |full_scan: bool| -> u64 {
        let data = Arc::new(CountingIo::default());
        let wal = Arc::new(CountingIo::default());
        let st = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            "CREATE TYPE mood AS ENUM ('ok', 'bad');
             CREATE DOMAIN nonneg AS int CHECK (VALUE >= 0);
             CREATE TABLE t (
                 id int PRIMARY KEY,
                 a int,
                 m mood,
                 d nonneg,
                 g int GENERATED ALWAYS AS (id + 1) STORED,
                 big text
             );
             INSERT INTO t (id, a, m, d, big)
             SELECT g, g % 100, 'ok'::mood, g, repeat('x', 20000)
             FROM generate_series(1, 80) g;",
        );
        st.checkpoint().unwrap();
        drop(s);
        drop(st);

        let st2 = KvistStore::open_with_io(
            data.clone(),
            wal.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap();
        let mut s2 = Session::new(st2.clone(), "main");
        let before = data.reads.load(Ordering::SeqCst);
        let _g = ForceFullScanGuard::set(full_scan);
        run(&mut s2, "ALTER TABLE t ALTER COLUMN a TYPE smallint");
        data.reads.load(Ordering::SeqCst) - before
    };

    let fast = measure_overflow_reads(false);
    let full = measure_overflow_reads(true);
    assert!(
        fast * 3 < full,
        "narrowing with unrelated row rules should skip overflow pages (fast={fast}, full={full})"
    );
}

/// Edge-case parity tests for ALTER COLUMN TYPE when tables have enums, domains, generated
/// columns, CHECK constraints (including overloaded UDFs and pg_typeof), indexes, FKs, and views.
#[test]
fn alter_type_with_row_rules_edge_cases() {
    let scenarios: &[(&str, &str)] = &[
        // Widening and narrowing alongside unrelated enum, domain, and generated column (NULLs & UTF-8).
        (
            "CREATE TYPE st AS ENUM ('a', 'b');
             CREATE DOMAIN pos AS int CHECK (VALUE > 0);
             CREATE TABLE t (
                 id int PRIMARY KEY,
                 a int,
                 s varchar(10),
                 e st,
                 d pos,
                 g int GENERATED ALWAYS AS (id * 3) STORED
             );
             INSERT INTO t (id, a, s, e, d) VALUES
                 (1, -32768, 'åäö', 'a', 1),
                 (2, NULL, NULL, NULL, NULL),
                 (3, 32767, 'hi   ', 'b', 42);",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint, ALTER COLUMN s TYPE text;",
        ),
        (
            "CREATE TYPE st AS ENUM ('a', 'b');
             CREATE DOMAIN pos AS int CHECK (VALUE > 0);
             CREATE TABLE t (
                 id int PRIMARY KEY,
                 a int,
                 e st,
                 d pos,
                 g int GENERATED ALWAYS AS (id * 3) STORED
             );
             INSERT INTO t (id, a, e, d) VALUES (1, 10, 'a', 1), (2, 70000, 'b', 2);",
            "ALTER TABLE t ALTER COLUMN a TYPE smallint;",
        ),
        // Altering a column TO a domain must still validate all existing rows.
        (
            "CREATE DOMAIN pos AS int CHECK (VALUE > 0);
             CREATE TABLE t (id int PRIMARY KEY, a int);
             INSERT INTO t VALUES (1, 5), (2, -1);",
            "ALTER TABLE t ALTER COLUMN a TYPE pos;",
        ),
        // Altering an enum column itself to text must still run full path.
        (
            "CREATE TYPE st AS ENUM ('a', 'b');
             CREATE TABLE t (id int PRIMARY KEY, e st);
             INSERT INTO t VALUES (1, 'a'), (2, NULL);",
            "ALTER TABLE t ALTER COLUMN e TYPE text;",
        ),
        // Unrelated NOT VALID domain constraint on another column must not fail widening.
        (
            "CREATE DOMAIN d_nv AS int;
             CREATE TABLE t (id int PRIMARY KEY, a int, d d_nv);
             INSERT INTO t VALUES (1, 10, -5);
             ALTER DOMAIN d_nv ADD CONSTRAINT d_pos CHECK (VALUE > 0) NOT VALID;",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // Generated column calling a function on the altered column must be rejected.
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (abs(a)) STORED);
             INSERT INTO t (id, a) VALUES (1, -5);",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // Generated column calling an immutable UDF on another column stays exact.
        (
            "CREATE FUNCTION dbl(x int) RETURNS int IMMUTABLE AS $$ SELECT x * 2 $$ LANGUAGE sql;
             CREATE TABLE t (id int PRIMARY KEY, a int, g int GENERATED ALWAYS AS (dbl(id)) STORED);
             INSERT INTO t (id, a) VALUES (1, 10), (2, 20);",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // CHECK calling an overloaded function whose int vs bigint overloads differ MUST fail!
        (
            "CREATE FUNCTION ov(x int) RETURNS boolean IMMUTABLE AS $$ SELECT true $$ LANGUAGE sql;
             CREATE FUNCTION ov(x bigint) RETURNS boolean IMMUTABLE AS $$ SELECT false $$ LANGUAGE sql;
             CREATE TABLE t (id int PRIMARY KEY, a int CHECK (ov(a)));
             INSERT INTO t VALUES (1, 10);",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // Transaction + savepoint + uncommitted rows with unrelated enum, domain, generated col.
        (
            "CREATE TYPE st AS ENUM ('x', 'y');
             CREATE DOMAIN pos AS int CHECK (VALUE > 0);
             CREATE TABLE t (
                 id int PRIMARY KEY,
                 a int,
                 e st,
                 d pos,
                 g int GENERATED ALWAYS AS (id + 10) STORED
             );
             INSERT INTO t (id, a, e, d) VALUES (1, 5, 'x', 1);
             BEGIN;
             INSERT INTO t (id, a, e, d) VALUES (2, 100, 'y', 2);
             SAVEPOINT sp;
             INSERT INTO t (id, a, e, d) VALUES (3, 200, 'x', 3);
             ROLLBACK TO SAVEPOINT sp;",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint; COMMIT;",
        ),
        // Foreign keys on both sides: incompatible widening fails 42804; compatible succeeds.
        (
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1);
             CREATE TABLE t (id int PRIMARY KEY, pid int REFERENCES p (id));
             INSERT INTO t VALUES (1, 1);
             ANALYZE t;",
            "ALTER TABLE t ALTER COLUMN pid TYPE text;",
        ),
        // Narrowing a column with a catalog missing default that trims trailing spaces rechecks FK.
        (
            "CREATE TABLE p (k text PRIMARY KEY);
             INSERT INTO p VALUES ('abc   ');
             CREATE TABLE t (id int PRIMARY KEY);
             INSERT INTO t VALUES (1);
             ALTER TABLE t ADD COLUMN fk text DEFAULT 'abc   ' REFERENCES p (k);",
            "ALTER TABLE t ALTER COLUMN fk TYPE varchar(3);",
        ),
        // Partial index using altered column alongside unrelated enum still rebuilds cleanly.
        (
            "CREATE TYPE st AS ENUM ('a', 'b');
             CREATE TABLE t (id int PRIMARY KEY, a int, e st);
             INSERT INTO t VALUES (1, 10, 'a'), (2, -5, 'b');
             CREATE INDEX t_part ON t (id) WHERE a > 0;",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
        // Expression index using whole-row reference still rebuilds cleanly.
        (
            "CREATE TABLE t (id int PRIMARY KEY, a int);
             INSERT INTO t VALUES (1, 10), (2, 20);
             CREATE INDEX t_whole ON t ((t IS NOT NULL));",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;",
        ),
    ];

    for (i, (setup, alter)) in scenarios.iter().enumerate() {
        let fast_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        run(&mut fast, setup);
        let fast_res = {
            let _g = ForceFullScanGuard::set(false);
            format_exact(fast.execute_sql(alter))
        };

        let old_store = store();
        let mut old = Session::new(old_store.clone(), "main");
        run(&mut old, setup);
        let old_res = {
            let _g = ForceFullScanGuard::set(true);
            format_exact(old.execute_sql(alter))
        };

        assert_eq!(fast_res, old_res, "scenario {i} ({alter}) mismatch");
        if fast_res.is_ok() {
            let tid = table_id_of(&fast, "t");
            assert_eq!(
                dump_table_kv(&fast_store, tid),
                dump_table_kv(&old_store, tid),
                "scenario {i} ({alter}) kv bytes mismatch"
            );
            assert_eq!(
                format_exact(fast.execute_sql("SELECT * FROM t ORDER BY id")),
                format_exact(old.execute_sql("SELECT * FROM t ORDER BY id")),
                "scenario {i} ({alter}) query mismatch"
            );
        }
    }

    // Explicitly verify the overloaded-UDF CHECK and pg_typeof CHECK failed with 23514,
    // and the incompatible FK failed with 42804, and the trimmed missing FK failed with 23503.
    let run_err = |setup: &str, alter: &str| -> String {
        let st = store();
        let mut s = Session::new(st, "main");
        run(&mut s, setup);
        let _g = ForceFullScanGuard::set(false);
        s.execute_sql(alter).unwrap_err().sqlstate().to_string()
    };
    assert_eq!(
        run_err(
            "CREATE FUNCTION ov(x int) RETURNS boolean IMMUTABLE AS $$ SELECT true $$ LANGUAGE sql;
             CREATE FUNCTION ov(x bigint) RETURNS boolean IMMUTABLE AS $$ SELECT false $$ LANGUAGE sql;
             CREATE TABLE t (id int PRIMARY KEY, a int CHECK (ov(a)));
             INSERT INTO t VALUES (1, 10);",
            "ALTER TABLE t ALTER COLUMN a TYPE bigint;"
        ),
        "23514"
    );
    assert_eq!(
        run_err(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1);
             CREATE TABLE t (id int PRIMARY KEY, pid int REFERENCES p (id));
             INSERT INTO t VALUES (1, 1);
             ANALYZE t;",
            "ALTER TABLE t ALTER COLUMN pid TYPE text;"
        ),
        "42804"
    );
    assert_eq!(
        run_err(
            "CREATE TABLE p (k text PRIMARY KEY);
             INSERT INTO p VALUES ('abc   ');
             CREATE TABLE t (id int PRIMARY KEY);
             INSERT INTO t VALUES (1);
             ALTER TABLE t ADD COLUMN fk text DEFAULT 'abc   ' REFERENCES p (k);",
            "ALTER TABLE t ALTER COLUMN fk TYPE varchar(3);"
        ),
        "23503"
    );
}
