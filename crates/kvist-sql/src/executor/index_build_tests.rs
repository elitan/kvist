//! Tests for parallel, column-projected partial and expression B-tree index builds.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock};

use super::index_entries::FORCE_OLD_INDEX_BUILD;
use super::savepoint_tests::{Rng, run, store};
use super::*;

struct ForceOldIndexGuard(bool);

impl ForceOldIndexGuard {
    fn set(old: bool) -> Self {
        Self(FORCE_OLD_INDEX_BUILD.replace(old))
    }
}

impl Drop for ForceOldIndexGuard {
    fn drop(&mut self) {
        FORCE_OLD_INDEX_BUILD.set(self.0);
    }
}

#[derive(Default)]
struct CountingIo {
    disk: SimIo,
    reads: AtomicU64,
}

impl StorageIo for CountingIo {
    fn read_at(&self, o: u64, b: &mut [u8]) -> kvist_store::Result<usize> {
        let n = self.disk.read_at(o, b)?;
        self.reads
            .fetch_add(n.div_ceil(kvist_store::PAGE_SIZE) as u64, Ordering::SeqCst);
        Ok(n)
    }
    fn write_at(&self, o: u64, b: &[u8]) -> kvist_store::Result<()> {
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

fn format_err(res: SqlResult<Vec<QueryResult>>) -> Result<(), (String, String)> {
    res.map(|_| ()).map_err(|e| {
        let detail = e
            .fields()
            .and_then(|f| f.detail.as_deref())
            .unwrap_or("")
            .to_string();
        (e.sqlstate().to_string(), format!("{e} | {detail}"))
    })
}

fn dump_index_kv(
    st: &KvistStore,
    branch: &str,
    table_id: u32,
    index_id: u32,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let snap = st.read_branch(branch).unwrap();
    snap.scan_prefix(&index_prefix(table_id, index_id)).unwrap()
}

fn dump_all_table_index_kv(
    st: &KvistStore,
    branch: &str,
    table_id: u32,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let snap = st.read_branch(branch).unwrap();
    let mut pfx = vec![PREFIX_IDX];
    pfx.extend_from_slice(&table_id.to_be_bytes());
    snap.scan_prefix(&pfx).unwrap()
}

/// Differential byte-for-byte parity: across random tables (enums, NULLs, duplicates, numeric,
/// float8, dates, timestamptz, long overflow values, mixed types) and many partial/expression/
/// unique/NULLS-NOT-DISTINCT/INCLUDE index definitions, the parallel path produces the exact
/// same index KV bytes (and exact same errors) as `table_rows` + `build_index`.
#[test]
fn parallel_index_bytes_match_old_path_for_random_tables() {
    let index_ddls = [
        "CREATE INDEX idx_p1 ON t (a) WHERE active",
        "CREATE INDEX idx_p2 ON t (a, b) WHERE a > 0 AND b IS NOT NULL",
        "CREATE INDEX idx_p3 ON t (prio) WHERE prio > 'low'",
        "CREATE INDEX idx_p4 ON t (a) WHERE prio BETWEEN 'low' AND 'med'",
        "CREATE INDEX idx_p5 ON t (s) WHERE a % 5 = 0",
        "CREATE INDEX idx_p6 ON t (a) WHERE false",
        "CREATE INDEX idx_e1 ON t ((a + b))",
        "CREATE INDEX idx_e2 ON t (lower(s))",
        "CREATE INDEX idx_e3 ON t (upper(s), (a * 2))",
        "CREATE INDEX idx_e4 ON t (a, lower(s)) WHERE active",
        "CREATE INDEX idx_e5 ON t ((CASE WHEN prio > 'low' THEN a + 100 ELSE -a END)) WHERE s IS NOT NULL",
        "CREATE INDEX idx_e6 ON t ((a + 1)) INCLUDE (s) WHERE active IS NOT NULL",
        "CREATE INDEX idx_e7 ON t ((timezone('UTC', ts)::date))",
        "CREATE INDEX idx_e8 ON t ((n * 2)) WHERE f >= 0",
        "CREATE INDEX idx_e9 ON t ((1 + 1))",
        "CREATE INDEX idx_e10 ON t ((extract(epoch from ts)))",
        "CREATE UNIQUE INDEX idx_u1 ON t ((id * 2)) WHERE active",
        "CREATE UNIQUE INDEX idx_u2 ON t (lower(uniq_s)) WHERE uniq_s IS NOT NULL",
        "CREATE UNIQUE INDEX idx_u3 ON t (uniq_null) NULLS NOT DISTINCT WHERE active",
        "CREATE UNIQUE INDEX idx_u4 ON t (dup_null) WHERE active",
        "CREATE UNIQUE INDEX idx_u5 ON t (lower(s)) WHERE a > 50",
    ];

    for seed in [1u64, 7, 42, 99] {
        let mut rng = Rng(seed, seed ^ 0x9e37_79b9_7f4a_7c15);
        let fast_store = store();
        let old_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        let mut old = Session::new(old_store.clone(), "main");

        // Non-UTC timezone verifies both paths pin index expressions/predicates to UTC.
        let setup = "\
            SET TimeZone = 'America/New_York';
            CREATE TYPE prio_t AS ENUM ('low', 'med', 'high');
            CREATE TABLE t (
                id INT PRIMARY KEY,
                a INT,
                b BIGINT,
                s TEXT,
                active BOOLEAN,
                prio prio_t,
                ts TIMESTAMPTZ,
                n NUMERIC(10, 2),
                f DOUBLE PRECISION,
                uniq_s TEXT,
                uniq_null INT,
                dup_null INT,
                pad TEXT
            );";
        run(&mut fast, setup);
        run(&mut old, setup);

        let prios = ["'low'", "'med'", "'high'", "NULL"];
        let mut values = Vec::new();
        for id in 1..=250i64 {
            let a = if rng.below(6) == 0 {
                "NULL".to_string()
            } else {
                ((rng.below(200) as i64) - 50).to_string()
            };
            let b = if rng.below(5) == 0 {
                "NULL".to_string()
            } else {
                ((rng.below(100) as i64) - 20).to_string()
            };
            let s = match rng.below(6) {
                0 => "NULL".to_string(),
                1 => format!("'Alpha_{}'", rng.below(30)),
                2 => format!("'ÄÖÜ_Mix_{}'", rng.below(20)),
                3 => format!("'{}'", "XyZ".repeat(150)), // long key (< 1024B key limit)
                _ => format!("'Item_{}'", rng.below(40)),
            };
            let active = match rng.below(3) {
                0 => "true",
                1 => "false",
                _ => "NULL",
            };
            let prio = prios[rng.below(4) as usize];
            let ts = if rng.below(5) == 0 {
                "NULL".to_string()
            } else {
                format!(
                    "'2025-01-{:02} {:02}:30:00+00'::timestamptz",
                    (rng.below(28) + 1),
                    rng.below(24)
                )
            };
            let n = if rng.below(5) == 0 {
                "NULL".to_string()
            } else {
                format!("{}.{:02}", (rng.below(100) as i64) - 50, rng.below(100))
            };
            let f = if rng.below(5) == 0 {
                "NULL".to_string()
            } else {
                format!("{}.5", (rng.below(20) as i64) - 10)
            };
            let uniq_s = if rng.below(4) == 0 {
                "NULL".to_string()
            } else {
                format!("'U_{id}_x'")
            };
            let uniq_null = if rng.below(3) == 0 {
                "NULL".to_string()
            } else {
                id.to_string()
            };
            let dup_null = if rng.below(2) == 0 {
                "NULL".to_string()
            } else {
                id.to_string()
            };
            let pad = if id % 10 == 0 {
                format!("'{}'", "P".repeat(5000))
            } else {
                "'small'".to_string()
            };
            values.push(format!(
                "({id}, {a}, {b}, {s}, {active}, {prio}, {ts}, {n}, {f}, {uniq_s}, {uniq_null}, {dup_null}, {pad})"
            ));
        }
        let insert = format!("INSERT INTO t VALUES {};", values.join(","));
        run(&mut fast, &insert);
        run(&mut old, &insert);

        let tid_fast = fast.require_table(None, "t").unwrap().id;
        let tid_old = old.require_table(None, "t").unwrap().id;
        assert_eq!(tid_fast, tid_old);

        for ddl in index_ddls {
            let r_fast = {
                let _g = ForceOldIndexGuard::set(false);
                format_err(fast.execute_sql(ddl))
            };
            let r_old = {
                let _g = ForceOldIndexGuard::set(true);
                format_err(old.execute_sql(ddl))
            };
            assert_eq!(
                r_fast.is_ok(),
                r_old.is_ok(),
                "seed={seed} ddl={ddl} fast={r_fast:?} old={r_old:?}"
            );
            if !ddl.contains("UNIQUE") {
                assert!(
                    r_fast.is_ok(),
                    "non-unique ddl should succeed: seed={seed} ddl={ddl} err={r_fast:?}"
                );
            }
            if let (Err((c1, m1)), Err((c2, m2))) = (&r_fast, &r_old) {
                assert_eq!(c1, c2, "seed={seed} ddl={ddl} sqlstate mismatch");
                // Unique index violations may pick a different duplicate key when sorted vs scan
                // order, but always have the exact same SQLSTATE and message prefix.
                if c1 != "23505" {
                    assert_eq!(m1, m2, "seed={seed} ddl={ddl} message mismatch");
                }
            }
            assert_eq!(
                dump_all_table_index_kv(&fast_store, "main", tid_fast),
                dump_all_table_index_kv(&old_store, "main", tid_old),
                "seed={seed} ddl={ddl} index bytes diverged"
            );
        }
    }
}

/// Enum declared order (not alphabetical) in partial WHERE and expression indexes.
#[test]
fn parallel_index_respects_enum_declared_order() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    run(
        &mut s,
        "CREATE TYPE stage AS ENUM ('zebra', 'mango', 'apple');
         CREATE TABLE jobs (id INT PRIMARY KEY, st stage, v INT);
         INSERT INTO jobs VALUES
             (1, 'zebra', 10),
             (2, 'mango', 20),
             (3, 'apple', 30),
             (4, NULL, 40);",
    );
    // In declared order: zebra < mango < apple (alphabetical would be apple < mango < zebra).
    run(
        &mut s,
        "CREATE INDEX jobs_gt_zebra ON jobs (v) WHERE st > 'zebra';
         CREATE INDEX jobs_expr ON jobs ((CASE WHEN st >= 'mango' THEN v * 10 ELSE v END));",
    );

    let schema = s.require_table(None, "jobs").unwrap();
    let idx1 = schema
        .indexes
        .iter()
        .find(|i| i.name == "jobs_gt_zebra")
        .unwrap();
    let idx2 = schema
        .indexes
        .iter()
        .find(|i| i.name == "jobs_expr")
        .unwrap();
    assert!(index_entries::is_simple(&schema, idx1));
    assert!(index_entries::is_simple(&schema, idx2));

    // Only rows 2 ('mango') and 3 ('apple') satisfy `st > 'zebra'`.
    let entries1 = dump_index_kv(&st, "main", schema.id, idx1.id);
    assert_eq!(entries1.len(), 2);

    let res = s
        .execute_sql("SELECT id FROM jobs WHERE st > 'zebra' ORDER BY id")
        .unwrap();
    assert_eq!(
        res[0].rows,
        vec![vec![Value::Int64(2)], vec![Value::Int64(3)]]
    );
}

/// Volatile functions, user-defined functions, and subqueries must stay on the old path.
#[test]
fn volatile_user_functions_and_subqueries_keep_old_path() {
    let st = store();
    let mut s = Session::new(st, "main");
    run(
        &mut s,
        "CREATE FUNCTION double_it(x INT) RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT x * 2';
         CREATE TABLE t (id INT PRIMARY KEY, a INT, s TEXT);
         INSERT INTO t SELECT g, g, 'v' || g FROM generate_series(1, 20) g;
         CREATE INDEX idx_udf ON t (double_it(a));
         CREATE INDEX idx_udf_where ON t (a) WHERE double_it(a) > 10;
         CREATE INDEX idx_lower ON t (lower(s));",
    );
    let schema = s.require_table(None, "t").unwrap();
    let idx_udf = schema.indexes.iter().find(|i| i.name == "idx_udf").unwrap();
    let idx_udf_w = schema
        .indexes
        .iter()
        .find(|i| i.name == "idx_udf_where")
        .unwrap();
    let idx_lower = schema
        .indexes
        .iter()
        .find(|i| i.name == "idx_lower")
        .unwrap();
    assert!(!index_entries::is_simple(&schema, idx_udf));
    assert!(!index_entries::is_simple(&schema, idx_udf_w));
    assert!(index_entries::is_simple(&schema, idx_lower));

    // Volatile built-in in AST also rejected by `is_simple`.
    let mut vol_idx = idx_lower.clone();
    vol_idx.expressions = vec![Expr::Function {
        name: "random".into(),
        function_id: None,
        args: vec![],
        distinct: false,
        over: None,
        filter: None,
        order_by: vec![],
    }];
    assert!(!index_entries::is_simple(&schema, &vol_idx));

    // Subquery in WHERE also rejected by `is_simple`.
    let mut sq_idx = idx_lower.clone();
    sq_idx.expressions.clear();
    sq_idx.columns = vec![1];
    sq_idx.where_clause = Some(Expr::Exists {
        subquery: Box::new(Query {
            with: vec![],
            recursive: false,
            body: SetExpr::Values(vec![vec![Expr::Literal(Value::Int64(1))]]),
            order_by: vec![],
            limit: None,
            offset: None,
            locking: None,
            id: QueryId::default(),
        }),
        negated: false,
    });
    assert!(!index_entries::is_simple(&schema, &sq_idx));
}

/// Evaluation errors in one row report the exact same earliest-key error as the old path and
/// leave nothing behind; errors in rows excluded by `WHERE` are never triggered; `NULL AND err`
/// still triggers the error just like `eval_expr`.
#[test]
fn parallel_index_errors_where_exclusion_and_clean_rollback() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, ok BOOLEAN, x INT, s TEXT);
         INSERT INTO t VALUES
             (1, true, 2, '10'),
             (2, false, 0, 'bad'),
             (3, NULL, 0, 'worse'),
             (4, true, 5, '40');",
    );
    let tid = s.require_table(None, "t").unwrap().id;

    // Errors only in rows left out by WHERE -> must succeed cleanly.
    run(
        &mut s,
        "CREATE INDEX idx_safe ON t ((10 / x), (s::int)) WHERE ok;",
    );
    let schema = s.require_table(None, "t").unwrap();
    let idx = schema
        .indexes
        .iter()
        .find(|i| i.name == "idx_safe")
        .unwrap();
    assert_eq!(dump_index_kv(&st, "main", tid, idx.id).len(), 2);

    // Now drop `idx_safe` and add rows with two distinct errors at different keys:
    // key 50 -> 22012, key 500 -> 22P02.
    run(
        &mut s,
        "DROP INDEX idx_safe;
         INSERT INTO t SELECT g, true, 1, '1' FROM generate_series(10, 600) g;
         UPDATE t SET x = 0 WHERE id = 50;
         UPDATE t SET s = 'not_an_int' WHERE id = 500;",
    );
    let kv_before = dump_all_table_index_kv(&st, "main", tid);
    let idx_count_before = s.require_table(None, "t").unwrap().indexes.len();

    let fast_err = {
        let _g = ForceOldIndexGuard::set(false);
        format_err(s.execute_sql("CREATE INDEX idx_fail ON t ((10 / x), (s::int))"))
    };
    let old_err = {
        let _g = ForceOldIndexGuard::set(true);
        format_err(s.execute_sql("CREATE INDEX idx_fail ON t ((10 / x), (s::int))"))
    };
    assert_eq!(fast_err, old_err);
    assert_eq!(fast_err.unwrap_err().0, "22012");

    // Nothing left behind in store or catalog.
    assert_eq!(dump_all_table_index_kv(&st, "main", tid), kv_before);
    assert_eq!(
        s.require_table(None, "t").unwrap().indexes.len(),
        idx_count_before
    );

    // `NULL AND (10 / x > 0)` in WHERE must raise 22012 on row 3 (`ok IS NULL, x = 0`), matching
    // `eval_expr` three-valued logic.
    let fast_tri = {
        let _g = ForceOldIndexGuard::set(false);
        format_err(s.execute_sql("CREATE INDEX idx_tri ON t (id) WHERE ok AND (10 / x > 0)"))
    };
    let old_tri = {
        let _g = ForceOldIndexGuard::set(true);
        format_err(s.execute_sql("CREATE INDEX idx_tri ON t (id) WHERE ok AND (10 / x > 0)"))
    };
    assert_eq!(fast_tri, old_tri);
    assert_eq!(fast_tri.unwrap_err().0, "22012");

    // Unique violation before a later eval error: must report 23505 (same as old path).
    run(
        &mut s,
        "CREATE TABLE u (id INT PRIMARY KEY, k INT, d INT);
         INSERT INTO u VALUES (1, 7, 1), (2, 7, 1), (3, 9, 0);",
    );
    let fast_u = {
        let _g = ForceOldIndexGuard::set(false);
        format_err(s.execute_sql("CREATE UNIQUE INDEX u_idx ON u ((k + 10 / d - 10 / d))"))
    };
    let old_u = {
        let _g = ForceOldIndexGuard::set(true);
        format_err(s.execute_sql("CREATE UNIQUE INDEX u_idx ON u ((k + 10 / d - 10 / d))"))
    };
    assert_eq!(fast_u, old_u);
    assert_eq!(fast_u.unwrap_err().0, "23505");
}

/// Column projection & `LazyFilter` skip reading 20 KB overflow pages for unreferenced columns
/// and for rejected rows in partial indexes (page-read proof that fails without projection).
#[test]
fn parallel_index_skips_unneeded_overflow_pages() {
    let measure = |setup: &str, ddl: &str, old: bool| -> u64 {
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
        let _g = ForceOldIndexGuard::set(old);
        s2.execute_sql(ddl).unwrap();
        data.reads.load(Ordering::SeqCst) - before
    };

    // 1. Expression index on `(a + b)` ignores 20 KB `pad` overflow pages.
    let setup = "\
        CREATE TABLE wide (id INT PRIMARY KEY, a INT, b INT, active BOOLEAN, big TEXT, pad TEXT);
        INSERT INTO wide
        SELECT g, g, g * 2, (g % 20 = 0), repeat('B', 20000), repeat('P', 20000)
        FROM generate_series(1, 300) g;";
    let fast_expr = measure(setup, "CREATE INDEX w_ab ON wide ((a + b))", false);
    let old_expr = measure(setup, "CREATE INDEX w_ab ON wide ((a + b))", true);
    assert!(
        fast_expr * 5 < old_expr,
        "expression index should skip 20KB overflow columns: fast={fast_expr}, old={old_expr}"
    );

    // 2. Partial index `ON wide (left(lower(big), 32)) WHERE active` (5% selectivity) skips
    // `big`'s 20 KB overflow pages for the 95% rejected rows via `LazyFilter`.
    let fast_part = measure(
        setup,
        "CREATE INDEX w_big_part ON wide (left(lower(big), 32)) WHERE active",
        false,
    );
    let old_part = measure(
        setup,
        "CREATE INDEX w_big_part ON wide (left(lower(big), 32)) WHERE active",
        true,
    );
    assert!(
        fast_part * 3 < old_part,
        "partial index should skip overflow pages of rejected rows: fast={fast_part}, old={old_part}"
    );

    // 3. Long value exceeding max B-tree key length fails identically to old path, leaving
    // nothing behind.
    let st_long = store();
    let mut s_long = Session::new(st_long.clone(), "main");
    run(
        &mut s_long,
        "CREATE TABLE l (id INT PRIMARY KEY, big TEXT);
         INSERT INTO l VALUES (1, 'ok'), (2, repeat('Z', 5000));",
    );
    let l_tid = s_long.require_table(None, "l").unwrap().id;
    let fast_big = {
        let _g = ForceOldIndexGuard::set(false);
        format_err(s_long.execute_sql("CREATE INDEX l_big ON l (lower(big))"))
    };
    let old_big = {
        let _g = ForceOldIndexGuard::set(true);
        format_err(s_long.execute_sql("CREATE INDEX l_big ON l (lower(big))"))
    };
    assert_eq!(fast_big, old_big);
    assert!(fast_big.is_err());
    assert!(dump_all_table_index_kv(&st_long, "main", l_tid).is_empty());
}

/// `work_mem`, cancel, same-transaction writes, branches, and concurrent inserts.
#[test]
fn parallel_index_work_mem_cancel_tx_branches_and_concurrency() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, s TEXT);
         INSERT INTO t SELECT g, g, repeat('X', 200) || g FROM generate_series(1, 1000) g;",
    );
    let tid = s.require_table(None, "t").unwrap().id;

    // 1. Tight work_mem rejects full expression index with 53200, leaves nothing behind, leaks 0.
    run(&mut s, "SET work_mem = '64kB';");
    let err = s
        .execute_sql("CREATE INDEX t_full_s ON t (lower(s))")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "53200");
    assert!(dump_all_table_index_kv(&st, "main", tid).is_empty());
    // Selective partial index (10 rows out of 1000) still fits easily under 64kB!
    s.execute_sql("CREATE INDEX t_small_part ON t (lower(s)) WHERE a <= 10")
        .unwrap();
    run(&mut s, "RESET work_mem;");

    // 2. Cancel stops cleanly with 57014 and leaves nothing behind.
    let kv_before = dump_all_table_index_kv(&st, "main", tid);
    s.interrupt.start(0, 0, 0, 0);
    assert!(s.interrupt.cancel());
    let err = s
        .execute_sql("CREATE INDEX t_cancel ON t ((a + 1)) WHERE a > 0")
        .unwrap_err();
    s.interrupt.finish();
    assert_eq!(err.sqlstate(), "57014");
    assert_eq!(dump_all_table_index_kv(&st, "main", tid), kv_before);

    // 3. Same-transaction INSERT/UPDATE/DELETE + SAVEPOINT visible to partial/expression build.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO t VALUES (1001, 5000, 'AddedInTx');
         UPDATE t SET a = 6000 WHERE id = 1;
         DELETE FROM t WHERE id = 2;
         SAVEPOINT sp;
         CREATE INDEX t_tx_idx ON t (lower(s)) WHERE a >= 5000;",
    );
    let tx_schema = s.require_table(None, "t").unwrap();
    let tx_idx = tx_schema
        .indexes
        .iter()
        .find(|i| i.name == "t_tx_idx")
        .unwrap();
    assert!(index_entries::is_simple(&tx_schema, tx_idx));
    let res = s
        .execute_sql("SELECT id FROM t WHERE a >= 5000 ORDER BY id")
        .unwrap();
    assert_eq!(
        res[0].rows,
        vec![vec![Value::Int64(1)], vec![Value::Int64(1001)]]
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp; COMMIT;");
    assert!(
        !s.require_table(None, "t")
            .unwrap()
            .indexes
            .iter()
            .any(|i| i.name == "t_tx_idx")
    );

    // 4. Branches: index built on child branch sees inherited + branch rows, main unaffected.
    st.create_branch("dev", "main").unwrap();
    let mut dev = Session::new(st.clone(), "dev");
    run(
        &mut dev,
        "INSERT INTO t VALUES (2001, 9000, 'DevOnly');
         CREATE INDEX t_dev_idx ON t (lower(s)) WHERE a >= 9000;",
    );
    let dev_schema = dev.require_table(None, "t").unwrap();
    let dev_idx = dev_schema
        .indexes
        .iter()
        .find(|i| i.name == "t_dev_idx")
        .unwrap();
    assert_eq!(
        dump_index_kv(&st, "dev", dev_schema.id, dev_idx.id).len(),
        1
    );
    assert!(
        !s.require_table(None, "t")
            .unwrap()
            .indexes
            .iter()
            .any(|i| i.name == "t_dev_idx")
    );

    // 5. Concurrent inserts during CREATE INDEX CONCURRENTLY: every committed row is indexed.
    let st_conc = store();
    let mut setup_s = Session::new(st_conc.clone(), "main");
    run(
        &mut setup_s,
        "CREATE TABLE c (id INT PRIMARY KEY, v INT, s TEXT);
         INSERT INTO c SELECT g, g, 'R' || g FROM generate_series(1, 500) g;",
    );
    let st_w = st_conc.clone();
    let writer = std::thread::spawn(move || {
        let mut ws = Session::new(st_w, "main");
        for i in 501..=560 {
            for _ in 0..20 {
                match ws.execute_sql(&format!("INSERT INTO c VALUES ({i}, {i}, 'R{i}')")) {
                    Ok(_) => break,
                    Err(e) if e.sqlstate() == "40001" => continue,
                    Err(e) => panic!("unexpected writer err: {e}"),
                }
            }
        }
    });
    let mut ddl_s = Session::new(st_conc.clone(), "main");
    for _ in 0..20 {
        match ddl_s.execute_sql("CREATE INDEX CONCURRENTLY c_conc ON c (lower(s)) WHERE v > 0") {
            Ok(_) => break,
            Err(e) if e.sqlstate() == "40001" => continue,
            Err(e) => panic!("unexpected ddl err: {e}"),
        }
    }
    writer.join().unwrap();

    let c_schema = ddl_s.require_table(None, "c").unwrap();
    let c_idx = c_schema
        .indexes
        .iter()
        .find(|i| i.name == "c_conc")
        .unwrap();
    let total_rows = match &ddl_s.execute_sql("SELECT count(*) FROM c").unwrap()[0].rows[0][0] {
        Value::Int64(n) => *n as usize,
        other => panic!("expected Int64, got {other:?}"),
    };
    assert_eq!(total_rows, 560);
    assert_eq!(
        dump_index_kv(&st_conc, "main", c_schema.id, c_idx.id).len(),
        total_rows
    );
}

/// `REINDEX INDEX` and `REINDEX TABLE` (blocking and `CONCURRENTLY`) share
/// `index_entries::is_simple` and `add_index_entries_checked`, producing identical KV bytes to
/// the legacy path for partial, expression, unique, and enum indexes.
#[test]
fn reindex_uses_parallel_path_with_identical_bytes() {
    let setup = "\
        CREATE TYPE tier AS ENUM ('bronze', 'silver', 'gold');
        CREATE TABLE r (id INT PRIMARY KEY, a INT, s TEXT, t tier, active BOOLEAN);
        INSERT INTO r
        SELECT g,
               g % 40,
               CASE WHEN g % 7 = 0 THEN NULL ELSE 'Val_' || g END,
               CASE g % 3 WHEN 0 THEN 'bronze'::tier WHEN 1 THEN 'silver'::tier ELSE 'gold'::tier END,
               g % 4 = 0
        FROM generate_series(1, 200) g;
        CREATE INDEX r_part ON r (a) WHERE active AND t > 'bronze';
        CREATE INDEX r_expr ON r (lower(s), (a * 3));
        CREATE UNIQUE INDEX r_u_part_expr ON r ((id * 2), lower(s)) WHERE s IS NOT NULL;";

    let fast_store = store();
    let old_store = store();
    let mut fast = Session::new(fast_store.clone(), "main");
    let mut old = Session::new(old_store.clone(), "main");
    run(&mut fast, setup);
    run(&mut old, setup);

    // Mutate rows, then run REINDEX INDEX, REINDEX TABLE, and REINDEX INDEX CONCURRENTLY.
    let mutations = "\
        UPDATE r SET a = a + 10, s = 'New_' || id WHERE id % 5 = 0;
        DELETE FROM r WHERE id % 11 = 0;
        INSERT INTO r VALUES (201, 5, 'Extra', 'gold', true), (202, 6, NULL, 'bronze', false);";
    run(&mut fast, mutations);
    run(&mut old, mutations);

    let tid = fast.require_table(None, "r").unwrap().id;
    let schema = fast.require_table(None, "r").unwrap();
    for idx in &schema.indexes {
        assert!(index_entries::is_simple(&schema, idx), "idx={}", idx.name);
    }

    for stmt in [
        "REINDEX INDEX r_part",
        "REINDEX INDEX CONCURRENTLY r_expr",
        "REINDEX TABLE r",
    ] {
        {
            let _g = ForceOldIndexGuard::set(false);
            fast.execute_sql(stmt).unwrap();
        }
        {
            let _g = ForceOldIndexGuard::set(true);
            old.execute_sql(stmt).unwrap();
        }
        assert_eq!(
            dump_all_table_index_kv(&fast_store, "main", tid),
            dump_all_table_index_kv(&old_store, "main", tid),
            "REINDEX bytes diverged after `{stmt}`"
        );
    }
}

/// Every single Unicode scalar value alone AND context-sensitive multi-char strings (Greek final
/// sigma `'ΟΔΥΣΣΕΥΣ'`, Turkish `'İ'`, German `'ß'`, `'ŉ'`, combining marks): parallel index build
/// == legacy build == live INSERT path == query `lower()` / `upper()`, with UNIQUE enforcement and
/// clean UPDATE/DELETE leaving zero stale index entries.
#[test]
fn unicode_lower_upper_every_char_and_multichar_index_matches_query() {
    // 1. Exhaustive single-char check across all Unicode scalar values.
    let mut buf = String::new();
    let mut ch_str = [0u8; 4];
    for ch in '\0'..=char::MAX {
        let s = ch.encode_utf8(&mut ch_str);
        crate::eval::sql_lower_into(s, &mut buf);
        assert_eq!(
            buf,
            s.to_lowercase(),
            "lower mismatch for U+{:04X}",
            ch as u32
        );
        crate::eval::sql_upper_into(s, &mut buf);
        assert_eq!(
            buf,
            s.to_uppercase(),
            "upper mismatch for U+{:04X}",
            ch as u32
        );
    }

    // 2. End-to-end Greek final sigma: query, UNIQUE duplicate rejection, UPDATE/DELETE cleanup.
    let fast_store = store();
    let old_store = store();
    let ins_store = store();
    let mut fast = Session::new(fast_store.clone(), "main");
    let mut old = Session::new(old_store.clone(), "main");
    let mut ins = Session::new(ins_store.clone(), "main");

    let ddl_tbl = "CREATE TABLE g (id INT PRIMARY KEY, s TEXT);";
    run(&mut fast, ddl_tbl);
    run(&mut old, ddl_tbl);
    run(&mut ins, ddl_tbl);
    run(
        &mut ins,
        "CREATE UNIQUE INDEX g_low ON g (lower(s));
         CREATE INDEX g_up ON g (upper(s));",
    );

    let mut samples: Vec<String> = vec![
        "ΟΔΥΣΣΕΥΣ".into(),
        "Σ".into(),
        "ΣΣ".into(),
        "AΣ".into(),
        "ΣA".into(),
        "İSTANBUL".into(),
        "straße".into(),
        "ŉ".into(),
        "A\u{0301}Σ\u{0307}".into(),
        "plainASCII".into(),
    ];
    let alphabet = [
        "Σ", "ς", "σ", "İ", "I", "i", "ı", "ß", "ŉ", "\u{0301}", "\u{0307}", "\u{0345}", "A", "z",
        " ", "Ο", "Δ", "Υ",
    ];
    let mut rng = Rng(1337, 0x9e37_79b9_7f4a_7c15);
    for i in 0..80 {
        let len = (rng.below(8) + 2) as usize;
        let mut s = format!("k{i}_");
        for _ in 0..len {
            s.push_str(alphabet[rng.below(alphabet.len() as u64) as usize]);
        }
        samples.push(s);
    }

    let esc = |s: &str| s.replace('\'', "''");
    for (idx, s) in samples.iter().enumerate() {
        let id = idx + 1;
        let sql = format!("INSERT INTO g VALUES ({id}, '{}')", esc(s));
        run(&mut fast, &sql);
        run(&mut old, &sql);
        run(&mut ins, &sql);
    }

    {
        let _g = ForceOldIndexGuard::set(false);
        run(
            &mut fast,
            "CREATE UNIQUE INDEX g_low ON g (lower(s));
             CREATE INDEX g_up ON g (upper(s));",
        );
    }
    {
        let _g = ForceOldIndexGuard::set(true);
        run(
            &mut old,
            "CREATE UNIQUE INDEX g_low ON g (lower(s));
             CREATE INDEX g_up ON g (upper(s));",
        );
    }

    let tid = fast.require_table(None, "g").unwrap().id;
    let kv_fast = dump_all_table_index_kv(&fast_store, "main", tid);
    let kv_old = dump_all_table_index_kv(&old_store, "main", tid);
    let kv_ins = dump_all_table_index_kv(&ins_store, "main", tid);
    assert_eq!(kv_fast, kv_old, "parallel vs old index bytes diverged");
    assert_eq!(
        kv_fast, kv_ins,
        "parallel vs insert-path index bytes diverged"
    );

    // Index lookup for Greek final sigma must find row 1.
    let found = fast
        .execute_sql("SELECT id FROM g WHERE lower(s) = lower('ΟΔΥΣΣΕΥΣ')")
        .unwrap();
    assert_eq!(found[0].rows, vec![vec![Value::Int64(1)]]);

    // UNIQUE index must reject both `'ΟΔΥΣΣΕΥΣ'` and `'οδυσσευς'`.
    assert_eq!(
        fast.execute_sql("INSERT INTO g VALUES (999, 'οδυσσευς')")
            .unwrap_err()
            .sqlstate(),
        "23505"
    );

    // Every sample is found by lower(s) and upper(s), and deleting all rows leaves zero entries.
    for (idx, s) in samples.iter().enumerate() {
        let id = (idx + 1) as i64;
        let q1 = format!(
            "SELECT id FROM g WHERE lower(s) = lower('{}') ORDER BY id",
            esc(s)
        );
        let r1 = fast.execute_sql(&q1).unwrap();
        assert!(
            r1[0].rows.iter().any(|r| r == &[Value::Int64(id)]),
            "lower(s) lookup missed id={id} s={s:?}"
        );
        let q2 = format!(
            "SELECT id FROM g WHERE upper(s) = upper('{}') ORDER BY id",
            esc(s)
        );
        let r2 = fast.execute_sql(&q2).unwrap();
        assert!(
            r2[0].rows.iter().any(|r| r == &[Value::Int64(id)]),
            "upper(s) lookup missed id={id} s={s:?}"
        );
    }

    run(&mut fast, "UPDATE g SET s = 'updated_1' WHERE id = 1;");
    assert!(
        fast.execute_sql("SELECT id FROM g WHERE lower(s) = 'οδυσσευς'")
            .unwrap()[0]
            .rows
            .is_empty()
    );
    run(&mut fast, "DELETE FROM g;");
    assert!(
        dump_all_table_index_kv(&fast_store, "main", tid).is_empty(),
        "stale index entries left behind after DELETE"
    );
}

/// `compile_expr` preserves operand errors on `= ANY(ARRAY[]::int[])`, `<> ALL(ARRAY[]::int[])`,
/// `= ANY(NULL::int[])`, and evaluates `BETWEEN` operand before bounds (matching `eval_expr`).
#[test]
fn compiled_any_all_and_between_preserve_error_semantics() {
    let st = store();
    let mut s = Session::new(st, "main");
    run(
        &mut s,
        "CREATE TABLE e (id INT PRIMARY KEY, x INT);
         INSERT INTO e VALUES (1, 0);",
    );

    for (name, pred) in [
        ("any_empty", "(10 / x) = ANY(ARRAY[]::int[])"),
        ("all_empty", "(10 / x) <> ALL(ARRAY[]::int[])"),
        ("any_null", "(10 / x) = ANY(NULL::int[])"),
        ("between_ord", "(10 / x) BETWEEN ('bad'::int) AND 100"),
    ] {
        let ddl = format!("CREATE INDEX idx_{name} ON e (id) WHERE {pred}");
        let r_fast = {
            let _g = ForceOldIndexGuard::set(false);
            format_err(s.execute_sql(&ddl))
        };
        let r_old = {
            let _g = ForceOldIndexGuard::set(true);
            format_err(s.execute_sql(&ddl))
        };
        assert_eq!(r_fast, r_old, "pred={pred}");
        assert_eq!(r_fast.unwrap_err().0, "22012", "pred={pred}");

        // Also check SELECT WHERE directly.
        let err = s
            .execute_sql(&format!("SELECT id FROM e WHERE {pred}"))
            .unwrap_err();
        assert_eq!(err.sqlstate(), "22012", "SELECT pred={pred}");
    }
}

/// Wide rows decoded into parallel workers' `row`/`scratch` buffers are tracked by `work_mem`
/// and released cleanly on both error and success.
#[test]
fn parallel_index_worker_wide_row_charged_to_work_mem() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    run(
        &mut s,
        "CREATE TABLE w (id INT PRIMARY KEY, active BOOLEAN, big TEXT);
         INSERT INTO w
         SELECT g, (g = 1), repeat('W', 100000)
         FROM generate_series(1, 20) g;",
    );
    // Even though only 1 row matches `WHERE active` (so `Block` holds <1 KB), decoding a 100 KB
    // `big` column into a worker's `row` + `scratch` exceeds `work_mem = '64kB'`.
    run(&mut s, "SET work_mem = '64kB';");
    let err = s
        .execute_sql("CREATE INDEX w_big ON w (left(lower(big), 16)) WHERE active")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "53200");
    // A tiny query under 64kB still succeeds afterward (zero leaked bytes).
    assert_eq!(
        s.execute_sql("SELECT count(*) FROM w").unwrap()[0].rows[0][0],
        Value::Int64(20)
    );
    run(&mut s, "RESET work_mem;");
    s.execute_sql("CREATE INDEX w_big ON w (left(lower(big), 16)) WHERE active")
        .unwrap();
}
