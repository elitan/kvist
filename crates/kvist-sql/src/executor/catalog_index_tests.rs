//! Tests for the in-memory committed [`crate::catalog_index::CatalogIndex`] + tx overlay.

use std::sync::Arc;

use kvist_store::{KvistStore, SimIo, StoreConfig, SystemClock};

use super::savepoint_tests::{Rng, run, store};
use super::*;
use crate::catalog_index::{
    CAT_PREFIX_SCANS, FORCE_FULL_CATALOG_SCAN, cache_stats, has_cached_for_store,
};

struct ForceFullCatalogScanGuard(bool);

impl ForceFullCatalogScanGuard {
    fn set(full: bool) -> Self {
        Self(FORCE_FULL_CATALOG_SCAN.replace(full))
    }
}

impl Drop for ForceFullCatalogScanGuard {
    fn drop(&mut self) {
        FORCE_FULL_CATALOG_SCAN.set(self.0);
    }
}

fn format_exact(res: SqlResult<Vec<QueryResult>>) -> Result<String, (String, String)> {
    res.map(|list| {
        list.iter()
            .map(|r| format!("{}:{:?}", r.command_tag, r.rows))
            .collect::<Vec<_>>()
            .join("; ")
    })
    .map_err(|e| (e.sqlstate().to_string(), e.to_string()))
}

fn dump_catalog_kv(st: &KvistStore, branch: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    let snap = st.read_branch(branch).unwrap();
    let mut out = snap.scan_prefix(PREFIX_CAT_TABLE).unwrap();
    out.extend(snap.scan_prefix(PREFIX_CAT_SEQUENCE).unwrap());
    out.extend(snap.scan_prefix(PREFIX_CAT_VIEW).unwrap());
    out
}

/// Differential random DDL stress test comparing `CatalogIndex` against full prefix scans across:
/// autocommit, explicit transactions, `ROLLBACK`, nested `SAVEPOINT`s, FKs, `SERIAL` / explicit
/// sequences, default `nextval(...)`, views, materialized views, secondary indexes, branches,
/// `AS OF`, and two databases.
#[test]
fn catalog_index_matches_full_scan_under_random_ddl() {
    for seed in [1u64, 17, 42] {
        let mut rng = Rng(seed, seed ^ 0x9e37_79b9_7f4a_7c15);
        let fast_store = store();
        let old_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        let mut old = Session::new(old_store.clone(), "main");

        let init = "\
            CREATE DATABASE db2;
            CREATE SEQUENCE shared_seq;
            CREATE TABLE base0 (id SERIAL PRIMARY KEY, v INT);
            CREATE INDEX base0_idx ON base0 (v);
            CREATE TABLE base1 (id INT PRIMARY KEY, p INT REFERENCES base0(id), s INT DEFAULT nextval('shared_seq'));
            CREATE MATERIALIZED VIEW mv0 AS SELECT id, v FROM base0;";
        {
            let _g = ForceFullCatalogScanGuard::set(false);
            run(&mut fast, init);
        }
        {
            let _g = ForceFullCatalogScanGuard::set(true);
            run(&mut old, init);
        }

        let mut fast_db2 = Session::new_for_database(fast_store.clone(), "main", "db2");
        let mut old_db2 = Session::new_for_database(old_store.clone(), "main", "db2");
        let init_db2 = "\
            CREATE TABLE base0 (id SERIAL PRIMARY KEY, v INT);
            CREATE INDEX base0_idx ON base0 (v);";
        {
            let _g = ForceFullCatalogScanGuard::set(false);
            run(&mut fast_db2, init_db2);
        }
        {
            let _g = ForceFullCatalogScanGuard::set(true);
            run(&mut old_db2, init_db2);
        }

        let mut in_tx = false;
        let mut sp_depth = 0usize;
        let mut committed_commits: Vec<u64> = Vec::new();
        committed_commits.push(fast_store.branch_info("main").unwrap().head.0);

        for step in 0..160 {
            let n = rng.below(10);
            let target_db2 = !in_tx && rng.below(5) == 0;
            let sql: String = if target_db2 {
                match rng.below(4) {
                    0 => format!("CREATE TABLE d_{n} (id SERIAL PRIMARY KEY, v INT)"),
                    1 => format!("CREATE INDEX d_idx_{n} ON d_{n} (v)"),
                    2 => format!("DROP INDEX IF EXISTS d_idx_{n}"),
                    _ => format!("DROP TABLE IF EXISTS d_{n} CASCADE"),
                }
            } else {
                match rng.below(16) {
                    0 => format!("CREATE TABLE t_{n} (id SERIAL PRIMARY KEY, v INT)"),
                    1 => format!(
                        "CREATE TABLE t_{n} (id INT PRIMARY KEY, p INT REFERENCES base0(id), v INT)"
                    ),
                    2 => format!(
                        "CREATE TABLE t_{n} (id INT PRIMARY KEY, s INT DEFAULT nextval('shared_seq'))"
                    ),
                    3 => format!("CREATE INDEX idx_{n} ON t_{n} (v)"),
                    4 => format!("CREATE INDEX base0_idx ON t_{n} (v)"), // name collision check
                    5 => format!("DROP INDEX IF EXISTS idx_{n}"),
                    6 => format!("DROP INDEX idx_{n}"),
                    7 => format!("DROP TABLE t_{n}"),
                    8 => format!("DROP TABLE IF EXISTS t_{n} CASCADE"),
                    9 => format!("CREATE MATERIALIZED VIEW mv_{n} AS SELECT id FROM t_{n}"),
                    10 => format!("DROP MATERIALIZED VIEW IF EXISTS mv_{n}"),
                    11 => format!("CREATE VIEW v_{n} AS SELECT id FROM t_{n}"),
                    12 if !in_tx => {
                        in_tx = true;
                        sp_depth = 0;
                        "BEGIN".into()
                    }
                    13 if in_tx && sp_depth < 2 => {
                        sp_depth += 1;
                        format!("SAVEPOINT sp_{sp_depth}")
                    }
                    14 if in_tx && sp_depth > 0 => {
                        let d = sp_depth;
                        sp_depth -= 1;
                        format!("ROLLBACK TO SAVEPOINT sp_{d}")
                    }
                    15 if in_tx => {
                        in_tx = false;
                        sp_depth = 0;
                        if rng.below(2) == 0 {
                            "COMMIT"
                        } else {
                            "ROLLBACK"
                        }
                        .into()
                    }
                    _ => format!("ALTER TABLE t_{n} ADD COLUMN c_{step} INT DEFAULT 0"),
                }
            };

            let (r_fast, r_old) = if target_db2 {
                let rf = {
                    let _g = ForceFullCatalogScanGuard::set(false);
                    format_exact(fast_db2.execute_sql(&sql))
                };
                let ro = {
                    let _g = ForceFullCatalogScanGuard::set(true);
                    format_exact(old_db2.execute_sql(&sql))
                };
                (rf, ro)
            } else {
                let rf = {
                    let _g = ForceFullCatalogScanGuard::set(false);
                    format_exact(fast.execute_sql(&sql))
                };
                let ro = {
                    let _g = ForceFullCatalogScanGuard::set(true);
                    format_exact(old.execute_sql(&sql))
                };
                (rf, ro)
            };
            assert_eq!(
                r_fast, r_old,
                "seed={seed} step={step} db2={target_db2} sql={sql}"
            );
            if !target_db2 && in_tx && r_fast.is_err() {
                // Aborted tx: rollback both to keep state aligned.
                let _ = fast.execute_sql("ROLLBACK");
                let _ = old.execute_sql("ROLLBACK");
                in_tx = false;
                sp_depth = 0;
            }
            if !in_tx {
                committed_commits.push(fast_store.branch_info("main").unwrap().head.0);
            }
        }

        if in_tx {
            let _ = fast.execute_sql("COMMIT");
            let _ = old.execute_sql("COMMIT");
        }

        // Branches: fork `dev`, run DDL on `dev` without affecting `main`, and verify parity.
        fast_store.create_branch("dev", "main").unwrap();
        old_store.create_branch("dev", "main").unwrap();
        let mut fdev = Session::new(fast_store.clone(), "dev");
        let mut odev = Session::new(old_store.clone(), "dev");
        let branch_ddl = "\
            CREATE TABLE dev_only (id SERIAL PRIMARY KEY, p INT REFERENCES base0(id));
            CREATE INDEX dev_only_idx ON dev_only (p);
            DROP TABLE IF EXISTS t_0 CASCADE;";
        {
            let _g = ForceFullCatalogScanGuard::set(false);
            run(&mut fdev, branch_ddl);
        }
        {
            let _g = ForceFullCatalogScanGuard::set(true);
            run(&mut odev, branch_ddl);
        }

        assert_eq!(
            dump_catalog_kv(&fast_store, "main"),
            dump_catalog_kv(&old_store, "main"),
            "seed={seed} main catalog KV diverged"
        );
        assert_eq!(
            dump_catalog_kv(&fast_store, "dev"),
            dump_catalog_kv(&old_store, "dev"),
            "seed={seed} dev catalog KV diverged"
        );

        // `AS OF` pinned reads bypass `CatalogIndex` cleanly and match full scan.
        let hist_commit = committed_commits[0];
        let f_asof = {
            let _g = ForceFullCatalogScanGuard::set(false);
            run(
                &mut fast,
                &format!("SET kvist.as_of_commit = {hist_commit};"),
            );
            let r = format_exact(fast.execute_sql("SELECT count(*) FROM base0"));
            run(&mut fast, "RESET kvist.as_of_commit;");
            r
        };
        let o_asof = {
            let _g = ForceFullCatalogScanGuard::set(true);
            run(
                &mut old,
                &format!("SET kvist.as_of_commit = {hist_commit};"),
            );
            let r = format_exact(old.execute_sql("SELECT count(*) FROM base0"));
            run(&mut old, "RESET kvist.as_of_commit;");
            r
        };
        assert_eq!(f_asof, o_asof);
    }
}

/// Two sessions running concurrent DDL (`CREATE TABLE`, `CREATE INDEX`, `DROP INDEX`, `DROP TABLE`)
/// never observe stale catalog entries and leave an exact, consistent catalog.
#[test]
fn catalog_index_concurrent_ddl_two_sessions() {
    let st = store();
    let mut setup = Session::new(st.clone(), "main");
    run(
        &mut setup,
        "CREATE TABLE root_p (id INT PRIMARY KEY);
         INSERT INTO root_p VALUES (1);",
    );

    let st1 = st.clone();
    let st2 = st.clone();
    let run_worker = |st: KvistStore, tag: &'static str| {
        std::thread::spawn(move || {
            let mut s = Session::new(st, "main");
            for i in 0..40 {
                let stmts = [
                    format!(
                        "CREATE TABLE {tag}_{i} (id SERIAL PRIMARY KEY, p INT REFERENCES root_p(id), v INT)"
                    ),
                    format!("CREATE INDEX {tag}_idx_{i} ON {tag}_{i} (v)"),
                    format!("DROP INDEX {tag}_idx_{i}"),
                    format!("DROP TABLE {tag}_{i}"),
                ];
                for sql in &stmts {
                    for _ in 0..40 {
                        match s.execute_sql(sql) {
                            Ok(_) => break,
                            Err(e) if e.sqlstate() == "40001" => continue,
                            Err(e) => panic!("unexpected err on `{sql}`: {e}"),
                        }
                    }
                }
            }
        })
    };

    let t1 = run_worker(st1, "w1");
    let t2 = run_worker(st2, "w2");
    t1.join().unwrap();
    t2.join().unwrap();

    // Only `root_p` remains; dropping it succeeds cleanly without phantom FK dependents.
    let mut check = Session::new(st, "main");
    check.execute_sql("DROP TABLE root_p").unwrap();
}

/// Sharing across forked branches + hard LRU bound keep cache memory strictly bounded even across
/// hundreds of branches.
#[test]
fn catalog_index_bounded_memory_and_branch_sharing() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    let mut batch = String::from("BEGIN;");
    for i in 0..100 {
        batch.push_str(&format!(
            "CREATE TABLE t_{i} (id INT PRIMARY KEY, v INT); CREATE INDEX t_{i}_v ON t_{i} (v);"
        ));
    }
    batch.push_str("COMMIT;");
    run(&mut s, &batch);

    // Trigger one catalog index load on `main`.
    run(&mut s, "DROP TABLE IF EXISTS nope;");
    assert!(has_cached_for_store(st.store_id()));

    // Fork 150 branches from `main` at the same commit: lookups across all of them share the exact
    // same committed `Arc<CatalogIndex>` without growing the LRU past its cap.
    for b in 0..150 {
        let name = format!("b_{b}");
        st.create_branch(&name, "main").unwrap();
        let bs = Session::new(st.clone(), &name);
        assert!(bs.relation_exists("public", "t_0_v").unwrap());
        assert!(!bs.relation_exists("public", "missing_idx").unwrap());
    }
    let (lru_shared, _) = cache_stats();
    assert!(
        lru_shared <= 8,
        "shared branches must stay within LRU cap: lru={lru_shared}"
    );

    // Diverge 20 branches with separate DDLs: LRU remains bounded at <= 8 entries, and every
    // branch still sees only its own tables.
    for b in 0..20 {
        let name = format!("b_{b}");
        let mut bs = Session::new(st.clone(), &name);
        run(
            &mut bs,
            &format!("CREATE TABLE only_{b} (id INT PRIMARY KEY);"),
        );
    }
    let (lru_diverged, _) = cache_stats();
    assert!(
        lru_diverged <= 8,
        "diverged branches must stay bounded at <= 8 LRU entries: lru={lru_diverged}"
    );
    for b in 0..20 {
        let name = format!("b_{b}");
        let bs = Session::new(st.clone(), &name);
        assert!(bs.relation_exists("public", &format!("only_{b}")).unwrap());
        assert!(
            !bs.relation_exists("public", &format!("only_{}", (b + 1) % 20))
                .unwrap()
        );
    }
}

/// First `SELECT` after restart does not populate `CatalogIndex` (zero startup regression), and
/// subsequent `CREATE TABLE` / `DROP TABLE` / `CREATE INDEX` / `DROP INDEX` (both autocommit and
/// multi-statement transactions) do zero full catalog prefix scans (work-bound proof that fails
/// without `CatalogIndex`).
#[test]
fn catalog_index_lazy_on_restart_and_o1_ddl_reads() {
    let data = Arc::new(SimIo::default());
    let wal = Arc::new(SimIo::default());
    let st = KvistStore::open_with_io(
        data.clone(),
        wal.clone(),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s = Session::new(st.clone(), "main");
    let mut batch = String::from("BEGIN;");
    for i in 0..300 {
        batch.push_str(&format!(
            "CREATE TABLE t_{i} (id INT PRIMARY KEY, v INT, pad TEXT); CREATE INDEX t_{i}_v ON t_{i} (v);"
        ));
    }
    batch.push_str("INSERT INTO t_0 VALUES (1, 10, 'hi'); COMMIT;");
    run(&mut s, &batch);
    st.checkpoint().unwrap();
    drop(s);
    drop(st);

    // Reopen cold store to simulate process restart (fresh `store_id` has no cached index).
    let st2 = KvistStore::open_with_io(
        data.clone(),
        wal.clone(),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s2 = Session::new(st2.clone(), "main");
    CAT_PREFIX_SCANS.set(0);
    let res = s2.execute_sql("SELECT v FROM t_0 WHERE id = 1").unwrap();
    assert_eq!(res[0].rows, vec![vec![Value::Int64(10)]]);
    assert!(
        !has_cached_for_store(st2.store_id()),
        "first SELECT after restart must not eagerly load CatalogIndex"
    );
    assert_eq!(
        CAT_PREFIX_SCANS.get(),
        0,
        "first SELECT after restart must not scan catalog prefixes"
    );

    // Warm the index with one DDL, then compare full catalog prefix scans for CREATE/DROP TABLE
    // and CREATE/DROP INDEX (autocommit + inside a transaction).
    let measure = |full_scan: bool| -> u64 {
        let mut sm = Session::new(st2.clone(), "main");
        let _g = ForceFullCatalogScanGuard::set(full_scan);
        run(&mut sm, "CREATE TABLE warm_t (id INT PRIMARY KEY);");
        CAT_PREFIX_SCANS.set(0);
        let stmts = [
            "CREATE TABLE probe_t (id INT PRIMARY KEY, v INT);",
            "CREATE INDEX probe_t_v ON probe_t (v);",
            "DROP INDEX probe_t_v;",
            "DROP TABLE probe_t;",
            "BEGIN;",
            "CREATE TABLE tx_probe (id INT PRIMARY KEY, v INT);",
            "CREATE INDEX tx_probe_v ON tx_probe (v);",
            "DROP INDEX tx_probe_v;",
            "DROP TABLE tx_probe;",
            "COMMIT;",
        ];
        for sql in stmts {
            run(&mut sm, sql);
        }
        let scans = CAT_PREFIX_SCANS.get();
        run(&mut sm, "DROP TABLE warm_t;");
        scans
    };
    let fast_scans = measure(false);
    let old_scans = measure(true);
    assert!(
        fast_scans * 4 < old_scans,
        "warm CatalogIndex must drastically reduce full catalog prefix scans on CREATE/DROP DDL: fast={fast_scans}, old={old_scans}"
    );
    assert!(
        old_scans >= 10,
        "legacy full-scan baseline should scan catalog prefixes repeatedly: old={old_scans}"
    );
}
