//! Tests for streaming, column-projected, parallel unindexed FK child scans.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock};

use super::savepoint_tests::{Rng, run, store};
use super::*;
use crate::foreign_keys::FORCE_OLD_FK_SCAN;

struct ForceOldFkScanGuard(bool);

impl ForceOldFkScanGuard {
    fn set(old: bool) -> Self {
        Self(FORCE_OLD_FK_SCAN.replace(old))
    }
}

impl Drop for ForceOldFkScanGuard {
    fn drop(&mut self) {
        FORCE_OLD_FK_SCAN.set(self.0);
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

fn dump_table_kv(st: &KvistStore, table_id: u32) -> Vec<(Vec<u8>, Vec<u8>)> {
    let snap = st.read_branch("main").unwrap();
    snap.scan_prefix(&row_prefix(table_id)).unwrap()
}

/// Page-read proofs that fail without this change:
/// 1. First-row hit on unindexed RESTRICT/NO ACTION child reads O(1) pages (100 vs 10,000 rows).
/// 2. Wide child rows (20 KB overflow text) skip overflow pages for non-matching rows across
///    RESTRICT, NO ACTION, CASCADE, and SET NULL.
/// 3. Deleting 100 parents reads an unindexed child table once and uses index lookups on a large
///    indexed child table (instead of falling back to full scan at `keys.len() > 64`).
/// 4. Indexed RESTRICT/NO ACTION child fails immediately without scanning an unindexed child.
#[test]
fn fk_unindexed_scan_skips_unneeded_reads() {
    let measure = |setup: &str, sql: &str, old: bool, expect_ok: bool| -> u64 {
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
        let _g = ForceOldFkScanGuard::set(old);
        let res = s2.execute_sql(sql);
        assert_eq!(res.is_ok(), expect_ok, "sql={sql} res={res:?}");
        data.reads.load(Ordering::SeqCst) - before
    };

    // 1. First-row hit on RESTRICT and NO ACTION: O(1) page reads at 100 vs 10,000 child rows.
    for action in ["RESTRICT", "NO ACTION"] {
        let setup = |n: usize| {
            format!(
                "CREATE TABLE p (id int PRIMARY KEY);
                 INSERT INTO p SELECT g FROM generate_series(1, 10) g;
                 CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE {action}, pad text);
                 INSERT INTO c SELECT g, CASE WHEN g = 1 THEN 1 ELSE 2 END, repeat('a', 120)
                 FROM generate_series(1, {n}) g;"
            )
        };
        let small = measure(&setup(100), "DELETE FROM p WHERE id = 1", false, false);
        let large = measure(&setup(10_000), "DELETE FROM p WHERE id = 1", false, false);
        assert!(
            large <= small + 10,
            "{action} first-row hit scaled with child rows (100: {small}, 10000: {large})"
        );
    }

    // 2. Wide child rows (20 KB overflow column): fast path skips overflow pages.
    for (action, sql, expect_ok) in [
        ("RESTRICT", "DELETE FROM p WHERE id = 999", true),
        ("NO ACTION", "DELETE FROM p WHERE id = 999", true),
        ("CASCADE", "DELETE FROM p WHERE id = 1", true),
        ("SET NULL", "DELETE FROM p WHERE id = 1", true),
    ] {
        let setup = format!(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2), (999);
             CREATE TABLE c (
                 id int PRIMARY KEY,
                 pid int REFERENCES p (id) ON DELETE {action},
                 big text
             );
             INSERT INTO c SELECT g, CASE WHEN g = 1 THEN 1 ELSE 2 END, repeat('x', 20000)
             FROM generate_series(1, 80) g;"
        );
        let fast = measure(&setup, sql, false, expect_ok);
        let old = measure(&setup, sql, true, expect_ok);
        assert!(
            fast * 3 < old,
            "{action} wide child rows should skip overflow pages (fast={fast}, old={old})"
        );
    }

    // 3. Deleting 100 parents on a large indexed child table uses index lookups (not full scan).
    let setup_100_idx = "
        CREATE TABLE p (id int PRIMARY KEY);
        INSERT INTO p SELECT g FROM generate_series(1, 200) g;
        CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE RESTRICT, pad text);
        CREATE INDEX c_pid_idx ON c (pid);
        INSERT INTO c SELECT g, 200, repeat('b', 150) FROM generate_series(1, 8000) g;";
    let fast_100 = measure(setup_100_idx, "DELETE FROM p WHERE id <= 100", false, true);
    let old_100 = measure(setup_100_idx, "DELETE FROM p WHERE id <= 100", true, true);
    assert!(
        fast_100 * 3 < old_100,
        "100 parents on indexed child should avoid full scan (fast={fast_100}, old={old_100})"
    );

    // 4. Indexed RESTRICT / NO ACTION child is checked before an unindexed child table.
    for action in ["RESTRICT", "NO ACTION"] {
        let setup = format!(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE a_unindexed (
                 id int PRIMARY KEY,
                 pid int REFERENCES p (id) ON DELETE {action},
                 pad text
             );
             CREATE TABLE z_indexed (
                 id int PRIMARY KEY,
                 pid int REFERENCES p (id) ON DELETE {action}
             );
             CREATE INDEX z_pid_idx ON z_indexed (pid);
             INSERT INTO a_unindexed SELECT g, 2, repeat('u', 150) FROM generate_series(1, 6000) g;
             INSERT INTO z_indexed VALUES (1, 1);"
        );
        let fast = measure(&setup, "DELETE FROM p WHERE id = 1", false, false);
        let old = measure(&setup, "DELETE FROM p WHERE id = 1", true, false);
        assert!(
            fast * 10 < old,
            "{action} indexed child should fail before scanning unindexed child (fast={fast}, old={old})"
        );
    }
}

/// Parity tests across every FK edge case comparing streaming/parallel vs `FORCE_OLD_FK_SCAN`:
/// transactions, savepoints, CASCADE / SET NULL / SET DEFAULT, self-references, multi-column FKs,
/// NULLs, UTF-8, cross-type keys, catalog `missing` defaults, parallel early-stop determinism,
/// and cascade/trigger ordering.
#[test]
fn fk_unindexed_scan_edge_cases_match_old_path() {
    let compare = |setup: &str, sql: &str, check_tables: &[&str]| {
        let fast_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        run(&mut fast, setup);
        let fast_res = {
            let _g = ForceOldFkScanGuard::set(false);
            format_exact(fast.execute_sql(sql))
        };

        let old_store = store();
        let mut old = Session::new(old_store.clone(), "main");
        run(&mut old, setup);
        let old_res = {
            let _g = ForceOldFkScanGuard::set(true);
            format_exact(old.execute_sql(sql))
        };

        assert_eq!(fast_res, old_res, "mismatch for sql: {sql}");
        for tbl in check_tables {
            let tid = fast.require_table(None, tbl).unwrap().id;
            assert_eq!(
                dump_table_kv(&fast_store, tid),
                dump_table_kv(&old_store, tid),
                "table {tbl} KV bytes diverged for sql: {sql}"
            );
        }
        fast_res
    };

    // 1. Same-transaction uncommitted INSERT, UPDATE, DELETE, SAVEPOINT, ROLLBACK TO SAVEPOINT.
    let res = compare(
        "CREATE TABLE p (id int PRIMARY KEY);
         INSERT INTO p VALUES (1), (2), (3);
         CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE RESTRICT);
         INSERT INTO c VALUES (1, 2);",
        "BEGIN;
         INSERT INTO c VALUES (2, 1);
         SAVEPOINT sp;
         DELETE FROM c WHERE id = 2;
         DELETE FROM p WHERE id = 1;
         ROLLBACK TO SAVEPOINT sp;
         DELETE FROM p WHERE id = 1;",
        &["p", "c"],
    );
    assert_eq!(res.unwrap_err().0, "23001");

    let res = compare(
        "CREATE TABLE p (id int PRIMARY KEY);
         INSERT INTO p VALUES (1), (2);
         CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id));
         INSERT INTO c VALUES (1, 1);",
        "BEGIN;
         UPDATE c SET pid = 2 WHERE id = 1;
         DELETE FROM p WHERE id = 1;
         COMMIT;",
        &["p", "c"],
    );
    assert!(res.is_ok());

    // 2. CASCADE, SET NULL, SET NULL (column subset), SET DEFAULT (including default == deleted key).
    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY, a int, b int, UNIQUE (a, b));
             INSERT INTO p VALUES (1, 10, 20), (2, 30, 40), (99, 99, 99);
             CREATE TABLE c_casc (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE, big text);
             CREATE TABLE c_null (id int PRIMARY KEY, a int, b int, FOREIGN KEY (a, b) REFERENCES p (a, b) ON DELETE SET NULL (b));
             CREATE TABLE c_def (id int PRIMARY KEY, pid int DEFAULT 99 REFERENCES p (id) ON DELETE SET DEFAULT ON UPDATE SET DEFAULT);
             INSERT INTO c_casc VALUES (1, 1, repeat('q', 10000)), (2, 2, repeat('w', 10000));
             INSERT INTO c_null VALUES (1, 10, 20), (2, 10, NULL), (3, NULL, 20), (4, 30, 40);
             INSERT INTO c_def VALUES (1, 1), (2, 2);",
            "DELETE FROM p WHERE id = 1; UPDATE p SET id = 200 WHERE id = 2;",
            &["p", "c_casc", "c_null", "c_def"],
        )
        .is_ok()
    );

    // SET DEFAULT where default equals deleted parent key must fail 23503.
    let res = compare(
        "CREATE TABLE p (id int PRIMARY KEY);
         INSERT INTO p VALUES (1), (2);
         CREATE TABLE c (id int PRIMARY KEY, pid int DEFAULT 1 REFERENCES p (id) ON DELETE SET DEFAULT);
         INSERT INTO c VALUES (1, 1);",
        "DELETE FROM p WHERE id = 1;",
        &["p", "c"],
    );
    assert_eq!(res.unwrap_err().0, "23503");

    // 3. Self-references (autocommit AND inside explicit tx, CASCADE, RESTRICT, NO ACTION, key UPDATE).
    for prefix_tx in ["", "BEGIN; INSERT INTO tree VALUES (4, 3); "] {
        let suffix_tx = if prefix_tx.is_empty() { "" } else { " COMMIT;" };
        assert!(
            compare(
                "CREATE TABLE tree (id int PRIMARY KEY, parent_id int REFERENCES tree (id) ON DELETE CASCADE);
                 INSERT INTO tree VALUES (1, NULL), (2, 1), (3, 2);",
                &format!("{prefix_tx}DELETE FROM tree WHERE id = 1;{suffix_tx}"),
                &["tree"],
            )
            .is_ok()
        );
        let err = compare(
            "CREATE TABLE tree (id int PRIMARY KEY, parent_id int REFERENCES tree (id) ON DELETE RESTRICT);
             INSERT INTO tree VALUES (1, NULL), (2, 1), (3, 2);",
            &format!("{prefix_tx}DELETE FROM tree WHERE id = 2;{suffix_tx}"),
            &["tree"],
        );
        assert_eq!(err.unwrap_err().0, "23001");
        assert!(
            compare(
                "CREATE TABLE tree (id int PRIMARY KEY, parent_id int REFERENCES tree (id));
                 INSERT INTO tree VALUES (1, NULL), (2, 1), (3, 2);",
                &format!("{prefix_tx}DELETE FROM tree;{suffix_tx}"),
                &["tree"],
            )
            .is_ok()
        );
    }

    // 4. Multi-column FK with UTF-8, NULLs, and cross-type parent/child columns.
    assert!(
        compare(
            "CREATE TABLE p (k1 bigint, k2 varchar(20), PRIMARY KEY (k1, k2));
             INSERT INTO p VALUES (1, 'åäö'), (2, '🦀'), (3, 'keep');
             CREATE TABLE c (id int PRIMARY KEY, a int, b text, FOREIGN KEY (a, b) REFERENCES p (k1, k2) ON DELETE CASCADE);
             INSERT INTO c VALUES (1, 1, 'åäö'), (2, 1, NULL), (3, NULL, 'åäö'), (4, NULL, NULL), (5, 2, '🦀'), (6, 3, 'keep');",
            "DELETE FROM p WHERE k1 IN (1, 2);",
            &["p", "c"],
        )
        .is_ok()
    );

    // Cross-type numeric parent / int child (non-exact 1.5 ignored, exact 2 blocked).
    assert!(
        compare(
            "CREATE TABLE p (k numeric PRIMARY KEY);
             INSERT INTO p VALUES (1), (1.5), (2);
             CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (k));
             INSERT INTO c VALUES (1, 1), (2, 2);",
            "DELETE FROM p WHERE k = 1.5;",
            &["p", "c"],
        )
        .is_ok()
    );
    assert_eq!(
        compare(
            "CREATE TABLE p (k numeric PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (k));
             INSERT INTO c VALUES (1, 2);",
            "DELETE FROM p WHERE k = 2;",
            &["p", "c"],
        )
        .unwrap_err()
        .0,
        "23503"
    );

    // Short rows with catalog `missing` default (ADD COLUMN ... DEFAULT 1 REFERENCES p).
    assert_eq!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY);
             INSERT INTO c VALUES (1), (2);
             ALTER TABLE c ADD COLUMN pid int DEFAULT 1 REFERENCES p (id) ON DELETE RESTRICT;",
            "DELETE FROM p WHERE id = 1;",
            &["p", "c"],
        )
        .unwrap_err()
        .0,
        "23001"
    );

    // 5. Large table (>3000 rows) parallel scan + earliest-key deterministic error across 2 hits.
    for (hit_a, hit_b) in [(1, 2500), (50, 2900), (1500, 2999), (2999, 3000)] {
        let setup = format!(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p SELECT g FROM generate_series(1, 10) g;
             CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE RESTRICT);
             INSERT INTO c SELECT g, CASE WHEN g = {hit_a} THEN 3 WHEN g = {hit_b} THEN 7 ELSE 10 END
             FROM generate_series(1, 3000) g;"
        );
        let err = compare(&setup, "DELETE FROM p WHERE id IN (3, 7);", &["p", "c"]);
        assert_eq!(err.unwrap_err().0, "23001");
    }

    // 6. Multi-FK on same table: CASCADE before indexed RESTRICT MUST NOT be reordered!
    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (10);
             CREATE TABLE c (
                 id int PRIMARY KEY,
                 p1 int REFERENCES p (id) ON DELETE CASCADE,
                 p2 int REFERENCES p (id) ON DELETE RESTRICT
             );
             CREATE INDEX c_p2_idx ON c (p2);
             INSERT INTO c VALUES (1, 10, 10);",
            "DELETE FROM p WHERE id = 10;",
            &["p", "c"],
        )
        .is_ok()
    );

    // 7. BEFORE DELETE trigger on CASCADE child raising custom error MUST still fire before later RESTRICT.
    let trig_res = compare(
        "CREATE TABLE p (id int PRIMARY KEY);
         INSERT INTO p VALUES (1);
         CREATE TABLE a_casc (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE CASCADE);
         CREATE TABLE z_rest (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE RESTRICT);
         CREATE INDEX z_rest_idx ON z_rest (pid);
         CREATE FUNCTION stop_del() RETURNS trigger AS $$
         BEGIN
             RAISE EXCEPTION 'custom trigger error' USING ERRCODE = 'P0001';
         END;
         $$ LANGUAGE plpgsql;
         CREATE TRIGGER trg_a BEFORE DELETE ON a_casc FOR EACH ROW EXECUTE FUNCTION stop_del();
         INSERT INTO a_casc VALUES (1, 1);
         INSERT INTO z_rest VALUES (1, 1);",
        "DELETE FROM p WHERE id = 1;",
        &["p", "a_casc", "z_rest"],
    );
    assert_eq!(trig_res.unwrap_err().0, "P0001");

    // 8. DELETE ... RETURNING (SELECT ...) with hide_own_changes().
    assert!(
        compare(
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE CASCADE);
             INSERT INTO c VALUES (1, 1), (2, 2);",
            "DELETE FROM p WHERE id = 1 RETURNING id, (SELECT count(*) FROM c);",
            &["p", "c"],
        )
        .is_ok()
    );
}

/// Interrupt and `statement_timeout` must be honored during unindexed FK scans.
#[test]
fn fk_unindexed_scan_honors_interrupt() {
    let st = store();
    let mut s = Session::new(st, "main");
    run(
        &mut s,
        "CREATE TABLE p (id int PRIMARY KEY);
         INSERT INTO p VALUES (1), (2);
         CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE RESTRICT);
         INSERT INTO c SELECT g, 2 FROM generate_series(1, 500) g;",
    );
    s.interrupt().terminate();
    let err = s.execute_sql("DELETE FROM p WHERE id = 1").unwrap_err();
    assert_eq!(err.sqlstate(), "57P01");
}

/// Concurrent child INSERTs must still conflict with parent DELETEs on unindexed children,
/// leaving zero orphan rows across autocommit and explicit transactions.
#[test]
fn fk_unindexed_concurrent_child_insert_leaves_no_orphans() {
    for iso in ["READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"] {
        let st = store();
        let mut init = Session::new(st.clone(), "main");
        run(
            &mut init,
            "CREATE TABLE p (id int PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p (id), pad text);
             INSERT INTO c SELECT g, 2, repeat('z', 200) FROM generate_series(1, 300) g;",
        );

        let mut del_sess = Session::new(st.clone(), "main");
        let mut ins_sess = Session::new(st.clone(), "main");
        run(&mut del_sess, &format!("BEGIN ISOLATION LEVEL {iso};"));
        // Streaming unindexed scan sees no row referencing parent 1.
        run(&mut del_sess, "DELETE FROM p WHERE id = 1;");
        // Concurrent session commits a child referencing parent 1.
        run(
            &mut ins_sess,
            "INSERT INTO c VALUES (999, 1, 'concurrent');",
        );
        // Parent delete transaction must fail commit with 40001!
        let err = del_sess.execute_sql("COMMIT").unwrap_err();
        assert_eq!(
            err.sqlstate(),
            "40001",
            "expected serialization failure for {iso}, got {err}"
        );
        let res = init
            .execute_sql("SELECT count(*) FROM c LEFT JOIN p ON c.pid = p.id WHERE p.id IS NULL")
            .unwrap();
        assert_eq!(res[0].rows[0][0], Value::Int64(0), "orphans under {iso}");
    }
}

/// Random differential workload comparing streaming/parallel FK scans against `FORCE_OLD_FK_SCAN`
/// across unindexed & indexed FKs, RESTRICT/NO ACTION/CASCADE/SET NULL, self-references, multi-row
/// deletes, key updates, and transactions/savepoints.
#[test]
fn fk_unindexed_scan_matches_old_under_random_workload() {
    for seed in 0..6u64 {
        let mut rng = Rng(seed + 911, 1);
        let setup = "
            CREATE TABLE p (id int PRIMARY KEY, code text UNIQUE);
            INSERT INTO p SELECT g, 'c' || g FROM generate_series(1, 20) g;
            CREATE TABLE c_rest (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE RESTRICT ON UPDATE RESTRICT);
            CREATE TABLE c_casc (id int PRIMARY KEY, pid int REFERENCES p (id) ON DELETE CASCADE ON UPDATE CASCADE, tag text);
            CREATE TABLE c_null (id int PRIMARY KEY, code text REFERENCES p (code) ON DELETE SET NULL ON UPDATE CASCADE);
            CREATE TABLE tree (id int PRIMARY KEY, up int REFERENCES tree (id) ON DELETE CASCADE);
            INSERT INTO c_rest VALUES (1, 1), (2, 2), (3, NULL);
            INSERT INTO c_casc VALUES (1, 3, 'a'), (2, 4, 'b'), (3, 5, 'c');
            INSERT INTO c_null VALUES (1, 'c6'), (2, 'c7'), (3, NULL);
            INSERT INTO tree VALUES (1, NULL), (2, 1), (3, 2), (4, NULL);";

        let fast_store = store();
        let old_store = store();
        let mut fast = Session::new(fast_store.clone(), "main");
        let mut old = Session::new(old_store.clone(), "main");
        run(&mut fast, setup);
        run(&mut old, setup);

        let mut next_id = 30i64;
        let mut in_tx = false;
        let mut has_sp = false;

        for step in 0..60 {
            let sql = match rng.below(14) {
                0 => {
                    next_id += 1;
                    format!("INSERT INTO p VALUES ({next_id}, 'c{next_id}')")
                }
                1 => {
                    let id = (rng.below(25) + 1) as i64;
                    format!("DELETE FROM p WHERE id = {id}")
                }
                2 => {
                    let lo = (rng.below(15) + 1) as i64;
                    format!("DELETE FROM p WHERE id BETWEEN {lo} AND {}", lo + 3)
                }
                3 => {
                    let id = (rng.below(20) + 1) as i64;
                    next_id += 1;
                    format!("UPDATE p SET id = {next_id} WHERE id = {id}")
                }
                4 => {
                    let id = (rng.below(20) + 1) as i64;
                    next_id += 1;
                    format!("UPDATE p SET code = 'u{next_id}' WHERE id = {id}")
                }
                5 => {
                    next_id += 1;
                    let pid = if rng.below(4) == 0 {
                        "NULL".to_string()
                    } else {
                        (rng.below(20) + 1).to_string()
                    };
                    format!("INSERT INTO c_rest VALUES ({next_id}, {pid})")
                }
                6 => {
                    let id = rng.below(10) + 1;
                    format!("DELETE FROM c_rest WHERE id = {id}")
                }
                7 => {
                    next_id += 1;
                    let pid = rng.below(20) + 1;
                    format!("INSERT INTO c_casc VALUES ({next_id}, {pid}, 'r{next_id}')")
                }
                8 => {
                    next_id += 1;
                    let k = rng.below(20) + 1;
                    format!("INSERT INTO c_null VALUES ({next_id}, 'c{k}')")
                }
                9 => {
                    let id = rng.below(4) + 1;
                    format!("DELETE FROM tree WHERE id = {id}")
                }
                10 if !in_tx => {
                    in_tx = true;
                    has_sp = false;
                    "BEGIN".into()
                }
                11 if in_tx && !has_sp => {
                    has_sp = true;
                    "SAVEPOINT sp".into()
                }
                12 if in_tx => {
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
                _ => "SELECT id, code FROM p ORDER BY id".into(),
            };

            let fast_res = {
                let _g = ForceOldFkScanGuard::set(false);
                format_exact(fast.execute_sql(&sql))
            };
            let old_res = {
                let _g = ForceOldFkScanGuard::set(true);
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

        for tbl in ["p", "c_rest", "c_casc", "c_null", "tree"] {
            let tid = fast.require_table(None, tbl).unwrap().id;
            assert_eq!(
                dump_table_kv(&fast_store, tid),
                dump_table_kv(&old_store, tid),
                "seed={seed} table={tbl} KV bytes diverged"
            );
        }
    }
}

/// Skewed indexed `ON DELETE CASCADE` with >64 parents must scan the child table sequentially
/// instead of issuing thousands of random point lookups via the child index, while `only_one`
/// (`RESTRICT`/`NO ACTION`) for 100 parents still uses bounded `LIMIT 1` index probes.
#[test]
fn fk_skewed_indexed_cascade_avoids_random_index_lookups() {
    let measure_small_cache = |setup: &str, sql: &str, old: bool| -> (u64, usize) {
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
            StoreConfig {
                cache_pages: Some(8),
                ..StoreConfig::default()
            },
        )
        .unwrap();
        let mut s2 = Session::new(st2.clone(), "main");
        let before = data.reads.load(Ordering::SeqCst);
        let _g = ForceOldFkScanGuard::set(old);
        s2.execute_sql(sql).unwrap();
        let reads = data.reads.load(Ordering::SeqCst) - before;
        let left = match &s2.execute_sql("SELECT count(*) FROM c").unwrap()[0].rows[0][0] {
            Value::Int64(n) => *n as usize,
            other => panic!("expected Int64, got {other:?}"),
        };
        (reads, left)
    };

    // 6,000 child rows: 5,000 interleaved across parents 1..=100 (`pid = (g % 100) + 1`),
    // 1,000 across parents 101..=200. With a tiny 8-page cache, index probes would incur
    // thousands of random table-page reads; a sequential scan keeps reads bounded like `old`.
    let setup = "\
        CREATE TABLE p (id INT PRIMARY KEY);
        CREATE TABLE c (
            id INT PRIMARY KEY,
            pid INT REFERENCES p(id) ON DELETE CASCADE,
            pad TEXT
        );
        CREATE INDEX c_pid ON c (pid);
        INSERT INTO p SELECT g FROM generate_series(1, 200) g;
        INSERT INTO c
        SELECT g,
               CASE WHEN g <= 5000 THEN ((g - 1) % 100) + 1 ELSE 101 + (g % 100) END,
               repeat('x', 80)
        FROM generate_series(1, 6000) g;";
    let (fast_reads, fast_left) =
        measure_small_cache(setup, "DELETE FROM p WHERE id <= 100", false);
    let (old_reads, old_left) = measure_small_cache(setup, "DELETE FROM p WHERE id <= 100", true);
    assert_eq!(fast_left, 1000);
    assert_eq!(old_left, 1000);
    assert!(
        fast_reads <= old_reads + 25,
        "skewed indexed CASCADE should scan instead of random index probes: fast={fast_reads}, old={old_reads}"
    );
}

/// Index probe loops check `interrupt.tick()` even when probes match zero rows, and the
/// `rough_size` threshold counts pending in-transaction writes.
#[test]
fn fk_index_probe_cancel_and_pending_writes_rough_size() {
    let st = store();
    let mut s = Session::new(st, "main");
    run(
        &mut s,
        "CREATE TABLE p (id INT PRIMARY KEY);
         CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p(id));
         CREATE INDEX c_pid ON c (pid);
         INSERT INTO p SELECT g FROM generate_series(1, 1000) g;",
    );

    // 0 committed rows in `c`, 4,000 uncommitted rows in the open tx -> `rough_size` sees
    // pending writes and still checks all 100 parents accurately.
    run(
        &mut s,
        "BEGIN;
         INSERT INTO c SELECT g, 501 + (g % 500) FROM generate_series(1, 4000) g;",
    );
    s.execute_sql("DELETE FROM p WHERE id <= 100").unwrap();
    let err = s
        .execute_sql("DELETE FROM p WHERE id BETWEEN 501 AND 600")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "23503");
    run(&mut s, "ROLLBACK;");

    // Commit rows referencing 501..=1000, then cancel during 200 non-matching index probes.
    run(
        &mut s,
        "INSERT INTO c SELECT g, 501 + (g % 500) FROM generate_series(1, 4000) g;",
    );
    s.interrupt.start(0, 0, 0, 0);
    assert!(s.interrupt.cancel());
    let err = s.execute_sql("DELETE FROM p WHERE id <= 200").unwrap_err();
    s.interrupt.finish();
    assert_eq!(err.sqlstate(), "57014");
}

/// Unindexed cascade `Vec<ChildMatch>` is charged to `work_mem`, fails cleanly with `53200`,
/// leaves rows untouched, and leaks zero tracked bytes.
#[test]
fn fk_unindexed_cascade_respects_work_mem() {
    let st = store();
    let mut s = Session::new(st, "main");
    run(
        &mut s,
        "CREATE TABLE p (id INT PRIMARY KEY);
         CREATE TABLE c (
             id INT PRIMARY KEY,
             pid INT REFERENCES p(id) ON DELETE CASCADE,
             pad TEXT
         );
         INSERT INTO p VALUES (1), (2);
         INSERT INTO c SELECT g, 1, repeat('a', 500) FROM generate_series(1, 400) g;",
    );

    run(&mut s, "SET work_mem = '64kB';");
    let err = s.execute_sql("DELETE FROM p WHERE id = 1").unwrap_err();
    assert_eq!(err.sqlstate(), "53200");
    // Deleting a parent with 0 children still succeeds under 64kB (zero leaked bytes).
    s.execute_sql("DELETE FROM p WHERE id = 2").unwrap();
    assert_eq!(
        s.execute_sql("SELECT count(*) FROM c").unwrap()[0].rows[0][0],
        Value::Int64(400)
    );

    run(&mut s, "RESET work_mem;");
    s.execute_sql("DELETE FROM p WHERE id = 1").unwrap();
    assert_eq!(
        s.execute_sql("SELECT count(*) FROM c").unwrap()[0].rows[0][0],
        Value::Int64(0)
    );
}
