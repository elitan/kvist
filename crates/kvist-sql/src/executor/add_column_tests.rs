//! Tests for catalog-only `ALTER TABLE ... ADD COLUMN` without rewriting rows.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock};

use super::ddl::REWRITE_ON_ADD;
use super::savepoint_tests::{Rng, run, store};
use super::*;
use crate::diff::{DiffOptions, branch_diff};

struct ForceRewriteGuard(bool);

impl ForceRewriteGuard {
    fn set(rewrite: bool) -> Self {
        let prev = REWRITE_ON_ADD.replace(rewrite);
        Self(prev)
    }
}

impl Drop for ForceRewriteGuard {
    fn drop(&mut self) {
        REWRITE_ON_ADD.set(self.0);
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

fn format_results(res: SqlResult<Vec<QueryResult>>) -> Result<String, String> {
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
    .map_err(|e| e.sqlstate().to_string())
}

fn rows_text(s: &mut Session, sql: &str) -> String {
    let res = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    res.last()
        .unwrap()
        .rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v.is_null() {
                    true => "~".to_string(),
                    false => v.to_pg_text(),
                })
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Compare no-rewrite `ADD COLUMN` against forced rewrite under random DDL, DML,
/// transactions, savepoints, queries, and branch diffs.
#[test]
fn add_column_no_rewrite_matches_rewrite_under_random_workload() {
    let mut fast_total_keys = 0usize;
    let mut rewrite_total_keys = 0usize;

    for seed in 0..8u64 {
        let mut rng = Rng(seed + 101, 1);
        let setup = "
            CREATE TABLE p (id INT PRIMARY KEY, label TEXT);
            INSERT INTO p VALUES (1, 'one'), (2, 'two'), (3, 'three');
            CREATE TABLE t (id INT PRIMARY KEY, a INT, note TEXT);
            INSERT INTO t SELECT g, g * 10, 'n' || g FROM generate_series(1, 20) g;";

        let make_side = |rewrite: bool| {
            let _g = ForceRewriteGuard::set(rewrite);
            let st = store();
            let written = Arc::new(AtomicUsize::new(0));
            let sum = Arc::clone(&written);
            st.on_commit_event(move |ev| {
                sum.fetch_add(ev.written_keys.len(), Ordering::Relaxed);
            });
            let mut s = Session::new(st.clone(), "main");
            run(&mut s, setup);
            st.create_branch("before", "main").unwrap();
            written.store(0, Ordering::Relaxed);
            (st, s, written)
        };

        let (fast_st, mut fast_s, fast_w) = make_side(false);
        let (rew_st, mut rew_s, rew_w) = make_side(true);

        let mut next_col = 0usize;
        let mut next_id = 21i64;
        let mut in_tx = false;
        let mut has_sp = false;
        let mut added_cols: Vec<(String, &'static str)> = Vec::new();
        let mut tx_snapshot_cols = added_cols.clone();
        let mut sp_snapshot_cols = added_cols.clone();

        let mut exec_both = |sql: &str| -> Result<String, String> {
            let r_fast = {
                let _g = ForceRewriteGuard::set(false);
                format_results(fast_s.execute_sql(sql))
            };
            let r_rew = {
                let _g = ForceRewriteGuard::set(true);
                format_results(rew_s.execute_sql(sql))
            };
            assert_eq!(r_fast, r_rew, "seed={seed} sql={sql}");
            r_fast
        };

        for _step in 0..70 {
            let roll = rng.below(100);
            let sql = if roll < 22 {
                // Various forms of ADD COLUMN
                let cname = format!("c{next_col}");
                next_col += 1;
                let (ty, clause) = match rng.below(10) {
                    0 => ("INT", ""),
                    1 => ("TEXT", ""),
                    2 => ("INT", " DEFAULT NULL"),
                    3 => ("TEXT", " DEFAULT NULL::text"),
                    4 => ("INT", " REFERENCES p (id)"),
                    5 => ("INT", " DEFAULT 7"),
                    6 => ("INT", " NOT NULL"),
                    7 => ("INT", " UNIQUE"),
                    8 => ("INT", " CHECK (true)"),
                    _ => ("INT", " CHECK (false)"),
                };
                let stmt = format!("ALTER TABLE t ADD COLUMN {cname} {ty}{clause}");
                if exec_both(&stmt).is_ok() {
                    added_cols.push((cname, ty));
                }
                continue;
            } else if roll < 30 && !added_cols.is_empty() {
                // Drop an added column, and sometimes re-add with the same name & another type.
                let idx = rng.below(added_cols.len() as u64) as usize;
                let (cname, old_ty) = added_cols[idx].clone();
                if rng.below(2) == 0 {
                    let new_ty = if old_ty == "INT" { "TEXT" } else { "INT" };
                    let stmt =
                        format!("ALTER TABLE t DROP COLUMN {cname}, ADD COLUMN {cname} {new_ty}");
                    if exec_both(&stmt).is_ok() {
                        added_cols[idx] = (cname, new_ty);
                    }
                } else {
                    let stmt = format!("ALTER TABLE t DROP COLUMN {cname}");
                    if exec_both(&stmt).is_ok() {
                        added_cols.remove(idx);
                    }
                }
                continue;
            } else if roll < 42 {
                let id = next_id;
                next_id += 1;
                if added_cols.is_empty() || rng.below(2) == 0 {
                    format!(
                        "INSERT INTO t (id, a, note) VALUES ({id}, {}, 'ins{id}')",
                        id * 3
                    )
                } else {
                    let (cname, ty) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                    let val = match (*ty, rng.below(3)) {
                        (_, 0) => "NULL".to_string(),
                        ("INT", _) => ((rng.below(3) + 1) as i64).to_string(),
                        _ => format!("'v{id}'"),
                    };
                    format!(
                        "INSERT INTO t (id, a, note, {cname}) VALUES ({id}, {}, 'ins{id}', {val})",
                        id * 3
                    )
                }
            } else if roll < 56 {
                let id = (rng.below(next_id as u64) + 1) as i64;
                if added_cols.is_empty() || rng.below(2) == 0 {
                    format!("UPDATE t SET a = a + 1 WHERE id = {id}")
                } else {
                    let (cname, ty) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                    let val = match (*ty, rng.below(3)) {
                        (_, 0) => "NULL".to_string(),
                        ("INT", _) => ((rng.below(3) + 1) as i64).to_string(),
                        _ => format!("'u{id}'"),
                    };
                    format!("UPDATE t SET {cname} = {val} WHERE id = {id}")
                }
            } else if roll < 62 {
                let id = (rng.below(next_id as u64) + 1) as i64;
                format!("DELETE FROM t WHERE id = {id}")
            } else if roll < 76 {
                // Transaction and savepoint transitions.
                if !in_tx {
                    if exec_both("BEGIN").is_ok() {
                        in_tx = true;
                        has_sp = false;
                        tx_snapshot_cols = added_cols.clone();
                    }
                } else if !has_sp && rng.below(2) == 0 {
                    if exec_both("SAVEPOINT sp1").is_ok() {
                        has_sp = true;
                        sp_snapshot_cols = added_cols.clone();
                    }
                } else if has_sp && rng.below(2) == 0 {
                    if exec_both("ROLLBACK TO sp1").is_ok() {
                        added_cols = sp_snapshot_cols.clone();
                    }
                } else if rng.below(2) == 0 {
                    let _ = exec_both("COMMIT");
                    in_tx = false;
                    has_sp = false;
                } else {
                    let _ = exec_both("ROLLBACK");
                    in_tx = false;
                    has_sp = false;
                    added_cols = tx_snapshot_cols.clone();
                }
                continue;
            } else if roll < 82 && !added_cols.is_empty() && !in_tx {
                let (cname, _) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                format!("CREATE INDEX IF NOT EXISTS idx_{cname} ON t ({cname})")
            } else {
                // Diverse queries exercising full scan, projection, IS NULL, top-k, aggregates, join.
                match rng.below(7) {
                    0 => "SELECT * FROM t ORDER BY id".to_string(),
                    1 if !added_cols.is_empty() => {
                        let (cname, _) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                        format!("SELECT id, {cname} FROM t WHERE {cname} IS NULL ORDER BY id")
                    }
                    2 if !added_cols.is_empty() => {
                        let (cname, _) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                        format!(
                            "SELECT id, {cname} FROM t WHERE {cname} IS NOT NULL ORDER BY id"
                        )
                    }
                    3 if !added_cols.is_empty() => {
                        let (cname, _) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                        format!("SELECT count(*), count({cname}) FROM t")
                    }
                    4 if !added_cols.is_empty() => {
                        let (cname, _) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                        format!("SELECT id, {cname} FROM t ORDER BY {cname} NULLS FIRST, id LIMIT 5")
                    }
                    5 => "SELECT t.id, p.label FROM t LEFT JOIN p ON p.id = t.a / 10 ORDER BY t.id LIMIT 10".to_string(),
                    _ => "SELECT id, a, note FROM t WHERE id IN (1, 5, 10, 20) ORDER BY id".to_string(),
                }
            };
            let _ = exec_both(&sql);
        }

        if in_tx {
            let _ = exec_both("COMMIT");
        }
        let _ = exec_both("SELECT * FROM t ORDER BY id");

        let opts = DiffOptions::default();
        let fast_fwd = branch_diff(&fast_st, "before", "main", opts).unwrap();
        let rew_fwd = branch_diff(&rew_st, "before", "main", opts).unwrap();
        assert_eq!(
            fast_fwd, rew_fwd,
            "seed={seed} forward branch diff mismatch"
        );

        let fast_rev = branch_diff(&fast_st, "main", "before", opts).unwrap();
        let rew_rev = branch_diff(&rew_st, "main", "before", opts).unwrap();
        assert_eq!(
            fast_rev, rew_rev,
            "seed={seed} reverse branch diff mismatch"
        );

        fast_total_keys += fast_w.load(Ordering::Relaxed);
        rewrite_total_keys += rew_w.load(Ordering::Relaxed);
    }

    assert!(
        fast_total_keys < rewrite_total_keys,
        "expected no-rewrite ({fast_total_keys}) to write fewer keys than rewrite ({rewrite_total_keys})"
    );
}

/// Measure data page reads, data page writes (after checkpoint), and written keys for `sql`.
fn measure_alter(
    row_count: usize,
    sql: &str,
    rewrite: bool,
    expect_err: Option<&str>,
) -> (u64, u64, usize) {
    let _g = ForceRewriteGuard::set(rewrite);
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
            "CREATE TABLE p (id INT PRIMARY KEY);
             INSERT INTO p VALUES (1), (2);
             CREATE TABLE t (id INT PRIMARY KEY, a INT, note TEXT);
             INSERT INTO t SELECT g, g, repeat('x', 80) FROM generate_series(1, {row_count}) g;"
        ),
    );
    st.checkpoint().unwrap();
    // Reopen with a cold cache so reads actually hit `data` Io.
    drop(s);
    drop(st);

    let st = KvistStore::open_with_io(
        data.clone(),
        wal.clone(),
        Arc::new(SystemClock),
        StoreConfig::default(),
    )
    .unwrap();
    let keys_written = Arc::new(AtomicUsize::new(0));
    let kw = Arc::clone(&keys_written);
    st.on_commit_event(move |ev| {
        kw.fetch_add(ev.written_keys.len(), Ordering::SeqCst);
    });
    let mut s = Session::new(st.clone(), "main");
    let reads_before = data.reads.load(Ordering::SeqCst);
    let writes_before = data.writes.load(Ordering::SeqCst);
    let res = s.execute_sql(sql);
    match expect_err {
        Some(code) => assert_eq!(res.unwrap_err().sqlstate(), code, "{sql}"),
        None => {
            res.unwrap_or_else(|e| panic!("{sql}: {e}"));
            st.checkpoint().unwrap();
        }
    }
    let reads = data.reads.load(Ordering::SeqCst) - reads_before;
    let writes = data.writes.load(Ordering::SeqCst) - writes_before;
    let keys = keys_written.load(Ordering::SeqCst);
    (reads, writes, keys)
}

#[test]
fn add_column_pages_written_do_not_scale_with_rows() {
    for sql in [
        "ALTER TABLE t ADD COLUMN x INT",
        "ALTER TABLE t ADD COLUMN x INT DEFAULT NULL",
        "ALTER TABLE t ADD COLUMN x INT REFERENCES p (id)",
    ] {
        let (reads_100, writes_100, keys_100) = measure_alter(100, sql, false, None);
        let (reads_10k, writes_10k, keys_10k) = measure_alter(10_000, sql, false, None);

        assert_eq!(keys_100, 1, "{sql}: 100 rows should only write catalog key");
        assert_eq!(keys_10k, 1, "{sql}: 10k rows should only write catalog key");
        // Tree height grows at most by 2 levels between 100 and 10,000 rows.
        assert!(
            writes_10k <= writes_100 + 3,
            "{sql}: data pages written grew with rows: 100->{writes_100}, 10k->{writes_10k}"
        );
        assert!(
            reads_10k <= reads_100 + 3,
            "{sql}: data pages read grew with rows: 100->{reads_100}, 10k->{reads_10k}"
        );
    }

    // Prove the old rewrite path fails the scaling bound on 10,000 rows.
    let (_r_old, writes_old_10k, keys_old_10k) =
        measure_alter(10_000, "ALTER TABLE t ADD COLUMN x INT", true, None);
    let (_r_new, writes_new_10k, keys_new_10k) =
        measure_alter(10_000, "ALTER TABLE t ADD COLUMN x INT", false, None);
    assert_eq!(keys_old_10k, 10_001);
    assert_eq!(keys_new_10k, 1);
    assert!(
        writes_old_10k > writes_new_10k * 10,
        "expected rewrite ({writes_old_10k}) >> no-rewrite ({writes_new_10k})"
    );

    // NOT NULL without a default reads at most one row before failing with 23502.
    let (reads_nn_100, writes_nn_100, keys_nn_100) = measure_alter(
        100,
        "ALTER TABLE t ADD COLUMN x INT NOT NULL",
        false,
        Some("23502"),
    );
    let (reads_nn_10k, writes_nn_10k, keys_nn_10k) = measure_alter(
        10_000,
        "ALTER TABLE t ADD COLUMN x INT NOT NULL",
        false,
        Some("23502"),
    );
    assert_eq!(keys_nn_100, 0);
    assert_eq!(keys_nn_10k, 0);
    assert_eq!(writes_nn_100, 0);
    assert_eq!(writes_nn_10k, 0);
    assert!(
        reads_nn_10k <= reads_nn_100 + 3,
        "NOT NULL check read too many pages: 100->{reads_nn_100}, 10k->{reads_nn_10k}"
    );
    // And on an empty table, NOT NULL without a default succeeds.
    let (_, _, keys_empty) =
        measure_alter(0, "ALTER TABLE t ADD COLUMN x INT NOT NULL", false, None);
    assert_eq!(keys_empty, 1);
}

#[test]
fn multi_action_transactions_and_drop_then_readd_different_type() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, note TEXT);
         INSERT INTO t VALUES (1, 10, 'one'), (2, 20, 'two'), (3, 30, 'three');",
    );

    // Two ADD COLUMNs in sequence with an UPDATE in between -> 3 distinct stored widths.
    run(&mut s, "ALTER TABLE t ADD COLUMN x INT");
    run(&mut s, "UPDATE t SET x = 100 WHERE id = 1");
    run(&mut s, "ALTER TABLE t ADD COLUMN y TEXT DEFAULT NULL");
    run(&mut s, "INSERT INTO t VALUES (4, 40, 'four', 400, 'hi')");
    assert_eq!(
        rows_text(&mut s, "SELECT id, a, note, x, y FROM t ORDER BY id"),
        "1|10|one|100|~\n2|20|two|~|~\n3|30|three|~|~\n4|40|four|400|hi"
    );

    // DROP COLUMN x (with mix of short and full rows) then ADD COLUMN x TEXT (different type).
    // No old integer value (100 or 400) may show up in the new text column.
    run(&mut s, "ALTER TABLE t DROP COLUMN x");
    let tbl = load_table(&st.read_branch("main").unwrap(), "t")
        .unwrap()
        .unwrap();
    let raw_rows = st
        .read_branch("main")
        .unwrap()
        .kv_scan_prefix(&row_prefix(tbl.id))
        .unwrap();
    assert_eq!(raw_rows.len(), 4);
    for (_, raw) in &raw_rows {
        let width = u16::from_le_bytes([raw[0], raw[1]]) as usize;
        assert_eq!(
            width,
            tbl.columns.len(),
            "DROP COLUMN must rewrite all rows to the dropped width"
        );
    }

    run(&mut s, "ALTER TABLE t ADD COLUMN x TEXT");
    assert_eq!(
        rows_text(&mut s, "SELECT id, x, pg_typeof(x) FROM t ORDER BY id"),
        "1|~|text\n2|~|text\n3|~|text\n4|~|text"
    );
    run(&mut s, "UPDATE t SET x = 'fresh' WHERE id = 1");
    assert_eq!(
        rows_text(&mut s, "SELECT id, x FROM t ORDER BY id"),
        "1|fresh\n2|~\n3|~\n4|~"
    );

    // Several actions in one ALTER statement.
    run(
        &mut s,
        "ALTER TABLE t ADD COLUMN m INT, ADD COLUMN d INT DEFAULT 5, DROP COLUMN note",
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id, m, d FROM t ORDER BY id"),
        "1|~|5\n2|~|5\n3|~|5\n4|~|5"
    );

    // ADD COLUMN followed by stored generated column using it in the same ALTER.
    run(
        &mut s,
        "ALTER TABLE t ADD COLUMN k INT, ADD COLUMN g INT GENERATED ALWAYS AS (COALESCE(k, 1) + a) STORED",
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id, k, g FROM t ORDER BY id"),
        "1|~|11\n2|~|21\n3|~|31\n4|~|41"
    );

    // Failing second action rolls back the first ADD COLUMN atomically.
    let err = s
        .execute_sql(
            "ALTER TABLE t ADD COLUMN bad INT, ADD CONSTRAINT bad_nn CHECK (bad IS NOT NULL)",
        )
        .unwrap_err();
    assert_eq!(err.sqlstate(), "23514");
    assert_eq!(
        s.execute_sql("SELECT bad FROM t").unwrap_err().sqlstate(),
        "42703"
    );

    // ALTER + INSERT + ROLLBACK and SAVEPOINT in one transaction.
    run(
        &mut s,
        "BEGIN;
         ALTER TABLE t ADD COLUMN tmp INT;
         INSERT INTO t (id, a, tmp) VALUES (99, 990, 777);
         ROLLBACK;",
    );
    assert_eq!(
        s.execute_sql("SELECT tmp FROM t").unwrap_err().sqlstate(),
        "42703"
    );
    assert_eq!(rows_text(&mut s, "SELECT count(*) FROM t"), "4");

    run(
        &mut s,
        "BEGIN;
         ALTER TABLE t ADD COLUMN kept INT;
         SAVEPOINT sp;
         INSERT INTO t (id, a, kept) VALUES (100, 1000, 888);
         ALTER TABLE t ADD COLUMN dropped_by_sp INT;
         ROLLBACK TO sp;
         COMMIT;",
    );
    assert_eq!(
        s.execute_sql("SELECT dropped_by_sp FROM t")
            .unwrap_err()
            .sqlstate(),
        "42703"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id, kept FROM t ORDER BY id"),
        "1|~\n2|~\n3|~\n4|~"
    );

    // Zero-column table: ADD COLUMN without rewrite works on width-0 stored rows.
    run(
        &mut s,
        "CREATE TABLE empty_cols ();
         INSERT INTO empty_cols DEFAULT VALUES;
         ALTER TABLE empty_cols ADD COLUMN z INT;",
    );
    assert_eq!(rows_text(&mut s, "SELECT z FROM empty_cols"), "~");
    assert_eq!(
        s.execute_sql("ALTER TABLE empty_cols ADD COLUMN nn INT NOT NULL")
            .unwrap_err()
            .sqlstate(),
        "23502"
    );
}

#[test]
fn all_reader_paths_return_null_for_short_rows() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");

    // 1. Large rows (>1 page) with Columns::shorten & LazyFilter before and after added column.
    run(
        &mut s,
        "CREATE TABLE big (id INT PRIMARY KEY, grp INT, payload TEXT);
         INSERT INTO big SELECT g, g % 3, repeat('p', CASE WHEN g % 2 = 0 THEN 12000 ELSE 20 END)
         FROM generate_series(1, 12) g;
         CREATE VIEW v_star AS SELECT * FROM big;
         ALTER TABLE big ADD COLUMN tag INT;
         ALTER TABLE big ADD COLUMN extra TEXT DEFAULT NULL;
         UPDATE big SET tag = 7, extra = 'set' WHERE id IN (2, 5);",
    );
    // `SELECT *` view created before ALTER keeps old columns.
    let v_res = s
        .execute_sql("SELECT * FROM v_star ORDER BY id LIMIT 1")
        .unwrap();
    assert_eq!(v_res[0].columns.len(), 3);
    // Whole-row functions see the new columns as NULL (in SQL, `row IS NOT NULL` is true
    // only when every field is non-NULL, so only rows 2 and 5 match).
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT row_to_json(big)->>'tag' FROM big WHERE id = 1"
        ),
        "~"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT count(*) FROM big WHERE big IS NOT NULL"),
        "2"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*) FROM big WHERE big IS DISTINCT FROM NULL"
        ),
        "12"
    );
    // Columns::shorten with LazyFilter on added column (both IS NULL and IS NOT NULL).
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, tag FROM big WHERE tag IS NOT NULL ORDER BY id"
        ),
        "2|7\n5|7"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT count(*), count(tag), sum(tag) FROM big"),
        "12|2|14"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, length(payload), tag FROM big WHERE tag IS NULL AND id <= 4 ORDER BY id"
        ),
        "1|20|~\n3|20|~\n4|12000|~"
    );
    assert_eq!(rows_text(&mut s, "SELECT extra FROM big WHERE id = 4"), "~");

    // 2. Top-K with full row BEFORE short row (verifies reused scratch buffer clears trailing cols).
    assert_eq!(
        rows_text(&mut s, "SELECT id, tag FROM big ORDER BY id LIMIT 5"),
        "1|~\n2|7\n3|~\n4|~\n5|7"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, tag FROM big ORDER BY tag NULLS FIRST, id LIMIT 3"
        ),
        "1|~\n3|~\n4|~"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, tag FROM big ORDER BY tag NULLS LAST, id LIMIT 3"
        ),
        "2|7\n5|7\n1|~"
    );

    // 3. Vectorized filters & parallel aggregates.
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT grp, count(*), count(tag), coalesce(sum(tag), 0) FROM big GROUP BY grp ORDER BY grp"
        ),
        "0|4|0|0\n1|4|0|0\n2|4|2|14"
    );

    // 4. Indexes created LATER on the new columns (B-tree + IS NULL (#363), UNIQUE, partial,
    //    expression, GIN jsonb, HNSW vector, BM25 text), plus UPDATE & DELETE maintenance.
    run(
        &mut s,
        "ALTER TABLE big ADD COLUMN j JSONB;
         ALTER TABLE big ADD COLUMN v VECTOR(3);
         ALTER TABLE big ADD COLUMN body TEXT;
         CREATE INDEX big_tag ON big (tag);
         CREATE INDEX big_tag_null ON big (id) WHERE tag IS NULL;
         CREATE INDEX big_tag_expr ON big ((COALESCE(tag, 0)));
         CREATE INDEX big_j ON big USING gin (j);
         CREATE INDEX big_v ON big USING hnsw (v vector_l2_ops);
         CREATE INDEX big_body ON big USING bm25 (body);",
    );
    assert_eq!(
        rows_text(&mut s, "SELECT count(*) FROM big WHERE tag IS NULL"),
        "10"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM big WHERE tag IS NOT NULL ORDER BY id"
        ),
        "2\n5"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*) FROM big WHERE COALESCE(tag, 0) = 0"
        ),
        "10"
    );
    run(
        &mut s,
        "UPDATE big SET tag = 9, j = '{\"k\": 1}', v = '[1,0,0]', body = 'hello world' WHERE id = 3;
         DELETE FROM big WHERE id = 4;",
    );
    assert_eq!(
        rows_text(&mut s, "SELECT count(*) FROM big WHERE tag IS NULL"),
        "8"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id FROM big WHERE j @> '{\"k\": 1}'"),
        "3"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id FROM big WHERE body IS NOT NULL ORDER BY bm25_score(body, 'hello') DESC LIMIT 1"
        ),
        "3"
    );

    // 5. #338 known values, #374/#382 parallel IN/EXISTS threads, #378 filtered_first join,
    //    and streamed joins / scans (>256 KB).
    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, k INT, pad TEXT);
         INSERT INTO items SELECT g, g % 50, repeat('a', 120) FROM generate_series(1, 3000) g;
         ALTER TABLE items ADD COLUMN opt INT;
         UPDATE items SET opt = id WHERE id <= 5;
         CREATE TABLE lookup (id INT PRIMARY KEY, code INT);
         INSERT INTO lookup SELECT g, g FROM generate_series(1, 50) g;
         ALTER TABLE lookup ADD COLUMN tag TEXT;
         UPDATE lookup SET tag = 'hot' WHERE id = 7;",
    );
    // #338 known values (scalar subquery)
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, opt FROM items WHERE id = (SELECT id FROM lookup WHERE tag = 'hot')"
        ),
        "7|~"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*) FROM items WHERE opt = (SELECT id FROM lookup WHERE id = 3)"
        ),
        "1"
    );
    // #374/#382 parallel IN / EXISTS on 3000 rows with short rows
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*) FROM items WHERE opt IN (SELECT id FROM lookup WHERE id <= 10)"
        ),
        "5"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*) FROM items i WHERE i.opt IS NULL AND EXISTS (SELECT 1 FROM lookup l WHERE l.id = i.k AND l.tag = 'hot')"
        ),
        "60"
    );
    // #378 filtered_first join (second table filter leaves 1 row)
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*), count(i.opt), min(l.tag) FROM items i JOIN lookup l ON l.id = i.k WHERE l.tag = 'hot'"
        ),
        "60|0|hot"
    );
    // Streamed scan (>256 KB result) and streamed join
    let stmt = crate::parse_one("SELECT id, pad, opt FROM items ORDER BY id").unwrap();
    let (first, rest) = s.execute_in_parts(&stmt, &[], vec![], |_| Ok(())).unwrap();
    let mut total_rows = first.rows.len();
    let mut non_null_opt = first.rows.iter().filter(|r| !r[2].is_null()).count();
    let mut was_streamed = false;
    if let Some((mut stream, _wait)) = rest {
        was_streamed = true;
        while !stream.is_done() {
            let chunk = s.next_rows(&mut stream).unwrap();
            total_rows += chunk.len();
            non_null_opt += chunk.iter().filter(|r| !r[2].is_null()).count();
        }
    }
    assert!(was_streamed, "expected >256KB scan to stream");
    assert_eq!(total_rows, 3000);
    assert_eq!(non_null_opt, 5);

    let join_stmt = crate::parse_one(
        "SELECT i.id, i.pad, i.opt, l.tag FROM items i JOIN lookup l ON l.id = i.k",
    )
    .unwrap();
    let (first_j, rest_j) = s
        .execute_in_parts(&join_stmt, &[], vec![], |_| Ok(()))
        .unwrap();
    let mut join_rows = first_j.rows.len();
    let mut join_non_null_opt = first_j.rows.iter().filter(|r| !r[2].is_null()).count();
    if let Some((mut stream, _wait)) = rest_j {
        while !stream.is_done() {
            let chunk = s.next_rows(&mut stream).unwrap();
            join_rows += chunk.len();
            join_non_null_opt += chunk.iter().filter(|r| !r[2].is_null()).count();
        }
    }
    assert_eq!(join_rows, 2940);
    assert_eq!(join_non_null_opt, 5);

    // 6. Foreign keys on added column + parent DELETE checks short rows.
    run(
        &mut s,
        "CREATE TABLE parent (id INT PRIMARY KEY);
         INSERT INTO parent VALUES (1), (2);
         CREATE TABLE child (id INT PRIMARY KEY);
         INSERT INTO child VALUES (10), (20);
         ALTER TABLE child ADD COLUMN pid INT REFERENCES parent (id) ON DELETE RESTRICT;
         UPDATE child SET pid = 1 WHERE id = 10;",
    );
    // Parent 2 is not referenced by short row 20 (whose pid is NULL) -> DELETE succeeds.
    run(&mut s, "DELETE FROM parent WHERE id = 2");
    // Parent 1 is referenced by row 10 -> DELETE fails with 23001 (ON DELETE RESTRICT).
    assert_eq!(
        s.execute_sql("DELETE FROM parent WHERE id = 1")
            .unwrap_err()
            .sqlstate(),
        "23001"
    );
    // Invalid FK value fails with 23503.
    assert_eq!(
        s.execute_sql("UPDATE child SET pid = 999 WHERE id = 20")
            .unwrap_err()
            .sqlstate(),
        "23503"
    );

    // 7. COPY TO STDOUT and COPY FROM STDIN on table with short rows.
    let mut copy_out = s
        .begin_copy_out(&crate::parse_one("COPY child TO STDOUT").unwrap())
        .unwrap();
    let copied = s.copy_out_rows(&mut copy_out).unwrap().unwrap();
    assert_eq!(
        copied,
        vec![
            vec![Value::Int64(10), Value::Int64(1)],
            vec![Value::Int64(20), Value::Null],
        ]
    );
    assert_eq!(
        s.exec_copy_from_text("child", None, '\t', "30\t\\N\n")
            .unwrap(),
        1
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id, pid FROM child ORDER BY id"),
        "10|1\n20|~\n30|~"
    );

    // 8. Triggers (OLD.x, NEW.x), RETURNING, ON CONFLICT DO UPDATE, MERGE, and spell_out_rows
    //    (adding a column with the same name as the table).
    run(
        &mut s,
        "CREATE TABLE tr_log (old_x INT, new_x INT);
         CREATE TABLE tr_t (id INT PRIMARY KEY, a INT);
         INSERT INTO tr_t VALUES (1, 10), (2, 20);
         ALTER TABLE tr_t ADD COLUMN x INT;
         CREATE FUNCTION log_tr() RETURNS TRIGGER AS $$
         BEGIN
             INSERT INTO tr_log VALUES (OLD.x, NEW.x);
             RETURN NEW;
         END;
         $$ LANGUAGE plpgsql;
         CREATE TRIGGER tr_upd AFTER UPDATE ON tr_t FOR EACH ROW EXECUTE FUNCTION log_tr();
         UPDATE tr_t SET a = 11 WHERE id = 1;
         INSERT INTO tr_t VALUES (2, 22, 55) ON CONFLICT (id) DO UPDATE SET x = EXCLUDED.x;
         MERGE INTO tr_t USING (VALUES (1, 99)) AS src(id, v) ON tr_t.id = src.id
         WHEN MATCHED THEN UPDATE SET x = COALESCE(tr_t.x, src.v);",
    );
    assert_eq!(
        rows_text(&mut s, "SELECT old_x, new_x FROM tr_log"),
        "~|~\n~|55\n~|99"
    );

    // spell_out_rows: existing CHECK references whole row `same`, then we add column `same`.
    run(
        &mut s,
        "CREATE TABLE same (id INT PRIMARY KEY CHECK (same IS NOT NULL));
         INSERT INTO same VALUES (1);
         ALTER TABLE same ADD COLUMN same INT;",
    );
    assert_eq!(rows_text(&mut s, "SELECT id, same FROM same"), "1|~");
}

#[test]
fn concurrent_transactions_with_add_column() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT);
         INSERT INTO t SELECT g, g FROM generate_series(1, 100) g;",
    );

    // 1. Writer wrote to `t` BEFORE ALTER and commits AFTER ALTER starts:
    //    ALTER waits for the open writer, then adds the column; writer's row reads NULL.
    let mut writer = Session::new(st.clone(), "main");
    run(&mut writer, "BEGIN; INSERT INTO t VALUES (200, 200)");
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        let st_ref = &st;
        sc.spawn(move || {
            let mut alter = Session::new(st_ref.clone(), "main");
            run(&mut alter, "SET statement_timeout = '20s'");
            let res = alter.execute_sql("ALTER TABLE t ADD COLUMN x INT");
            tx.send(res.map(|_| ())).unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(120)).is_err(),
            "ALTER should wait for the open writer on t"
        );
        run(&mut writer, "COMMIT");
        rx.recv_timeout(Duration::from_secs(10)).unwrap().unwrap();
    });
    assert_eq!(
        rows_text(&mut s, "SELECT id, v, x FROM t WHERE id = 200"),
        "200|200|~"
    );

    // 2. Repeatable Read tx took snapshot before ALTER, ALTER commits, then tx writes & commits -> 40001.
    let mut rr_writer = Session::new(st.clone(), "main");
    run(
        &mut rr_writer,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t",
    );
    run(&mut s, "ALTER TABLE t ADD COLUMN y INT");
    let res = rr_writer.execute_sql("INSERT INTO t (id, v, x) VALUES (201, 201, 1); COMMIT");
    assert_eq!(res.unwrap_err().sqlstate(), "40001");
    run(&mut rr_writer, "ROLLBACK");

    // 3. Other way round: open tx runs ALTER TABLE ADD COLUMN, concurrent writer waits until COMMIT
    //    and then sees the new schema.
    let mut alter_tx = Session::new(st.clone(), "main");
    run(&mut alter_tx, "BEGIN; ALTER TABLE t ADD COLUMN z INT");
    std::thread::scope(|sc| {
        let (tx, rx) = mpsc::channel();
        let st_ref = &st;
        sc.spawn(move || {
            let mut w = Session::new(st_ref.clone(), "main");
            run(&mut w, "SET statement_timeout = '20s'");
            let res = w.execute_sql("INSERT INTO t (id, v) VALUES (202, 202)");
            tx.send(res.map(|_| ())).unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(120)).is_err(),
            "writer should wait for open ALTER tx"
        );
        run(&mut alter_tx, "COMMIT");
        rx.recv_timeout(Duration::from_secs(10)).unwrap().unwrap();
    });
    assert_eq!(
        rows_text(&mut s, "SELECT id, x, y, z FROM t WHERE id = 202"),
        "202|~|~|~"
    );

    // 4. Effects::redefining: Repeatable Read tx took snapshot before a writer commits to `t`,
    //    then runs `ALTER TABLE t ADD COLUMN w INT; COMMIT` -> fails with 40001.
    let mut rr_alter = Session::new(st.clone(), "main");
    run(
        &mut rr_alter,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM t",
    );
    run(&mut s, "INSERT INTO t (id, v) VALUES (203, 203)");
    let res = rr_alter.execute_sql("ALTER TABLE t ADD COLUMN w INT; COMMIT");
    assert_eq!(res.unwrap_err().sqlstate(), "40001");
    run(&mut rr_alter, "ROLLBACK");

    // 5. Continuous concurrent writers hammering `t` while `ADD COLUMN` runs -> finishes cleanly.
    let done = AtomicBool::new(false);
    std::thread::scope(|sc| {
        for worker in 0..2 {
            let st_ref = &st;
            let done_ref = &done;
            sc.spawn(move || {
                let mut w = Session::new(st_ref.clone(), "main");
                for i in 0.. {
                    if done_ref.load(Ordering::Relaxed) {
                        break;
                    }
                    let id = (i * 2 + worker) % 100 + 1;
                    run(&mut w, &format!("UPDATE t SET v = v + 1 WHERE id = {id}"));
                }
            });
        }
        let mut alter = Session::new(st.clone(), "main");
        run(&mut alter, "SET statement_timeout = '20s'");
        let res = alter.execute_sql("ALTER TABLE t ADD COLUMN concurrent_col INT");
        done.store(true, Ordering::Relaxed);
        res.unwrap();
    });
    assert_eq!(
        rows_text(&mut s, "SELECT count(*), count(concurrent_col) FROM t"),
        "103|0"
    );
}
