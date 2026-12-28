//! Tests for catalog-only `ALTER TABLE ... ADD COLUMN` without rewriting rows.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock};

use super::ddl::{REWRITE_ON_ADD, SCAN_ALL_ON_DDL};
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

struct ScanAllGuard(bool);

impl ScanAllGuard {
    fn set(scan_all: bool) -> Self {
        let prev = SCAN_ALL_ON_DDL.replace(scan_all);
        Self(prev)
    }
}

impl Drop for ScanAllGuard {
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

/// Compare catalog-default `ADD COLUMN` against forced rewrite under random DDL (constant/STABLE
/// defaults, SET/DROP DEFAULT, ALTER TYPE on both the missing column and another column, DROP
/// COLUMN, TRUNCATE), DML, savepoints, queries, and branch diffs.
#[test]
fn catalog_default_matches_rewrite_under_random_workload() {
    let mut fast_total_keys = 0usize;
    let mut rewrite_total_keys = 0usize;

    for seed in 0..8u64 {
        let mut rng = Rng(seed + 707, 1);
        let setup = "
            CREATE TABLE p (id INT PRIMARY KEY, label TEXT);
            INSERT INTO p VALUES (1, 'one'), (2, 'two'), (3, 'three');
            CREATE TABLE t (id INT PRIMARY KEY, a INT, note VARCHAR(40));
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
        let mut next_con = 0usize;
        let mut next_id = 21i64;
        let mut in_tx = false;
        let mut has_sp = false;
        let mut has_pk = true;
        let mut added_cols: Vec<(String, &'static str)> = Vec::new();
        let mut tx_snapshot_cols = added_cols.clone();
        let mut sp_snapshot_cols = added_cols.clone();
        let mut tx_snapshot_pk = has_pk;
        let mut sp_snapshot_pk = has_pk;
        let mut note_is_text = false;
        let mut tx_snapshot_note = note_is_text;
        let mut sp_snapshot_note = note_is_text;
        let mut changed_default = false;
        let mut tx_snapshot_cd = changed_default;
        let mut sp_snapshot_cd = changed_default;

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

        for _step in 0..90 {
            let roll = rng.below(100);
            let sql = if roll < 20 {
                let cname = format!("d{next_col}");
                next_col += 1;
                let (ty, clause) = match rng.below(12) {
                    0 => ("BOOL", " NOT NULL DEFAULT true"),
                    1 => ("INT", " NOT NULL DEFAULT 7"),
                    2 => ("TEXT", " NOT NULL DEFAULT 'def'"),
                    3 => ("NUMERIC(10, 2)", " NOT NULL DEFAULT 12.30"),
                    4 => ("JSONB", " NOT NULL DEFAULT '{\"k\":1}'::jsonb"),
                    5 => ("BYTEA", " DEFAULT '\\xdeadbeef'::bytea"),
                    6 => ("INT[]", " DEFAULT ARRAY[1, 2]"),
                    7 => ("INT", " NOT NULL DEFAULT 1 REFERENCES p (id)"),
                    8 => ("INT", " NOT NULL DEFAULT 5 CHECK (true)"),
                    9 => ("INT", " NOT NULL DEFAULT 5 CHECK (false)"),
                    10 => ("INT", " DEFAULT 1 UNIQUE"),
                    _ => ("TEXT", " DEFAULT repeat('z', 1200)"),
                };
                let stmt = format!("ALTER TABLE t ADD COLUMN {cname} {ty}{clause}");
                if exec_both(&stmt).is_ok() {
                    added_cols.push((cname, ty));
                }
                continue;
            } else if roll < 25 && !added_cols.is_empty() {
                // SET DEFAULT / DROP DEFAULT (must not alter existing short rows' missing value)
                let idx = rng.below(added_cols.len() as u64) as usize;
                let (cname, ty) = &added_cols[idx];
                let stmt = match (*ty, rng.below(2)) {
                    ("INT", 0) => format!("ALTER TABLE t ALTER COLUMN {cname} SET DEFAULT 2"),
                    ("BOOL", 0) => format!("ALTER TABLE t ALTER COLUMN {cname} SET DEFAULT false"),
                    ("TEXT", 0) => {
                        format!("ALTER TABLE t ALTER COLUMN {cname} SET DEFAULT 'changed'")
                    }
                    _ => format!("ALTER TABLE t ALTER COLUMN {cname} DROP DEFAULT"),
                };
                if exec_both(&stmt).is_ok() {
                    changed_default = true;
                }
                continue;
            } else if roll < 31 && !added_cols.is_empty() {
                // SET NOT NULL / DROP NOT NULL, CHECK, and ADD UNIQUE on missing columns
                let idx = rng.below(added_cols.len() as u64) as usize;
                let (cname, ty) = &added_cols[idx];
                let con = next_con;
                next_con += 1;
                match rng.below(5) {
                    0 => format!("ALTER TABLE t ALTER COLUMN {cname} SET NOT NULL"),
                    1 => format!("ALTER TABLE t ALTER COLUMN {cname} DROP NOT NULL"),
                    2 if *ty == "INT" || *ty == "BIGINT" || *ty == "SMALLINT" => {
                        format!("ALTER TABLE t ADD CONSTRAINT chk_{con} CHECK ({cname} > 0)")
                    }
                    3 => format!(
                        "ALTER TABLE t ADD CONSTRAINT chk_{con} CHECK ({cname} IS NOT NULL)"
                    ),
                    _ if *ty == "INT" || *ty == "BIGINT" || *ty == "TEXT" => {
                        if rng.below(2) == 0 {
                            format!("ALTER TABLE t ADD CONSTRAINT uq_{con} UNIQUE (id, {cname})")
                        } else {
                            format!("ALTER TABLE t ADD CONSTRAINT uq_{con} UNIQUE ({cname})")
                        }
                    }
                    _ => continue,
                }
            } else if roll < 35 && !in_tx {
                // DROP PRIMARY KEY and ADD PRIMARY KEY (normal and DEFERRABLE)
                if has_pk {
                    if exec_both("ALTER TABLE t DROP CONSTRAINT t_pkey").is_ok() {
                        has_pk = false;
                    }
                } else {
                    let stmt = if rng.below(2) == 0 {
                        "ALTER TABLE t ADD PRIMARY KEY (id)"
                    } else {
                        "ALTER TABLE t ADD PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED"
                    };
                    if exec_both(stmt).is_ok() {
                        has_pk = true;
                    }
                }
                continue;
            } else if roll < 42 && !added_cols.is_empty() {
                // ALTER TYPE with and without rewrite (identity widening, stream validate, rewrite)
                if !note_is_text && rng.below(3) == 0 {
                    if exec_both("ALTER TABLE t ALTER COLUMN note TYPE TEXT").is_ok() {
                        note_is_text = true;
                    }
                    continue;
                }
                let idx = rng.below(added_cols.len() as u64) as usize;
                let (cname, ty) = added_cols[idx].clone();
                let target = match ty {
                    "INT" => match rng.below(3) {
                        0 => Some(("BIGINT", "BIGINT")),
                        1 => Some(("SMALLINT", "SMALLINT")),
                        _ => Some(("TEXT", "TEXT")),
                    },
                    "NUMERIC(10, 2)" => Some(("NUMERIC(10, 4)", "NUMERIC(10, 4)")),
                    _ => None,
                };
                if let Some((new_ty, sql_ty)) = target {
                    let stmt = format!("ALTER TABLE t ALTER COLUMN {cname} TYPE {sql_ty}");
                    if exec_both(&stmt).is_ok() {
                        added_cols[idx] = (cname, new_ty);
                    }
                }
                continue;
            } else if roll < 47 && !added_cols.is_empty() {
                let idx = rng.below(added_cols.len() as u64) as usize;
                let (cname, old_ty) = added_cols[idx].clone();
                if rng.below(2) == 0 {
                    let (new_ty, def) = if old_ty == "TEXT" {
                        ("INT", "42")
                    } else {
                        ("TEXT", "'readded'")
                    };
                    let stmt = format!(
                        "ALTER TABLE t DROP COLUMN {cname}, ADD COLUMN {cname} {new_ty} DEFAULT {def}"
                    );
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
            } else if roll < 57 {
                let id = next_id;
                next_id += 1;
                format!(
                    "INSERT INTO t (id, a, note) VALUES ({id}, {}, 'ins{id}')",
                    id * 3
                )
            } else if roll < 68 {
                let id = (rng.below(next_id as u64) + 1) as i64;
                if added_cols.is_empty() || rng.below(2) == 0 {
                    format!("UPDATE t SET a = a + 1 WHERE id = {id}")
                } else {
                    let (cname, ty) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                    let val = match *ty {
                        "BOOL" => "false".to_string(),
                        "INT" | "BIGINT" | "SMALLINT" => ((rng.below(3) + 1) as i64).to_string(),
                        "NUMERIC(10, 2)" => "99.50".to_string(),
                        "NUMERIC(10, 4)" => "99.5000".to_string(),
                        "JSONB" => "'{\"u\":2}'::jsonb".to_string(),
                        "BYTEA" => "'\\x0102'::bytea".to_string(),
                        "INT[]" => "ARRAY[9]".to_string(),
                        _ => format!("'u{id}'"),
                    };
                    format!("UPDATE t SET {cname} = {val} WHERE id = {id}")
                }
            } else if roll < 73 {
                let id = (rng.below(next_id as u64) + 1) as i64;
                format!("DELETE FROM t WHERE id = {id}")
            } else if roll < 82 {
                if !in_tx {
                    if exec_both("BEGIN").is_ok() {
                        in_tx = true;
                        has_sp = false;
                        tx_snapshot_cols = added_cols.clone();
                        tx_snapshot_pk = has_pk;
                        tx_snapshot_note = note_is_text;
                        tx_snapshot_cd = changed_default;
                    }
                } else if !has_sp && rng.below(2) == 0 {
                    if exec_both("SAVEPOINT sp1").is_ok() {
                        has_sp = true;
                        sp_snapshot_cols = added_cols.clone();
                        sp_snapshot_pk = has_pk;
                        sp_snapshot_note = note_is_text;
                        sp_snapshot_cd = changed_default;
                    }
                } else if has_sp && rng.below(2) == 0 {
                    if exec_both("ROLLBACK TO sp1").is_ok() {
                        added_cols = sp_snapshot_cols.clone();
                        has_pk = sp_snapshot_pk;
                        note_is_text = sp_snapshot_note;
                        changed_default = sp_snapshot_cd;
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
                    has_pk = tx_snapshot_pk;
                    note_is_text = tx_snapshot_note;
                    changed_default = tx_snapshot_cd;
                }
                continue;
            } else if roll < 87 && !added_cols.is_empty() && !in_tx {
                let (cname, ty) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                if *ty == "INT" || *ty == "TEXT" || *ty == "BOOL" {
                    format!("CREATE INDEX IF NOT EXISTS idx_{cname} ON t ({cname})")
                } else {
                    continue;
                }
            } else {
                match rng.below(6) {
                    0 => "SELECT * FROM t ORDER BY id".to_string(),
                    1 if !added_cols.is_empty() => {
                        let (cname, _) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                        format!("SELECT count(*), count({cname}) FROM t")
                    }
                    2 if !added_cols.is_empty() => {
                        let (cname, _) = &added_cols[rng.below(added_cols.len() as u64) as usize];
                        format!("SELECT id, {cname} FROM t ORDER BY {cname}, id LIMIT 5")
                    }
                    3 => "SELECT a % 3, count(*) FROM t GROUP BY a % 3 ORDER BY 1".to_string(),
                    4 => "SELECT t.id, p.label FROM t LEFT JOIN p ON p.id = t.a / 10 ORDER BY t.id LIMIT 10".to_string(),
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
            fast_fwd.schema, rew_fwd.schema,
            "seed={seed} forward schema diff mismatch"
        );
        let fast_rev = branch_diff(&fast_st, "main", "before", opts).unwrap();
        let rew_rev = branch_diff(&rew_st, "main", "before", opts).unwrap();
        assert_eq!(
            fast_rev.schema, rew_rev.schema,
            "seed={seed} reverse schema diff mismatch"
        );
        // After `SET/DROP DEFAULT`, `REWRITE_ON_ADD` loses the original default so `diff.rs`
        // reports untouched rows as modified, whereas `missing_value` remembers the original
        // value and keeps untouched rows out of the diff.
        if !changed_default {
            assert_eq!(
                fast_fwd, rew_fwd,
                "seed={seed} forward branch diff mismatch"
            );
            assert_eq!(
                fast_rev, rew_rev,
                "seed={seed} reverse branch diff mismatch"
            );
        } else {
            let counts = |d: &crate::diff::BranchDiff| -> Vec<(String, u64, u64)> {
                d.tables
                    .iter()
                    .map(|t| (t.name.clone(), t.added, t.removed))
                    .collect()
            };
            assert_eq!(counts(&fast_fwd), counts(&rew_fwd));
            assert_eq!(counts(&fast_rev), counts(&rew_rev));
        }

        fast_total_keys += fast_w.load(Ordering::Relaxed);
        rewrite_total_keys += rew_w.load(Ordering::Relaxed);
    }

    assert!(
        fast_total_keys < rewrite_total_keys,
        "expected catalog-default ({fast_total_keys}) to write fewer keys than rewrite ({rewrite_total_keys})"
    );
}

#[test]
fn catalog_default_lifecycle_and_edge_cases() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");

    let raw_catalog = |st: &KvistStore, name: &str| -> String {
        let key = table_catalog_key_in_schema("public", name);
        let raw = st
            .read_branch("main")
            .unwrap()
            .kv_get(&key)
            .unwrap()
            .unwrap();
        String::from_utf8(raw).unwrap()
    };

    // 1. Empty table does NOT write `missing` or `"stored_columns"`.
    run(
        &mut s,
        "CREATE TABLE empty_t (id INT PRIMARY KEY);
         ALTER TABLE empty_t ADD COLUMN active BOOL NOT NULL DEFAULT true;",
    );
    let empty_json = raw_catalog(&st, "empty_t");
    assert!(empty_json.contains("\"columns\""));
    assert!(!empty_json.contains("\"stored_columns\""));
    assert!(!empty_json.contains("\"min_version\""));

    // 2. Same transaction: rows inserted BEFORE ALTER, SAVEPOINT around ALTER + ROLLBACK TO,
    //    then two ALTERs with defaults one after the other, then DROP of the first of the two.
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR(20));
         INSERT INTO t VALUES (1, 'one');
         BEGIN;
         INSERT INTO t VALUES (2, 'two');
         SAVEPOINT sp;
         ALTER TABLE t ADD COLUMN rolled INT NOT NULL DEFAULT 999;
         ROLLBACK TO sp;
         ALTER TABLE t ADD COLUMN d1 INT NOT NULL DEFAULT 10;
         ALTER TABLE t ADD COLUMN d2 TEXT NOT NULL DEFAULT 'hi';
         COMMIT;",
    );
    assert_eq!(
        s.execute_sql("SELECT rolled FROM t")
            .unwrap_err()
            .sqlstate(),
        "42703"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id, a, d1, d2 FROM t ORDER BY id"),
        "1|one|10|hi\n2|two|10|hi"
    );
    let cat_json = raw_catalog(&st, "t");
    assert!(cat_json.contains("\"stored_columns\""));
    assert!(cat_json.contains("\"min_version\":2"));

    // 3. SET DEFAULT / DROP DEFAULT does not change existing short rows' missing value.
    run(
        &mut s,
        "ALTER TABLE t ALTER COLUMN d1 SET DEFAULT 55;
         ALTER TABLE t ALTER COLUMN d2 DROP NOT NULL;
         ALTER TABLE t ALTER COLUMN d2 DROP DEFAULT;
         INSERT INTO t (id, a) VALUES (3, 'three');",
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id, a, d1, d2 FROM t ORDER BY id"),
        "1|one|10|hi\n2|two|10|hi\n3|three|55|~"
    );

    // 4. `missing` + later `ALTER COLUMN ... TYPE` of ANOTHER column without a rewrite:
    //    rows 1 and 2 stay width 2 on disk, `d1` and `d2` keep their `missing` values.
    run(&mut s, "ALTER TABLE t ALTER COLUMN a TYPE TEXT");
    let tbl = load_table(&st.read_branch("main").unwrap(), "t")
        .unwrap()
        .unwrap();
    let raw_row_1 = st
        .read_branch("main")
        .unwrap()
        .kv_get(&encode_row_key(tbl.id, &[Value::Int64(1)]))
        .unwrap()
        .unwrap();
    assert_eq!(u16::from_le_bytes([raw_row_1[0], raw_row_1[1]]), 2);
    assert_eq!(
        rows_text(&mut s, "SELECT id, a, d1, d2 FROM t ORDER BY id"),
        "1|one|10|hi\n2|two|10|hi\n3|three|55|~"
    );

    // Also ALTER TYPE on `d1` itself without rewrite (INT -> BIGINT) preserves `missing`.
    run(&mut s, "ALTER TABLE t ALTER COLUMN d1 TYPE BIGINT");
    assert_eq!(
        rows_text(&mut s, "SELECT id, d1, d2 FROM t ORDER BY id"),
        "1|10|hi\n2|10|hi\n3|55|~"
    );

    // 5. DROP COLUMN of the first of the two missing columns rewrites all rows and clears `missing`.
    run(&mut s, "ALTER TABLE t DROP COLUMN d1");
    assert_eq!(
        rows_text(&mut s, "SELECT id, a, d2 FROM t ORDER BY id"),
        "1|one|hi\n2|two|hi\n3|three|~"
    );
    let after_drop = raw_catalog(&st, "t");
    assert!(after_drop.contains("\"columns\""));
    assert!(!after_drop.contains("\"stored_columns\""));
    assert!(!after_drop.contains("\"min_version\""));

    // 6. CREATE TABLE LIKE strips `missing`, and TRUNCATE clears `missing`.
    run(
        &mut s,
        "ALTER TABLE t ADD COLUMN flag BOOL NOT NULL DEFAULT true;
         CREATE TABLE t_copy (LIKE t INCLUDING ALL);
         TRUNCATE TABLE t;",
    );
    assert!(!raw_catalog(&st, "t_copy").contains("\"stored_columns\""));
    assert!(!raw_catalog(&st, "t").contains("\"stored_columns\""));
    assert!(!raw_catalog(&st, "t").contains("\"min_version\""));

    // 7. ALTER TYPE on a column whose `missing` cannot convert after all rows were updated to NULL.
    run(
        &mut s,
        "CREATE TABLE coerce_t (id INT PRIMARY KEY);
         INSERT INTO coerce_t VALUES (1);
         ALTER TABLE coerce_t ADD COLUMN x INT DEFAULT 42;
         ALTER TABLE coerce_t ALTER COLUMN x DROP DEFAULT;
         UPDATE coerce_t SET x = NULL WHERE id = 1;
         ALTER TABLE coerce_t ALTER COLUMN x TYPE DATE;",
    );
    assert_eq!(rows_text(&mut s, "SELECT id, x FROM coerce_t"), "1|~");
    assert!(!raw_catalog(&st, "coerce_t").contains("\"stored_columns\""));

    // 8. Non-eligible defaults fall back to rewrite and do NOT set `missing`:
    //    > 1 KB default, ENUM, COMPOSITE, UNIQUE, volatile (`random()`).
    run(
        &mut s,
        "CREATE TYPE mood AS ENUM ('happy', 'sad');
         CREATE TYPE pair AS (x INT, y INT);
         CREATE TABLE fb (id INT PRIMARY KEY);
         INSERT INTO fb VALUES (1);
         ALTER TABLE fb ADD COLUMN big TEXT DEFAULT repeat('x', 1100);
         ALTER TABLE fb ADD COLUMN m mood DEFAULT 'happy';
         ALTER TABLE fb ADD COLUMN pr pair DEFAULT ROW(1, 2)::pair;
         ALTER TABLE fb ADD COLUMN u INT DEFAULT 5 UNIQUE;
         ALTER TABLE fb ADD COLUMN r DOUBLE PRECISION DEFAULT random();",
    );
    assert!(!raw_catalog(&st, "fb").contains("\"stored_columns\""));
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, length(big), m, (pr).x, u, r IS NOT NULL FROM fb"
        ),
        "1|1100|happy|1|5|t"
    );

    // 9. Single-col CHECK, multi-col CHECK, single-col FK, and REPEATABLE READ snapshot before ALTER.
    run(
        &mut s,
        "CREATE TABLE parents (id INT PRIMARY KEY);
         INSERT INTO parents VALUES (1), (2);
         CREATE TABLE kids (id INT PRIMARY KEY, a INT);
         INSERT INTO kids VALUES (1, 10), (2, 20);",
    );
    assert_eq!(
        s.execute_sql("ALTER TABLE kids ADD COLUMN bad INT DEFAULT -1 CHECK (bad > 0)")
            .unwrap_err()
            .sqlstate(),
        "23514"
    );
    assert_eq!(
        s.execute_sql("ALTER TABLE kids ADD COLUMN bad_fk INT DEFAULT 99 REFERENCES parents(id)")
            .unwrap_err()
            .sqlstate(),
        "23503"
    );
    assert_eq!(
        s.execute_sql("ALTER TABLE kids ADD COLUMN bad_mc INT DEFAULT 15 CHECK (bad_mc > a)")
            .unwrap_err()
            .sqlstate(),
        "23514"
    );

    // REPEATABLE READ snapshot taken BEFORE ALTER sees old schema and gets 40001 on write.
    let mut rr = Session::new(st.clone(), "main");
    run(
        &mut rr,
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT id, a FROM kids ORDER BY id",
    );
    run(
        &mut s,
        "ALTER TABLE kids ADD COLUMN pid INT NOT NULL DEFAULT 1 REFERENCES parents(id) ON DELETE RESTRICT;
         ALTER TABLE kids ADD COLUMN ok INT NOT NULL DEFAULT 30 CHECK (ok > a);",
    );
    assert_eq!(
        rows_text(&mut rr, "SELECT * FROM kids ORDER BY id"),
        "1|10\n2|20"
    );
    assert_eq!(
        rr.execute_sql("INSERT INTO kids (id, a) VALUES (3, 30); COMMIT")
            .unwrap_err()
            .sqlstate(),
        "40001"
    );
    run(&mut rr, "ROLLBACK");

    // FK parent DELETE must see short rows' `missing` default = 1 (RESTRICT -> 23001).
    assert_eq!(
        s.execute_sql("DELETE FROM parents WHERE id = 1")
            .unwrap_err()
            .sqlstate(),
        "23001"
    );
    run(&mut s, "DELETE FROM parents WHERE id = 2");

    // 10. All reader paths return catalog default on short rows (indexes created later + UPDATE/DELETE,
    //     LazyFilter, Top-K, GROUP BY, IN/EXISTS, streamed scan, COPY, triggers, DEFAULT now()).
    run(
        &mut s,
        "CREATE TABLE r (id INT PRIMARY KEY, grp INT, pad TEXT);
         INSERT INTO r SELECT g, g % 3, repeat('p', 120) FROM generate_series(1, 300) g;
         ALTER TABLE r ADD COLUMN tag INT NOT NULL DEFAULT 7;
         ALTER TABLE r ADD COLUMN label TEXT NOT NULL DEFAULT 'def';
         ALTER TABLE r ADD COLUMN j JSONB NOT NULL DEFAULT '{\"k\":1}'::jsonb;
         ALTER TABLE r ADD COLUMN ts TIMESTAMPTZ NOT NULL DEFAULT now();
         CREATE INDEX r_tag ON r (tag);
         CREATE INDEX r_j ON r USING gin (j);
         UPDATE r SET tag = 99, label = 'upd', j = '{\"k\":2}'::jsonb WHERE id = 1;
         DELETE FROM r WHERE id = 2;",
    );
    assert_eq!(
        rows_text(&mut s, "SELECT count(*) FROM r WHERE tag = 7"),
        "298"
    );
    assert_eq!(rows_text(&mut s, "SELECT id FROM r WHERE tag = 99"), "1");
    assert_eq!(
        rows_text(&mut s, "SELECT count(*) FROM r WHERE j @> '{\"k\":1}'"),
        "298"
    );
    assert_eq!(rows_text(&mut s, "SELECT count(DISTINCT ts) FROM r"), "1");
    assert_eq!(
        rows_text(&mut s, "SELECT id, tag, label FROM r ORDER BY id LIMIT 3"),
        "1|99|upd\n3|7|def\n4|7|def"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT grp, sum(tag) FROM r GROUP BY grp ORDER BY grp"
        ),
        "0|700\n1|792\n2|693"
    );

    // 11. Pages written do not scale with rows for catalog-default ADD COLUMN.
    let (_r100, w100, k100) = measure_alter(
        100,
        "ALTER TABLE t ADD COLUMN active BOOL NOT NULL DEFAULT true CHECK (active)",
        false,
        None,
    );
    let (_r10k, w10k, k10k) = measure_alter(
        10_000,
        "ALTER TABLE t ADD COLUMN active BOOL NOT NULL DEFAULT true CHECK (active)",
        false,
        None,
    );
    assert_eq!(k100, 1);
    assert_eq!(k10k, 1);
    assert!(
        w10k <= w100 + 3,
        "catalog-default pages written grew with rows: 100->{w100}, 10k->{w10k}"
    );
}

#[test]
fn catalog_default_branch_merge_and_truncate_rollback() {
    // (a1) Branch `feat` does ADD COLUMN ... DEFAULT while `main` gets new rows; merge `feat` -> `main`.
    let st = store();
    let mut main_s = Session::new(st.clone(), "main");
    run(
        &mut main_s,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT);
         INSERT INTO t VALUES (1, 10);",
    );
    st.create_branch("feat", "main").unwrap();
    run(&mut main_s, "INSERT INTO t VALUES (2, 20), (3, 30);");
    let mut feat_s = Session::new(st.clone(), "feat");
    run(
        &mut feat_s,
        "ALTER TABLE t ADD COLUMN active BOOL NOT NULL DEFAULT true;
         ALTER TABLE t ADD COLUMN tag TEXT NOT NULL DEFAULT 'from-feat';",
    );
    st.merge_branch("feat", "main", kvist_store::MergeStrategy::AbortOnConflict)
        .unwrap();
    assert_eq!(
        rows_text(&mut main_s, "SELECT id, v, active, tag FROM t ORDER BY id"),
        "1|10|t|from-feat\n2|20|t|from-feat\n3|30|t|from-feat"
    );

    // (a2) Reverse: `main` does ADD COLUMN ... DEFAULT while `feat2` gets new rows; merge `feat2` -> `main`.
    run(
        &mut main_s,
        "CREATE TABLE t2 (id INT PRIMARY KEY, v INT);
         INSERT INTO t2 VALUES (1, 10);",
    );
    st.create_branch("feat2", "main").unwrap();
    run(
        &mut main_s,
        "ALTER TABLE t2 ADD COLUMN label TEXT NOT NULL DEFAULT 'from-main';",
    );
    let mut feat2_s = Session::new(st.clone(), "feat2");
    run(&mut feat2_s, "INSERT INTO t2 VALUES (2, 20), (3, 30);");
    st.merge_branch("feat2", "main", kvist_store::MergeStrategy::AbortOnConflict)
        .unwrap();
    assert_eq!(
        rows_text(&mut main_s, "SELECT id, v, label FROM t2 ORDER BY id"),
        "1|10|from-main\n2|20|from-main\n3|30|from-main"
    );

    // (b) TRUNCATE in a rolled-back transaction keeps both rows and the catalog default.
    run(
        &mut main_s,
        "BEGIN;
         TRUNCATE TABLE t2;
         ROLLBACK;",
    );
    assert_eq!(
        rows_text(&mut main_s, "SELECT id, v, label FROM t2 ORDER BY id"),
        "1|10|from-main\n2|20|from-main\n3|30|from-main"
    );
    let key = table_catalog_key_in_schema("public", "t2");
    let raw = String::from_utf8(
        st.read_branch("main")
            .unwrap()
            .kv_get(&key)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert!(raw.contains("\"stored_columns\""));
    assert!(raw.contains("\"min_version\":2"));
}

#[test]
fn catalog_default_with_streamed_ddl_and_parallel_pk() {
    let raw_catalog = |st: &KvistStore, name: &str| -> String {
        let key = table_catalog_key_in_schema("public", name);
        let raw = st
            .read_branch("main")
            .unwrap()
            .kv_get(&key)
            .unwrap()
            .unwrap();
        String::from_utf8(raw).unwrap()
    };

    // 1. #403 RowDecoder::is_null & streamed SET NOT NULL / CHECK / ALTER TYPE fast paths,
    //    verified under both streaming (`SCAN_ALL_ON_DDL = false`) and `table_rows` (`true`).
    for scan_all in [false, true] {
        let _sg = ScanAllGuard::set(scan_all);
        let st = store();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            "CREATE TABLE s1 (id INT PRIMARY KEY, a VARCHAR(20), pad TEXT);
             INSERT INTO s1 SELECT g, 'v' || g, repeat('x', CASE WHEN g % 5 = 0 THEN 12000 ELSE 10 END)
             FROM generate_series(1, 200) g;
             ALTER TABLE s1 ADD COLUMN d INT DEFAULT 42;
             ALTER TABLE s1 ADD COLUMN n INT DEFAULT NULL;",
        );
        // Direct check of RowDecoder::is_null on a short row with non-null `missing` vs NULL.
        let tbl = load_table(&st.read_branch("main").unwrap(), "s1")
            .unwrap()
            .unwrap();
        let dec = RowDecoder::new(&tbl);
        let raw_1 = st
            .read_branch("main")
            .unwrap()
            .kv_get(&encode_row_key(tbl.id, &[Value::Int64(1)]))
            .unwrap()
            .unwrap();
        assert!(!dec.is_null(&raw_1, 3).unwrap());
        assert!(dec.is_null(&raw_1, 4).unwrap());

        // SET NOT NULL on non-null `missing` succeeds; on NULL-missing fails with 23502.
        run(&mut s, "ALTER TABLE s1 ALTER COLUMN d SET NOT NULL");
        assert_eq!(
            s.execute_sql("ALTER TABLE s1 ALTER COLUMN n SET NOT NULL")
                .unwrap_err()
                .sqlstate(),
            "23502"
        );
        // Streamed CHECK validation on `missing` column (pass and fail).
        run(&mut s, "ALTER TABLE s1 ADD CONSTRAINT d_pos CHECK (d > 0)");
        assert_eq!(
            s.execute_sql("ALTER TABLE s1 ADD CONSTRAINT d_big CHECK (d > 100)")
                .unwrap_err()
                .sqlstate(),
            "23514"
        );
        // Identity widening on ANOTHER column (`a`: VARCHAR(20) -> TEXT) preserves `d.missing`.
        run(&mut s, "ALTER TABLE s1 ALTER COLUMN a TYPE TEXT");
        assert!(raw_catalog(&st, "s1").contains("\"stored_columns\""));
        assert_eq!(
            rows_text(&mut s, "SELECT count(*), min(d), max(d) FROM s1"),
            "200|42|42"
        );
        // Identity widening on `d` itself (INT -> BIGINT) preserves `d.missing`.
        run(&mut s, "ALTER TABLE s1 ALTER COLUMN d TYPE BIGINT");
        assert!(raw_catalog(&st, "s1").contains("\"stored_columns\""));
        assert_eq!(
            rows_text(&mut s, "SELECT count(*), min(d), max(d) FROM s1"),
            "200|42|42"
        );
        // Streaming one-column narrowing (BIGINT -> SMALLINT): succeeds when `missing` fits (42),
        // fails with 22003 when `missing` overflows SMALLINT.
        run(&mut s, "ALTER TABLE s1 ALTER COLUMN d TYPE SMALLINT");
        assert!(raw_catalog(&st, "s1").contains("\"stored_columns\""));
        assert_eq!(
            rows_text(&mut s, "SELECT count(*), min(d) FROM s1"),
            "200|42"
        );
        run(&mut s, "ALTER TABLE s1 ADD COLUMN big_d INT DEFAULT 100000");
        assert_eq!(
            s.execute_sql("ALTER TABLE s1 ALTER COLUMN big_d TYPE SMALLINT")
                .unwrap_err()
                .sqlstate(),
            "22003"
        );
        // NUMERIC(10, 2) -> NUMERIC(10, 4) changes encoded bytes -> rewrites & clears `missing`.
        run(
            &mut s,
            "ALTER TABLE s1 ADD COLUMN price NUMERIC(10, 2) DEFAULT 1.50;
             ALTER TABLE s1 ALTER COLUMN price TYPE NUMERIC(10, 4);",
        );
        assert!(!raw_catalog(&st, "s1").contains("\"stored_columns\""));
        assert_eq!(
            rows_text(&mut s, "SELECT min(price), max(price), min(d) FROM s1"),
            "1.5000|1.5000|42"
        );
    }

    // 2. #404 ADD PRIMARY KEY (fast rekey, DEFERRABLE, small-table/indexed, PK on added column)
    //    plus Columns::shorten on large overflow rows (>12 KB) reading ONLY a missing column.
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    run(
        &mut s,
        "CREATE TABLE pk_fast (id INT, pad TEXT);
         INSERT INTO pk_fast SELECT g, repeat('p', CASE WHEN g % 10 = 0 THEN 12000 ELSE 20 END)
         FROM generate_series(1, 2000) g;
         ALTER TABLE pk_fast ADD COLUMN flag BOOL NOT NULL DEFAULT true;
         ALTER TABLE pk_fast ADD COLUMN tag INT NOT NULL DEFAULT 7;",
    );
    // Fast parallel rekey copies raw short row bytes -> `missing` MUST remain in catalog!
    run(&mut s, "ALTER TABLE pk_fast ADD PRIMARY KEY (id)");
    assert!(raw_catalog(&st, "pk_fast").contains("\"stored_columns\""));
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*), count(*) FILTER (WHERE flag), sum(tag) FROM pk_fast"
        ),
        "2000|2000|14000"
    );
    // Querying ONLY the missing column on large overflow rows (Columns::shorten end == 0).
    assert_eq!(rows_text(&mut s, "SELECT sum(tag) FROM pk_fast"), "14000");
    // ADD UNIQUE on a missing column with >1 row must detect duplicates (23505).
    assert_eq!(
        s.execute_sql("ALTER TABLE pk_fast ADD UNIQUE (tag)")
            .unwrap_err()
            .sqlstate(),
        "23505"
    );

    // DEFERRABLE PK also keeps rows short -> `missing` MUST remain in catalog!
    run(
        &mut s,
        "CREATE TABLE pk_def (id INT, pad TEXT);
         INSERT INTO pk_def SELECT g, repeat('q', CASE WHEN g % 10 = 0 THEN 12000 ELSE 20 END)
         FROM generate_series(1, 2000) g;
         ALTER TABLE pk_def ADD COLUMN tag INT NOT NULL DEFAULT 9;
         ALTER TABLE pk_def ADD PRIMARY KEY (id) DEFERRABLE INITIALLY DEFERRED;",
    );
    assert!(raw_catalog(&st, "pk_def").contains("\"stored_columns\""));
    assert_eq!(
        rows_text(&mut s, "SELECT count(*), sum(tag) FROM pk_def"),
        "2000|18000"
    );

    // Small-table PK (with existing index -> full rewrite) and ADD COLUMN ... PRIMARY KEY
    // both rewrite rows at full width and clear `missing`.
    run(
        &mut s,
        "CREATE TABLE pk_small (id INT, v INT);
         CREATE INDEX pk_small_v ON pk_small (v);
         INSERT INTO pk_small VALUES (1, 10), (2, 20);
         ALTER TABLE pk_small ADD COLUMN tag INT NOT NULL DEFAULT 5;
         ALTER TABLE pk_small ADD PRIMARY KEY (id);",
    );
    assert!(!raw_catalog(&st, "pk_small").contains("\"stored_columns\""));
    assert_eq!(
        rows_text(&mut s, "SELECT id, tag FROM pk_small ORDER BY id"),
        "1|5\n2|5"
    );

    run(
        &mut s,
        "CREATE TABLE pk_addcol (v INT);
         INSERT INTO pk_addcol VALUES (10);
         ALTER TABLE pk_addcol ADD COLUMN tag INT NOT NULL DEFAULT 3;
         ALTER TABLE pk_addcol ADD COLUMN id INT DEFAULT 1 PRIMARY KEY;",
    );
    assert!(!raw_catalog(&st, "pk_addcol").contains("\"stored_columns\""));
    assert_eq!(
        rows_text(&mut s, "SELECT v, tag, id FROM pk_addcol"),
        "10|3|1"
    );

    // 3. #409 streamed ADD / VALIDATE FOREIGN KEY on a child column with a catalog default
    //    AND referencing a parent column with a catalog default (both streaming & full scan).
    for scan_all in [false, true] {
        let _sg = ScanAllGuard::set(scan_all);
        let st = store();
        let mut s = Session::new(st.clone(), "main");
        run(
            &mut s,
            "CREATE TABLE fk_parent (id INT PRIMARY KEY);
             INSERT INTO fk_parent VALUES (1), (2);
             CREATE TABLE fk_child (id INT PRIMARY KEY, pad TEXT);
             INSERT INTO fk_child SELECT g, repeat('f', CASE WHEN g % 10 = 0 THEN 12000 ELSE 16 END)
             FROM generate_series(1, 200) g;
             ALTER TABLE fk_child ADD COLUMN pid INT NOT NULL DEFAULT 1;
             ALTER TABLE fk_child ADD COLUMN bad_pid INT NOT NULL DEFAULT 99;",
        );
        // ADD FOREIGN KEY on child column with catalog default: valid (1) passes, invalid (99) fails 23503.
        run(
            &mut s,
            "ALTER TABLE fk_child ADD CONSTRAINT fk_pid FOREIGN KEY (pid) REFERENCES fk_parent (id) ON DELETE RESTRICT",
        );
        assert_eq!(
            s.execute_sql(
                "ALTER TABLE fk_child ADD CONSTRAINT fk_bad FOREIGN KEY (bad_pid) REFERENCES fk_parent (id)"
            )
            .unwrap_err()
            .sqlstate(),
            "23503"
        );
        // NOT VALID + VALIDATE CONSTRAINT on child column with catalog default (pass & fail).
        run(
            &mut s,
            "ALTER TABLE fk_child ADD CONSTRAINT fk_pid_nv FOREIGN KEY (pid) REFERENCES fk_parent (id) NOT VALID;
             ALTER TABLE fk_child VALIDATE CONSTRAINT fk_pid_nv;
             ALTER TABLE fk_child ADD CONSTRAINT fk_bad_nv FOREIGN KEY (bad_pid) REFERENCES fk_parent (id) NOT VALID;",
        );
        assert_eq!(
            s.execute_sql("ALTER TABLE fk_child VALIDATE CONSTRAINT fk_bad_nv")
                .unwrap_err()
                .sqlstate(),
            "23503"
        );
        // Deleting referenced parent 1 must fail RESTRICT (23001); unreferenced parent 2 succeeds.
        assert_eq!(
            s.execute_sql("DELETE FROM fk_parent WHERE id = 1")
                .unwrap_err()
                .sqlstate(),
            "23001"
        );
        run(&mut s, "DELETE FROM fk_parent WHERE id = 2");

        // Parent column itself has a catalog default (`missing`), indexed by UNIQUE / PK on short row:
        // ADD FOREIGN KEY and VALIDATE CONSTRAINT from child referencing that parent column!
        run(
            &mut s,
            "CREATE TABLE p_def (id INT);
             INSERT INTO p_def VALUES (1);
             ALTER TABLE p_def ADD COLUMN code INT NOT NULL DEFAULT 77;
             ALTER TABLE p_def ADD CONSTRAINT p_def_code_uq UNIQUE (code);
             CREATE TABLE c_def (id INT PRIMARY KEY, pad TEXT);
             INSERT INTO c_def SELECT g, repeat('c', CASE WHEN g % 10 = 0 THEN 12000 ELSE 16 END)
             FROM generate_series(1, 50) g;
             ALTER TABLE c_def ADD COLUMN pcode INT NOT NULL DEFAULT 77;
             ALTER TABLE c_def ADD COLUMN bad_pcode INT NOT NULL DEFAULT 88;",
        );
        assert!(raw_catalog(&st, "p_def").contains("\"stored_columns\""));
        assert!(raw_catalog(&st, "c_def").contains("\"stored_columns\""));
        run(
            &mut s,
            "ALTER TABLE c_def ADD CONSTRAINT c_def_fk FOREIGN KEY (pcode) REFERENCES p_def (code) ON DELETE RESTRICT;
             ALTER TABLE c_def ADD CONSTRAINT c_def_fk_nv FOREIGN KEY (pcode) REFERENCES p_def (code) NOT VALID;
             ALTER TABLE c_def VALIDATE CONSTRAINT c_def_fk_nv;",
        );
        assert_eq!(
            s.execute_sql(
                "ALTER TABLE c_def ADD CONSTRAINT c_def_bad FOREIGN KEY (bad_pcode) REFERENCES p_def (code)"
            )
            .unwrap_err()
            .sqlstate(),
            "23503"
        );
        assert_eq!(
            s.execute_sql("DELETE FROM p_def WHERE id = 1")
                .unwrap_err()
                .sqlstate(),
            "23001"
        );

        // Parent column with catalog default as PRIMARY KEY (fast `rekey_primary_key` keeps row short).
        run(
            &mut s,
            "CREATE TABLE p_pk (v INT);
             INSERT INTO p_pk VALUES (10);
             ALTER TABLE p_pk ADD COLUMN k INT NOT NULL DEFAULT 55;
             ALTER TABLE p_pk ADD PRIMARY KEY (k);
             CREATE TABLE c_pk (id INT PRIMARY KEY);
             INSERT INTO c_pk VALUES (1), (2);
             ALTER TABLE c_pk ADD COLUMN pk_ref INT NOT NULL DEFAULT 55;
             ALTER TABLE c_pk ADD CONSTRAINT c_pk_fk FOREIGN KEY (pk_ref) REFERENCES p_pk (k) NOT VALID;
             ALTER TABLE c_pk VALIDATE CONSTRAINT c_pk_fk;",
        );
        assert!(raw_catalog(&st, "p_pk").contains("\"stored_columns\""));
    }
}

/// Production behavior for PR B: `ADD COLUMN IF NOT EXISTS`, multiple `ADD COLUMN`s in one
/// `ALTER TABLE` inside a transaction with writes before and after, `now()` evaluated once per
/// statement, fallback types (volatile, generated, identity, serial, enum[]/composite[]),
/// FK cascades, expression/partial/GIN indexes, `reset_branch`/`AS OF`, live query invalidation,
/// and `COPY` round-trip.
#[test]
fn catalog_default_production_scenarios() {
    use kvist_store::SimClock;

    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    let st = KvistStore::open_with_io(
        Arc::new(SimIo::new()),
        Arc::new(SimIo::new()),
        clock.clone(),
        StoreConfig::default(),
    )
    .unwrap();
    let mut s = Session::new(st.clone(), "main");

    let raw_catalog = |st: &KvistStore, branch: &str, name: &str| -> String {
        let key = table_catalog_key_in_schema("public", name);
        let raw = st
            .read_branch(branch)
            .unwrap()
            .kv_get(&key)
            .unwrap()
            .unwrap();
        String::from_utf8(raw).unwrap()
    };

    // 1. `ADD COLUMN IF NOT EXISTS`: adds with catalog default, no-op on duplicate keeps `missing`.
    run(
        &mut s,
        "CREATE TABLE ine (id INT PRIMARY KEY, v INT);
         INSERT INTO ine VALUES (1, 10), (2, 20);
         ALTER TABLE ine ADD COLUMN IF NOT EXISTS v INT NOT NULL DEFAULT 99;
         ALTER TABLE ine ADD COLUMN IF NOT EXISTS tag INT NOT NULL DEFAULT 42;
         ALTER TABLE ine ADD COLUMN IF NOT EXISTS tag INT NOT NULL DEFAULT 999;",
    );
    assert!(raw_catalog(&st, "main", "ine").contains("\"stored_columns\""));
    assert_eq!(
        rows_text(&mut s, "SELECT id, v, tag FROM ine ORDER BY id"),
        "1|10|42\n2|20|42"
    );

    // 2. `now()` / `statement_timestamp()` / `current_date` evaluated once per statement;
    //    later INSERT after clock advance gets the new timestamp while pre-ALTER rows keep T1.
    run(
        &mut s,
        "CREATE TABLE ts_t (id INT PRIMARY KEY);
         INSERT INTO ts_t SELECT g FROM generate_series(1, 5) g;",
    );
    let c_before_ts = st.branch_head("main").unwrap();
    let written = Arc::new(AtomicUsize::new(0));
    let w_ref = Arc::clone(&written);
    st.on_commit_event(move |ev| {
        w_ref.fetch_add(ev.written_keys.len(), Ordering::Relaxed);
    });
    written.store(0, Ordering::Relaxed);
    run(
        &mut s,
        "ALTER TABLE ts_t
             ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
             ADD COLUMN stmt_at TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
             ADD COLUMN day DATE NOT NULL DEFAULT current_date;",
    );
    // 3 actions stage into one atomic commit updating the single table catalog key, zero row rewrites.
    assert_eq!(written.load(Ordering::Relaxed), 1);
    assert!(raw_catalog(&st, "main", "ts_t").contains("\"stored_columns\""));
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(DISTINCT created_at), count(*) FILTER (WHERE created_at = stmt_at) FROM ts_t"
        ),
        "1|5"
    );
    clock.advance(86_400_000 * 2);
    run(&mut s, "INSERT INTO ts_t (id) VALUES (6);");
    assert_eq!(
        rows_text(&mut s, "SELECT count(DISTINCT created_at) FROM ts_t"),
        "2"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT (SELECT created_at FROM ts_t WHERE id = 6) > (SELECT created_at FROM ts_t WHERE id = 1)"
        ),
        "t"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT (SELECT day FROM ts_t WHERE id = 1) IS NOT NULL AND (SELECT day FROM ts_t WHERE id = 6) >= (SELECT day FROM ts_t WHERE id = 1)"
        ),
        "t"
    );

    // 3. `AS OF` before and after ALTER, plus `reset_branch` before ALTER restores old catalog.
    let c_after_ts = st.branch_head("main").unwrap();
    st.create_branch("reset_me", "main").unwrap();
    let mut s_asof = Session::new(st.clone(), "main");
    run(
        &mut s_asof,
        &format!("SET kvist.as_of_commit = {}", c_before_ts.0),
    );
    assert_eq!(
        rows_text(&mut s_asof, "SELECT * FROM ts_t ORDER BY id"),
        "1\n2\n3\n4\n5"
    );
    run(
        &mut s_asof,
        &format!("SET kvist.as_of_commit = {}", c_after_ts.0),
    );
    assert_eq!(
        rows_text(
            &mut s_asof,
            "SELECT count(*), count(DISTINCT created_at) FROM ts_t"
        ),
        "6|2"
    );
    st.reset_branch("reset_me", c_before_ts).unwrap();
    assert!(!raw_catalog(&st, "reset_me", "ts_t").contains("\"stored_columns\""));
    let mut s_reset = Session::new(st.clone(), "reset_me");
    assert_eq!(
        rows_text(&mut s_reset, "SELECT * FROM ts_t ORDER BY id"),
        "1\n2\n3\n4\n5"
    );

    // 4. Multi-action ALTER inside a transaction with writes BEFORE and AFTER (commit & rollback).
    run(
        &mut s,
        "CREATE TABLE tx_t (id INT PRIMARY KEY, v INT);
         INSERT INTO tx_t VALUES (1, 10), (2, 20);
         BEGIN;
         INSERT INTO tx_t VALUES (3, 30);
         UPDATE tx_t SET v = 25 WHERE id = 2;
         DELETE FROM tx_t WHERE id = 1;
         ALTER TABLE tx_t
             ADD COLUMN active BOOL NOT NULL DEFAULT true,
             ADD COLUMN note TEXT NOT NULL DEFAULT 'init',
             ADD COLUMN opt INT;
         INSERT INTO tx_t (id, v) VALUES (4, 40);
         INSERT INTO tx_t VALUES (5, 50, false, 'custom', 9);
         UPDATE tx_t SET note = 'edited' WHERE id = 3;
         COMMIT;",
    );
    assert!(raw_catalog(&st, "main", "tx_t").contains("\"stored_columns\""));
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, v, active, note, opt FROM tx_t ORDER BY id"
        ),
        "2|25|t|init|~\n3|30|t|edited|~\n4|40|t|init|~\n5|50|f|custom|9"
    );
    run(
        &mut s,
        "CREATE TABLE tx_rb (id INT PRIMARY KEY);
         INSERT INTO tx_rb VALUES (1);
         BEGIN;
         INSERT INTO tx_rb VALUES (2);
         ALTER TABLE tx_rb ADD COLUMN a INT NOT NULL DEFAULT 7, ADD COLUMN b TEXT DEFAULT 'x';
         INSERT INTO tx_rb (id) VALUES (3);
         ROLLBACK;",
    );
    assert!(!raw_catalog(&st, "main", "tx_rb").contains("\"stored_columns\""));
    assert_eq!(rows_text(&mut s, "SELECT * FROM tx_rb"), "1");

    // 5. All non-eligible defaults fall back to rewrite without `"stored_columns"`:
    //    clock_timestamp(), gen_random_uuid(), generated, identity, serial, enum[], composite[].
    run(
        &mut s,
        "CREATE TYPE color AS ENUM ('red', 'blue');
         CREATE TYPE pt AS (x INT, y INT);
         CREATE TABLE fallbacks (id INT PRIMARY KEY, a INT);
         INSERT INTO fallbacks VALUES (1, 10), (2, 20);
         ALTER TABLE fallbacks ADD COLUMN ct TIMESTAMPTZ DEFAULT clock_timestamp();
         ALTER TABLE fallbacks ADD COLUMN u UUID DEFAULT gen_random_uuid();
         ALTER TABLE fallbacks ADD COLUMN g INT GENERATED ALWAYS AS (a * 2) STORED;
         ALTER TABLE fallbacks ADD COLUMN ident INT GENERATED ALWAYS AS IDENTITY;
         ALTER TABLE fallbacks ADD COLUMN ser SERIAL;
         ALTER TABLE fallbacks ADD COLUMN cs color[] DEFAULT ARRAY['red'::color];
         ALTER TABLE fallbacks ADD COLUMN pts pt[] DEFAULT ARRAY[ROW(1, 2)::pt];",
    );
    assert!(!raw_catalog(&st, "main", "fallbacks").contains("\"stored_columns\""));
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, g, ident, ser, ct IS NOT NULL, u IS NOT NULL FROM fallbacks ORDER BY id"
        ),
        "1|20|1|1|t|t\n2|40|2|2|t|t"
    );

    // 6. Indexes built afterwards (B-tree, expression, partial, GIN) + COPY TO/FROM round-trip.
    run(
        &mut s,
        "CREATE TABLE idx_t (id INT PRIMARY KEY);
         INSERT INTO idx_t SELECT g FROM generate_series(1, 50) g;
         ALTER TABLE idx_t
             ADD COLUMN active BOOL NOT NULL DEFAULT true,
             ADD COLUMN label TEXT NOT NULL DEFAULT 'Alpha',
             ADD COLUMN meta JSONB NOT NULL DEFAULT '{\"role\":\"member\"}'::jsonb;
         CREATE INDEX idx_t_label_lower ON idx_t (lower(label));
         CREATE INDEX idx_t_active_partial ON idx_t (id) WHERE active;
         CREATE INDEX idx_t_meta_gin ON idx_t USING gin (meta);
         UPDATE idx_t SET active = false, label = 'Beta', meta = '{\"role\":\"admin\"}'::jsonb WHERE id = 1;",
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*) FROM idx_t WHERE lower(label) = 'alpha'"
        ),
        "49"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*) FROM idx_t WHERE active AND id <= 10"
        ),
        "9"
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT count(*) FROM idx_t WHERE meta @> '{\"role\":\"member\"}'"
        ),
        "49"
    );
    let mut copy_out = s
        .begin_copy_out(&crate::parse_one("COPY idx_t TO STDOUT").unwrap())
        .unwrap();
    let mut dumped = String::new();
    while let Some(batch) = s.copy_out_rows(&mut copy_out).unwrap() {
        for row in batch {
            let line: Vec<String> = row
                .iter()
                .map(|v| match v.is_null() {
                    true => "\\N".to_string(),
                    false => v.to_pg_text(),
                })
                .collect();
            dumped.push_str(&line.join("\t"));
            dumped.push('\n');
        }
    }
    run(
        &mut s,
        "CREATE TABLE idx_restored (id INT PRIMARY KEY, active BOOL NOT NULL, label TEXT NOT NULL, meta JSONB NOT NULL);",
    );
    s.exec_copy_from_text("idx_restored", None, '\t', &dumped)
        .unwrap();
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, active, label, meta FROM idx_t ORDER BY id"
        ),
        rows_text(
            &mut s,
            "SELECT id, active, label, meta FROM idx_restored ORDER BY id"
        )
    );

    // 7. FK cascades (ON DELETE CASCADE, ON DELETE SET NULL, ON UPDATE CASCADE) on short rows.
    run(
        &mut s,
        "CREATE TABLE fk_p (id INT PRIMARY KEY);
         INSERT INTO fk_p VALUES (1), (2), (3);
         CREATE TABLE fk_c1 (id INT PRIMARY KEY);
         INSERT INTO fk_c1 VALUES (10), (20);
         ALTER TABLE fk_c1 ADD COLUMN pid INT NOT NULL DEFAULT 1 REFERENCES fk_p(id) ON DELETE CASCADE ON UPDATE CASCADE;
         CREATE TABLE fk_c2 (id INT PRIMARY KEY);
         INSERT INTO fk_c2 VALUES (10), (20);
         ALTER TABLE fk_c2 ADD COLUMN pid INT DEFAULT 2 REFERENCES fk_p(id) ON DELETE SET NULL;
         UPDATE fk_p SET id = 100 WHERE id = 1;
         DELETE FROM fk_p WHERE id = 2;",
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id, pid FROM fk_c1 ORDER BY id"),
        "10|100\n20|100"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id, pid FROM fk_c2 ORDER BY id"),
        "10|~\n20|~"
    );
    run(&mut s, "DELETE FROM fk_p WHERE id = 100;");
    assert_eq!(rows_text(&mut s, "SELECT count(*) FROM fk_c1"), "0");

    // 8. Live query invalidation: registering a read set on a table is invalidated by
    //    catalog-only `ADD COLUMN ... DEFAULT ...` even though no rows are rewritten.
    let commit_evs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let ev_sink = Arc::clone(&commit_evs);
    st.on_commit_event(move |ev| ev_sink.lock().unwrap().push(ev.clone()));
    run(
        &mut s,
        "CREATE TABLE live_t (id INT PRIMARY KEY, v INT);
         INSERT INTO live_t VALUES (1, 10), (2, 20);
         BEGIN READ ONLY;
         SET LOCAL kvist.track_reads = on;
         SELECT id, v FROM live_t ORDER BY id;
         SELECT kvist_register_read_set('sub_live_t');
         COMMIT;",
    );
    commit_evs.lock().unwrap().clear();
    run(
        &mut s,
        "ALTER TABLE live_t ADD COLUMN active BOOL NOT NULL DEFAULT true;",
    );
    let fired = commit_evs.lock().unwrap().iter().any(|ev| {
        st.reactive()
            .match_commit(ev)
            .iter()
            .any(|id| id == "sub_live_t")
    });
    assert!(
        fired,
        "live query on live_t was not invalidated by catalog-default ADD COLUMN"
    );
}

#[test]
fn catalog_default_row_level_security_policies_on_short_rows() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");
    run(
        &mut s,
        "CREATE TABLE docs (id INT PRIMARY KEY, body TEXT NOT NULL);
         INSERT INTO docs VALUES (1, 'a'), (2, 'b');
         ALTER TABLE docs
             ADD COLUMN tenant TEXT NOT NULL DEFAULT 'acme',
             ADD COLUMN visible BOOL NOT NULL DEFAULT true;
         INSERT INTO docs VALUES
             (3, 'c', 'other', true),
             (4, 'd', 'acme', false);
         ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
         CREATE POLICY docs_pol ON docs FOR ALL TO app_user
             USING (tenant = current_setting('app.tenant') AND visible)
             WITH CHECK (tenant = current_setting('app.tenant') AND visible);",
    );

    // Enabling RLS and creating a policy do not rewrite rows or clear catalog defaults.
    let raw_cat = st
        .read_branch("main")
        .unwrap()
        .kv_get(&table_catalog_key_in_schema("public", "docs"))
        .unwrap()
        .unwrap();
    assert!(
        String::from_utf8(raw_cat)
            .unwrap()
            .contains("\"stored_columns\"")
    );
    let tbl = s.load_table_cached("docs").unwrap().unwrap();
    let snap = st.read_branch("main").unwrap();
    let raw_rows = snap.scan_prefix(&row_prefix(tbl.id)).unwrap();
    let widths: Vec<u16> = raw_rows
        .iter()
        .map(|(_, raw)| u16::from_le_bytes([raw[0], raw[1]]))
        .collect();
    assert_eq!(widths, vec![2, 2, 4, 4]);

    // RowDecoder::decode pre-allocates the exact full table width for both short and full rows.
    let dec = RowDecoder::new(&tbl);
    for (_, raw) in &raw_rows {
        let row = dec.decode(raw).unwrap();
        assert_eq!(row.len(), tbl.columns.len());
        assert_eq!(row.capacity(), tbl.columns.len());
    }

    // Columns::shorten on a short row leaves unwanted missing trailing columns as `NotLoaded`
    // (avoiding cloning unused defaults like JSONB) while filling wanted missing columns.
    let wanted_tenant_only = crate::types::Columns::new(tbl.id, vec![false, false, true, false]);
    let short_rows = snap
        .kv_range_columns(
            Some(&row_prefix(tbl.id)),
            next_prefix(&row_prefix(tbl.id)).as_deref(),
            None,
            &wanted_tenant_only,
        )
        .unwrap();
    for (_, short) in &short_rows {
        let decoded = dec.decode(short).unwrap();
        assert!(matches!(decoded[0], Value::NotLoaded { .. }));
        assert!(matches!(decoded[1], Value::NotLoaded { .. }));
        assert!(matches!(decoded[2], Value::Text(_)));
        assert!(matches!(decoded[3], Value::NotLoaded { .. }));
        assert!(!dec.is_null(short, 2).unwrap());
        assert!(matches!(
            dec.is_null(short, 3),
            Err(SqlError::ColumnNotRead { column: 3, .. })
        ));
        // `RowDecoder::decode_single` also handles shortened short rows: wanted `MISSING_COL`
        // resolves to its catalog default, while unwanted columns return `Value::NotLoaded`.
        assert!(matches!(
            dec.decode_single(short, 0).unwrap(),
            Value::NotLoaded { column: 0, .. }
        ));
        assert!(matches!(
            dec.decode_single(short, 2).unwrap(),
            Value::Text(_)
        ));
        assert!(matches!(
            dec.decode_single(short, 3).unwrap(),
            Value::NotLoaded { column: 3, .. }
        ));
    }
    // Also verify `decode_single` on a shortened short row selecting both a present column and
    // a wanted missing column, plus verifying the exact default value on short row id=1.
    let wanted_id_and_tenant = crate::types::Columns::new(tbl.id, vec![true, false, true, false]);
    let short_r1 = snap
        .kv_get_columns(
            &crate::catalog::encode_row_key(tbl.id, &[Value::Int64(1)]),
            &wanted_id_and_tenant,
        )
        .unwrap()
        .unwrap();
    assert_eq!(dec.decode_single(&short_r1, 0).unwrap(), Value::Int64(1));
    assert!(matches!(
        dec.decode_single(&short_r1, 1).unwrap(),
        Value::NotLoaded { column: 1, .. }
    ));
    assert_eq!(
        dec.decode_single(&short_r1, 2).unwrap(),
        Value::Text("acme".into())
    );
    assert!(matches!(
        dec.decode_single(&short_r1, 3).unwrap(),
        Value::NotLoaded { column: 3, .. }
    ));

    // As a non-superuser role under the policy with app.tenant = 'acme':
    // short rows 1 and 2 are visible via their catalog defaults ('acme', true);
    // row 3 ('other') and row 4 (visible = false) are hidden.
    run(
        &mut s,
        "BEGIN;
         SET LOCAL ROLE app_user;
         SET LOCAL app.tenant = 'acme';",
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, body, tenant, visible FROM docs ORDER BY id"
        ),
        "1|a|acme|t\n2|b|acme|t"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT count(*), min(id), max(id) FROM docs"),
        "2|1|2"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT id, body, tenant FROM docs WHERE id = 1"),
        "1|a|acme"
    );
    assert_eq!(rows_text(&mut s, "SELECT id FROM docs WHERE id = 3"), "");

    // UPDATE on a short row passes USING and WITH CHECK when defaults satisfy the policy.
    run(&mut s, "UPDATE docs SET body = 'a2' WHERE id = 1;");
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, body, tenant, visible FROM docs WHERE id = 1"
        ),
        "1|a2|acme|t"
    );

    // UPDATE on a short row that violates WITH CHECK fails with 42501.
    run(&mut s, "SAVEPOINT sp;");
    assert_eq!(
        s.execute_sql("UPDATE docs SET visible = false WHERE id = 2;")
            .unwrap_err()
            .sqlstate(),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp;");
    assert_eq!(
        s.execute_sql("UPDATE docs SET tenant = 'other' WHERE id = 2;")
            .unwrap_err()
            .sqlstate(),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp;");

    // UPDATE / DELETE on hidden rows affect 0 rows; DELETE on visible short row 2 succeeds.
    assert_eq!(
        s.execute_sql("UPDATE docs SET body = 'nope' WHERE id = 3;")
            .unwrap()
            .last()
            .unwrap()
            .rows_affected,
        0
    );
    assert_eq!(
        s.execute_sql("DELETE FROM docs WHERE id = 4;")
            .unwrap()
            .last()
            .unwrap()
            .rows_affected,
        0
    );
    assert_eq!(
        s.execute_sql("DELETE FROM docs WHERE id = 2;")
            .unwrap()
            .last()
            .unwrap()
            .rows_affected,
        1
    );

    // INSERT relying on column defaults passes WITH CHECK; mismatched tenant fails with 42501.
    run(&mut s, "INSERT INTO docs (id, body) VALUES (5, 'e');");
    run(&mut s, "SAVEPOINT sp_ins;");
    assert_eq!(
        s.execute_sql("INSERT INTO docs VALUES (6, 'f', 'other', true);")
            .unwrap_err()
            .sqlstate(),
        "42501"
    );
    run(&mut s, "ROLLBACK TO SAVEPOINT sp_ins;");
    assert_eq!(
        rows_text(&mut s, "SELECT id, body FROM docs ORDER BY id"),
        "1|a2\n5|e"
    );

    // Switching tenant hides rows whose default tenant is 'acme' and reveals row 3 ('other').
    run(&mut s, "SET LOCAL app.tenant = 'other';");
    assert_eq!(
        rows_text(&mut s, "SELECT id, body, tenant FROM docs ORDER BY id"),
        "3|c|other"
    );
    run(&mut s, "COMMIT;");

    // Verify v2 catalog format guard overlap between RLS (#422) and catalog defaults:
    // disabling RLS while missing defaults remain must keep `"stored_columns"` + `"min_version": 2`;
    // re-enabling RLS and rewriting the table must clear missing defaults while keeping v2;
    // disabling RLS afterwards restores v1 (`"columns"`, no `"min_version"`).
    let raw_cat_json = |st: &KvistStore, name: &str| -> serde_json::Value {
        let key = table_catalog_key_in_schema("public", name);
        let raw = st
            .read_branch("main")
            .unwrap()
            .kv_get(&key)
            .unwrap()
            .unwrap();
        serde_json::from_slice(&raw).unwrap()
    };
    let cat_both = raw_cat_json(&st, "docs");
    assert!(cat_both.get("columns").is_none());
    assert!(cat_both.get("stored_columns").is_some());
    assert_eq!(cat_both.get("min_version"), Some(&serde_json::json!(2)));

    run(&mut s, "ALTER TABLE docs DISABLE ROW LEVEL SECURITY;");
    let cat_missing_only = raw_cat_json(&st, "docs");
    assert!(cat_missing_only.get("columns").is_none());
    assert!(cat_missing_only.get("stored_columns").is_some());
    assert_eq!(
        cat_missing_only.get("min_version"),
        Some(&serde_json::json!(2))
    );

    run(
        &mut s,
        "ALTER TABLE docs ENABLE ROW LEVEL SECURITY;
         ALTER TABLE docs ADD COLUMN _rw INT, DROP COLUMN _rw;",
    );
    let cat_rls_only = raw_cat_json(&st, "docs");
    assert!(cat_rls_only.get("columns").is_none());
    assert!(cat_rls_only.get("stored_columns").is_some());
    assert_eq!(cat_rls_only.get("min_version"), Some(&serde_json::json!(2)));
    assert!(
        !load_table(&st.read_branch("main").unwrap(), "docs")
            .unwrap()
            .unwrap()
            .has_missing_defaults()
    );

    run(&mut s, "ALTER TABLE docs DISABLE ROW LEVEL SECURITY;");
    let cat_v1 = raw_cat_json(&st, "docs");
    assert!(cat_v1.get("columns").is_some());
    assert!(cat_v1.get("stored_columns").is_none());
    assert!(cat_v1.get("min_version").is_none());
}

#[test]
fn catalog_default_materialized_view_on_short_rows() {
    let st = store();
    let mut s = Session::new(st.clone(), "main");

    let raw_cat_json = |st: &KvistStore, name: &str| -> serde_json::Value {
        let key = table_catalog_key_in_schema("public", name);
        let raw = st
            .read_branch("main")
            .unwrap()
            .kv_get(&key)
            .unwrap()
            .unwrap();
        serde_json::from_slice(&raw).unwrap()
    };

    run(
        &mut s,
        "CREATE TABLE items (id INT PRIMARY KEY, grp INT NOT NULL);
         INSERT INTO items VALUES (1, 10), (2, 10), (3, 20);
         ALTER TABLE items
             ADD COLUMN active BOOL NOT NULL DEFAULT true,
             ADD COLUMN weight INT NOT NULL DEFAULT 5,
             ADD COLUMN tag TEXT NOT NULL DEFAULT 'std';
         INSERT INTO items VALUES (4, 20, false, 9, 'custom');",
    );

    // Base table has short rows and uses catalog v2 format.
    let base_cat = raw_cat_json(&st, "items");
    assert!(base_cat.get("columns").is_none());
    assert!(base_cat.get("stored_columns").is_some());
    assert_eq!(base_cat.get("min_version"), Some(&serde_json::json!(2)));

    // Materialized view reading catalog-default columns from short rows (WITH DATA and WITH NO DATA).
    run(
        &mut s,
        "CREATE MATERIALIZED VIEW mv_active AS
             SELECT id, grp, weight, tag FROM items WHERE active;
         CREATE UNIQUE INDEX mv_active_id_idx ON mv_active (id);
         CREATE MATERIALIZED VIEW mv_agg AS
             SELECT grp, count(*) AS cnt, sum(weight) AS total_w
             FROM items
             GROUP BY grp
             WITH NO DATA;",
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, grp, weight, tag FROM mv_active ORDER BY id"
        ),
        "1|10|5|std\n2|10|5|std\n3|20|5|std"
    );

    // Both materialized views emit v2 (`"stored_columns"` + `"min_version": 2`).
    for mv_name in ["mv_active", "mv_agg"] {
        let mv_cat = raw_cat_json(&st, mv_name);
        assert!(mv_cat.get("columns").is_none());
        assert!(mv_cat.get("stored_columns").is_some());
        assert_eq!(mv_cat.get("min_version"), Some(&serde_json::json!(2)));
    }

    // REFRESH populates the WITH NO DATA view from short rows (streaming GROUP BY + catalog defaults).
    run(&mut s, "REFRESH MATERIALIZED VIEW mv_agg;");
    assert_eq!(
        rows_text(&mut s, "SELECT grp, cnt, total_w FROM mv_agg ORDER BY grp"),
        "10|2|10\n20|2|14"
    );

    // Further ADD COLUMN .. DEFAULT + DML on base table, then REFRESH (normal + CONCURRENTLY).
    run(
        &mut s,
        "ALTER TABLE items ADD COLUMN extra INT NOT NULL DEFAULT 1;
         UPDATE items SET active = false WHERE id = 2;
         INSERT INTO items (id, grp) VALUES (5, 10);
         REFRESH MATERIALIZED VIEW CONCURRENTLY mv_active;
         REFRESH MATERIALIZED VIEW mv_agg;",
    );
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, grp, weight, tag FROM mv_active ORDER BY id"
        ),
        "1|10|5|std\n3|20|5|std\n5|10|5|std"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT grp, cnt, total_w FROM mv_agg ORDER BY grp"),
        "10|3|15\n20|2|14"
    );

    // Rewriting the base table restores v1 on `items`, while materialized views stay v2 and
    // refresh cleanly to the exact same results.
    run(
        &mut s,
        "ALTER TABLE items ADD COLUMN _rw INT, DROP COLUMN _rw;
         REFRESH MATERIALIZED VIEW CONCURRENTLY mv_active;
         REFRESH MATERIALIZED VIEW mv_agg;",
    );
    let base_v1 = raw_cat_json(&st, "items");
    assert!(base_v1.get("columns").is_some());
    assert!(base_v1.get("stored_columns").is_none());
    assert!(base_v1.get("min_version").is_none());
    for mv_name in ["mv_active", "mv_agg"] {
        let mv_cat = raw_cat_json(&st, mv_name);
        assert!(mv_cat.get("columns").is_none());
        assert!(mv_cat.get("stored_columns").is_some());
        assert_eq!(mv_cat.get("min_version"), Some(&serde_json::json!(2)));
    }
    assert_eq!(
        rows_text(
            &mut s,
            "SELECT id, grp, weight, tag FROM mv_active ORDER BY id"
        ),
        "1|10|5|std\n3|20|5|std\n5|10|5|std"
    );
    assert_eq!(
        rows_text(&mut s, "SELECT grp, cnt, total_w FROM mv_agg ORDER BY grp"),
        "10|3|15\n20|2|14"
    );
}
