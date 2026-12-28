//! Integration tests for hierarchical batched `MemoryTracker` (`work_mem` -> SQLSTATE `53200`),
//! branch-tier `work_mem` ceilings, multi-threaded parallel scan/group-by accounting, and
//! non-primary OOM shedding.

use std::sync::{Arc, Barrier};

use kvist_sql::{BranchTier, GlobalMemoryBudget, Session, SessionLimits, Value};
use kvist_store::{KvistStore, SimClock, SimIo, StoreConfig};

fn test_store() -> KvistStore {
    let data = Arc::new(SimIo::new());
    let wal = Arc::new(SimIo::new());
    let clock = Arc::new(SimClock::new(1_700_000_000_000));
    KvistStore::open_with_io(data, wal, clock, StoreConfig::default()).unwrap()
}

fn show(s: &mut Session, name: &str) -> String {
    let res = s.execute_sql(&format!("SHOW {name}")).unwrap();
    res[0].rows[0][0].to_pg_text()
}

fn assert_zero_global(global: &GlobalMemoryBudget, context: &str) {
    let st = global.stats();
    assert_eq!(
        st.used_bytes, 0,
        "{context}: global used_bytes leaked: {st:?}"
    );
    assert_eq!(
        st.protected_used_bytes, 0,
        "{context}: protected_used_bytes leaked: {st:?}"
    );
    assert_eq!(
        st.standard_used_bytes, 0,
        "{context}: standard_used_bytes leaked: {st:?}"
    );
    assert_eq!(
        global.standard_tier().used_bytes(),
        0,
        "{context}: standard tier used_bytes leaked"
    );
}

#[test]
fn work_mem_guc_parsing_reset_set_local_and_branch_tier_ceiling() {
    let store = test_store();
    let standard_cfg = SessionLimits {
        tier: BranchTier::Standard,
        max_work_mem_bytes: Some(8 * 1024 * 1024), // 8MB ceiling for Standard branches
        ..SessionLimits::for_tier(BranchTier::Standard)
    };

    // Protected (`main`) defaults to 64MB and can set freely.
    let mut prot = Session::new(store.clone(), "main").with_limits(
        SessionLimits::resolve_for_tier(BranchTier::Protected, standard_cfg),
    );
    assert_eq!(show(&mut prot, "work_mem"), "64MB");
    prot.execute_sql("SET work_mem = '4MB'").unwrap();
    assert_eq!(show(&mut prot, "work_mem"), "4MB");
    prot.execute_sql("SET work_mem = '1GB'").unwrap();
    assert_eq!(show(&mut prot, "work_mem"), "1GB");
    // Bare integer means kB in PostgreSQL (4096 -> 4MB).
    prot.execute_sql("SET work_mem = 4096").unwrap();
    assert_eq!(show(&mut prot, "work_mem"), "4MB");
    // SET LOCAL scopes to transaction.
    prot.execute_sql("BEGIN; SET LOCAL work_mem = '128kB'")
        .unwrap();
    assert_eq!(show(&mut prot, "work_mem"), "128kB");
    prot.execute_sql("COMMIT").unwrap();
    assert_eq!(show(&mut prot, "work_mem"), "4MB");
    // RESET restores default (64MB).
    prot.execute_sql("RESET work_mem").unwrap();
    assert_eq!(show(&mut prot, "work_mem"), "64MB");
    // Invalid values rejected with SQLSTATE 22023.
    for bad in ["'0'", "'-4MB'", "'32kB'", "'64mb'", "'bogus'"] {
        let err = prot
            .execute_sql(&format!("SET work_mem = {bad}"))
            .unwrap_err();
        assert_eq!(err.sqlstate(), "22023", "expected 22023 for {bad}");
    }

    // Standard branch starts clamped to 8MB ceiling, can lower to 2MB, cannot raise above 8MB.
    let mut std_sess = Session::new(store, "main").with_limits(SessionLimits::resolve_for_tier(
        BranchTier::Standard,
        standard_cfg,
    ));
    assert_eq!(show(&mut std_sess, "work_mem"), "8MB");
    std_sess.execute_sql("SET work_mem = '2MB'").unwrap();
    assert_eq!(show(&mut std_sess, "work_mem"), "2MB");
    std_sess.execute_sql("SET work_mem = '1GB'").unwrap();
    assert_eq!(show(&mut std_sess, "work_mem"), "8MB");
    let cs = std_sess
        .execute_sql("SELECT current_setting('work_mem')")
        .unwrap();
    assert_eq!(cs[0].rows[0][0], Value::Text("8MB".into()));
    let sc = std_sess
        .execute_sql("SELECT set_config('work_mem', '512MB', false)")
        .unwrap();
    assert_eq!(sc[0].rows[0][0], Value::Text("8MB".into()));
}

#[test]
fn operators_exceeding_work_mem_return_53200_and_leak_zero_bytes() {
    let store = test_store();
    let global = Arc::new(GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut s = Session::new(store, "main").with_memory_budget(Arc::clone(&global));

    // Seed modest tables using default 64MB work_mem.
    s.execute_sql(
        "CREATE TABLE items (id INT PRIMARY KEY, grp INT, payload TEXT);
         INSERT INTO items SELECT i, i, repeat('x', 400) FROM generate_series(1, 3000) i;
         CREATE TABLE other (id INT PRIMARY KEY, k INT, pad TEXT);
         INSERT INTO other SELECT i, i, repeat('y', 400) FROM generate_series(1, 3000) i;",
    )
    .unwrap();
    assert_zero_global(&global, "after setup");

    // Tighten work_mem to 256kB so every major memory accumulator trips 53200 cleanly.
    s.execute_sql("SET work_mem = '256kB'").unwrap();

    let oom_queries = [
        (
            "generate_series",
            "SELECT * FROM generate_series(1, 50000) g",
        ),
        (
            "order_by_sort",
            "SELECT id, payload FROM items ORDER BY payload DESC, id DESC",
        ),
        (
            "hash_join",
            "SELECT a.id, a.payload, b.pad FROM items a JOIN other b ON a.id = b.k",
        ),
        (
            "group_by",
            "SELECT grp, count(*), max(payload) FROM items GROUP BY grp",
        ),
        (
            "grouping_sets",
            "SELECT grp, count(*) FROM items GROUP BY ROLLUP (grp)",
        ),
        ("distinct", "SELECT DISTINCT id, payload FROM items"),
        (
            "union",
            "SELECT id, payload FROM items UNION SELECT id, pad FROM other",
        ),
        (
            "window",
            "SELECT id, row_number() OVER (PARTITION BY grp ORDER BY payload) FROM items",
        ),
        (
            "recursive_cte",
            "WITH RECURSIVE r(n, s) AS (
                 SELECT 1, repeat('a', 512)
                 UNION ALL
                 SELECT n + 1, s FROM r WHERE n < 2000
             ) SELECT count(*) FROM r",
        ),
        (
            "in_subquery",
            "SELECT id FROM items WHERE payload IN (SELECT pad FROM other)",
        ),
        (
            "create_table_as",
            "CREATE TABLE tmp_oom AS SELECT i, repeat('z', 500) AS p FROM generate_series(1, 2000) i",
        ),
        (
            "cross_join",
            "SELECT count(*) FROM generate_series(1, 1000) a CROSS JOIN generate_series(1, 1000) b",
        ),
        (
            "lateral_join",
            "SELECT count(*) FROM generate_series(1, 500) a CROSS JOIN LATERAL (SELECT repeat('l', 200) AS s FROM generate_series(1, 20) b) l",
        ),
        (
            "seq_scan",
            "SELECT id, payload FROM items WHERE length(payload) > 0",
        ),
    ];

    for (label, sql) in oom_queries {
        let err = s.execute_sql(sql).expect_err(label);
        assert_eq!(
            err.sqlstate(),
            "53200",
            "{label}: expected 53200, got {} ({err})",
            err.sqlstate()
        );
        assert_zero_global(&global, label);
    }

    // COPY FROM STDIN exceeding work_mem also returns 53200 and leaves zero bytes leaked.
    let copy_data: String = (1..=2000)
        .map(|i| format!("{i}\t{i}\t{}\n", "c".repeat(400)))
        .collect();
    s.execute_sql("CREATE TABLE copy_target (id INT, grp INT, payload TEXT)")
        .unwrap();
    let copy_err = s
        .exec_copy_from_text("copy_target", None, '\t', &copy_data)
        .unwrap_err();
    assert_eq!(copy_err.sqlstate(), "53200");
    assert_zero_global(&global, "copy_from_text");

    // Session stays completely healthy after OOM errors!
    s.execute_sql("SET work_mem = '64MB'").unwrap();
    let ok = s.execute_sql("SELECT count(*) FROM items").unwrap();
    assert_eq!(ok[0].rows[0][0], Value::Int64(3000));
    assert_zero_global(&global, "after recovery");
}

#[test]
fn parallel_scan_and_parallel_group_by_account_memory_with_zero_leaks() {
    let store = test_store();
    let global = Arc::new(GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut s = Session::new(store, "main").with_memory_budget(Arc::clone(&global));

    // >2,000 rows activates multi-threaded parallel filter & parallel streaming GROUP BY.
    s.execute_sql(
        "CREATE TABLE big (id INT PRIMARY KEY, k INT, body TEXT);
         INSERT INTO big SELECT i, i, repeat('p', 300) || i::text FROM generate_series(1, 4000) i;",
    )
    .unwrap();
    assert_zero_global(&global, "after big setup");

    // Succeeds comfortably with 16MB work_mem and returns exact 0 tracked bytes afterward.
    s.execute_sql("SET work_mem = '16MB'").unwrap();
    let res = s
        .execute_sql("SELECT body, count(*) FROM big WHERE id > 0 GROUP BY body")
        .unwrap();
    assert_eq!(res[0].rows.len(), 4000);
    assert!(
        global.stats().peak_used_bytes > 0,
        "parallel group-by should have recorded peak query memory"
    );
    assert_zero_global(&global, "after parallel group-by ok");

    // Same parallel queries fail with 53200 under 256kB work_mem and release 100% of worker bytes.
    s.execute_sql("SET work_mem = '256kB'").unwrap();
    let err1 = s
        .execute_sql("SELECT body, count(*) FROM big WHERE id > 0 GROUP BY body")
        .unwrap_err();
    assert_eq!(err1.sqlstate(), "53200");
    assert_zero_global(&global, "after parallel group-by oom");

    // Compact key-only integer GROUP BY also enforces tight work_mem (64kB) and leaks zero bytes.
    s.execute_sql("SET work_mem = '64kB'").unwrap();
    let err_int = s
        .execute_sql("SELECT k, count(*) FROM big WHERE id > 0 GROUP BY k")
        .unwrap_err();
    assert_eq!(err_int.sqlstate(), "53200");
    assert_zero_global(&global, "after compact int group-by oom");
    s.execute_sql("SET work_mem = '256kB'").unwrap();

    let err2 = s
        .execute_sql("SELECT id, body FROM big WHERE id > 0")
        .unwrap_err();
    assert_eq!(err2.sqlstate(), "53200");
    assert_zero_global(&global, "after parallel filter scan oom");
}

#[test]
fn noisy_neighbor_standard_branch_sheds_while_protected_main_succeeds() {
    let store = test_store();
    // Global budget = 4 MiB -> Standard tier watermark at 70% (~2.8 MiB).
    let global = Arc::new(GlobalMemoryBudget::new(4 * 1024 * 1024));

    // Seed table on main and fork a standard dev branch.
    {
        let mut setup = Session::new(store.clone(), "main");
        setup
            .execute_sql(
                "CREATE TABLE payloads (id INT PRIMARY KEY, body TEXT);
                 INSERT INTO payloads SELECT i, repeat('m', 500) FROM generate_series(1, 2000) i;",
            )
            .unwrap();
        store.create_branch("dev", "main").unwrap();
    }

    let barrier = Arc::new(Barrier::new(2));
    let store_std = store.clone();
    let global_std = Arc::clone(&global);
    let b_std = Arc::clone(&barrier);

    // Noisy Standard branch attempts runaway memory queries concurrently.
    let std_handle = std::thread::spawn(move || {
        let mut s = Session::new(store_std, "dev")
            .with_limits(SessionLimits::for_tier(BranchTier::Standard))
            .with_memory_budget(global_std);
        // Even if dev sets high work_mem, global watermark (2.8 MiB) caps/sheds it!
        s.execute_sql("SET work_mem = '64MB'").unwrap();
        b_std.wait();
        let mut saw_oom = 0usize;
        for _ in 0..4 {
            // ~6 MB runaway materialization exceeds 2.8 MiB Standard watermark.
            let res = s.execute_sql(
                "SELECT i, repeat('d', 1200) FROM generate_series(1, 5000) i ORDER BY i DESC",
            );
            if let Err(e) = res {
                assert_eq!(e.sqlstate(), "53200", "unexpected error: {e}");
                saw_oom += 1;
            }
        }
        saw_oom
    });

    // Protected (`main`) runs a ~1.5 MiB query concurrently and must ALWAYS succeed!
    let mut main_sess = Session::new(store, "main")
        .with_limits(SessionLimits::for_tier(BranchTier::Protected))
        .with_memory_budget(Arc::clone(&global));
    barrier.wait();
    for _ in 0..4 {
        let res = main_sess
            .execute_sql(
                "SELECT count(*), max(id) FROM (SELECT id, body FROM payloads ORDER BY id DESC) t",
            )
            .expect("protected main query must succeed under standard noisy-neighbor load");
        assert_eq!(res[0].rows[0][0], Value::Int64(2000));
    }

    let saw_oom = std_handle.join().unwrap();
    assert_eq!(
        saw_oom, 4,
        "all runaway standard queries must fail with 53200"
    );
    let stats = global.stats();
    assert!(
        stats.oom_rejected_standard_total >= 4,
        "expected standard OOM rejections recorded: {stats:?}"
    );
    assert_eq!(
        stats.oom_rejected_protected_total, 0,
        "protected main must suffer zero OOM rejections: {stats:?}"
    );
    assert_zero_global(&global, "after concurrent noisy-neighbor shedding");
}

#[test]
fn streamable_select_falls_back_to_row_stream_under_small_work_mem_and_sheds_suspended_portal() {
    let store = test_store();
    // 2 MiB global budget -> Standard watermark 1.4 MiB.
    let global = Arc::new(GlobalMemoryBudget::new(2 * 1024 * 1024));
    {
        let mut setup = Session::new(store.clone(), "main");
        setup
            .execute_sql(
                "CREATE TABLE big_stream (id INT PRIMARY KEY, payload TEXT);
                 INSERT INTO big_stream SELECT i, repeat('s', 600) FROM generate_series(1, 3000) i;
                 CREATE TABLE small_dim (id INT PRIMARY KEY, pad TEXT);
                 INSERT INTO small_dim SELECT i, repeat('d', 400) FROM generate_series(1, 1500) i;",
            )
            .unwrap();
        store.create_branch("dev", "main").unwrap();
    }

    // 1. Streamable SELECT with small work_mem (1MB < 4MB speculative parallel_filter threshold)
    //    falls back cleanly to RowStream instead of spuriously failing with 53200 or leaking bytes!
    let mut s = Session::new(store.clone(), "main").with_memory_budget(Arc::clone(&global));
    s.execute_sql("SET work_mem = '1MB'").unwrap();
    let stmt = kvist_sql::parse_one("SELECT id, payload FROM big_stream WHERE id > 0").unwrap();
    assert!(s.can_stream(&stmt));
    let (first, rest) = s
        .execute_in_parts(&stmt, &[], Vec::new(), |_| Ok(()))
        .expect("streamable SELECT should fall back cleanly to RowStream under 1MB work_mem");
    let mut total = first.rows.len();
    if let Some((mut stream, _wait)) = rest {
        while !stream.is_done() {
            total += s.next_rows(&mut stream).unwrap().len();
        }
    }
    assert_eq!(total, 3000);
    assert_zero_global(&global, "after streamable SELECT fallback");

    // 2. A suspended Standard streaming join holding hashed build rows gets shed by a Protected
    //    query, fails with 53200 on its next_rows() call (even after an unrelated query ran on
    //    the session), and releases 100% of its memory!
    let mut std_sess = Session::new(store.clone(), "dev")
        .with_limits(SessionLimits::for_tier(BranchTier::Standard))
        .with_memory_budget(Arc::clone(&global));
    let join_stmt = kvist_sql::parse_one(
        "SELECT b.id, d.pad FROM big_stream b JOIN small_dim d ON b.id = d.id",
    )
    .unwrap();
    if std_sess.can_stream(&join_stmt)
        && let Ok((_, Some((mut stream, wait)))) =
            std_sess.execute_in_parts(&join_stmt, &[], Vec::new(), |_| Ok(()))
    {
        drop(wait);
        // Run a Protected query that pushes past the 1.4 MiB watermark -> sheds the suspended stream!
        let mut prot = Session::new(store, "main")
            .with_limits(SessionLimits::for_tier(BranchTier::Protected))
            .with_memory_budget(Arc::clone(&global));
        let _ = prot
            .execute_sql("SELECT count(*) FROM (SELECT i, repeat('p', 500) FROM generate_series(1, 2500) i) t")
            .unwrap();
        // Run an innocent query on std_sess (clears Interrupt::oom_shed).
        std_sess.execute_sql("SELECT 1").unwrap();
        // Resuming the shed RowStream portal must STILL fail with 53200 and release held memory!
        let err = std_sess.next_rows(&mut stream).unwrap_err();
        assert_eq!(err.sqlstate(), "53200");
        drop(stream);
        assert_zero_global(&global, "after shed suspended RowStream");
    }
}

#[test]
fn correlated_subquery_releases_temporary_buffers_and_default_protected_is_unlimited() {
    let store = test_store();
    let global = Arc::new(GlobalMemoryBudget::new(64 * 1024 * 1024));
    let mut s = Session::new(store.clone(), "main").with_memory_budget(Arc::clone(&global));

    s.execute_sql(
        "CREATE TABLE outer_t (id INT PRIMARY KEY, k INT);
         INSERT INTO outer_t SELECT i, i % 50 FROM generate_series(1, 400) i;
         CREATE TABLE inner_t (id INT PRIMARY KEY, k INT, pad TEXT);
         INSERT INTO inner_t SELECT i, i % 50, repeat('z', 200) FROM generate_series(1, 200) i;",
    )
    .unwrap();
    assert_zero_global(&global, "after correlated setup");

    // With a tight 256kB work_mem, 400 correlated subquery invocations must release each probe's
    // temporary buffers instead of accumulating monotonically to >256kB!
    s.execute_sql("SET work_mem = '256kB'").unwrap();
    let res = s
        .execute_sql(
            "SELECT count(*) FROM outer_t o
             WHERE EXISTS (SELECT 1 FROM inner_t i WHERE i.k = o.k AND length(i.pad) > 0)",
        )
        .expect(
            "correlated subquery should track peak live memory, not monotonic cumulative bytes",
        );
    assert_eq!(res[0].rows[0][0], Value::Int64(400));
    assert_zero_global(&global, "after correlated subquery");

    // Standalone / Protected session without explicit SET work_mem and without global cap runs
    // unlimited (no artificial 64MB kill, tracking short-circuited) while SHOW work_mem works.
    let mut unlimited = Session::new(store, "main");
    assert_eq!(show(&mut unlimited, "work_mem"), "64MB");
    assert!(!kvist_sql::is_tracking_active());
    let big = unlimited
        .execute_sql(
            "SELECT count(*) FROM (SELECT i, repeat('a', 1024) FROM generate_series(1, 5000) i) t",
        )
        .unwrap();
    assert_eq!(big[0].rows[0][0], Value::Int64(5000));
}
