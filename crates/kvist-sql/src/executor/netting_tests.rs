//! Leaving out writes that change nothing makes no difference to anyone but the listeners.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use kvist_store::KvistStore;

use super::savepoint_tests::{Rng, copy, run, store};
use super::*;
use crate::commit::{FORCE_FULL_COMMIT_CHECKS, KEEP_WHOLE_BATCHES};
use crate::interrupt::InCommit;

const SETUP: &str = "
    CREATE TABLE t (id INT PRIMARY KEY, u INT UNIQUE, k INT, v TEXT DEFAULT 'v');
    CREATE INDEX t_k ON t (k);
    CREATE TABLE s (id SERIAL PRIMARY KEY, n INT);
    CREATE SEQUENCE q;
    CREATE TABLE p (id INT PRIMARY KEY);
    CREATE TABLE c (id INT PRIMARY KEY, p INT REFERENCES p ON DELETE CASCADE);
    CREATE TABLE x (id INT PRIMARY KEY, body TEXT, j JSONB, e VECTOR(2), n INT);
    CREATE INDEX x_body ON x USING bm25 (body);
    CREATE INDEX x_j ON x USING gin (j);
    INSERT INTO t (id, u, k) VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3);
    INSERT INTO p VALUES (1), (2), (3);
    INSERT INTO c VALUES (1, 1), (2, 2);
    INSERT INTO x SELECT g, 'word' || g || ' all', ('{\"k\": ' || g || '}')::jsonb,
        ('[' || g || ',1]')::vector, 0 FROM generate_series(1, 8) g;";

/// Several sessions on one store. The last one uses another database.
struct Side {
    st: KvistStore,
    sessions: Vec<Session>,
    /// How many keys the commits have written.
    written: Arc<AtomicUsize>,
    whole: bool,
}

impl Side {
    fn new(whole: bool, setup: &str) -> Self {
        KEEP_WHOLE_BATCHES.set(whole);
        let st = store();
        let written = Arc::new(AtomicUsize::new(0));
        let sum = Arc::clone(&written);
        st.on_commit_event(move |ev| _ = sum.fetch_add(ev.written_keys.len(), Ordering::Relaxed));
        let mut sessions: Vec<Session> = ["postgres", "postgres", "postgres", "other"]
            .map(|db| Session::new_for_database(st.clone(), "main", db))
            .into();
        run(&mut sessions[0], setup);
        run(&mut sessions[3], setup);
        for s in &mut sessions {
            // Nobody waits for long: whoever holds a lock is on this very thread.
            run(s, "SET lock_timeout = '1ms'");
        }
        Self {
            st,
            sessions,
            written,
            whole,
        }
    }

    /// The tags and rows of all statements, or the error.
    fn exec(&mut self, session: usize, sql: &str) -> Result<String, String> {
        KEEP_WHOLE_BATCHES.set(self.whole);
        let s = &mut self.sessions[session];
        let res = match sql.split_once('\n') {
            Some((sql, input)) if sql.starts_with("COPY") => {
                let res = copy(s, sql, input).map(|n| format!("COPY {n}"));
                res.inspect_err(|_| s.fail_transaction())
            }
            _ => (s.execute_sql(sql)).map(|res| {
                let show = |r: &QueryResult| format!("{} {:?}", r.command_tag, r.rows);
                res.iter().map(show).collect::<Vec<_>>().join("; ")
            }),
        };
        res.map_err(|e| format!("{} {e}", e.sqlstate()))
    }

    fn data(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let head = self.st.read_branch("main").unwrap();
        head.kv_range(None, None)
            .unwrap()
            .into_iter()
            .map(|(k, mut v)| {
                if strip_db_namespace(&k).first() == Some(&PREFIX_ROW)
                    && let Ok(len) = crate::types::row_payload_len(&v)
                {
                    v.truncate(len);
                }
                (k, v)
            })
            .collect()
    }
}

/// A statement that writes many rows, often with the values they have already, or a search.
fn bulk(rng: &mut Rng) -> String {
    let (a, b, c) = (rng.below(12), rng.below(12), rng.below(5));
    match rng.below(20) {
        0 => "UPDATE t SET k = k".into(),
        1 => format!("UPDATE t SET k = {c}"),
        2 => "UPDATE t SET u = -u".into(),
        3 => "UPDATE t SET id = id + 1, u = u".into(),
        4 => format!(
            "WITH w AS (UPDATE t SET v = 'v' RETURNING id) UPDATE t SET k = {c} WHERE id = {a}"
        ),
        5 => format!("DELETE FROM t WHERE id = {a}; INSERT INTO t VALUES ({a}, {a}, {c}, 'v')"),
        6 => "UPDATE c SET p = p".into(),
        7 => format!(
            "INSERT INTO t (id, u, k) SELECT g, g, {c} FROM generate_series({a}, {b}) g ON CONFLICT DO NOTHING"
        ),
        8 | 9 => "UPDATE x SET n = n + 1".into(),
        10 => "UPDATE x SET n = n, body = body".into(),
        11 => format!("UPDATE x SET body = 'word{a} all' WHERE id > {b}"),
        12 => format!("UPDATE x SET j = '{{\"k\": {a}}}' WHERE id > {b}"),
        13 => format!("UPDATE x SET e = '[{a},{b}]' WHERE id = {c}"),
        14 => format!("DELETE FROM x WHERE id = {a}"),
        15 => {
            format!("INSERT INTO x VALUES ({a}, 'word{b} new', '{{\"k\": {b}}}', '[{b},{c}]', 0)")
        }
        16 => format!("SELECT id, bm25_score(body, 'word{a}') FROM x ORDER BY 2 DESC, 1 LIMIT 5"),
        17 => format!("SELECT id FROM x WHERE j @> '{{\"k\": {a}}}' ORDER BY id"),
        18 => format!("SELECT id FROM x ORDER BY e <-> '[{a},{b}]', id LIMIT 3"),
        _ => format!("SELECT id FROM t WHERE k = {c} ORDER BY id"),
    }
}

/// Runs one random schedule on both sides. Returns how often each kind of result was seen, and how
/// many keys the two sides have written.
fn compare(seed: u64) -> (BTreeMap<String, usize>, [usize; 2]) {
    let mut setup = SETUP.to_string();
    // HNSW nodes are shared by all rows, so with such an index most transactions conflict.
    if seed.is_multiple_of(2) {
        setup += "CREATE INDEX x_e ON x USING hnsw (e);";
    }
    // Writes of more than 1000 rows take no locks.
    let many = seed % 8 == 1;
    if many {
        setup += "INSERT INTO t (id, u, k) SELECT g, g, 0 FROM generate_series(100, 1200) g;";
    }
    let mut sides = [Side::new(false, &setup), Side::new(true, &setup)];
    let start = sides[0].st.branch_head("main").unwrap();
    let mut rng = Rng(seed, start.0);
    let mut seen = BTreeMap::new();
    let mut log = String::new();
    let mut head = None;
    for _ in 0..if many { 60 } else { 250 } {
        let session = rng.below(4) as usize;
        let name = ["a", "b"][rng.below(2) as usize];
        let sql = match (sides[0].sessions[session].tx_status_byte(), rng.below(16)) {
            (b'I', 0..=5) => {
                let level = [
                    "READ COMMITTED",
                    "READ COMMITTED",
                    "REPEATABLE READ",
                    "SERIALIZABLE",
                ];
                format!("BEGIN ISOLATION LEVEL {}", level[rng.below(4) as usize])
            }
            (b'E', 0..=9) => "ROLLBACK".into(),
            (b'E', _) => format!("ROLLBACK TO {name}"),
            (b'T', 0) => format!("SAVEPOINT {name}"),
            (b'T', 1) => format!("ROLLBACK TO {name}"),
            (b'T', 2) => format!("RELEASE {name}"),
            (b'T', 3) => "ROLLBACK".into(),
            (b'T', 4..=6) => "COMMIT".into(),
            (_, 7..=9) => rng.statement(),
            _ => bulk(&mut rng),
        };
        log += &format!("{session}: {sql}\n");
        let [net, whole] = sides.each_mut().map(|side| side.exec(session, &sql));
        assert_eq!(net, whole, "seed {seed}:\n{log}");
        let kind = net.map_or_else(|e| e[..5].to_string(), |_| "ok".into());
        let verb = sql.split(' ').next().unwrap();
        *seen.entry(format!("{verb} {kind}")).or_default() += 1;

        let heads = sides
            .each_ref()
            .map(|side| side.st.branch_head("main").unwrap());
        assert_eq!(heads[0], heads[1], "commits, seed {seed}:\n{log}");
        if head.replace(heads[0]) != Some(heads[0]) {
            let [net, whole] = sides.each_ref().map(Side::data);
            assert!(net == whole, "data, seed {seed}:\n{log}");
        }
    }
    let written = sides.map(|side| side.written.load(Ordering::Relaxed));
    (seen, written)
}

#[test]
fn schedules_do_the_same_with_and_without_netting() {
    let results: Vec<_> = std::thread::scope(|sc| {
        let threads: Vec<_> = (0..4)
            .map(|t| sc.spawn(move || (0..12).map(|n| compare(n * 4 + t)).collect::<Vec<_>>()))
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect()
    });
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let mut written = [0, 0];
    for (part, w) in results {
        for (what, n) in part {
            *seen.entry(what).or_default() += n;
        }
        written = [written[0] + w[0], written[1] + w[1]];
    }
    // The schedules are worth something only if all of this happens.
    for what in [
        "COMMIT ok",
        "COMMIT 40001",
        "UPDATE ok",
        "UPDATE 55P03",
        "UPDATE 23505",
        "COPY ok",
        "ALTER ok",
        "ROLLBACK ok",
        "RELEASE ok",
    ] {
        assert!(seen.get(what).is_some_and(|n| *n >= 5), "{what}: {seen:?}");
    }
    assert!(written[0] * 5 < written[1] * 4, "{written:?}");
}

#[test]
fn netting_can_be_cancelled() {
    let st = store();
    let batch = || {
        let mut batch = WriteBatch::new("main");
        for i in 0..5_000u32 {
            batch.put(i.to_be_bytes(), "x");
        }
        batch
    };
    let ws = WriteSet::locked_rows(Arc::new(st.read_branch("main").unwrap()), BTreeSet::new());
    let interrupt = Interrupt::default();
    assert_eq!(ws.net_changes(batch(), &interrupt).unwrap().len(), 5_000);
    interrupt.terminate();
    let err = ws.net_changes(batch(), &interrupt).err().unwrap();
    assert_eq!(err.sqlstate(), "57P01");
}

/// Nothing of it is there afterwards, and nobody has to wait for its locks.
#[test]
fn a_statement_can_stop_while_its_commit_is_applied() {
    let code =
        |s: &mut Session, sql: &str| s.execute_sql(sql).map_or_else(|e| e.sqlstate(), |_| "ok");
    let st = store();
    let mut b = Session::new(st.clone(), "main");
    run(
        &mut b,
        "CREATE TABLE t (id INT PRIMARY KEY, n INT); CREATE TABLE last (id INT PRIMARY KEY);
         INSERT INTO t SELECT g, 0 FROM generate_series(1, 2000) g; INSERT INTO last VALUES (1);
         SET lock_timeout = '1s'",
    );
    let sum = |s: &mut Session| {
        let res = s.execute_sql("SELECT sum(n) FROM t").unwrap();
        res[0].rows[0][0].to_string()
    };
    let update = "UPDATE t SET n = n + 1";
    for level in ["", "READ COMMITTED", "REPEATABLE READ"] {
        let mut a = Session::new(st.clone(), "main");
        let before: u64 = sum(&mut b).parse().unwrap();
        let last = match level {
            "" => update,
            _ => {
                run(&mut a, &format!("BEGIN ISOLATION LEVEL {level}; {update}"));
                "COMMIT"
            }
        };
        *a.interrupt().in_commit.lock().unwrap() = Some(InCommit::Timeout);
        assert_eq!(code(&mut a, last), "57014", "{level}");
        assert_eq!(sum(&mut a), before.to_string(), "{level}");
        for s in [&mut b, &mut a] {
            assert_eq!(code(s, update), "ok", "{level}");
        }
        assert_eq!(sum(&mut a), (before + 4_000).to_string(), "{level}");
    }

    let mut a = Session::new(st.clone(), "main");
    a.interrupt().watch_client(|| None);
    *a.interrupt().in_commit.lock().unwrap() = Some(InCommit::LookForClient);
    assert_eq!(code(&mut a, update), "08006");
    assert!(a.is_terminated());
    assert_eq!(sum(&mut b), "12000");
    assert_eq!(code(&mut b, update), "ok");
}

struct FixedClock;
impl kvist_store::Clock for FixedClock {
    fn now_ms(&self) -> u64 {
        1_700_000_000_000
    }
}

fn det_store() -> KvistStore {
    let io = || Arc::new(kvist_store::SimIo::new());
    KvistStore::open_with_io(
        io(),
        io(),
        Arc::new(FixedClock),
        kvist_store::StoreConfig::default(),
    )
    .unwrap()
}

/// Pair of stores comparing the new bulk-DDL commit path (`FORCE_FULL_COMMIT_CHECKS = false`)
/// against the old full-WriteSet / full-`net_changes` path (`true`).
struct DdlSide {
    st: KvistStore,
    sessions: Vec<Session>,
    events: Arc<std::sync::Mutex<Vec<Vec<Vec<u8>>>>>,
    force_full: bool,
}

impl DdlSide {
    fn new(force_full: bool, setup: &str) -> Self {
        FORCE_FULL_COMMIT_CHECKS.set(force_full);
        let st = det_store();
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let ev_log = Arc::clone(&events);
        st.on_commit_event(move |ev| {
            ev_log.lock().unwrap().push(ev.written_keys.clone());
        });
        let mut sessions: Vec<Session> = ["postgres", "postgres", "postgres", "other"]
            .map(|db| Session::new_for_database(st.clone(), "main", db))
            .into();
        run(&mut sessions[0], setup);
        for s in &mut sessions {
            run(s, "SET lock_timeout = '1ms'");
        }
        events.lock().unwrap().clear();
        Self {
            st,
            sessions,
            events,
            force_full,
        }
    }

    fn exec(&mut self, session: usize, sql: &str) -> Result<String, String> {
        FORCE_FULL_COMMIT_CHECKS.set(self.force_full);
        let res = self.sessions[session].execute_sql(sql).map(|res| {
            let show = |r: &QueryResult| format!("{} {:?}", r.command_tag, r.rows);
            res.iter().map(show).collect::<Vec<_>>().join("; ")
        });
        res.map_err(|e| format!("{} {e}", e.sqlstate()))
    }

    fn take_events(&self) -> Vec<Vec<Vec<u8>>> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }

    fn data(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let head = self.st.read_branch("main").unwrap();
        head.kv_range(None, None)
            .unwrap()
            .into_iter()
            .map(|(k, mut v)| {
                if strip_db_namespace(&k).first() == Some(&PREFIX_ROW)
                    && let Ok(len) = crate::types::row_payload_len(&v)
                {
                    v.truncate(len);
                }
                (k, v)
            })
            .collect()
    }
}

fn assert_sides_equal(sides: &mut [DdlSide; 2], step: &str) {
    let evs = sides.each_ref().map(DdlSide::take_events);
    assert_eq!(evs[0], evs[1], "written_keys mismatch at {step}");
    let heads = sides.each_ref().map(|s| s.st.branch_head("main").unwrap());
    assert_eq!(heads[0], heads[1], "commit head mismatch at {step}");
    let data = sides.each_ref().map(DdlSide::data);
    assert!(data[0] == data[1], "KV data mismatch at {step}");
}

#[test]
fn ddl_skip_netting_concurrent_tx_and_row_locks_match_old_path() {
    let setup = "
        CREATE SEQUENCE q;
        CREATE TABLE t (id INT, a INT);
        INSERT INTO t SELECT g, g * 3 FROM generate_series(1, 2100) g;
        CREATE TABLE other (id INT PRIMARY KEY, n INT);
        INSERT INTO other VALUES (1, 0);";
    let ddls = [
        "ALTER TABLE t ADD PRIMARY KEY (id)",
        "ALTER TABLE t ADD CONSTRAINT t_u UNIQUE (a)",
        "CREATE INDEX t_a ON t (a)",
        "ALTER TABLE t ADD COLUMN r TEXT DEFAULT repeat('x', 5000)",
        "ALTER TABLE t ALTER COLUMN a TYPE BIGINT",
        "TRUNCATE TABLE t",
    ];
    for ddl in ddls {
        // 1. Concurrent REPEATABLE READ / SERIALIZABLE reading before DDL and writing after.
        for level in ["REPEATABLE READ", "SERIALIZABLE"] {
            let mut sides = [DdlSide::new(false, setup), DdlSide::new(true, setup)];
            for (s, sql) in [
                (0, format!("BEGIN ISOLATION LEVEL {level}")),
                (0, "SELECT count(*) FROM t".into()),
                (1, ddl.into()),
                (0, "INSERT INTO t VALUES (99999, 1)".into()),
                (0, "COMMIT".into()),
                (0, "ROLLBACK".into()),
            ] {
                let res = sides.each_mut().map(|side| side.exec(s, &sql));
                assert_eq!(res[0], res[1], "{ddl} / {level} / {sql}");
                assert_sides_equal(&mut sides, &format!("{ddl}/{level}/{sql}"));
            }
        }
        // 2. Concurrent SELECT ... FOR UPDATE holds RowShare + row lock on `t`:
        // ShareRowExclusive does NOT conflict with RowShare, so `locked_by_others` must catch it.
        {
            let mut sides = [DdlSide::new(false, setup), DdlSide::new(true, setup)];
            for (s, sql) in [
                (0, "BEGIN"),
                (0, "SELECT * FROM t WHERE id = 5 FOR UPDATE"),
                (1, ddl),
                (0, "COMMIT"),
                (1, ddl),
            ] {
                let res = sides.each_mut().map(|side| side.exec(s, sql));
                assert_eq!(res[0], res[1], "row lock {ddl} / {sql}");
                assert_sides_equal(&mut sides, &format!("row_lock/{ddl}/{sql}"));
            }
        }
        // 3. Concurrent write to unrelated table does not block DDL.
        {
            let mut sides = [DdlSide::new(false, setup), DdlSide::new(true, setup)];
            for (s, sql) in [
                (0, "BEGIN"),
                (0, "UPDATE other SET n = n + 1 WHERE id = 1"),
                (1, ddl),
                (0, "COMMIT"),
            ] {
                let res = sides.each_mut().map(|side| side.exec(s, sql));
                assert_eq!(res[0], res[1], "other table {ddl} / {sql}");
                assert_sides_equal(&mut sides, &format!("other/{ddl}/{sql}"));
            }
        }
    }
    FORCE_FULL_COMMIT_CHECKS.set(false);
}

#[test]
fn ddl_skip_netting_foreign_keys_and_savepoints_match_old_path() {
    // Foreign keys pointing at the rewritten table.
    let fk_setup = "
        CREATE TABLE p (id INT, a INT);
        INSERT INTO p SELECT g, g FROM generate_series(1, 2100) g;
        ALTER TABLE p ADD PRIMARY KEY (id);
        CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id));
        INSERT INTO c SELECT g, g FROM generate_series(1, 50) g;";
    let mut sides = [DdlSide::new(false, fk_setup), DdlSide::new(true, fk_setup)];
    for (s, sql) in [
        (0, "TRUNCATE TABLE p"),
        (0, "ALTER TABLE p ADD CONSTRAINT p_u UNIQUE (a)"),
        (0, "ALTER TABLE p ALTER COLUMN a TYPE BIGINT"),
        (0, "BEGIN ISOLATION LEVEL REPEATABLE READ"),
        (0, "INSERT INTO c VALUES (999, 10)"),
        (1, "TRUNCATE TABLE p CASCADE"),
        (0, "COMMIT"),
        (0, "ROLLBACK"),
    ] {
        let res = sides.each_mut().map(|side| side.exec(s, sql));
        assert_eq!(res[0], res[1], "fk {sql}");
        assert_sides_equal(&mut sides, &format!("fk/{sql}"));
    }

    // Savepoint rollback around full-table DDL.
    let sp_setup = "
        CREATE TABLE t (id INT, a INT);
        INSERT INTO t SELECT g, g FROM generate_series(1, 2100) g;";
    for ddl in [
        "ALTER TABLE t ADD PRIMARY KEY (id)",
        "ALTER TABLE t ADD CONSTRAINT t_u UNIQUE (a)",
        "CREATE INDEX t_a ON t (a)",
        "TRUNCATE TABLE t",
    ] {
        let mut sides = [DdlSide::new(false, sp_setup), DdlSide::new(true, sp_setup)];
        for sql in [
            "BEGIN",
            "SAVEPOINT s1",
            ddl,
            "ROLLBACK TO SAVEPOINT s1",
            "COMMIT",
            "BEGIN",
            ddl,
            "SAVEPOINT s2",
            "INSERT INTO t VALUES (99999, 99999)",
            "ROLLBACK TO SAVEPOINT s2",
            "COMMIT",
        ] {
            let res = sides.each_mut().map(|side| side.exec(0, sql));
            assert_eq!(res[0], res[1], "savepoint {ddl} / {sql}");
            assert_sides_equal(&mut sides, &format!("sp/{ddl}/{sql}"));
        }
    }
    FORCE_FULL_COMMIT_CHECKS.set(false);
}

#[test]
fn ddl_skip_netting_cdc_branch_diff_and_same_key_overlap_match_old_path() {
    let setup = "
        CREATE SEQUENCE q;
        CREATE TABLE t (id INT, a INT, b TEXT);
        INSERT INTO t SELECT g, g * 2, 'v' || g FROM generate_series(1, 2100) g;";
    let mut sides = [DdlSide::new(false, setup), DdlSide::new(true, setup)];
    for side in &sides {
        side.st.create_branch("dev", "main").unwrap();
    }
    let steps = [
        // Disjoint keyless -> PK (skips net_changes + WriteSet::keys + overlay)
        "ALTER TABLE t ADD PRIMARY KEY (id)",
        // Unique constraint & index (skip net_changes + overlay)
        "ALTER TABLE t ADD CONSTRAINT t_u UNIQUE (a)",
        "ALTER TABLE t ADD COLUMN u2 INT UNIQUE",
        "CREATE INDEX t_b ON t (b)",
        // Same key deleted and put in one batch: drop PK (keeps row keys) then re-add SAME PK
        "ALTER TABLE t DROP CONSTRAINT t_pkey",
        "ALTER TABLE t ADD PRIMARY KEY (id)",
        // Partial/swap overlap: drop PK then add PK on `a` (even numbers 2..4200 overlap 2..2100!)
        "ALTER TABLE t DROP CONSTRAINT t_pkey",
        "ALTER TABLE t ADD PRIMARY KEY (a)",
        // Full-table rewrites: ADD COLUMN with volatile default rewrite, ALTER TYPE, DROP COLUMN
        "ALTER TABLE t ADD COLUMN c BIGINT DEFAULT nextval('q')",
        "ALTER TABLE t ALTER COLUMN a TYPE BIGINT",
        "ALTER TABLE t DROP COLUMN c",
        // TRUNCATE + reload
        "TRUNCATE TABLE t",
        "INSERT INTO t (id, a, b) SELECT g, g, 'r' || g FROM generate_series(1, 2100) g",
        // DEFERRABLE PK
        "ALTER TABLE t DROP CONSTRAINT t_pkey",
        "ALTER TABLE t ADD PRIMARY KEY (id) DEFERRABLE",
    ];
    for sql in steps {
        let res = sides.each_mut().map(|side| side.exec(0, sql));
        assert_eq!(res[0], res[1], "step {sql}");
        assert_sides_equal(&mut sides, sql);
        let diffs = sides
            .each_ref()
            .map(|side| side.st.diff_branches("dev", "main").unwrap().0);
        assert!(diffs[0] == diffs[1], "branch diff mismatch after {sql}");
    }
    FORCE_FULL_COMMIT_CHECKS.set(false);
}

#[test]
fn ddl_skip_netting_random_schedules_match_old_path() {
    let setup = "
        CREATE TABLE t (id INT, a INT, b INT);
        INSERT INTO t SELECT g, g, g % 7 FROM generate_series(1, 2050) g;
        CREATE TABLE small (id INT, a INT);
        INSERT INTO small SELECT g, g FROM generate_series(1, 10) g;
        CREATE TABLE p (id INT PRIMARY KEY);
        INSERT INTO p SELECT g FROM generate_series(1, 10) g;
        CREATE TABLE c (id INT PRIMARY KEY, pid INT REFERENCES p (id));
        INSERT INTO c VALUES (1, 1), (2, 2);";
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    for seed in 1..=8u64 {
        let mut sides = [DdlSide::new(false, setup), DdlSide::new(true, setup)];
        let start = sides[0].st.branch_head("main").unwrap();
        let mut rng = Rng(seed + 1000, start.0);
        let mut log = String::new();
        for _ in 0..45 {
            let session = rng.below(3) as usize;
            let tbl = if rng.below(3) == 0 { "small" } else { "t" };
            let n = rng.below(5) + 1;
            let sql = match (sides[0].sessions[session].tx_status_byte(), rng.below(18)) {
                (b'I', 0..=2) => {
                    let lvl = ["READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"]
                        [rng.below(3) as usize];
                    format!("BEGIN ISOLATION LEVEL {lvl}")
                }
                (b'E', 0..=10) => "ROLLBACK".into(),
                (b'E', _) => "ROLLBACK TO sp".into(),
                (b'T', 0) => "SAVEPOINT sp".into(),
                (b'T', 1) => "ROLLBACK TO sp".into(),
                (b'T', 2) => "ROLLBACK".into(),
                (b'T', 3..=5) => "COMMIT".into(),
                (_, 6) => format!("ALTER TABLE {tbl} ADD PRIMARY KEY (id)"),
                (_, 7) => format!("ALTER TABLE {tbl} DROP CONSTRAINT {tbl}_pkey"),
                (_, 8) => format!("ALTER TABLE {tbl} ADD CONSTRAINT u_{n} UNIQUE (a)"),
                (_, 9) => format!("ALTER TABLE {tbl} DROP CONSTRAINT u_{n}"),
                (_, 10) => format!("CREATE INDEX i_{n} ON {tbl} (a)"),
                (_, 11) => format!("DROP INDEX i_{n}"),
                (_, 12) => format!("SELECT * FROM {tbl} WHERE id = {n} FOR UPDATE"),
                (_, 13) => format!("UPDATE {tbl} SET a = a + 1 WHERE id = {n}"),
                (_, 14) => format!(
                    "INSERT INTO {tbl} (id, a) VALUES ({}, {})",
                    5000 + n,
                    5000 + n
                ),
                (_, 15) => format!("TRUNCATE TABLE {tbl}"),
                (_, 16) => "TRUNCATE TABLE p".into(),
                _ => format!("SELECT count(*) FROM {tbl}"),
            };
            log += &format!("{session}: {sql}\n");
            let res = sides.each_mut().map(|side| side.exec(session, &sql));
            assert_eq!(res[0], res[1], "seed {seed}:\n{log}");
            assert_sides_equal(&mut sides, &format!("seed {seed}:\n{log}"));
            let kind = res[0]
                .as_ref()
                .map_or_else(|e| e[..5].to_string(), |_| "ok".into());
            let verb = sql.split(' ').next().unwrap();
            *seen.entry(format!("{verb} {kind}")).or_default() += 1;
        }
    }
    FORCE_FULL_COMMIT_CHECKS.set(false);
    for what in ["ALTER ok", "CREATE ok", "TRUNCATE ok", "COMMIT ok"] {
        assert!(seen.get(what).is_some_and(|n| *n >= 3), "{what}: {seen:?}");
    }
}

#[test]
fn ddl_single_action_without_own_tx_matches_old_path() {
    // 1. ADD COLUMN id SERIAL and ADD COLUMN .. GENERATED ALWAYS AS IDENTITY (2,100 rows so bulk
    //    WriteSet skip also runs; check catalog, sequence values, and next INSERTs).
    let ser_setup = "
        CREATE TABLE t (a INT);
        INSERT INTO t SELECT g FROM generate_series(1, 2100) g;";
    let mut sides = [
        DdlSide::new(false, ser_setup),
        DdlSide::new(true, ser_setup),
    ];
    for sql in [
        "ALTER TABLE t ADD COLUMN id SERIAL",
        "ALTER TABLE t ADD COLUMN gid INT GENERATED ALWAYS AS IDENTITY",
        "INSERT INTO t (a) VALUES (9999)",
        "SELECT count(*), min(id), max(id), min(gid), max(gid) FROM t",
        "SELECT schemaname, sequencename, last_value FROM pg_sequences ORDER BY sequencename",
    ] {
        let res = sides.each_mut().map(|side| side.exec(0, sql));
        assert_eq!(res[0], res[1], "serial/identity {sql}");
        assert_sides_equal(&mut sides, &format!("serial/{sql}"));
    }

    // 2. ADD COLUMN x INT DEFAULT f() where f inserts into another table, and where f raises an
    //    error on row 1,000 (nothing may remain in either table).
    let fn_setup = "
        CREATE TABLE log_ok (n INT);
        CREATE TABLE log_err (n INT);
        CREATE SEQUENCE fn_seq_ok;
        CREATE SEQUENCE fn_seq_err;
        CREATE FUNCTION f_ok() RETURNS INT LANGUAGE plpgsql AS $$
        DECLARE v INT;
        BEGIN
            v := nextval('fn_seq_ok');
            INSERT INTO log_ok VALUES (v);
            RETURN v;
        END;
        $$;
        CREATE FUNCTION f_fail() RETURNS INT LANGUAGE plpgsql AS $$
        DECLARE v INT;
        BEGIN
            v := nextval('fn_seq_err');
            INSERT INTO log_err VALUES (v);
            IF v = 1000 THEN
                RAISE EXCEPTION 'boom on row 1000';
            END IF;
            RETURN v;
        END;
        $$;
        CREATE TABLE t (id INT PRIMARY KEY, a INT);
        INSERT INTO t SELECT g, g FROM generate_series(1, 2100) g;";
    let mut sides = [DdlSide::new(false, fn_setup), DdlSide::new(true, fn_setup)];
    for sql in [
        "ALTER TABLE t ADD COLUMN x INT DEFAULT f_ok()",
        "SELECT count(*), min(x), max(x) FROM t",
        "SELECT count(*), min(n), max(n) FROM log_ok",
        "ALTER TABLE t ADD COLUMN y INT DEFAULT f_fail()",
        "SELECT count(*) FROM log_err",
        "SELECT column_name FROM information_schema.columns WHERE table_name = 't' ORDER BY ordinal_position",
    ] {
        let res = sides.each_mut().map(|side| side.exec(0, sql));
        assert_eq!(res[0], res[1], "fn default {sql}");
        if sql.contains("f_fail") {
            assert!(res[0].is_err(), "f_fail must error");
            // `save_unsaved_sequences(false)` on error drops its `WalSyncFuture`, which notifies
            // listeners from a spawned thread; wait for that one sequence commit event on both.
            for side in &sides {
                side.st.wait_durable().unwrap();
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
                while side.events.lock().unwrap().is_empty() && std::time::Instant::now() < deadline
                {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            }
            assert_sides_equal(&mut sides, &format!("fn/{sql}"));
        } else if sql == "SELECT count(*) FROM log_err" {
            assert!(
                res[0].as_ref().unwrap().contains("0"),
                "nothing may remain in log_err: {:?}",
                res[0]
            );
            assert_sides_equal(&mut sides, &format!("fn/{sql}"));
        } else {
            assert_sides_equal(&mut sides, &format!("fn/{sql}"));
        }
    }

    // 3. ADD CONSTRAINT .. FOREIGN KEY with a violation, and VALIDATE CONSTRAINT while another
    //    session writes (concurrently).
    let fk_setup = "
        CREATE TABLE p (id INT PRIMARY KEY);
        INSERT INTO p SELECT g FROM generate_series(1, 2100) g;
        CREATE TABLE c (id INT PRIMARY KEY, pid INT);
        INSERT INTO c SELECT g, g FROM generate_series(1, 2100) g;
        UPDATE c SET pid = 999999 WHERE id = 1500;";
    let mut sides = [DdlSide::new(false, fk_setup), DdlSide::new(true, fk_setup)];
    for (s, sql) in [
        (
            0,
            "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (pid) REFERENCES p (id)",
        ),
        (
            0,
            "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (pid) REFERENCES p (id) NOT VALID",
        ),
        (0, "UPDATE c SET pid = 1500 WHERE id = 1500"),
        // Another session holds a write tx on `c` while VALIDATE CONSTRAINT runs:
        (1, "BEGIN"),
        (1, "INSERT INTO c VALUES (3000, 1)"),
        (0, "ALTER TABLE c VALIDATE CONSTRAINT c_fk"),
        (1, "COMMIT"),
        (0, "ALTER TABLE c VALIDATE CONSTRAINT c_fk"),
        (
            0,
            "SELECT conname, convalidated FROM pg_constraint WHERE conname = 'c_fk'",
        ),
    ] {
        let res = sides.each_mut().map(|side| side.exec(s, sql));
        assert_eq!(res[0], res[1], "fk/validate {sql}");
        assert_sides_equal(&mut sides, &format!("fk_val/{sql}"));
    }

    // 4. ENABLE ROW LEVEL SECURITY + CREATE POLICY around a full-table rewrite.
    let rls_setup = "
        CREATE TABLE r (id INT, a INT, owner TEXT);
        INSERT INTO r SELECT g, g, CASE WHEN g % 2 = 0 THEN 'alice' ELSE 'bob' END FROM generate_series(1, 2100) g;";
    let mut sides = [
        DdlSide::new(false, rls_setup),
        DdlSide::new(true, rls_setup),
    ];
    for sql in [
        "ALTER TABLE r ENABLE ROW LEVEL SECURITY",
        "ALTER TABLE r FORCE ROW LEVEL SECURITY",
        "CREATE POLICY p_alice ON r USING (owner = 'alice')",
        "ALTER TABLE r ADD PRIMARY KEY (id)",
        "ALTER TABLE r ALTER COLUMN a TYPE BIGINT",
        "ALTER TABLE r ADD COLUMN tag TEXT DEFAULT repeat('z', 5000)",
        "ALTER TABLE r DROP COLUMN tag",
        "SELECT policyname, tablename FROM pg_policies WHERE tablename = 'r'",
        "SELECT relname, relrowsecurity, relforcerowsecurity FROM pg_class WHERE relname = 'r'",
        "SELECT count(*) FROM r",
    ] {
        let res = sides.each_mut().map(|side| side.exec(0, sql));
        assert_eq!(res[0], res[1], "rls {sql}");
        assert_sides_equal(&mut sides, &format!("rls/{sql}"));
    }

    // 5. Table with full-text (BM25) and GIN index for TRUNCATE and full-table rewrite.
    let fts_setup = "
        CREATE TABLE docs (id INT PRIMARY KEY, a INT, body TEXT, meta JSONB);
        CREATE INDEX docs_body ON docs USING bm25 (body);
        CREATE INDEX docs_meta ON docs USING gin (meta);
        INSERT INTO docs SELECT g, g, 'term' || (g % 50) || ' common',
            ('{\"k\": ' || (g % 50) || '}')::jsonb FROM generate_series(1, 2100) g;";
    let mut sides = [
        DdlSide::new(false, fts_setup),
        DdlSide::new(true, fts_setup),
    ];
    for sql in [
        "ALTER TABLE docs ADD COLUMN tag TEXT DEFAULT repeat('q', 5000)",
        "ALTER TABLE docs ALTER COLUMN a TYPE BIGINT",
        "SELECT count(*) FROM docs WHERE meta @> '{\"k\": 7}'",
        "SELECT id FROM docs ORDER BY bm25_score(body, 'term7') DESC, id LIMIT 5",
        "TRUNCATE TABLE docs",
        "SELECT count(*) FROM docs",
        "INSERT INTO docs (id, a, body, meta) VALUES (1, 1, 'term7 common', '{\"k\": 7}')",
        "SELECT count(*) FROM docs WHERE meta @> '{\"k\": 7}'",
        "SELECT id FROM docs ORDER BY bm25_score(body, 'term7') DESC, id LIMIT 5",
    ] {
        let res = sides.each_mut().map(|side| side.exec(0, sql));
        assert_eq!(res[0], res[1], "fts/gin {sql}");
        assert_sides_equal(&mut sides, &format!("fts_gin/{sql}"));
    }
    FORCE_FULL_COMMIT_CHECKS.set(false);
}
