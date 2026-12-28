//! An index that is made for a table with rows must have the same entries as one that was there
//! before the rows, and as one made the old way (`WHERE true`).

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use common::{code, parallel, run, sess, store};
use kvist_sql::Session;
use kvist_store::{KvistStore, SimIo, StorageIo, StoreConfig, SystemClock};

const INDEXES: &[&str] = &[
    "CREATE INDEX x ON t (a)",
    "CREATE INDEX x ON t (a DESC)",
    "CREATE INDEX x ON t (late)",
    "CREATE INDEX x ON t (b, a)",
    "CREATE INDEX x ON t (b DESC, a ASC)",
    "CREATE INDEX x ON t (a, a)",
    "CREATE INDEX x ON t (s)",
    "CREATE INDEX x ON t (s, b, id)",
    "CREATE INDEX x ON t (raw)",
    "CREATE INDEX x ON t (f)",
    "CREATE INDEX x ON t (n)",
    "CREATE INDEX x ON t (tags)",
    "CREATE INDEX x ON t (d) INCLUDE (big)",
    "CREATE UNIQUE INDEX x ON t (id)",
    "CREATE UNIQUE INDEX x ON t (a, id)",
    "CREATE UNIQUE INDEX x ON t (one)",
    "CREATE UNIQUE INDEX x ON t (u) NULLS NOT DISTINCT",
    "CREATE UNIQUE INDEX x ON t (n, id)",
    // These are made row by row.
    "CREATE INDEX x ON t (lower(s))",
    "CREATE INDEX x ON t (a) WHERE b > 1",
];

/// `one` is the same for few rows only, but NULL for most. `s` is long, and mostly starts the same.
const ROWS: &str = "SELECT i, i * 7919 % 500, repeat('b', i % 5 * 1500), i % 4,
    CASE WHEN i % 5 > 0 THEN repeat('same ', i % 7) || i % 50 END,
    decode(repeat('61', 16) || '00' || lpad(to_hex(i % 200), 4, '0'), 'hex'),
    CASE WHEN i % 60 = 0 THEN i END,
    (i % 9 - 4) / 2.0, (i % 13 - 6) / 4.0, ARRAY[i % 3, NULL, i % 11],
    '2024-01-01'::timestamp + (i % 77) * interval '1 hour',
    CASE WHEN i > 1 THEN ('00000000-0000-0000-0000-' || lpad(i::text, 12, '0'))::uuid END, i % 6";

fn create(key: &str) -> String {
    format!(
        "CREATE TABLE before (id INT);
         CREATE TABLE t (id INT {key}, a INT, big TEXT, b BIGINT, s TEXT, raw BYTEA, one INT,
            f FLOAT8, n NUMERIC, tags INT[], d TIMESTAMP, u UUID, late SMALLINT);
         CREATE TABLE after (id INT);
         INSERT INTO before VALUES (1);
         INSERT INTO after VALUES (1);"
    )
}

/// All index entries, without the ids of the table and the index.
fn entries(s: &Session) -> Vec<Vec<u8>> {
    let snapshot = s.store().read_branch("main").unwrap();
    let all = snapshot.range(None, None).unwrap().into_iter();
    all.filter_map(|(key, _)| match kvist_store::strip_database_prefix(&key) {
        [0x03, rest @ ..] => Some(rest[8..].to_vec()),
        _ => None,
    })
    .collect()
}

/// All index entries grouped by `index_id`, without the ids of the table and the index.
fn entries_by_index(s: &Session) -> BTreeMap<u32, Vec<Vec<u8>>> {
    let snapshot = s.store().read_branch("main").unwrap();
    let mut by_id: BTreeMap<u32, Vec<Vec<u8>>> = BTreeMap::new();
    for (key, _) in snapshot.range(None, None).unwrap() {
        if let [0x03, rest @ ..] = kvist_store::strip_database_prefix(&key)
            && rest.len() >= 8
        {
            let id = u32::from_be_bytes(rest[4..8].try_into().unwrap());
            by_id.entry(id).or_default().push(rest[8..].to_vec());
        }
    }
    by_id
}

/// Assert that the two indexes on the table have identical entries (or both have none).
fn assert_two_indexes_match(s: &Session, expected_count: Option<usize>, label: &str) {
    let by_id = entries_by_index(s);
    if expected_count == Some(0) {
        assert!(by_id.is_empty(), "{label}: {by_id:?}");
        return;
    }
    assert_eq!(
        by_id.len(),
        2,
        "{label}: expected 2 indexes, got {}",
        by_id.len()
    );
    let mut iter = by_id.into_values();
    let first = iter.next().unwrap();
    let second = iter.next().unwrap();
    if let Some(n) = expected_count {
        assert_eq!(first.len(), n, "{label}");
    }
    assert_eq!(first, second, "{label}");
}

#[test]
fn a_new_index_has_the_entries_of_all_rows() {
    for key in ["PRIMARY KEY", ""] {
        for index in INDEXES {
            let mut s = sess(&store());
            run(&mut s, &format!("{}{index}", create(key)));
            run(
                &mut s,
                &format!("INSERT INTO t {ROWS} FROM generate_series(1, 1500) i"),
            );
            let expected = entries(&s);
            assert!(expected.len() > 100, "{index}");
            // The rows keep their keys, also without a primary key.
            run(&mut s, "DROP INDEX x");
            assert!(entries(&s).is_empty());
            run(&mut s, index);
            assert!(entries(&s) == expected, "{index}, {key}");
        }
    }
}

/// Edge sizes around block boundaries (0, 1, 50, 51), short keys (< 16 bytes), and long text/bytea
/// keys sharing more than 16 leading bytes.
#[test]
fn boundary_sizes_short_keys_and_long_shared_prefixes() {
    // Keys shorter than 16 bytes after the index prefix (BOOL PK + NULL/BOOL value).
    {
        let mut s = sess(&store());
        run(
            &mut s,
            "CREATE TABLE tiny (id BOOL PRIMARY KEY, f BOOL);
             INSERT INTO tiny VALUES (false, NULL), (true, false);",
        );
        run(&mut s, "CREATE INDEX fast ON tiny (f)");
        run(&mut s, "CREATE INDEX old ON tiny (f) WHERE true");
        assert_two_indexes_match(&s, Some(2), "tiny");
    }

    // Exact block boundaries in debug (KEYS_PER_BLOCK = 50).
    for count in [0, 1, 50, 51, 200] {
        let mut s = sess(&store());
        run(
            &mut s,
            &format!(
                "CREATE TABLE t (id INT PRIMARY KEY, s TEXT, raw BYTEA);
                 INSERT INTO t SELECT i,
                    '0123456789abcdef_shared_prefix_' || CASE WHEN i % 3 = 0 THEN 'åäö_' ELSE '' END || lpad((count_rev)::text, 5, '0'),
                    decode(repeat('78', 20) || '00' || lpad(to_hex(count_rev), 6, '0'), 'hex')
                 FROM (SELECT i, ({count} - i) AS count_rev FROM generate_series(1, {count}) i) q;"
            ),
        );
        for cols in ["(s)", "(s DESC)", "(raw)", "(s, raw)"] {
            run(&mut s, &format!("CREATE INDEX fast ON t {cols}"));
            run(&mut s, &format!("CREATE INDEX old ON t {cols} WHERE true"));
            assert_two_indexes_match(&s, Some(count), &format!("{count} {cols}"));
            run(&mut s, "DROP INDEX fast; DROP INDEX old;");
        }
        // Unique index on long text sharing >16-byte prefix succeeds when tails differ.
        run(&mut s, "CREATE UNIQUE INDEX u_s ON t (s)");
        assert_eq!(entries(&s).len(), count);
    }

    // Unique index on long text sharing >16-byte prefix catches duplicate differing after byte 24.
    {
        let mut s = sess(&store());
        run(
            &mut s,
            "CREATE TABLE t (id INT PRIMARY KEY, s TEXT);
             INSERT INTO t SELECT i, '0123456789abcdef_same_prefix_' || i FROM generate_series(1, 300) i;
             UPDATE t SET s = '0123456789abcdef_same_prefix_42' WHERE id = 275;",
        );
        let err = s
            .execute_sql("CREATE UNIQUE INDEX u_long ON t (s)")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505");
        let shown = format!("{err:?}");
        assert!(
            shown.contains("Key (s)=(0123456789abcdef_same_prefix_42) is duplicated."),
            "{shown}"
        );
    }
}

/// What the transaction wrote is not in the tree yet. This is also in another database, with and
/// without a primary key.
#[test]
fn a_new_index_has_the_rows_of_its_transaction() {
    let changes = "DELETE FROM t WHERE id < 40 OR id % 10 = 3;
        UPDATE t SET a = -a, s = 'new' || id WHERE id % 10 = 4;
        INSERT INTO t SELECT i, i, 'x', 1, 'added ' || i, '\\x0100'::bytea, NULL, 1, 1, NULL, NULL, NULL, 1
            FROM generate_series(1, 20) i;
        INSERT INTO t SELECT i, i, 'x', 1, 'added ' || i, '\\x0100'::bytea, NULL, 1, 1, NULL, NULL, NULL, 1
            FROM generate_series(5000, 5200) i;";
    // First with rows in the tree, then without; both with and without a primary key.
    for key in ["PRIMARY KEY", ""] {
        for at in [900, 0] {
            for index in [
                "CREATE INDEX x ON t (s, a)",
                "CREATE UNIQUE INDEX x ON t (id)",
            ] {
                let insert = format!("INSERT INTO t {ROWS} FROM generate_series(1, {at}) i;");
                let mut s = Session::new_for_database(store(), "main", "other");
                run(&mut s, &format!("{}{insert}", create(key)));
                run(&mut s, &format!("BEGIN;{changes}{index};COMMIT"));
                let fast = entries(&s);
                assert!(fast.len() > 200, "{index}, {key}, {at}");
                // Compare against the old path (`WHERE true`) on the exact same committed rows.
                run(&mut s, "DROP INDEX x");
                run(&mut s, &format!("{index} WHERE true"));
                assert_eq!(fast, entries(&s), "{index}, {key}, {at}");
            }
        }
    }
}

#[test]
fn a_unique_index_finds_values_that_are_there_twice() {
    let mut s = sess(&store());
    run(&mut s, &create(""));
    run(
        &mut s,
        &format!("INSERT INTO t {ROWS} FROM generate_series(1, 1500) i"),
    );
    run(
        &mut s,
        "INSERT INTO t (id, a, s, u) VALUES (77, 1, 'x', NULL)",
    );
    for (index, detail) in [
        ("(id)", "Key (id)=(77) is duplicated."),
        ("(id) NULLS NOT DISTINCT", "Key (id)=(77) is duplicated."),
        ("(u) NULLS NOT DISTINCT", "Key (u)=(null) is duplicated."),
        ("(b, id, late) NULLS NOT DISTINCT", ""),
        ("(u)", ""),
        ("(b, id)", ""),
    ] {
        let sql = format!("CREATE UNIQUE INDEX x ON t {index}");
        match s.execute_sql(&sql) {
            Ok(_) => {
                assert_eq!(detail, "", "{sql}");
                run(&mut s, "DROP INDEX x");
            }
            Err(e) => {
                assert_eq!(e.sqlstate(), "23505", "{sql}");
                let shown = format!("{e:?}");
                assert!(shown.contains("could not create unique index"), "{shown}");
                assert!(!detail.is_empty() && shown.contains(detail), "{shown}");
            }
        }
    }
}

/// Duplicates within one block, across distant blocks, with multi-column NULLs / NULLS NOT DISTINCT,
/// in transaction overlays, and in another database.
#[test]
fn unique_duplicates_blocks_nulls_and_overlay() {
    // Within one block (rows 10 & 12) vs across distant blocks (rows 5 & 1495).
    for (dup_row, dup_val) in [(12, 10), (1495, 5)] {
        let mut s = Session::new_for_database(store(), "main", "other");
        run(
            &mut s,
            &format!(
                "CREATE TABLE t (id INT PRIMARY KEY, a INT);
                 INSERT INTO t SELECT i, i FROM generate_series(1, 1500) i;
                 UPDATE t SET a = {dup_val} WHERE id = {dup_row};"
            ),
        );
        let err = s
            .execute_sql("CREATE UNIQUE INDEX u_a ON t (a)")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505");
        assert_eq!(err.to_string(), "could not create unique index \"u_a\"");
        let fields = err.fields().expect("error fields");
        assert_eq!(
            fields.detail.as_deref(),
            Some(format!("Key (a)=({dup_val}) is duplicated.").as_str())
        );
        assert_eq!(fields.constraint.as_deref(), Some("u_a"));
        assert_eq!(fields.table.as_deref(), Some("t"));
        assert_eq!(fields.schema.as_deref(), Some("public"));
    }

    // Multiple duplicates: smallest key is reported, matching PG 18 message/detail format.
    {
        let mut s = sess(&store());
        run(
            &mut s,
            "CREATE TABLE t (id INT, a INT, b TEXT);
             INSERT INTO t VALUES (1, 50, 'z'), (2, 50, 'z'), (3, 10, 'a'), (4, 10, 'a'),
                                  (5, NULL, 'n1'), (6, NULL, 'n1'), (7, 100, NULL), (8, 100, NULL),
                                  (9, NULL, NULL), (10, NULL, NULL);",
        );
        let err = s
            .execute_sql("CREATE UNIQUE INDEX u_a ON t (a)")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505");
        assert_eq!(err.to_string(), "could not create unique index \"u_a\"");
        assert_eq!(
            err.fields().and_then(|f| f.detail.as_deref()),
            Some("Key (a)=(10) is duplicated.")
        );

        // Delete the non-null duplicates: multi-column NULLs are distinct by default.
        run(&mut s, "DELETE FROM t WHERE id IN (2, 4)");
        run(&mut s, "CREATE UNIQUE INDEX u_ab ON t (a, b)");
        run(&mut s, "DROP INDEX u_ab");

        // With NULLS NOT DISTINCT, (100, NULL), (NULL, 'n1'), (NULL, NULL) collide.
        let err = s
            .execute_sql("CREATE UNIQUE INDEX u_ab_nnd ON t (a, b) NULLS NOT DISTINCT")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505");
        let shown = format!("{err:?}");
        assert!(
            shown.contains("Key (a, b)=(100, null) is duplicated."),
            "{shown}"
        );

        run(&mut s, "DELETE FROM t WHERE id = 8");
        let err = s
            .execute_sql("CREATE UNIQUE INDEX u_ab_nnd ON t (a, b) NULLS NOT DISTINCT")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505");
        let shown = format!("{err:?}");
        assert!(
            shown.contains("Key (a, b)=(null, n1) is duplicated."),
            "{shown}"
        );

        run(&mut s, "DELETE FROM t WHERE id = 6");
        let err = s
            .execute_sql("CREATE UNIQUE INDEX u_ab_nnd ON t (a, b) NULLS NOT DISTINCT")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505");
        let shown = format!("{err:?}");
        assert!(
            shown.contains("Key (a, b)=(null, null) is duplicated."),
            "{shown}"
        );

        run(&mut s, "DELETE FROM t WHERE id = 10");
        run(
            &mut s,
            "CREATE UNIQUE INDEX u_ab_nnd ON t (a, b) NULLS NOT DISTINCT",
        );
    }

    // Overlay introduces a duplicate, then overlay resolves a duplicate.
    {
        let mut s = sess(&store());
        run(
            &mut s,
            "CREATE TABLE t (id INT PRIMARY KEY, a INT);
             INSERT INTO t SELECT i, i FROM generate_series(1, 300) i;",
        );
        run(&mut s, "BEGIN; INSERT INTO t VALUES (999, 42);");
        let err = s
            .execute_sql("CREATE UNIQUE INDEX u_ov ON t (a)")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505");
        assert!(format!("{err:?}").contains("Key (a)=(42) is duplicated."));
        run(&mut s, "ROLLBACK");

        run(&mut s, "INSERT INTO t VALUES (999, 42)");
        run(
            &mut s,
            "BEGIN; DELETE FROM t WHERE id = 999; CREATE UNIQUE INDEX u_ov ON t (a); COMMIT;",
        );
        assert_eq!(entries(&s).len(), 300);
    }
}

/// Reset `statement_timeout = 0` while a 1 ms timeout is active (the `SET` itself can hit 57014 on
/// a slow runner).
fn clear_statement_timeout(s: &mut Session) {
    for _ in 0..100 {
        match s.execute_sql("SET statement_timeout = 0") {
            Ok(_) => return,
            Err(e) if e.sqlstate() == "57014" => continue,
            Err(e) => panic!("SET statement_timeout = 0: {e}"),
        }
    }
    panic!("SET statement_timeout = 0 kept timing out after 100 tries");
}

/// `statement_timeout` and `cancel` stop `CREATE INDEX` cleanly and leave no index or entries.
#[test]
fn cancel_and_statement_timeout_stop_index_build() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, s TEXT);
         INSERT INTO t SELECT i, repeat('prefix_', 20) || (20000 - i) FROM generate_series(1, 15000) i;",
    );

    run(&mut s, "SET statement_timeout = '1ms'");
    assert_eq!(code(&mut s, "CREATE INDEX t_s ON t (s)"), "57014");
    clear_statement_timeout(&mut s);
    assert!(entries(&s).is_empty());

    let handle = s.interrupt();
    let done = AtomicBool::new(false);
    std::thread::scope(|sc| {
        sc.spawn(|| {
            while !done.load(Relaxed) {
                handle.cancel();
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        assert_eq!(code(&mut s, "CREATE INDEX t_s ON t (s)"), "57014");
        done.store(true, Relaxed);
    });
    assert!(entries(&s).is_empty());

    // After failed attempts, building the index succeeds and matches the old way.
    run(&mut s, "CREATE INDEX t_s ON t (s)");
    run(&mut s, "CREATE INDEX t_s_old ON t (s) WHERE true");
    assert_two_indexes_match(&s, Some(15_000), "after_cancel");
}

/// With writers inserting, updating indexed and non-indexed columns, and deleting rows during
/// `CREATE INDEX` / `CREATE UNIQUE INDEX` / `CREATE INDEX CONCURRENTLY`, the final index entries
/// must match a build done the old way (`WHERE true`) with zero missing or leftover entries.
#[test]
fn concurrent_writers_produce_exact_index_entries() {
    for (idx_sql, old_sql) in [
        (
            "CREATE INDEX fast ON t (a)",
            "CREATE INDEX old ON t (a) WHERE true",
        ),
        (
            "CREATE UNIQUE INDEX fast ON t (a, id)",
            "CREATE UNIQUE INDEX old ON t (a, id) WHERE true",
        ),
        (
            "CREATE INDEX CONCURRENTLY fast ON t (a)",
            "CREATE INDEX old ON t (a) WHERE true",
        ),
        (
            "ALTER TABLE t ADD CONSTRAINT fast UNIQUE (a, id)",
            "CREATE UNIQUE INDEX old ON t (a, id) WHERE true",
        ),
    ] {
        let st = store();
        let mut s = sess(&st);
        run(
            &mut s,
            "CREATE TABLE t (id INT PRIMARY KEY, a INT, n INT);
             INSERT INTO t SELECT i, i * 17 % 500, 0 FROM generate_series(1, 2000) i;",
        );
        let done = AtomicBool::new(false);
        parallel(&st, 3, |t, s| {
            if t == 2 {
                run(s, "SET statement_timeout = '60s'");
                let res = s.execute_sql(idx_sql);
                done.store(true, Relaxed);
                res.unwrap_or_else(|e| panic!("{idx_sql}: {e}"));
                return;
            }
            let end = Instant::now() + Duration::from_secs(60);
            for i in 0.. {
                if done.load(Relaxed) || Instant::now() > end {
                    break;
                }
                let id = i * 2 % 2000 + t + 1;
                run(
                    s,
                    &format!("UPDATE t SET a = (a + 3) % 500, n = n + 1 WHERE id = {id}"),
                );
                let extra = 10_000 + t * 100_000 + i;
                run(
                    s,
                    &format!("INSERT INTO t VALUES ({extra}, {}, 1)", extra % 500),
                );
                if i > 0 {
                    run(s, &format!("DELETE FROM t WHERE id = {}", extra - 1));
                }
            }
        });
        run(&mut s, old_sql);
        assert_two_indexes_match(&s, None, idx_sql);
    }
}

/// `ALTER TABLE ... ADD CONSTRAINT ... UNIQUE` and `ADD COLUMN ... UNIQUE` without default build
/// their backing unique indexes via the parallel key builder and match `WHERE true` entry-for-entry.
#[test]
fn add_unique_constraint_and_column_match_old_path() {
    for key in ["PRIMARY KEY", ""] {
        let mut s = Session::new_for_database(store(), "main", "other");
        run(
            &mut s,
            &format!(
                "CREATE TABLE p (id INT PRIMARY KEY);
                 INSERT INTO p VALUES (1), (2);
                 CREATE TABLE t (id INT {key}, a INT, s TEXT, big TEXT, n NUMERIC);
                 INSERT INTO t SELECT i, i * 17 % 10000,
                    '0123456789abcdef_prefix_' || i, repeat('x', 2000), i / 2.0
                 FROM generate_series(1, 300) i;"
            ),
        );
        // Standalone ADD CONSTRAINT UNIQUE: single, multi-column, INCLUDE, DEFERRABLE, NUMERIC (old path).
        for (alter, old) in [
            (
                "ALTER TABLE t ADD CONSTRAINT u1 UNIQUE (id)",
                "CREATE UNIQUE INDEX old ON t (id) WHERE true",
            ),
            (
                "ALTER TABLE t ADD CONSTRAINT u1 UNIQUE (s, a) INCLUDE (big)",
                "CREATE UNIQUE INDEX old ON t (s, a) INCLUDE (big) WHERE true",
            ),
            (
                "ALTER TABLE t ADD CONSTRAINT u1 UNIQUE NULLS NOT DISTINCT (s) DEFERRABLE INITIALLY DEFERRED",
                "CREATE UNIQUE INDEX old ON t (s) NULLS NOT DISTINCT WHERE true",
            ),
            (
                "ALTER TABLE t ADD CONSTRAINT u1 UNIQUE (n)",
                "CREATE UNIQUE INDEX old ON t (n) WHERE true",
            ),
        ] {
            run(&mut s, alter);
            run(&mut s, old);
            assert_two_indexes_match(&s, Some(300), &format!("{key}: {alter}"));
            run(&mut s, "ALTER TABLE t DROP CONSTRAINT u1; DROP INDEX old;");
        }

        // ADD COLUMN ... UNIQUE without default (and with FK): all existing rows get NULL entries.
        run(
            &mut s,
            "ALTER TABLE t ADD COLUMN tag INT UNIQUE REFERENCES p (id)",
        );
        run(&mut s, "CREATE UNIQUE INDEX old ON t (tag) WHERE true");
        assert_two_indexes_match(&s, Some(300), &format!("{key}: add col unique"));
        run(
            &mut s,
            "ALTER TABLE t DROP CONSTRAINT t_tag_key; DROP INDEX old;",
        );

        // ADD COLUMN ... UNIQUE NULLS NOT DISTINCT fails when >= 2 rows exist.
        let err = s
            .execute_sql("ALTER TABLE t ADD COLUMN tag2 INT UNIQUE NULLS NOT DISTINCT")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505");
        assert_eq!(
            err.fields().and_then(|f| f.detail.as_deref()),
            Some("Key (tag2)=(null) is duplicated.")
        );

        // ADD COLUMN with non-null default still rewrites and catches duplicates.
        let err = s
            .execute_sql("ALTER TABLE t ADD COLUMN tag3 INT DEFAULT 5 UNIQUE")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505");
        assert_eq!(
            err.fields().and_then(|f| f.detail.as_deref()),
            Some("Key (tag3)=(5) is duplicated.")
        );

        // Multi-action ALTER TABLE + transaction overlay.
        run(
            &mut s,
            "BEGIN;
             DELETE FROM t WHERE id <= 20;
             INSERT INTO t (id, a, s, big, n) VALUES (999, 999, 'added', 'y', 999);
             ALTER TABLE t ADD COLUMN z INT DEFAULT 7, ADD CONSTRAINT u_z UNIQUE (z, id);
             COMMIT;",
        );
        run(&mut s, "CREATE UNIQUE INDEX old ON t (z, id) WHERE true");
        assert_two_indexes_match(&s, Some(281), &format!("{key}: multi-action overlay"));
    }

    // ADD CONSTRAINT UNIQUE catches duplicates in-block, cross-block, and in overlay.
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT);
         INSERT INTO t SELECT i, i FROM generate_series(1, 300) i;",
    );
    run(&mut s, "BEGIN; UPDATE t SET a = 7 WHERE id = 295;");
    let err = s
        .execute_sql("ALTER TABLE t ADD CONSTRAINT t_a_u UNIQUE (a)")
        .unwrap_err();
    assert_eq!(err.sqlstate(), "23505");
    assert_eq!(err.to_string(), "could not create unique index \"t_a_u\"");
    assert_eq!(
        err.fields().and_then(|f| f.detail.as_deref()),
        Some("Key (a)=(7) is duplicated.")
    );
    run(&mut s, "ROLLBACK");

    // ADD COLUMN ... UNIQUE NULLS NOT DISTINCT succeeds on a 1-row table.
    run(&mut s, "DELETE FROM t WHERE id > 1");
    run(
        &mut s,
        "ALTER TABLE t ADD COLUMN tag INT UNIQUE NULLS NOT DISTINCT",
    );
    assert_eq!(code(&mut s, "INSERT INTO t VALUES (2, 2, NULL)"), "23505");
}

/// `ALTER TABLE ... ADD PRIMARY KEY` (both normal and `DEFERRABLE`): NULL rejection, duplicate
/// detection matching PG 18, `old_rk == new_rk`, transaction overlay, another database, cancel,
/// and concurrent writers.
#[test]
fn add_primary_key_parallel_correctness() {
    // 1. Normal PK (rekeys rows, including when id == implicit rowid) + another database + overlay.
    for deferrable in ["", " DEFERRABLE INITIALLY DEFERRED"] {
        let mut s = Session::new_for_database(store(), "main", "other");
        run(
            &mut s,
            "CREATE TABLE t (id INT, a INT, s TEXT);
             INSERT INTO t SELECT i, (301 - i), '0123456789abcdef_' || i FROM generate_series(1, 300) i;",
        );
        // NULL in PK column fails with 23502.
        run(&mut s, "BEGIN; INSERT INTO t VALUES (NULL, 999, 'null');");
        let err = s
            .execute_sql(&format!(
                "ALTER TABLE t ADD CONSTRAINT t_pk PRIMARY KEY (id){deferrable}"
            ))
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23502", "{deferrable}");
        run(&mut s, "ROLLBACK");

        // Duplicate in PK column fails with 23505 matching PG 18 message/detail/constraint.
        run(&mut s, "BEGIN; UPDATE t SET id = 42 WHERE a = 20;");
        let err = s
            .execute_sql(&format!(
                "ALTER TABLE t ADD CONSTRAINT t_pk PRIMARY KEY (id){deferrable}"
            ))
            .unwrap_err();
        assert_eq!(err.sqlstate(), "23505", "{deferrable}");
        assert_eq!(err.to_string(), "could not create unique index \"t_pk\"");
        let fields = err.fields().expect("error fields");
        assert_eq!(
            fields.detail.as_deref(),
            Some("Key (id)=(42) is duplicated.")
        );
        assert_eq!(fields.constraint.as_deref(), Some("t_pk"));
        assert_eq!(fields.table.as_deref(), Some("t"));
        assert_eq!(fields.schema.as_deref(), Some("public"));
        run(&mut s, "ROLLBACK");

        // Transaction overlay (delete + update + insert) before ADD PRIMARY KEY.
        run(
            &mut s,
            &format!(
                "BEGIN;
                 DELETE FROM t WHERE id <= 25;
                 UPDATE t SET s = 'updated_' || id WHERE id % 10 = 0;
                 INSERT INTO t VALUES (1, 1000, 'readded_1'), (500, 500, 'added_500');
                 ALTER TABLE t ADD CONSTRAINT t_pk PRIMARY KEY (id){deferrable};
                 COMMIT;"
            ),
        );
        // Verify all 277 rows are present and point lookup by PK works.
        assert_eq!(
            common::rows(&mut s, "SELECT count(*), min(id), max(id) FROM t"),
            "277|1|500",
            "{deferrable}"
        );
        assert_eq!(
            common::rows(&mut s, "SELECT s FROM t WHERE id = 1"),
            "readded_1",
            "{deferrable}"
        );
        assert_eq!(
            common::rows(&mut s, "SELECT s FROM t WHERE id = 100"),
            "updated_100",
            "{deferrable}"
        );
        assert_eq!(
            code(&mut s, "INSERT INTO t VALUES (1, 0, 'dup')"),
            "23505",
            "{deferrable}"
        );
        if !deferrable.is_empty() {
            // Backing index entries match old path (`WHERE true`).
            run(&mut s, "CREATE UNIQUE INDEX old ON t (id) WHERE true");
            assert_two_indexes_match(&s, Some(277), "deferrable pk");
        }
    }

    // 2. Concurrent writers during ADD PRIMARY KEY (normal + deferrable).
    for pk_sql in [
        "ALTER TABLE t ADD PRIMARY KEY (id)",
        "ALTER TABLE t ADD PRIMARY KEY (id) DEFERRABLE",
    ] {
        let st = store();
        let mut s = sess(&st);
        run(
            &mut s,
            "CREATE TABLE t (id INT, n INT);
             INSERT INTO t SELECT i, 0 FROM generate_series(1, 1500) i;",
        );
        let done = AtomicBool::new(false);
        parallel(&st, 3, |t, s| {
            if t == 2 {
                run(s, "SET statement_timeout = '60s'");
                let res = s.execute_sql(pk_sql);
                done.store(true, Relaxed);
                res.unwrap_or_else(|e| panic!("{pk_sql}: {e}"));
                return;
            }
            let end = Instant::now() + Duration::from_secs(60);
            for i in 0.. {
                if done.load(Relaxed) || Instant::now() > end {
                    break;
                }
                let extra = 10_000 + t * 100_000 + i;
                run(s, &format!("INSERT INTO t VALUES ({extra}, 1)"));
                if i > 0 {
                    run(s, &format!("DELETE FROM t WHERE id = {}", extra - 1));
                }
            }
        });
        // Every remaining row must be reachable by PK lookup and have no duplicates.
        let total = common::rows(&mut s, "SELECT count(*) FROM t");
        let distinct = common::rows(&mut s, "SELECT count(DISTINCT id) FROM t");
        assert_eq!(total, distinct, "{pk_sql}");
        assert_eq!(
            common::rows(&mut s, "SELECT id FROM t WHERE id = 777"),
            "777"
        );
    }

    // 3. Cancel stops ADD PRIMARY KEY cleanly without modifying schema.
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TABLE t (id INT, s TEXT);
         INSERT INTO t SELECT i, repeat('p', 100) || i FROM generate_series(1, 15000) i;",
    );
    run(&mut s, "SET statement_timeout = '1ms'");
    assert_eq!(code(&mut s, "ALTER TABLE t ADD PRIMARY KEY (id)"), "57014");
    clear_statement_timeout(&mut s);
    // Table still has no PK, so a later ADD PRIMARY KEY succeeds.
    run(&mut s, "ALTER TABLE t ADD PRIMARY KEY (id)");
    assert_eq!(common::rows(&mut s, "SELECT count(*) FROM t"), "15000");
}

/// All raw row `(key, value)` pairs on `branch` (prefix `0x02`).
fn stored_rows(store: &KvistStore, branch: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    let snapshot = store.read_branch(branch).unwrap();
    snapshot
        .range(None, None)
        .unwrap()
        .into_iter()
        .filter(|(key, _)| matches!(kvist_store::strip_database_prefix(key), [0x02, ..]))
        .collect()
}

/// Dropping a primary key and adding it back makes old implicit row keys overlap with the new
/// primary keys (`1..=300`). Verify all stored row bytes match the old `rewrite_rows` path,
/// survive WAL replay across a restart, and isolate properly on a branch.
#[test]
fn add_primary_key_overlapping_keys_wal_replay_and_branch() {
    let setup = "CREATE TABLE t (id INT PRIMARY KEY, a INT, s TEXT);
        INSERT INTO t SELECT i, (301 - i), 'row_' || i FROM generate_series(1, 300) i;
        ALTER TABLE t DROP CONSTRAINT t_pkey;";

    // Store A: fast `rekey_primary_key` path (no secondary indexes).
    let data_io = Arc::new(SimIo::new());
    let wal_io = Arc::new(SimIo::new());
    let open = || {
        KvistStore::open_with_io(
            data_io.clone(),
            wal_io.clone(),
            Arc::new(SystemClock),
            StoreConfig::default(),
        )
        .unwrap()
    };
    let fast_store = open();
    {
        let mut s = Session::new(fast_store.clone(), "main");
        run(&mut s, setup);
        run(&mut s, "ALTER TABLE t ADD PRIMARY KEY (id)");
    }

    // Store B: old `rewrite_rows` path (forced by an existing secondary index, then dropped).
    let old_store = store();
    {
        let mut s = sess(&old_store);
        run(&mut s, setup);
        run(&mut s, "CREATE INDEX tmp ON t (a)");
        run(&mut s, "ALTER TABLE t ADD PRIMARY KEY (id)");
        run(&mut s, "DROP INDEX tmp");
    }

    let expected_main = stored_rows(&old_store, "main");
    assert_eq!(expected_main.len(), 300);
    assert_eq!(stored_rows(&fast_store, "main"), expected_main);

    // Restart without checkpointing so WAL replay reconstructs the rekeyed rows.
    drop(fast_store);
    assert!(
        wal_io.len().unwrap() > 0,
        "expected non-empty WAL for replay"
    );
    let reopened = open();
    assert_eq!(stored_rows(&reopened, "main"), expected_main);
    {
        let mut s = Session::new(reopened.clone(), "main");
        assert_eq!(
            common::rows(&mut s, "SELECT s FROM t WHERE id = 1"),
            "row_1"
        );
        assert_eq!(
            common::rows(&mut s, "SELECT s FROM t WHERE id = 300"),
            "row_300"
        );
    }

    // Rekey on a branch with overlapping keys; `main` must stay untouched across WAL replay too.
    reopened.create_branch("dev", "main").unwrap();
    {
        let mut s = Session::new(reopened.clone(), "dev");
        run(&mut s, "ALTER TABLE t DROP CONSTRAINT t_pkey");
        run(&mut s, "ALTER TABLE t ADD PRIMARY KEY (a)");
    }
    old_store.create_branch("dev", "main").unwrap();
    {
        let mut s = Session::new(old_store.clone(), "dev");
        run(&mut s, "ALTER TABLE t DROP CONSTRAINT t_pkey");
        run(&mut s, "CREATE INDEX tmp ON t (id)");
        run(&mut s, "ALTER TABLE t ADD PRIMARY KEY (a)");
        run(&mut s, "DROP INDEX tmp");
    }
    let expected_dev = stored_rows(&old_store, "dev");
    assert_eq!(stored_rows(&reopened, "dev"), expected_dev);
    assert_eq!(stored_rows(&reopened, "main"), expected_main);

    drop(reopened);
    let reopened2 = open();
    assert_eq!(stored_rows(&reopened2, "dev"), expected_dev);
    assert_eq!(stored_rows(&reopened2, "main"), expected_main);
}

/// `ADD PRIMARY KEY` in a transaction with uncommitted INSERT/UPDATE/DELETE followed by
/// `ROLLBACK TO SAVEPOINT` restores the keyless table and overlay cleanly.
#[test]
fn add_primary_key_in_transaction_with_savepoint_rollback() {
    for deferrable in ["", " DEFERRABLE"] {
        let mut s = sess(&store());
        run(
            &mut s,
            "CREATE TABLE t (id INT, s TEXT);
             INSERT INTO t SELECT i, 'v' || i FROM generate_series(1, 300) i;",
        );
        // Savepoint after overlay mutations, before ADD PRIMARY KEY.
        run(
            &mut s,
            &format!(
                "BEGIN;
                 DELETE FROM t WHERE id <= 10;
                 UPDATE t SET s = 'changed' WHERE id = 50;
                 INSERT INTO t VALUES (500, 'new');
                 SAVEPOINT sp1;
                 ALTER TABLE t ADD PRIMARY KEY (id){deferrable};"
            ),
        );
        assert_eq!(
            common::rows(&mut s, "SELECT count(*), min(id), max(id) FROM t"),
            "291|11|500",
            "{deferrable}"
        );
        assert_eq!(
            common::rows(&mut s, "SELECT s FROM t WHERE id = 50"),
            "changed",
            "{deferrable}"
        );
        assert_eq!(
            code(&mut s, "INSERT INTO t VALUES (50, 'dup')"),
            "23505",
            "{deferrable}"
        );

        run(&mut s, "ROLLBACK TO SAVEPOINT sp1");
        // Overlay writes before sp1 remain, and PK is gone so duplicate and NULL succeed.
        assert_eq!(
            common::rows(&mut s, "SELECT count(*) FROM t"),
            "291",
            "{deferrable}"
        );
        assert_eq!(
            common::rows(&mut s, "SELECT s FROM t WHERE id = 50"),
            "changed",
            "{deferrable}"
        );
        run(&mut s, "INSERT INTO t VALUES (50, 'dup'), (NULL, 'null')");
        assert_eq!(
            common::rows(&mut s, "SELECT count(*) FROM t"),
            "293",
            "{deferrable}"
        );
        run(&mut s, "ROLLBACK");

        // Savepoint before overlay mutations + ADD PRIMARY KEY: rollback restores original table.
        run(
            &mut s,
            &format!(
                "BEGIN;
                 SAVEPOINT sp2;
                 DELETE FROM t WHERE id <= 20;
                 UPDATE t SET s = 'gone' WHERE id = 100;
                 INSERT INTO t VALUES (999, 'temp');
                 ALTER TABLE t ADD PRIMARY KEY (id){deferrable};
                 ROLLBACK TO SAVEPOINT sp2;
                 COMMIT;"
            ),
        );
        assert_eq!(
            common::rows(&mut s, "SELECT count(*), min(id), max(id) FROM t"),
            "300|1|300",
            "{deferrable}"
        );
        assert_eq!(
            common::rows(&mut s, "SELECT s FROM t WHERE id = 100"),
            "v100",
            "{deferrable}"
        );
        // Table is still keyless.
        run(&mut s, "INSERT INTO t VALUES (NULL, 'still_keyless')");
    }
}

/// Statements combining `UNIQUE` and `CHECK` (both in one `ADD COLUMN` and across multiple
/// `ALTER TABLE` actions) report the same first error as the `table_rows` path.
#[test]
fn combined_unique_and_check_error_order() {
    // Compare INT (streamed UNIQUE + streamed CHECK) against NUMERIC (table_rows UNIQUE + CHECK).
    for ty in ["INT", "NUMERIC"] {
        let mut s = sess(&store());
        run(
            &mut s,
            &format!(
                "CREATE TABLE t (id INT PRIMARY KEY, a {ty});
                 INSERT INTO t VALUES (1, 10), (2, 10), (3, 20);"
            ),
        );

        // ADD COLUMN x <ty> UNIQUE CHECK (x > 0): NULL satisfies both; later writes enforce both.
        run(
            &mut s,
            &format!("ALTER TABLE t ADD COLUMN x {ty} UNIQUE CHECK (x > 0)"),
        );
        assert_eq!(code(&mut s, "INSERT INTO t VALUES (4, 30, -1)"), "23514");
        run(&mut s, "INSERT INTO t VALUES (4, 30, 7)");
        assert_eq!(code(&mut s, "INSERT INTO t VALUES (5, 40, 7)"), "23505");

        // ADD COLUMN y <ty> UNIQUE CHECK (y IS NOT NULL): UNIQUE passes (NULLs distinct), CHECK fails.
        assert_eq!(
            code(
                &mut s,
                &format!("ALTER TABLE t ADD COLUMN y {ty} UNIQUE CHECK (y IS NOT NULL)")
            ),
            "23514",
            "{ty}"
        );

        // ADD COLUMN y <ty> UNIQUE NULLS NOT DISTINCT CHECK (y IS NOT NULL): UNIQUE runs first (23505).
        assert_eq!(
            code(
                &mut s,
                &format!(
                    "ALTER TABLE t ADD COLUMN y {ty} UNIQUE NULLS NOT DISTINCT CHECK (y IS NOT NULL)"
                )
            ),
            "23505",
            "{ty}"
        );

        // Multi-action ALTER TABLE: action order decides first error.
        assert_eq!(
            code(
                &mut s,
                "ALTER TABLE t ADD CONSTRAINT c_neg CHECK (a < 0), ADD CONSTRAINT u_a UNIQUE (a)"
            ),
            "23514",
            "{ty}"
        );
        assert_eq!(
            code(
                &mut s,
                "ALTER TABLE t ADD CONSTRAINT u_a UNIQUE (a), ADD CONSTRAINT c_neg CHECK (a < 0)"
            ),
            "23505",
            "{ty}"
        );

        // With only 1 row, UNIQUE NULLS NOT DISTINCT passes and CHECK fails with 23514.
        run(&mut s, "DELETE FROM t WHERE id > 1");
        assert_eq!(
            code(
                &mut s,
                &format!(
                    "ALTER TABLE t ADD COLUMN z {ty} UNIQUE NULLS NOT DISTINCT CHECK (z IS NOT NULL)"
                )
            ),
            "23514",
            "{ty}"
        );
    }
}
