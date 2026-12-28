//! An index that is made for a table with rows must have the same entries as one that was there
//! before the rows, and as one made the old way (`WHERE true`).

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, Instant};

use common::{code, parallel, run, sess, store};
use kvist_sql::Session;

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
    run(&mut s, "SET statement_timeout = 0");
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
