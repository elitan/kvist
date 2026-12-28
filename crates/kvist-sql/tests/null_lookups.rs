//! `IS NULL` and `IS NOT NULL` through an index, which has the NULLs of a column next to each other.

mod common;

use std::time::Duration;

use common::{code, q, run, sess, store};
use kvist_sql::{Session, Value, parse_one};
use kvist_store::KvistStore;

/// 1 % of the rows have no assignee, 1 % are shipped and 10 % are deleted, but none of `org` 10.
fn orders(st: &KvistStore, rows: u64) -> Session {
    let mut s = sess(st);
    run(
        &mut s,
        &format!(
            "CREATE TABLE o (id INT PRIMARY KEY, org INT NOT NULL, assignee INT, shipped INT, deleted INT,
                 at INT NOT NULL, code INT, tags INT[], data JSONB, note TEXT);
             INSERT INTO o SELECT i, i % 100, CASE WHEN i % 100 <> 3 THEN i % 500 END, CASE WHEN i % 100 = 5 THEN i END,
                 CASE WHEN i % 10 = 0 THEN i END, i, CASE WHEN i % 100 = 9 THEN i END,
                 CASE WHEN i % 100 <> 8 THEN ARRAY[i] END, CASE WHEN i % 100 <> 7 THEN '{{\"a\": 1}}'::jsonb END, 'note ' || i
                 FROM generate_series(1, {rows}) i;
             CREATE INDEX o_assignee ON o (assignee);
             CREATE INDEX o_shipped ON o (shipped);
             CREATE INDEX o_org_deleted_at ON o (org, deleted, at);
             CREATE INDEX o_deleted ON o (deleted);
             CREATE UNIQUE INDEX o_code ON o (code);
             CREATE INDEX o_tags ON o (tags);
             CREATE INDEX o_data ON o (data)"
        ),
    );
    s
}

/// The pages of tables and indexes that a query visits.
fn pages(st: &KvistStore, s: &mut Session, sql: &str) -> u64 {
    let visited = || st.stats().cache_hits + st.stats().cache_misses;
    // The first time also reads the catalog.
    run(s, sql);
    let before = visited();
    run(s, sql);
    visited() - before
}

#[test]
fn few_nulls_or_few_others_take_few_pages() {
    let st = store();
    let mut s = orders(&st, 20_000);
    let scan = pages(&st, &mut s, "SELECT * FROM o");
    assert!(scan > 150, "{scan}");
    for begin in ["", "BEGIN", "BEGIN ISOLATION LEVEL SERIALIZABLE"] {
        run(&mut s, begin);
        for (condition, count) in [
            ("org = 10 AND deleted IS NULL", 0),
            ("org = 11 AND deleted IS NULL AND at > 19000", 10),
            ("deleted IS NULL AND org = 11 AND at BETWEEN 1 AND 1000", 10),
            ("org = 10 AND deleted IS NOT NULL AND deleted > 19000", 10),
            ("org = 11 AND deleted IS NOT NULL", 0),
            ("assignee IS NULL AND id < 100", 1),
            ("(assignee = 77 OR assignee IS NULL) AND id < 100", 2),
        ] {
            for what in ["*", "count(*)"] {
                let sql = format!("SELECT {what} FROM o WHERE {condition}");
                let n = pages(&st, &mut s, &sql);
                assert!(n < scan / 2, "{begin} {sql}: {n} pages, not {scan}");
                let found = s.execute_sql(&sql).unwrap().remove(0).rows;
                match what {
                    "*" => assert_eq!(found.len(), count, "{sql}"),
                    _ => assert_eq!(found[0][0], Value::Int64(count as i64), "{sql}"),
                }
            }
        }
        // The walk starts at the last value, not at the NULLs behind it.
        for (query, first) in [
            (
                "shipped IS NOT NULL ORDER BY shipped DESC LIMIT 3",
                "19905;19805;19705",
            ),
            (
                "shipped IS NOT NULL ORDER BY shipped DESC NULLS LAST LIMIT 3",
                "19905;19805;19705",
            ),
            ("shipped IS NOT NULL ORDER BY shipped LIMIT 3", "5;105;205"),
            (
                "org = 11 AND deleted IS NULL ORDER BY at DESC LIMIT 3",
                "19911;19811;19711",
            ),
            (
                "org = 11 AND deleted IS NULL ORDER BY at LIMIT 3",
                "11;111;211",
            ),
            ("org = 11 AND deleted IS NULL LIMIT 3", "11;111;211"),
        ] {
            let sql = format!("SELECT id FROM o WHERE {query}");
            let n = pages(&st, &mut s, &sql);
            assert!(n < 40, "{begin} {sql}: {n} pages");
            assert_eq!(q(&mut s, &sql), first, "{sql}");
        }
        if !begin.is_empty() {
            run(&mut s, "ROLLBACK");
        }
    }
    // Most rows meet these, so an index is no help.
    for condition in [
        "shipped IS NULL",
        "deleted IS NULL",
        "assignee IS NOT NULL",
        "code IS NULL",
    ] {
        let sql = format!("SELECT * FROM o WHERE {condition}");
        let n = pages(&st, &mut s, &sql);
        assert!(n <= scan + 30, "{sql}: {n} pages, not {scan}");
        assert!(
            q(&mut s, &format!("EXPLAIN {sql}")).contains("SeqScan"),
            "{sql}"
        );
    }
}

/// The index with the fewest rows wins, whether it is partial or not.
#[test]
fn the_smaller_of_two_indexes_is_used() {
    let st = store();
    let mut s = orders(&st, 20_000);
    run(
        &mut s,
        "CREATE INDEX all_free ON o (at) WHERE assignee IS NULL;
         CREATE INDEX some_free ON o (org) WHERE assignee IS NULL AND at > 19000;
         CREATE INDEX not_deleted ON o (org) WHERE deleted IS NULL;
         CREATE INDEX all_shipped ON o (id) WHERE shipped IS NOT NULL",
    );
    for (condition, plans, count) in [
        ("assignee IS NULL", &["o_assignee", "all_free"][..], 200),
        (
            "assignee IS NULL AND at > 19000",
            &["some_free", "all_free"],
            10,
        ),
        ("assignee IS NULL AND at > 19900", &["all_free"], 1),
        (
            "deleted IS NULL AND org = 11",
            &["not_deleted", "o_org_deleted_at"],
            200,
        ),
        (
            "deleted IS NULL AND org = 11 AND at > 19900",
            &["o_org_deleted_at"],
            1,
        ),
        ("shipped IS NOT NULL", &["o_shipped", "all_shipped"], 200),
        (
            "shipped IS NOT NULL AND id < 100",
            &["all_shipped", "PRIMARY KEY"],
            1,
        ),
    ] {
        let sql = format!("SELECT count(*), count(note) FROM o WHERE {condition}");
        let plan = q(
            &mut s,
            &format!("EXPLAIN SELECT * FROM o WHERE {condition}"),
        );
        assert!(
            plans.iter().any(|p| plan.contains(p)),
            "{condition}: {plan}"
        );
        assert_eq!(q(&mut s, &sql), format!("{count}|{count}"), "{sql}");
    }
}

#[test]
fn all_ways_to_write_it_use_the_index() {
    let mut s = orders(&store(), 20_000);
    for (condition, plan, count) in [
        ("assignee IS NULL", "KeyLookup on o using o_assignee", 200),
        (
            "NOT (assignee IS NOT NULL)",
            "KeyLookup on o using o_assignee",
            200,
        ),
        (
            "assignee IS NOT DISTINCT FROM NULL",
            "KeyLookup on o using o_assignee",
            200,
        ),
        (
            "NULL IS NOT DISTINCT FROM assignee",
            "KeyLookup on o using o_assignee",
            200,
        ),
        ("assignee IS NOT DISTINCT FROM 77", "using o_assignee", 40),
        (
            "assignee IS NULL OR assignee = 77",
            "KeyLookup on o using o_assignee",
            240,
        ),
        (
            "o.assignee IS NULL AND deleted IS NULL",
            "KeyLookup on o using o_assignee",
            200,
        ),
        (
            "shipped IS NOT NULL",
            "IndexRangeScan on o using o_shipped",
            200,
        ),
        (
            "NOT (shipped IS NULL)",
            "IndexRangeScan on o using o_shipped",
            200,
        ),
        (
            "shipped IS DISTINCT FROM NULL",
            "IndexRangeScan on o using o_shipped",
            200,
        ),
        ("tags IS NULL", "KeyLookup on o using o_tags", 200),
        ("data IS NULL", "KeyLookup on o using o_data", 200),
        // A unique index can have many NULLs.
        ("code IS NOT NULL", "IndexRangeScan on o using o_code", 200),
        ("code IS NULL AND id > 19990", "using PRIMARY KEY", 10),
        // Nothing equals NULL.
        ("assignee = NULL", "o", 0),
        ("assignee IN (NULL, 77)", "o", 40),
        ("assignee IS NULL AND assignee = 77", "o", 0),
        ("assignee IS NULL AND assignee > 5", "o", 0),
        ("assignee IS NULL AND assignee IS NOT NULL", "o", 0),
    ] {
        let explained = q(
            &mut s,
            &format!("EXPLAIN SELECT * FROM o WHERE {condition}"),
        );
        assert!(explained.contains(plan), "{condition}: {explained}");
        let sql = format!("SELECT count(*), count(note) FROM o WHERE {condition}");
        assert_eq!(q(&mut s, &sql), format!("{count}|{count}"), "{sql}");
    }
}

/// A unique index has one entry for a value, but any number for NULL.
#[test]
fn unique_indexes_find_all_nulls() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE u (id INT PRIMARY KEY, code INT, a INT NOT NULL, b INT, note TEXT);
         INSERT INTO u SELECT i, CASE WHEN i % 1000 > 0 THEN i END, i % 20, CASE WHEN i % 1000 > 1 THEN i END, repeat('x', 100)
             FROM generate_series(1, 20000) i;
         CREATE UNIQUE INDEX u_code ON u (code);
         CREATE UNIQUE INDEX u_a_b ON u (a, b)",
    );
    let scan = pages(&st, &mut s, "SELECT * FROM u");
    let mut finds = |condition: &str, index: &str, count: usize| {
        let plan = q(
            &mut s,
            &format!("EXPLAIN SELECT * FROM u WHERE {condition}"),
        );
        assert!(plan.contains(index), "{condition}: {plan}");
        let sql = format!("SELECT id FROM u WHERE {condition}");
        assert_eq!(s.execute_sql(&sql).unwrap()[0].rows.len(), count, "{sql}");
        let sql = format!("SELECT count(note) FROM u WHERE {condition}");
        assert_eq!(q(&mut s, &sql), count.to_string(), "{sql}");
        let n = pages(&st, &mut s, &sql);
        assert!(n < scan / 2, "{sql}: {n} pages, not {scan}");
    };
    finds("code IS NULL", "using u_code", 20);
    finds("code IS NULL OR code = 7", "using u_code", 21);
    finds("code IN (7, NULL)", "using u_code", 1);
    finds("a = 0 AND b IS NULL", "using u_a_b", 20);
    finds("a = 1 AND b IS NULL", "using u_a_b", 20);
    finds("a IN (0, 1, 2) AND b IS NULL", "using u_a_b", 40);
    finds("a = 1 AND (b IS NULL OR b = 21)", "using u_a_b", 21);

    // NULLs are not equal, so none of these is in conflict with another row.
    for conflict in ["", "(code)", "(a, b)"] {
        run(
            &mut s,
            &format!(
                "INSERT INTO u SELECT coalesce(max(id), 0) + 1, NULL, 1, NULL, 'new' FROM u ON CONFLICT {conflict} DO NOTHING"
            ),
        );
    }
    assert_eq!(q(&mut s, "SELECT count(*) FROM u WHERE code IS NULL"), "23");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM u WHERE a = 1 AND b IS NULL"),
        "23"
    );
    let update = "ON CONFLICT (a, b) DO UPDATE SET note = 'changed'";
    run(
        &mut s,
        &format!(
            "INSERT INTO u VALUES (30000, NULL, 1, NULL, 'new'), (30001, NULL, 1, 21, 'new') {update}"
        ),
    );
    assert_eq!(q(&mut s, "SELECT id FROM u WHERE note = 'changed'"), "21");
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM u WHERE a = 1 AND b IS NULL"),
        "24"
    );
    assert_eq!(code(&mut s, "INSERT INTO u VALUES (30002, 7)"), "23502");
    assert_eq!(code(&mut s, "INSERT INTO u VALUES (30002, 7, 1)"), "23505");
}

/// The plan of one value must not stay for the next one.
#[test]
fn parameters_can_be_null_or_not() {
    let mut s = orders(&store(), 20_000);
    let mut count = |condition: &str, value: Value| {
        let stmt = parse_one(&format!("SELECT count(*) FROM o WHERE {condition}")).unwrap();
        s.execute_stmt(&stmt, &[value]).unwrap().rows[0][0].to_string()
    };
    for _ in 0..2 {
        for (condition, value, expected) in [
            ("assignee IS NOT DISTINCT FROM $1::int", Value::Null, "200"),
            (
                "assignee IS NOT DISTINCT FROM $1::int",
                Value::Int64(77),
                "40",
            ),
            ("assignee IS DISTINCT FROM $1::int", Value::Null, "19800"),
            (
                "assignee IS DISTINCT FROM $1::int",
                Value::Int64(77),
                "19960",
            ),
            ("($1::int IS NULL OR assignee = $1)", Value::Null, "20000"),
            ("($1::int IS NULL OR assignee = $1)", Value::Int64(77), "40"),
            (
                "(assignee = $1::int OR $1 IS NULL AND assignee IS NULL)",
                Value::Null,
                "200",
            ),
            (
                "(assignee = $1::int OR $1 IS NULL AND assignee IS NULL)",
                Value::Int64(77),
                "40",
            ),
            ("assignee = $1::int", Value::Null, "0"),
        ] {
            assert_eq!(
                count(condition, value.clone()),
                expected,
                "{condition} {value:?}"
            );
        }
    }
}

#[test]
fn columns_without_nulls_need_no_look() {
    let st = store();
    let mut s = orders(&st, 5_000);
    let one = pages(&st, &mut s, "SELECT 1");
    for condition in [
        "id IS NULL",
        "org IS NULL",
        "note <> '' AND org IS NULL",
        "org IS NOT DISTINCT FROM NULL",
    ] {
        for query in ["SELECT * FROM o", "SELECT count(*) FROM o", "DELETE FROM o"] {
            let sql = format!("{query} WHERE {condition}");
            assert!(
                q(
                    &mut s,
                    &format!("EXPLAIN SELECT * FROM o WHERE {condition}")
                )
                .contains("NoRows"),
                "{condition}"
            );
            let n = pages(&st, &mut s, &sql);
            assert!(n <= one + 5, "{sql}: {n} pages");
        }
    }
    assert_eq!(
        q(&mut s, "SELECT count(*) FROM o WHERE org IS NOT NULL"),
        "5000"
    );
    // The rows that an outer join adds do have NULLs there.
    for (sql, expected) in [
        (
            "SELECT count(*) FROM o LEFT JOIN o p ON p.id = o.id + 1 WHERE p.id IS NULL",
            "1",
        ),
        (
            "SELECT count(*) FROM o LEFT JOIN o p ON p.id = o.id + 1 WHERE p.org IS NULL AND o.id > 10",
            "1",
        ),
        (
            "SELECT count(*) FROM o LEFT JOIN o p ON p.id = o.id + 1 AND p.org IS NULL",
            "5000",
        ),
        (
            "SELECT count(*) FROM o LEFT JOIN o p ON p.id = o.id + 1 WHERE p.shipped IS NULL",
            "4950",
        ),
        (
            "SELECT count(*) FROM o p RIGHT JOIN o ON p.id = o.id + 1 WHERE p.id IS NULL",
            "1",
        ),
        (
            "SELECT count(*) FROM o p FULL JOIN o ON p.id = o.id + 1 WHERE p.id IS NULL OR o.id IS NULL",
            "2",
        ),
        (
            "SELECT count(*) FROM o WHERE NOT EXISTS (SELECT 1 FROM o p WHERE p.id = o.id AND p.shipped IS NULL)",
            "50",
        ),
    ] {
        assert_eq!(q(&mut s, sql), expected, "{sql}");
    }
    // It may have NULLs from now on.
    run(
        &mut s,
        "ALTER TABLE o ALTER COLUMN org DROP NOT NULL; UPDATE o SET org = NULL WHERE id = 5",
    );
    assert_eq!(q(&mut s, "SELECT id FROM o WHERE org IS NULL"), "5");
    // A call that comes first runs for the rows that are read, as with any other value of a key.
    run(&mut s, "CREATE SEQUENCE calls");
    let mut calls = |condition: &str| {
        run(&mut s, "ALTER SEQUENCE calls RESTART");
        let sql = format!("SELECT * FROM o WHERE nextval('calls') > 0 AND {condition}");
        assert_eq!(q(&mut s, &sql), "");
        q(&mut s, "SELECT nextval('calls')").parse::<u64>().unwrap() - 1
    };
    assert_eq!(calls("at IS NULL"), 5_000);
    assert_eq!(calls("id = -1"), 0);
    assert_eq!(calls("id IS NULL"), 0);
}

/// A row value is NULL if all its fields are, and that has another key than NULL.
#[test]
fn row_values_with_nulls_are_found() {
    let mut s = sess(&store());
    run(
        &mut s,
        "CREATE TYPE place AS (x INT, y INT);
         CREATE TABLE p (id INT PRIMARY KEY, at place, must place NOT NULL);
         CREATE INDEX p_at ON p (at); CREATE INDEX p_must ON p (must);
         INSERT INTO p SELECT i, CASE i % 100 WHEN 0 THEN NULL WHEN 1 THEN ROW(NULL, NULL)::place WHEN 2 THEN ROW(1, NULL)::place
             ELSE ROW(i, i)::place END, CASE WHEN i % 100 = 0 THEN ROW(NULL, NULL)::place ELSE ROW(1, 1)::place END
             FROM generate_series(1, 5000) i",
    );
    for (condition, count) in [
        ("at IS NULL", "100"),
        ("at IS NOT NULL", "4850"),
        ("NOT (at IS NULL)", "4900"),
        ("NOT (at IS NOT NULL)", "150"),
        ("at IS NOT DISTINCT FROM NULL", "50"),
        ("at IS DISTINCT FROM NULL", "4950"),
        ("must IS NULL", "50"),
        ("must IS NOT NULL", "4950"),
    ] {
        let sql = format!("SELECT count(*) FROM p WHERE {condition}");
        assert_eq!(q(&mut s, &sql), count, "{sql}");
    }
}

#[test]
fn changes_joins_branches_and_the_past() {
    let st = store();
    let mut s = orders(&st, 20_000);
    let scan = pages(&st, &mut s, "SELECT * FROM o");
    for sql in [
        "BEGIN; UPDATE o SET note = 'x' WHERE org = 10 AND deleted IS NULL; ROLLBACK",
        "BEGIN; DELETE FROM o WHERE org = 11 AND deleted IS NOT NULL; ROLLBACK",
        "SELECT * FROM o JOIN o p ON p.id = o.id WHERE o.org = 11 AND o.deleted IS NULL AND o.at > 19000",
    ] {
        let n = pages(&st, &mut s, sql);
        assert!(n < scan, "{sql}: {n} pages, not {scan}");
    }
    st.create_branch("b", "main").unwrap();
    let pause = || std::thread::sleep(Duration::from_millis(20));
    pause();
    let before = q(&mut s, "SELECT clock_timestamp()::text");
    pause();
    run(
        &mut s,
        "UPDATE o SET assignee = 1 WHERE assignee IS NULL AND id > 103; UPDATE o SET assignee = NULL WHERE id = 7",
    );
    let mut b = Session::new(st.clone(), "b");
    run(&mut b, "UPDATE o SET assignee = NULL WHERE id = 8");
    let find = |s: &mut Session, from: &str| {
        q(
            s,
            &format!("SELECT id FROM {from} WHERE assignee IS NULL ORDER BY id LIMIT 4"),
        )
    };
    assert_eq!(find(&mut s, "o"), "3;7;103");
    assert_eq!(find(&mut b, "o"), "3;8;103;203");
    assert_eq!(
        find(&mut s, &format!("o AS OF '{before}'")),
        "3;103;203;303"
    );
    // Staged rows count as well.
    run(
        &mut s,
        "BEGIN; INSERT INTO o (id, org, at) VALUES (30000, 1, 1); DELETE FROM o WHERE id = 3",
    );
    assert_eq!(find(&mut s, "o"), "7;103;30000");
    run(&mut s, "ROLLBACK");
}

/// Both look for a task that nobody has, and take it if there are two. One of them has to fail.
#[test]
fn write_skew_on_nulls_fails() {
    let st = store();
    let mut a = orders(&st, 5_000);
    let mut b = sess(&st);
    for s in [&mut a, &mut b] {
        run(s, "BEGIN ISOLATION LEVEL SERIALIZABLE");
        assert_eq!(q(s, "SELECT count(*) FROM o WHERE assignee IS NULL"), "50");
    }
    run(&mut a, "UPDATE o SET assignee = 1 WHERE id = 3; COMMIT");
    run(&mut b, "UPDATE o SET assignee = 2 WHERE id = 103");
    assert_eq!(code(&mut b, "COMMIT"), "40001");
    // Changes of rows that it did not look at do not matter.
    run(&mut b, "ROLLBACK; BEGIN ISOLATION LEVEL SERIALIZABLE");
    assert_eq!(
        q(&mut b, "SELECT count(*) FROM o WHERE assignee IS NULL"),
        "49"
    );
    run(&mut a, "UPDATE o SET assignee = 3 WHERE id = 4");
    run(&mut b, "UPDATE o SET note = 'mine' WHERE id = 5; COMMIT");
}
