//! What sessions in different time zones make of the same data. The script
//! `kvist-db/tests/pg_parity/session_time_zone.sql` compares most of it to PostgreSQL.

mod common;

use common::{code, run, sess, store};
use kvist_sql::{Session, Value};

fn session(store: &kvist_store::KvistStore, zone: &str) -> Session {
    let mut s = sess(store);
    run(&mut s, &format!("SET timezone = '{zone}'"));
    s
}

/// The rows of the last statement, as this session shows them.
fn rows(s: &mut Session, sql: &str) -> Vec<String> {
    let results = s.execute_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let _zone = s.use_time_zone();
    let row = |r: &Vec<Value>| r.iter().map(Value::to_pg_text).collect::<Vec<_>>();
    let rows = results.last().unwrap().rows.iter();
    rows.map(|r| row(r).join("|")).collect()
}

/// An index gives the same rows as reading all of them, also around the hour that clocks show twice
/// and with the types mixed.
#[test]
fn indexes_find_what_a_scan_finds() {
    let store = store();
    let mut s = session(&store, "Europe/Stockholm");
    run(
        &mut s,
        "CREATE TABLE a (z timestamptz, l timestamp, d date, t time, tz timetz);
         INSERT INTO a SELECT i, i::timestamp, i::date, i::time, i::timetz
         FROM generate_series('2026-10-23 22:00+00'::timestamptz, '2026-10-26 02:00+00', '30 minutes') i;
         INSERT INTO a (z, l, d) VALUES ('infinity', 'infinity', 'infinity'), ('-infinity', '-infinity', '-infinity');
         CREATE TABLE b (z timestamptz, l timestamp, d date, t time, tz timetz);
         INSERT INTO b SELECT * FROM a;
         CREATE INDEX ON b (z); CREATE INDEX ON b (l); CREATE INDEX ON b (d);
         CREATE INDEX ON b (t); CREATE INDEX ON b (tz)",
    );
    for zone in ["Europe/Stockholm", "America/New_York", "UTC", "+03:30"] {
        run(&mut s, &format!("SET timezone = '{zone}'"));
        for column in ["z", "l", "d"] {
            for op in ["=", "<", "<=", ">", ">="] {
                for bound in [
                    "'2026-10-25 00:30+00'::timestamptz",
                    "'2026-10-25 01:30+00'::timestamptz",
                    "'2026-10-24 22:00+00'::timestamptz",
                    "'2026-10-25 23:00+00'::timestamptz",
                    "'infinity'::timestamptz",
                    "'2026-10-25 02:30'::timestamp",
                    "'2026-10-25'::date",
                    "'2026-10-25'",
                    "'2026-10-25 02:30'",
                ] {
                    let find = |table: &str| {
                        format!(
                            "SELECT z FROM {table} WHERE {column} {op} {bound} ORDER BY extract(epoch FROM z)"
                        )
                    };
                    let expected = rows(&mut s, &find("a"));
                    assert_eq!(rows(&mut s, &find("b")), expected, "{zone}: {}", find("b"));
                }
            }
        }
        // Pages start after a row.
        for column in ["z", "l", "d"] {
            for at in [
                "2026-10-25 00:30+00",
                "2026-10-25 01:30+00",
                "2026-10-24 22:00+00",
            ] {
                let page = |table: &str| {
                    format!(
                        "SELECT z FROM (SELECT * FROM {table} WHERE {column} > '{at}'::timestamptz
                             OR {column} = '{at}'::timestamptz AND t IS NOT NULL
                             ORDER BY {column} LIMIT 1000) p ORDER BY extract(epoch FROM z)"
                    )
                };
                let expected = rows(&mut s, &page("a"));
                assert_eq!(rows(&mut s, &page("b")), expected, "{zone}: {}", page("b"));
            }
        }
        for (column, bound) in [("t", "timetz '02:30+01'"), ("tz", "time '02:30'")] {
            for op in ["=", "<", "<=", ">", ">="] {
                let find = |table: &str| {
                    format!("SELECT z FROM {table} WHERE {column} {op} {bound} ORDER BY z")
                };
                let expected = rows(&mut s, &find("a"));
                assert_eq!(rows(&mut s, &find("b")), expected, "{zone}: {}", find("b"));
            }
        }
        // Joins use keys, and conditions that are not just `=` do not.
        for (l, r) in [("z", "l"), ("z", "d"), ("l", "d"), ("t", "tz"), ("z", "z")] {
            let joined = |on: &str| {
                format!(
                    "SELECT count(*), min(a.z), max(b.z) FROM a JOIN b ON {on} WHERE a.t IS NOT NULL"
                )
            };
            let by_key = rows(&mut s, &joined(&format!("a.{l} = b.{r}")));
            let one_by_one = rows(
                &mut s,
                &joined(&format!("a.{l} >= b.{r} AND a.{l} <= b.{r}")),
            );
            assert_eq!(by_key, one_by_one, "{zone}: {l} = {r}");
            let by_list = rows(
                &mut s,
                &format!("SELECT count(*) FROM a WHERE {l} IN (SELECT {r} FROM b)"),
            );
            let one_by_one = rows(
                &mut s,
                &format!(
                    "SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE a.{l} >= b.{r} AND a.{l} <= b.{r})"
                ),
            );
            assert_eq!(by_list, one_by_one, "{zone}: {l} in {r}");
            let by_lookup = rows(
                &mut s,
                &format!(
                    "SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE a.{l} = b.{r})"
                ),
            );
            assert_eq!(by_lookup, one_by_one, "{zone}: exists {l} = {r}");
            let in_rows = rows(
                &mut s,
                &format!("SELECT count(*) FROM a WHERE ({l}, 1) IN (SELECT {r}, 1 FROM b)"),
            );
            assert_eq!(in_rows, one_by_one, "{zone}: ({l}, 1) in {r}");
            let computed = joined(&format!("coalesce(a.{l}, a.{l}) = coalesce(b.{r}, b.{r})"));
            assert_eq!(rows(&mut s, &computed), by_key, "{zone}: {computed}");
            let comma = (computed.replace("a JOIN b ON", "a, b WHERE")).replace(") WHERE", ") AND");
            assert_eq!(rows(&mut s, &comma), by_key, "{zone}: {comma}");
        }
    }
}

/// The meaning of a definition does not depend on who uses it.
#[test]
fn definitions_keep_their_times() {
    let store = store();
    let mut stockholm = session(&store, "Europe/Stockholm");
    run(
        &mut stockholm,
        "CREATE TABLE t (id int PRIMARY KEY, z timestamptz DEFAULT '2026-07-01 12:00', l timestamp DEFAULT '2026-07-01 12:00',
             a timestamptz[] DEFAULT ARRAY['2026-07-01 12:00'::timestamptz],
             CHECK (z BETWEEN '2026-07-01' AND timestamptz '2027-01-01'));
         CREATE UNIQUE INDEX t_late ON t (l) WHERE z > '2026-07-02';
         CREATE VIEW v AS
             SELECT id, '2026-07-01 12:00' AT TIME ZONE 'UTC' AS utc, '2026-07-01 12:00' AS text
             FROM t WHERE z IN ('2026-07-01 12:00', '2026-07-05') OR z = (SELECT max(z) FROM t WHERE z > '2026-07-03');
         CREATE TABLE log (id int);
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS
             'BEGIN INSERT INTO log VALUES (NEW.id); RETURN NEW; END';
         CREATE TRIGGER late AFTER INSERT ON t FOR EACH ROW WHEN (NEW.z >= '2026-07-01 12:00')
             EXECUTE FUNCTION note()",
    );
    let mut york = session(&store, "America/New_York");
    run(
        &mut york,
        "INSERT INTO t (id) VALUES (1);
         INSERT INTO t (id, z) VALUES (2, '2026-07-01 05:59'), (3, '2026-06-30 18:00')",
    );
    let too_early = "INSERT INTO t (id, z) VALUES (4, '2026-06-30 17:59')";
    assert_eq!(code(&mut york, too_early), "23514");
    assert_eq!(rows(&mut york, "SELECT * FROM log"), ["1"]);
    assert_eq!(
        rows(&mut york, "SELECT * FROM t WHERE id = 1"),
        ["1|2026-07-01 06:00:00-04|2026-07-01 12:00:00|{\"2026-07-01 06:00:00-04\"}"]
    );
    assert_eq!(
        rows(&mut york, "SELECT * FROM v"),
        ["1|2026-07-01 10:00:00|2026-07-01 12:00"]
    );
    // The same condition, for whoever wrote the index and for others.
    for (s, late) in [
        (&mut stockholm, "2026-07-02"),
        (&mut york, "2026-07-01 18:00"),
    ] {
        run(
            s,
            &format!(
                "INSERT INTO t (id, z, l) VALUES (9, '2026-07-05', '2026-07-01 12:00')
                 ON CONFLICT (l) WHERE z > '{late}' DO NOTHING"
            ),
        );
    }
}

/// Expressions that are nested deeply have times too.
#[test]
fn deep_definitions_are_stored() {
    let store = store();
    let mut s = session(&store, "Europe/Stockholm");
    let all = vec!["z <> '2026-07-01'"; 120].join(" AND ");
    run(
        &mut s,
        &format!(
            "CREATE TABLE t (z timestamptz, CHECK ({all})); CREATE VIEW v AS SELECT z FROM t WHERE {all}"
        ),
    );
    run(
        &mut s,
        "SET timezone = 'UTC'; INSERT INTO t VALUES ('2026-07-01')",
    );
    assert_eq!(rows(&mut s, "SELECT * FROM v"), ["2026-07-01 00:00:00+00"]);
    let insert = "INSERT INTO t VALUES ('2026-06-30 22:00')";
    assert_eq!(code(&mut s, insert), "23514");
}

/// Functions of the user can depend on the time zone, although they say that they do not.
#[test]
fn functions_in_definitions_find_their_rows() {
    let store = store();
    let mut s = session(&store, "Europe/Stockholm");
    run(
        &mut s,
        "CREATE FUNCTION day(z timestamptz) RETURNS date LANGUAGE sql IMMUTABLE AS 'SELECT z::date';
         CREATE FUNCTION day_of(z text) RETURNS date LANGUAGE sql IMMUTABLE AS 'SELECT z::timestamptz::date';
         CREATE FUNCTION tokyo(z timestamptz) RETURNS text LANGUAGE plpgsql IMMUTABLE SET timezone = 'Asia/Tokyo' AS
             'BEGIN RETURN z::date; END';
         CREATE FUNCTION short(t text) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT lower(t)';
         CREATE TABLE g (id int PRIMARY KEY, z timestamptz, t text, d date GENERATED ALWAYS AS (day(z)) STORED);
         CREATE INDEX ON g (day(z));
         CREATE INDEX ON g (day_of(t));
         CREATE INDEX ON g (tokyo(z));
         CREATE INDEX ON g (short(t));
         CREATE UNIQUE INDEX one_a_day ON g ((day(z) + id))",
    );
    let insert = |id: i32| {
        format!("INSERT INTO g VALUES ({id}, '2026-06-30 22:30+00', '2026-06-30 22:30+00')")
    };
    run(&mut s, &insert(1));
    assert_eq!(rows(&mut s, "SELECT d FROM g"), ["2026-07-01"]);
    let mut york = session(&store, "America/New_York");
    run(&mut york, &insert(2));
    for (zone, day) in [
        ("Europe/Stockholm", "2026-07-01"),
        ("America/New_York", "2026-06-30"),
        ("UTC", "2026-06-30"),
    ] {
        run(&mut s, &format!("SET timezone = '{zone}'"));
        for condition in [
            format!("day(z) = '{day}'"),
            format!("day_of(t) = '{day}'"),
            "tokyo(z) = '2026-07-01'".into(),
        ] {
            let sql = format!("SELECT id FROM g WHERE {condition} ORDER BY id");
            assert_eq!(rows(&mut s, &sql), ["1", "2"], "{zone}: {sql}");
        }
    }
    // Other functions still use their index.
    run(&mut s, "SET timezone = 'Europe/Stockholm'");
    let plan = rows(&mut s, "EXPLAIN SELECT id FROM g WHERE short(t) = 'a'").join("\n");
    assert!(plan.contains("IndexScan"), "{plan}");
    // Whoever deletes a row finds its entries.
    run(&mut york, "DELETE FROM g WHERE id = 1");
    run(&mut york, "UPDATE g SET z = '2026-08-01' WHERE id = 2");
    run(&mut s, "SET timezone = 'UTC'");
    let count = "SELECT count(*) FROM g WHERE day(z) = '2026-06-30'";
    assert_eq!(rows(&mut s, count), ["0"]);
    run(&mut s, &insert(1));
    assert_eq!(rows(&mut s, count), ["1"]);
}

/// Entries of indexes are the same with a function that runs in a session of its own.
#[test]
fn entries_do_not_depend_on_the_writer() {
    let store = store();
    let mut s = session(&store, "Europe/Stockholm");
    run(
        &mut s,
        "CREATE FUNCTION day(z timestamptz) RETURNS text LANGUAGE sql IMMUTABLE AS 'SELECT z::text';
         CREATE FUNCTION calm(z timestamptz) RETURNS text LANGUAGE plpgsql IMMUTABLE SET search_path = 'public' AS
             'BEGIN RETURN z::text; END';
         CREATE TABLE log (id int);
         CREATE FUNCTION note(i int) RETURNS int LANGUAGE plpgsql AS
             'BEGIN INSERT INTO log VALUES (i); RETURN i; END';
         CREATE TABLE t (id int, z timestamptz);
         CREATE UNIQUE INDEX ON t (day(z));
         CREATE UNIQUE INDEX ON t (calm(z))",
    );
    let insert = "INSERT INTO t VALUES (note(1), '2026-07-01 12:00+00')";
    run(&mut s, insert);
    for zone in ["America/New_York", "UTC", "Europe/Stockholm"] {
        run(&mut s, &format!("SET timezone = '{zone}'"));
        for insert in [insert, "INSERT INTO t VALUES (2, '2026-07-01 12:00+00')"] {
            assert_eq!(code(&mut s, insert), "23505", "{zone}");
        }
        // The functions go on in the time zone of the session.
        run(
            &mut s,
            "INSERT INTO t VALUES (note(3), '2026-08-01 12:00+00')",
        );
        let shown = rows(&mut s, "SELECT z::text = calm(z), calm(z) = day(z) FROM t");
        assert_eq!(shown, ["t|t", "t|t"], "{zone}");
        run(&mut s, "DELETE FROM t WHERE id = 3");
    }
}

/// `CREATE INDEX` and generated columns refuse what depends on the time zone.
#[test]
fn entries_that_depend_on_the_zone_are_refused() {
    let mut s = session(&store(), "Europe/Stockholm");
    run(
        &mut s,
        "CREATE TABLE t (z timestamptz, l timestamp, d date, t time, tz timetz)",
    );
    for expr in [
        "d AT TIME ZONE 'UTC'",
        "t AT TIME ZONE INTERVAL '2 hours'",
        "date_trunc('day', l, 'UTC')",
        "date_trunc('day', d, 'UTC')",
        "quote_literal(z)",
        "quote_nullable(z)",
        "ARRAY[l]::timestamptz[]",
    ] {
        let sql = format!("CREATE INDEX ON t (({expr}))");
        assert_eq!(code(&mut s, &sql), "42P17", "{expr}");
    }
    for expr in [
        "z AT TIME ZONE 'UTC'",
        "l AT TIME ZONE 'UTC'",
        "tz AT TIME ZONE INTERVAL '2 hours'",
        "date_trunc('day', z, 'UTC')",
        "quote_literal(l)",
        "coalesce(z, '2026-07-01')",
        "coalesce(tz, '12:00')",
        "ARRAY['2026-07-01 12:00', '2026-07-02']::timestamptz[]",
    ] {
        run(&mut s, &format!("CREATE INDEX ON t (({expr}))"));
    }
    run(&mut s, "INSERT INTO t (l) VALUES ('2026-07-01')");
    let count = "SELECT count(*) FROM t WHERE coalesce(tz, '12:00') = '12:00'";
    assert_eq!(rows(&mut s, count), ["1"]);
}

/// All kinds of times in definitions, as PostgreSQL stores them.
#[test]
fn all_times_in_definitions_are_kept() {
    let store = store();
    let mut s = session(&store, "Asia/Tokyo");
    run(
        &mut s,
        "CREATE FUNCTION f(z timestamptz DEFAULT '2026-07-01 12:00') RETURNS timestamptz LANGUAGE sql AS 'SELECT z';
         CREATE TABLE t (id int, tz timetz DEFAULT '12:00', a timestamptz[] DEFAULT '{2026-07-01 12:00}',
             b timestamptz[] DEFAULT ARRAY['2026-07-01 12:00']::timestamptz[],
             CHECK (tz > '08:00' AND a <> '{2026-07-02}'));
         CREATE TYPE at AS (id int, z timestamptz);
         CREATE TABLE r (id int, r at DEFAULT '(1,2026-07-01 12:00)', rs at[] DEFAULT ARRAY['(1,2026-07-01 12:00)'::at]);
         CREATE VIEW v AS SELECT f() AS z UNION ALL SELECT '2026-07-01 13:00'
             UNION ALL (VALUES ('2026-07-01 14:00'::timestamptz), ('2026-07-01 15:00'))
             UNION ALL SELECT f('2026-07-01 16:00')
             UNION ALL SELECT f() WHERE f() = ANY('{2026-07-01 12:00}')",
    );
    run(&mut s, "SET timezone = 'UTC'; INSERT INTO t VALUES (1)");
    assert_eq!(
        rows(&mut s, "SELECT * FROM t"),
        ["1|12:00:00+09|{\"2026-07-01 03:00:00+00\"}|{\"2026-07-01 03:00:00+00\"}"]
    );
    assert_eq!(
        rows(&mut s, "SELECT extract(hour FROM z) FROM v"),
        ["3", "4", "5", "6", "7", "3"]
    );
    run(&mut s, "INSERT INTO r VALUES (1)");
    assert_eq!(
        rows(&mut s, "SELECT (r).z, (rs[1]).z FROM r"),
        ["2026-07-01 03:00:00+00|2026-07-01 03:00:00+00"]
    );
    let early = "INSERT INTO t (tz) VALUES ('07:59+09')";
    assert_eq!(code(&mut s, early), "23514");
    let other = "INSERT INTO t (a) VALUES ('{2026-07-01 15:00}')";
    assert_eq!(code(&mut s, other), "23514");
}

/// Versions without time zones stored times without an offset. They still mean UTC.
#[test]
fn first_definitions_stay_in_utc() {
    let store = store();
    let mut s = sess(&store);
    run(
        &mut s,
        "CREATE TABLE t (id int, l int, z timestamptz DEFAULT '2026-07-01', tz timetz DEFAULT '12:00', day text DEFAULT '2026-07-01',
             CHECK (z >= '2026-07-01'));
         CREATE UNIQUE INDEX t_late ON t (l) WHERE z > '2026-08-01';
         CREATE INDEX t_filled ON t ((coalesce(z, '2026-09-01')));
         CREATE VIEW v AS SELECT id FROM t WHERE z <= '2026-07-01';
         CREATE TABLE log (id int);
         CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS
             'BEGIN INSERT INTO log VALUES (NEW.id); RETURN NEW; END';
         CREATE TRIGGER late AFTER INSERT ON t FOR EACH ROW WHEN (NEW.z > '2026-08-01')
             EXECUTE FUNCTION note()",
    );
    for key in [
        kvist_sql::catalog::table_catalog_key("t"),
        kvist_sql::catalog::view_catalog_key("v"),
    ] {
        let raw = store.get("main", &key).unwrap().unwrap();
        let old = String::from_utf8(raw).unwrap();
        let first = (old.replace(" 00:00:00+00", ""))
            .replace("12:00:00+00", "12:00")
            .replace("\"has_offsets\":true", "\"has_offsets\":false");
        assert!(!first.contains("+00") && first != old, "{first}");
        store.put("main", key, first.into_bytes()).unwrap();
    }
    let mut s = session(&store, "Europe/Stockholm");
    run(&mut s, "INSERT INTO t (id, l) VALUES (1, 1)");
    let shown = ["1|1|2026-07-01 02:00:00+02|12:00:00+00|2026-07-01"];
    assert_eq!(rows(&mut s, "SELECT * FROM t"), shown);
    assert_eq!(rows(&mut s, "SELECT * FROM v"), ["1"]);
    let early = "INSERT INTO t (z) VALUES ('2026-07-01 01:59')";
    let late = "INSERT INTO t VALUES (2, 2, '2026-08-01 01:59'), (3, 2, '2026-08-01 02:01')";
    let twice = "INSERT INTO t VALUES (4, 2, '2026-08-01 03:00')";
    assert_eq!(code(&mut s, early), "23514");
    run(&mut s, late);
    assert_eq!(rows(&mut s, "SELECT * FROM log"), ["3"]);
    // Writing the definition again does not change what it means.
    run(&mut s, "INSERT INTO t VALUES (5, 5, NULL)");
    run(&mut s, "ALTER TABLE t ADD COLUMN more int");
    let filled = "SELECT id FROM t WHERE coalesce(z, '2026-09-01 02:00') = '2026-09-01 02:00'";
    for _ in 0..2 {
        assert_eq!(code(&mut s, early), "23514");
        assert_eq!(code(&mut s, twice), "23505");
        assert_eq!(rows(&mut s, "SELECT * FROM v"), ["1"]);
        assert_eq!(rows(&mut s, filled), ["5"]);
        s = session(&store, "America/New_York");
        run(&mut s, "SET timezone = 'Europe/Stockholm'");
    }
}

/// The last timestamp is not infinite, whatever clocks show then.
#[test]
fn the_last_times_have_an_offset() {
    let mut s = session(&store(), "Europe/Stockholm");
    let last = "('1970-01-01 00:00+00'::timestamptz + interval '2562047788 hours')";
    let shown = format!(
        "SELECT {last}, extract(hour FROM {last}), to_char({last}, 'YYYY-MM-DD HH24'), to_jsonb({last})"
    );
    assert_eq!(
        rows(&mut s, &shown),
        ["294247-01-10 05:00:00+01|5|294247-01-10 05|\"294247-01-10T05:00:00+01:00\""]
    );
    assert_eq!(
        code(&mut s, &format!("SELECT date_trunc('day', {last})")),
        "22008"
    );
}

/// Only hours, minutes and seconds make a time zone.
#[test]
fn intervals_as_zones() {
    let mut s = session(&store(), "Europe/Stockholm");
    for interval in ["1 day", "1 month", "200 hours", "infinity", "x"] {
        let sql = format!("SET TIME ZONE INTERVAL '{interval}'");
        assert_eq!(code(&mut s, &sql), "22023", "{interval}");
    }
    assert_eq!(rows(&mut s, "SHOW timezone"), ["Europe/Stockholm"]);
}

/// Large tables are aggregated by several threads. These work in the time zone of the session too.
#[test]
fn threads_of_a_scan_use_the_time_zone() {
    let store = store();
    let mut s = session(&store, "America/New_York");
    run(
        &mut s,
        "CREATE TABLE t (id INT PRIMARY KEY, n INT, z timestamptz, l timestamp, d date, t time);
         INSERT INTO t SELECT i, i % 3, z, z::timestamp, z::date, z::time
         FROM (SELECT i, '2024-01-01 00:00+00'::timestamptz + i * interval '1 hour' z
               FROM generate_series(1, 3000) i) x",
    );
    // From 5:00 to 5:00 in UTC.
    let sql = "SELECT count(*), min(id), max(id) FROM t WHERE z::date = '2024-01-05'";
    assert_eq!(rows(&mut s, sql), ["24|101|124"]);
    for zone in [
        "America/New_York",
        "Asia/Kolkata",
        "Europe/Stockholm",
        "UTC",
    ] {
        run(&mut s, &format!("SET timezone = '{zone}'"));
        for condition in [
            "z::date = '2024-01-05'",
            "z::time < '02:00'",
            "z::text LIKE '% 05:%'",
            "z::text > '2024-01-05 04'",
            "z::timestamp < '2024-01-05 04:00'",
            "l::timestamptz < '2024-01-05 04:00+00'",
            "z < d",
            "z = l",
            "t = '05:00+01'::timetz",
        ] {
            for query in [
                "SELECT count(*), min(id), max(id) FROM t WHERE COND",
                "SELECT n, count(*), max(id) FROM t WHERE COND GROUP BY n ORDER BY n",
            ] {
                let sql = query.replace("COND", condition);
                // A subquery is left to the thread of the statement.
                let one_thread = query.replace("COND", &format!("(SELECT true) AND {condition}"));
                assert_eq!(
                    rows(&mut s, &sql),
                    rows(&mut s, &one_thread),
                    "{zone}: {sql}"
                );
            }
        }
        let sql = "SELECT sum(CASE WHEN z::date > d THEN 1 ELSE 0 END), max(z::date) FROM t";
        let one_thread = format!("{sql} WHERE (SELECT true)");
        assert_eq!(rows(&mut s, sql), rows(&mut s, &one_thread), "{zone}");
    }
}
