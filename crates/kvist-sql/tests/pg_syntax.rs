//! Shifts, `OVERLAY`, `num_nulls`, times of day and `USING brin`, where the golden tests can't
//! compare with PostgreSQL: definitions, parameters, stored rows and other places.

mod common;

use common::{code, q, run, sess, store};
use kvist_sql::clock::PgTimeTz;
use kvist_sql::{DataType, Session, Value, parse_one};

const HOUR: i64 = 3_600_000_000;

#[test]
fn definitions_keep_the_syntax_and_can_run_again() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id int primary key, d date, x text, n smallint DEFAULT 1 << 2,
           at time DEFAULT time '08:00', CONSTRAINT c CHECK (num_nonnulls(d, x) >= 1 AND n << 1 < 100));
         CREATE INDEX t_day ON t (((d + TIME '00:00') AT TIME ZONE 'Europe/Stockholm'));
         CREATE INDEX t_x ON t (overlay(x PLACING '-' FROM 2 FOR 1), (n >> 1));
         CREATE VIEW v AS SELECT overlay(x placing 'y' from 1) AS o, n << 2 AS n, timetz '10:00+02' AS z FROM t",
    );
    let index = "SELECT indexdef FROM pg_indexes WHERE indexname = ";
    let day = q(&mut s, &format!("{index}'t_day'"));
    assert!(day.contains("'00:00'::time without time zone"), "{day}");
    let x = q(&mut s, &format!("{index}'t_x'"));
    assert!(
        x.contains("OVERLAY(x PLACING '-' FROM 2 FOR 1)") && x.contains("n >> 1"),
        "{x}"
    );
    let check = "SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conname = 'c'";
    let c = q(&mut s, check);
    let view = q(&mut s, "SELECT pg_get_viewdef('v'::regclass)");
    let defaults = "SELECT string_agg(column_default, ' ; ' ORDER BY column_name) FROM information_schema.columns WHERE table_name = 't'";
    let d = q(&mut s, defaults);
    // The same definitions make the same objects.
    run(
        &mut s,
        &format!(
            "DROP VIEW v; DROP INDEX t_day; DROP INDEX t_x; ALTER TABLE t DROP CONSTRAINT c;
             {day}; {x}; ALTER TABLE t ADD CONSTRAINT c {c}; CREATE VIEW v AS {view}"
        ),
    );
    assert_eq!(q(&mut s, &format!("{index}'t_day'")), day);
    assert_eq!(q(&mut s, &format!("{index}'t_x'")), x);
    assert_eq!(q(&mut s, check), c);
    assert_eq!(q(&mut s, "SELECT pg_get_viewdef('v'::regclass)"), view);
    assert_eq!(q(&mut s, defaults), d);
    run(&mut s, "INSERT INTO t (id, x) VALUES (1, 'abc')");
    assert_eq!(q(&mut s, "SELECT n, at FROM t"), "4|08:00:00");
    assert_eq!(q(&mut s, "SELECT * FROM v"), "ybc|16|10:00:00+02");
    assert_eq!(code(&mut s, "INSERT INTO t (id) VALUES (2)"), "23514");
}

fn one(s: &mut Session, sql: &str, params: &[Value]) -> Value {
    let res = s
        .execute_stmt(&parse_one(sql).unwrap(), params)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    res.rows[0][0].clone()
}

#[test]
fn parameters_get_the_types_postgres_gives_them() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id int primary key, b bigint, at time, z timetz)",
    );
    let ty = |s: &mut Session, sql: &str| {
        let types = s.parameter_types(&parse_one(sql).unwrap(), &[]);
        let types = types.unwrap_or_else(|e| panic!("{sql}: {e}"));
        types.into_iter().flatten().collect::<Vec<_>>()
    };
    use DataType::*;
    assert_eq!(ty(&mut s, "SELECT b << $1 FROM t"), [Int4]);
    assert_eq!(
        ty(&mut s, "SELECT overlay($1 placing $2 from $3 for $4)"),
        [Text, Text, Int4, Int4]
    );
    assert_eq!(
        ty(&mut s, "SELECT at + $1 FROM t WHERE at > $2 AND z < $3"),
        [Interval, Time, Timetz]
    );
    assert_eq!(
        ty(&mut s, "INSERT INTO t (id, at, z) VALUES ($1, $2, $3)"),
        [Int4, Time, Timetz]
    );
    assert_eq!(
        one(&mut s, "SELECT 1::bigint << $1::int", &[Value::Int64(40)]),
        Value::Int64(1 << 40)
    );
    assert_eq!(
        one(
            &mut s,
            "SELECT num_nulls($1, $2)",
            &[Value::Null, Value::Int64(1)]
        ),
        Value::Int64(1)
    );
    let args = [
        Value::Text("abc".into()),
        Value::Text("X".into()),
        Value::Int64(2),
    ];
    assert_eq!(
        one(&mut s, "SELECT overlay($1 placing $2 from $3::int)", &args),
        Value::Text("aXc".into())
    );
}

#[test]
fn stored_times_keep_their_values_and_order() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (z timetz PRIMARY KEY, at time, list time[]);
         INSERT INTO t VALUES ('10:00+00', '24:00', '{10:00,NULL}'), ('12:00+02', '00:00', '{}'),
           ('23:00-15', null, null), ('01:00+15', '12:00:00.000001', null)",
    );
    let all = "SELECT * FROM t ORDER BY z";
    let want = "01:00:00+15|12:00:00.000001|NULL;12:00:00+02|00:00:00|{};10:00:00+00|24:00:00|{10:00:00,NULL};23:00:00-15|NULL|NULL";
    let got = q(&mut s, all);
    assert_eq!(got, want);
    let mut again = sess(&st);
    assert_eq!(q(&mut again, all), want);
    let z = one(&mut again, "SELECT z FROM t WHERE at = '24:00'", &[]);
    assert_eq!(z, Value::Timetz(PgTimeTz::utc(10 * HOUR)));
    // By key.
    assert_eq!(
        q(&mut again, "SELECT at FROM t WHERE z = '12:00+02'"),
        "00:00:00"
    );
    assert_eq!(
        q(&mut again, "SELECT count(*) FROM t WHERE z > '12:00+02'"),
        "2"
    );
    assert_eq!(
        q(&mut again, "SELECT count(*) FROM t WHERE z >= time '10:00'"),
        "2"
    );
    run(
        &mut s,
        "ALTER TABLE t ALTER COLUMN at TYPE interval USING at::interval",
    );
    assert_eq!(q(&mut s, "SELECT max(at) FROM t"), "24:00:00");
}

#[test]
fn shifts_in_constraints_use_the_type_of_the_column() {
    let st = store();
    let mut s = sess(&st);
    // A value alone does not say which type it has.
    run(
        &mut s,
        "CREATE TABLE t (id int primary key, i int, b bigint);
         INSERT INTO t VALUES (1, 1, 1);
         ALTER TABLE t ADD CHECK (b << 40 > 0);
         ALTER TABLE t ADD CHECK (i << 40 < 10000);
         ALTER TABLE t ADD CHECK ((i + b) << 40 > i << 40);
         CREATE INDEX wide ON t ((b << 40)) WHERE b << 33 > 0",
    );
    assert_eq!(code(&mut s, "INSERT INTO t VALUES (2, 100, 1)"), "23514");
    let sql = "SELECT id FROM t WHERE b << 40 = 1099511627776 AND b << 33 > 0";
    assert_eq!(q(&mut s, sql), "1");
    assert_eq!(code(&mut s, "CREATE INDEX ON t ((i << b))"), "42883");
    assert_eq!(
        code(&mut s, "ALTER TABLE t ADD CHECK (i << b > 0)"),
        "42883"
    );
}

#[test]
fn merge_triggers_and_conflicts_can_use_them() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id int primary key, flags int, at time);
         CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
           NEW.flags := coalesce(NEW.flags, 0) | (1 << NEW.id);
           NEW.at := coalesce(NEW.at, time '09:00');
           RETURN NEW; END $$;
         CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW WHEN (num_nulls(NEW.flags, NEW.at) > 0) EXECUTE FUNCTION f();
         INSERT INTO t (id) VALUES (3);
         INSERT INTO t VALUES (4, 1, '10:00');
         INSERT INTO t VALUES (4, 1, '11:00') ON CONFLICT (id) DO UPDATE SET flags = t.flags << 2, at = excluded.at",
    );
    assert_eq!(
        q(&mut s, "SELECT * FROM t ORDER BY id"),
        "3|8|09:00:00;4|4|11:00:00"
    );
}

#[test]
fn brin_indexes_find_rows_and_can_be_dropped() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id int primary key, at timestamptz);
         INSERT INTO t SELECT n, '2024-01-01'::timestamptz + n * interval '1 hour' FROM generate_series(1, 500) n;
         CREATE INDEX t_at ON t USING brin (at) WITH (pages_per_range = 16) WHERE id > 10",
    );
    let def = "SELECT indexdef FROM pg_indexes WHERE indexname = 't_at'";
    let want = "CREATE INDEX t_at ON public.t USING brin (at) WHERE (id > 10)";
    assert_eq!(q(&mut s, def), want);
    assert_eq!(q(&mut s, "SELECT pg_get_indexdef('t_at'::regclass)"), want);
    let find = "SELECT id FROM t WHERE at > '2024-01-21 18:00+00' AND id > 10 ORDER BY at";
    assert_eq!(q(&mut s, find), "499;500");
    run(&mut s, "DELETE FROM t WHERE id = 499");
    assert_eq!(q(&mut sess(&st), find), "500");
    run(&mut s, "DROP INDEX t_at");
    assert_eq!(q(&mut s, find), "500");
    let include = s.execute_sql("CREATE INDEX ON t USING brin (at) INCLUDE (id)");
    let message = include.unwrap_err().to_string();
    assert!(
        message.contains("access method \"brin\" does not support included columns"),
        "{message}"
    );
}

#[test]
fn alter_column_using_resolves_old_types_for_shifts() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id int primary key, b bigint, s smallint);
         INSERT INTO t VALUES (1, 1, 1);
         ALTER TABLE t ALTER COLUMN b TYPE bigint USING b << 40;
         ALTER TABLE t ALTER COLUMN s TYPE smallint USING s << 15",
    );
    assert_eq!(q(&mut s, "SELECT b, s FROM t"), "1099511627776|-32768");
    assert_eq!(
        code(
            &mut s,
            "ALTER TABLE t ALTER COLUMN b TYPE bigint USING b << 1::bigint"
        ),
        "42883"
    );
}

#[test]
fn bytea_overlay_with_plain_literals_in_checks_and_indexes() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        r"CREATE TABLE t (
            id int primary key,
            b bytea,
            CHECK (overlay(b PLACING '\x00' FROM 1) <> '\x00')
          );
          CREATE INDEX t_b ON t ((overlay(b PLACING '\xff' FROM 1 FOR 1)));
          CREATE INDEX t_b2 ON t ((overlay('\x0102' PLACING b FROM 1 FOR 1)));
          INSERT INTO t VALUES (1, '\x0102')",
    );
    assert_eq!(code(&mut s, r"INSERT INTO t VALUES (2, '\x00')"), "23514");
    assert_eq!(
        q(
            &mut s,
            r"SELECT id FROM t WHERE overlay(b PLACING '\xff' FROM 1 FOR 1) = '\xff02'::bytea"
        ),
        "1"
    );
    assert_eq!(
        code(
            &mut s,
            r"CREATE TABLE bad (b bytea, CHECK (overlay(b PLACING 'x'::text FROM 1) <> '\x00'))"
        ),
        "42883"
    );
}

#[test]
fn unstable_clock_at_time_zone_is_rejected_in_indexes() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE TABLE t (id int primary key, at time, z timetz, d date)",
    );
    for sql in [
        "CREATE INDEX ON t ((z AT TIME ZONE 'Europe/Stockholm'))",
        "CREATE INDEX ON t ((at AT TIME ZONE 'Europe/Stockholm'))",
        "CREATE INDEX ON t ((z AT TIME ZONE 'UTC'))",
        "CREATE INDEX ON t ((timezone('Europe/Stockholm', z)))",
        "CREATE INDEX ON t (id) WHERE (z AT TIME ZONE 'Europe/Stockholm') > timetz '10:00+00'",
        "CREATE INDEX ON t (id) WHERE (at AT TIME ZONE 'Europe/Stockholm') > timetz '10:00+00'",
        "ALTER TABLE t ADD COLUMN g timetz GENERATED ALWAYS AS (z AT TIME ZONE 'Europe/Stockholm') STORED",
        // A `time` gets the offset of the session.
        "CREATE INDEX ON t (id) WHERE (at AT TIME ZONE INTERVAL '-3 hours') > timetz '00:00+00'",
    ] {
        assert_eq!(code(&mut s, sql), "42P17", "{sql}");
    }
    // Interval offsets and full timestamps are immutable.
    run(
        &mut s,
        "CREATE INDEX ON t ((z AT TIME ZONE INTERVAL '2 hours'));
         CREATE INDEX ON t (id) WHERE (z AT TIME ZONE INTERVAL '-3 hours') > timetz '00:00+00';
         CREATE INDEX ON t (((d + at) AT TIME ZONE 'Europe/Stockholm'))",
    );
}

#[test]
fn timetz_at_time_zone_rejects_out_of_range_offsets() {
    let st = store();
    let mut s = sess(&st);
    for sql in [
        "SELECT timetz '10:00+00' AT TIME ZONE INTERVAL '16 hours'",
        "SELECT timetz '10:00+00' AT TIME ZONE INTERVAL '-16 hours'",
        "SELECT timetz '10:00+00' AT TIME ZONE 'UTC+20'",
        "SELECT time '10:00' AT TIME ZONE INTERVAL '1000000000 hours'",
    ] {
        assert_eq!(code(&mut s, sql), "22009", "{sql}");
    }
    assert_eq!(
        q(
            &mut s,
            "SELECT timetz '10:00+00' AT TIME ZONE INTERVAL '15:59:59'"
        ),
        "01:59:59+15:59:59"
    );
}

#[test]
fn date_in_time_literals_and_multidim_variadic_count_nulls() {
    let st = store();
    let mut s = sess(&st);
    assert_eq!(code(&mut s, "SELECT time '2003-04-12'"), "22007");
    assert_eq!(code(&mut s, "SELECT timetz '2003-04-12'"), "22007");
    assert_eq!(code(&mut s, "SELECT timetz '2003-04-12+02'"), "22007");
    assert_eq!(code(&mut s, "SELECT time '2003-04-12 23:59:60.5'"), "22008");
    assert_eq!(
        q(
            &mut s,
            "SELECT time '2003-04-12 24:00', time '2003-04-12 23:59:60', timetz '2003-04-12 24:00+02'"
        ),
        "24:00:00|24:00:00|24:00:00+02"
    );

    // Multi-dimensional VARIADIC arrays flatten before counting, while non-variadic arrays count as 1.
    assert_eq!(
        q(
            &mut s,
            "SELECT num_nulls(VARIADIC ARRAY[[1, NULL], [NULL, 2]]),
                    num_nonnulls(VARIADIC ARRAY[[1, NULL], [NULL, 2]]),
                    num_nulls(VARIADIC '{{1,NULL,3},{NULL,NULL,6}}'::int[]),
                    num_nonnulls(VARIADIC '{{1,NULL,3},{NULL,NULL,6}}'::int[]),
                    num_nulls(ARRAY[1, NULL], NULL),
                    num_nonnulls(ARRAY[1, NULL], NULL)"
        ),
        "2|2|3|3|1|1"
    );
}

#[test]
fn direct_shift_functions_reject_narrowing_and_bad_argument_types() {
    let st = store();
    let mut s = sess(&st);
    for sql in [
        "SELECT int4shl(5000000000, 2)",
        "SELECT int4shr(5000000000, 2)",
        "SELECT int2shl(1, 2)",
        "SELECT int2shr(1, 2)",
        "SELECT int4shl(1, 2::bigint)",
        "SELECT int8shl(1, 2::bigint)",
        "SELECT int2shl(1::smallint, 2::bigint)",
        "SELECT int4shl(1)",
        "SELECT int4shl(1, 2, 3)",
        "SELECT int4shl(1.5, 2)",
    ] {
        assert_eq!(code(&mut s, sql), "42883", "{sql}");
    }
    assert_eq!(code(&mut s, "SELECT int2shl('50000', 2)"), "22003");
    assert_eq!(code(&mut s, "SELECT int4shl('5000000000', 2)"), "22003");
    assert_eq!(
        q(
            &mut s,
            "SELECT int2shl(1::smallint, 2), int4shl(1::smallint, 2::smallint), int8shl(1, 40), int2shl('1', '2')"
        ),
        "4|4|1099511627776|4"
    );
}

/// A table made with the defaults that are shown has the same ones, and the same values.
#[test]
fn shown_defaults_can_be_run_again() {
    let mut s = sess(&store());
    let golden = include_str!("golden/defaults.txt");
    let created = (golden.lines()).filter(|l| l.starts_with("CREATE ") || l.starts_with("SET "));
    for sql in created {
        run(&mut s, sql);
    }
    for table in ["strings", "numbers", "casts", "arrays", "times"] {
        let columns = |table: &str| {
            format!(
                "SELECT string_agg(column_name || ' ' || format_type(atttypid, atttypmod)
                    || coalesce(' DEFAULT ' || column_default, ''), ', ' ORDER BY attnum)
                 FROM information_schema.columns JOIN pg_attribute ON attname = column_name
                 WHERE table_name = '{table}' AND attrelid = '{table}'::regclass"
            )
        };
        let shown = q(&mut s, &columns(table));
        run(&mut s, &format!("CREATE TABLE again_{table} ({shown})"));
        assert_eq!(q(&mut s, &columns(&format!("again_{table}"))), shown);
        for t in [table.to_string(), format!("again_{table}")] {
            run(&mut s, &format!("INSERT INTO {t} DEFAULT VALUES"));
        }
        let first = q(&mut s, &format!("SELECT * FROM {table}"));
        assert_eq!(q(&mut s, &format!("SELECT * FROM again_{table}")), first);
    }
}
