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
