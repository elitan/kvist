//! Integration tests for standard PostgreSQL date/time functions (#520):
//! - `make_interval` (positional, named `=>` / `:=`, mixed, defaults)
//! - `make_date`, `make_time`, `make_timestamp`, `make_timestamptz` (6-arg & 7-arg)
//! - `to_timestamp(double precision)`, `to_timestamp(text, text)`, `to_date(text, text)`
//! - `age(x)` and `age(x, y)` (date, timestamp, timestamptz)
//! - `justify_days`, `justify_hours`, `justify_interval`
//! - General named-argument call validation and typing / `pg_typeof` / prepared statements.

mod common;

use common::*;
use kvist_sql::{DataType, Session, parse_one};

#[track_caller]
fn assert_param_and_result_types(
    s: &Session,
    sql: &str,
    want_params: &[DataType],
    want_col: DataType,
) {
    let stmt = parse_one(sql).unwrap();
    let inferred = s.parameter_types(&stmt, &[]).unwrap();
    let expected: Vec<Option<DataType>> = want_params.iter().cloned().map(Some).collect();
    assert_eq!(inferred, expected, "param types for {sql}");
    let cols = s.describe(&stmt, &inferred);
    assert_eq!(cols[0].data_type, want_col, "result type for {sql}");
}

#[test]
fn issue_520_minimal_reproductions() {
    let st = store();
    let mut s = sess(&st);

    assert_eq!(rows(&mut s, "SELECT make_interval(days => 7)"), "7 days");
    assert_eq!(rows(&mut s, "SELECT make_interval(0, 0, 0, 7)"), "7 days");
    assert_eq!(rows(&mut s, "SELECT make_date(2026, 5, 1)"), "2026-05-01");
    assert_eq!(
        rows(&mut s, "SELECT make_timestamp(2026, 5, 1, 14, 30, 15.5)"),
        "2026-05-01 14:30:15.5"
    );
    assert_eq!(
        rows(&mut s, "SELECT make_timestamptz(2026, 5, 1, 14, 30, 15.5)"),
        "2026-05-01 14:30:15.5+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_timestamptz(2026, 5, 1, 14, 30, 15.5, 'UTC')"
        ),
        "2026-05-01 14:30:15.5+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp(1700000000)"),
        "2023-11-14 22:13:20+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp(1700000000::double precision)"),
        "2023-11-14 22:13:20+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01'::text, 'YYYY-MM-DD'::text)"
        ),
        "2026-05-01 00:00:00+00"
    );
    assert_eq!(rows(&mut s, "SELECT pg_typeof(age(now()))"), "interval");
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(age('2025-01-01'::date))"),
        "interval"
    );
    assert_eq!(
        rows(&mut s, "SELECT age('2026-05-01'::date, '2025-01-01'::date)"),
        "1 year 4 mons"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2026-05-01 00:00:00+00'::timestamptz, '2025-01-01 00:00:00+00'::timestamptz)"
        ),
        "1 year 4 mons"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2026-05-01 00:00:00'::timestamp, '2025-01-01 00:00:00'::timestamp)"
        ),
        "1 year 4 mons"
    );
}

#[test]
fn make_interval_positional_named_and_errors() {
    let st = store();
    let mut s = sess(&st);

    // Zero args, positional, named (=> and :=), mixed, negative, fractional
    assert_eq!(rows(&mut s, "SELECT make_interval()"), "00:00:00");
    assert_eq!(rows(&mut s, "SELECT make_interval(1)"), "1 year");
    assert_eq!(
        rows(&mut s, "SELECT make_interval(1, 2, 3, 4, 5, 6, 7.5)"),
        "1 year 2 mons 25 days 05:06:07.5"
    );
    assert_eq!(
        rows(&mut s, "SELECT make_interval(hours => 2, mins => 30)"),
        "02:30:00"
    );
    assert_eq!(
        rows(&mut s, "SELECT make_interval(hours := 2, mins := 30)"),
        "02:30:00"
    );
    assert_eq!(
        rows(&mut s, "SELECT make_interval(1, days => 5)"),
        "1 year 5 days"
    );
    assert_eq!(
        rows(&mut s, "SELECT make_interval(weeks => 2, days => -3)"),
        "11 days"
    );
    assert_eq!(
        rows(&mut s, "SELECT make_interval(secs => 1.25)"),
        "00:00:01.25"
    );
    assert_eq!(
        rows(&mut s, "SELECT make_interval(secs => -0.5)"),
        "-00:00:00.5"
    );
    // Case-insensitive unquoted parameter names and untyped string literals
    assert_eq!(rows(&mut s, "SELECT make_interval(DAYS => '7')"), "7 days");
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_interval(years => 1::smallint, secs => 2::bigint)"
        ),
        "1 year 00:00:02"
    );

    // NULL propagation (strict)
    assert_eq!(rows(&mut s, "SELECT make_interval(days => NULL)"), "~");
    assert_eq!(rows(&mut s, "SELECT make_interval(1, NULL, 0, 7)"), "~");

    // Return type and parameter inference
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(make_interval(days => 7))"),
        "interval"
    );
    assert_param_and_result_types(
        &s,
        "SELECT make_interval(days => $1, secs => $2)",
        &[DataType::Int4, DataType::Float8],
        DataType::Interval,
    );

    // View deparse round-trip preserves named arguments
    run(
        &mut s,
        "CREATE VIEW v_iv AS SELECT make_interval(days => 7, hours => 2) AS iv",
    );
    assert_eq!(rows(&mut s, "SELECT iv FROM v_iv"), "7 days 02:00:00");

    // Validation errors
    assert_eq!(code(&mut s, "SELECT make_interval(days => 1, 2)"), "42601");
    assert_eq!(
        code(&mut s, "SELECT make_interval(days => 1, days => 2)"),
        "42601"
    );
    assert_eq!(code(&mut s, "SELECT make_interval(1, years => 2)"), "42883");
    assert_eq!(code(&mut s, "SELECT make_interval(foo => 1)"), "42883");
    assert_eq!(code(&mut s, "SELECT make_interval(\"DAYS\" => 1)"), "42883");
    assert_eq!(
        code(&mut s, "SELECT make_interval(1, 2, 3, 4, 5, 6, 7, 8)"),
        "42883"
    );
    assert_eq!(
        code(&mut s, "SELECT make_interval(days => 'not_an_int'::text)"),
        "42883"
    );
    assert_eq!(
        code(&mut s, "SELECT make_interval(secs => 'NaN'::float8)"),
        "22008"
    );
    assert_eq!(
        code(&mut s, "SELECT make_interval(secs => 'Infinity'::float8)"),
        "22008"
    );
    assert_eq!(
        code(&mut s, "SELECT make_interval(years => 2147483647)"),
        "22008"
    );
}

#[test]
fn make_date_time_timestamp_timestamptz() {
    let st = store();
    let mut s = sess(&st);

    // make_date: normal, leap years, BC negative years, named args, NULLs
    assert_eq!(rows(&mut s, "SELECT make_date(2024, 2, 29)"), "2024-02-29");
    assert_eq!(rows(&mut s, "SELECT make_date(2000, 2, 29)"), "2000-02-29");
    assert_eq!(rows(&mut s, "SELECT make_date(-1, 1, 1)"), "0001-01-01 BC");
    assert_eq!(
        rows(&mut s, "SELECT make_date(-44, 3, 15)"),
        "0044-03-15 BC"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_date(day => 1, year => 2026, month => 5)"
        ),
        "2026-05-01"
    );
    assert_eq!(rows(&mut s, "SELECT make_date(2026, NULL, 1)"), "~");
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(make_date(2026, 5, 1))"),
        "date"
    );
    assert_param_and_result_types(
        &s,
        "SELECT make_date($1, $2, $3)",
        &[DataType::Int4, DataType::Int4, DataType::Int4],
        DataType::Date,
    );

    // make_date invalid inputs
    for bad in [
        "SELECT make_date(0, 1, 1)",
        "SELECT make_date(2026, 0, 1)",
        "SELECT make_date(2026, 13, 1)",
        "SELECT make_date(2026, 2, 29)",
        "SELECT make_date(1900, 2, 29)",
        "SELECT make_date(2026, 2, 30)",
        "SELECT make_date(2026, 4, 31)",
        "SELECT make_date(2026, 1, 0)",
    ] {
        assert_eq!(code(&mut s, bad), "22008", "expected 22008 for {bad}");
    }

    // make_time
    assert_eq!(rows(&mut s, "SELECT make_time(14, 30, 15.5)"), "14:30:15.5");
    assert_eq!(rows(&mut s, "SELECT make_time(24, 0, 0)"), "24:00:00");
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_time(sec => 5.25, min => 10, hour => 8)"
        ),
        "08:10:05.25"
    );
    assert_eq!(rows(&mut s, "SELECT make_time(8, 10, NULL)"), "~");
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(make_time(14, 30, 15.5))"),
        "time without time zone"
    );
    assert_param_and_result_types(
        &s,
        "SELECT make_time($1, $2, $3)",
        &[DataType::Int4, DataType::Int4, DataType::Float8],
        DataType::Time,
    );
    for bad in [
        "SELECT make_time(-1, 0, 0)",
        "SELECT make_time(25, 0, 0)",
        "SELECT make_time(24, 0, 0.1)",
        "SELECT make_time(24, 1, 0)",
        "SELECT make_time(12, 60, 0)",
        "SELECT make_time(12, 0, 60)",
        "SELECT make_time(12, 0, -0.1)",
        "SELECT make_time(12, 0, 'NaN'::float8)",
    ] {
        assert_eq!(code(&mut s, bad), "22008", "expected 22008 for {bad}");
    }

    // make_timestamp
    assert_eq!(
        rows(&mut s, "SELECT make_timestamp(2026, 5, 1, 24, 0, 0)"),
        "2026-05-02 00:00:00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_timestamp(2026, 5, 1, hour => 14, min => 30, sec => 15.5)"
        ),
        "2026-05-01 14:30:15.5"
    );
    assert_eq!(
        rows(&mut s, "SELECT make_timestamp(2026, 5, 1, 14, NULL, 0)"),
        "~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_typeof(make_timestamp(2026, 5, 1, 14, 30, 15.5))"
        ),
        "timestamp without time zone"
    );
    assert_eq!(
        code(&mut s, "SELECT make_timestamp(2026, 2, 30, 0, 0, 0)"),
        "22008"
    );

    // make_timestamptz: explicit timezone (including DST summer vs winter) + session timezone
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_timestamptz(2024, 7, 1, 12, 0, 0, 'America/New_York')"
        ),
        "2024-07-01 16:00:00+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_timestamptz(2024, 1, 1, 12, 0, 0, 'America/New_York')"
        ),
        "2024-01-01 17:00:00+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_timestamptz(2026, 5, 1, 14, 30, 15.5, timezone => 'Europe/Stockholm')"
        ),
        "2026-05-01 12:30:15.5+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_typeof(make_timestamptz(2026, 5, 1, 14, 30, 15.5))"
        ),
        "timestamp with time zone"
    );
    assert_param_and_result_types(
        &s,
        "SELECT make_timestamptz(2026, 5, 1, 14, 30, $1, timezone => $2)",
        &[DataType::Float8, DataType::Text],
        DataType::Timestamptz,
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT make_timestamptz(2026, 5, 1, 14, 30, 15.5, 'Mars/Base')"
        ),
        "22023"
    );

    // 6-arg make_timestamptz respects session TimeZone
    run(&mut s, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_timestamptz(2024, 7, 1, 12, 0, 0) AT TIME ZONE 'UTC'"
        ),
        "2024-07-01 16:00:00"
    );
    run(&mut s, "SET TIME ZONE 'UTC'");
}

#[test]
fn to_timestamp_and_to_date() {
    let st = store();
    let mut s = sess(&st);

    // 1-arg to_timestamp(double precision)
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp(0)"),
        "1970-01-01 00:00:00+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp(-1)"),
        "1969-12-31 23:59:59+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp(1700000000.5)"),
        "2023-11-14 22:13:20.5+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp(1700000000.123456::float8)"),
        "2023-11-14 22:13:20.123456+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp('Infinity'::float8)"),
        "infinity"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp('-Infinity'::float8)"),
        "-infinity"
    );
    assert_eq!(rows(&mut s, "SELECT to_timestamp(NULL::float8)"), "~");
    assert_eq!(code(&mut s, "SELECT to_timestamp('NaN'::float8)"), "22008");
    assert_eq!(code(&mut s, "SELECT to_timestamp(1e20)"), "22008");
    assert_eq!(
        rows(&mut s, "SELECT pg_typeof(to_timestamp(1700000000))"),
        "timestamp with time zone"
    );
    assert_param_and_result_types(
        &s,
        "SELECT to_timestamp($1)",
        &[DataType::Float8],
        DataType::Timestamptz,
    );

    // 2-arg to_timestamp(text, text)
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01 14:30:15.5', 'YYYY-MM-DD HH24:MI:SS.MS')"
        ),
        "2026-05-01 14:30:15.5+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01 14:30:15.05', 'YYYY-MM-DD HH24:MI:SS.MS')"
        ),
        "2026-05-01 14:30:15.05+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01 14:30:15.123456', 'YYYY-MM-DD HH24:MI:SS.US')"
        ),
        "2026-05-01 14:30:15.123456+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp('20260501', 'YYYYMMDD')"),
        "2026-05-01 00:00:00+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('15 May 2026 02:30:00 PM', 'DD Mon YYYY HH12:MI:SS PM')"
        ),
        "2026-05-15 14:30:00+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('15 February 2026 12:15:00 AM', 'DD Month YYYY HH12:MI:SS AM')"
        ),
        "2026-02-15 00:15:00+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01 14:30:00+02:00', 'YYYY-MM-DD HH24:MI:SSOF')"
        ),
        "2026-05-01 12:30:00+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01 14:30:00-05:30', 'YYYY-MM-DD HH24:MI:SSTZH:TZM')"
        ),
        "2026-05-01 20:00:00+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01 14:30:00 PST', 'YYYY-MM-DD HH24:MI:SS TZ')"
        ),
        "2026-05-01 22:30:00+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp('26-05-01', 'YY-MM-DD')"),
        "2026-05-01 00:00:00+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp('99-12-31', 'YY-MM-DD')"),
        "1999-12-31 00:00:00+00"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_timestamp('2026-121', 'YYYY-DDD')"),
        "2026-05-01 00:00:00+00"
    );
    assert_eq!(rows(&mut s, "SELECT to_timestamp(NULL, 'YYYY-MM-DD')"), "~");
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_typeof(to_timestamp('2026-05-01', 'YYYY-MM-DD'))"
        ),
        "timestamp with time zone"
    );
    assert_param_and_result_types(
        &s,
        "SELECT to_timestamp($1, $2)",
        &[DataType::Text, DataType::Text],
        DataType::Timestamptz,
    );

    // Session timezone applies to 2-arg to_timestamp without explicit timezone in pattern
    run(&mut s, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2024-07-01 12:00:00', 'YYYY-MM-DD HH24:MI:SS') AT TIME ZONE 'UTC'"
        ),
        "2024-07-01 16:00:00"
    );
    run(&mut s, "SET TIME ZONE 'UTC'");

    // to_date(text, text)
    assert_eq!(rows(&mut s, "SELECT to_date('2026', 'YYYY')"), "2026-01-01");
    assert_eq!(
        rows(&mut s, "SELECT to_date('01 May 2026', 'DD Mon YYYY')"),
        "2026-05-01"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_date('2026-V-01', 'YYYY-RM-DD')"),
        "2026-05-01"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_typeof(to_date('2026-05-01', 'YYYY-MM-DD'))"
        ),
        "date"
    );
    assert_param_and_result_types(
        &s,
        "SELECT to_date($1, $2)",
        &[DataType::Text, DataType::Text],
        DataType::Date,
    );

    // Validation errors for to_timestamp / to_date
    assert_eq!(
        code(&mut s, "SELECT to_timestamp('2026-02-30', 'YYYY-MM-DD')"),
        "22008"
    );
    assert_eq!(
        code(&mut s, "SELECT to_timestamp('2026-13-01', 'YYYY-MM-DD')"),
        "22008"
    );
    assert_eq!(
        code(&mut s, "SELECT to_timestamp('not-a-date', 'YYYY-MM-DD')"),
        "22007"
    );
    assert_eq!(
        code(&mut s, "SELECT to_timestamp('2026-5-1', 'FXYYYY-MM-DD')"),
        "22007"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT to_timestamp('2026-05-01 14:00 PM', 'YYYY-MM-DD HH24:MI PM')"
        ),
        "22007"
    );
}

#[test]
fn age_symbolic_calendar_arithmetic_and_edge_cases() {
    let st = store();
    let mut s = sess(&st);

    // Classic PostgreSQL manual example
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2001-04-10'::timestamp, '1957-06-13'::timestamp)"
        ),
        "43 years 9 mons 27 days"
    );

    // Positive & negative symmetry
    assert_eq!(
        rows(&mut s, "SELECT age('2026-05-01'::date, '2025-01-01'::date)"),
        "1 year 4 mons"
    );
    assert_eq!(
        rows(&mut s, "SELECT age('2025-01-01'::date, '2026-05-01'::date)"),
        "-1 years -4 mons"
    );
    assert_eq!(
        rows(&mut s, "SELECT age('2026-05-01'::date, '2026-05-01'::date)"),
        "00:00:00"
    );

    // Month-end and leap-year day borrowing (exact PostgreSQL timestamp_age semantics)
    assert_eq!(
        rows(&mut s, "SELECT age('2023-03-01'::date, '2023-01-31'::date)"),
        "1 mon 1 day"
    );
    assert_eq!(
        rows(&mut s, "SELECT age('2024-03-01'::date, '2024-02-15'::date)"),
        "15 days"
    );
    assert_eq!(
        rows(&mut s, "SELECT age('2023-03-01'::date, '2023-02-15'::date)"),
        "14 days"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2024-03-01 00:00:00'::timestamp, '2024-02-28 12:00:00'::timestamp)"
        ),
        "1 day 12:00:00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2023-03-01 00:00:00'::timestamp, '2023-02-28 12:00:00'::timestamp)"
        ),
        "12:00:00"
    );
    assert_eq!(
        rows(&mut s, "SELECT age('2025-01-01'::date, '2024-12-31'::date)"),
        "1 day"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2026-05-01 10:00:00'::timestamp, '2026-05-01 14:30:15.5'::timestamp)"
        ),
        "-04:30:15.5"
    );

    // Mixed types & untyped string literals
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2026-05-01 00:00:00'::timestamp, '2025-01-01'::date)"
        ),
        "1 year 4 mons"
    );
    assert_eq!(
        rows(&mut s, "SELECT age('2026-05-01', '2025-01-01')"),
        "1 year 4 mons"
    );

    // 1-arg age() subtracts from current_date at midnight
    assert_eq!(rows(&mut s, "SELECT age(current_date)"), "00:00:00");
    assert_eq!(rows(&mut s, "SELECT age(current_date - 1)"), "1 day");
    assert_eq!(rows(&mut s, "SELECT age(current_date + 1)"), "-1 days");
    assert_eq!(rows(&mut s, "SELECT age(now()) <= interval '0'"), "t");

    // Infinite timestamps and NULL propagation
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('infinity'::timestamp, '2026-01-01'::timestamp)"
        ),
        "infinity"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2026-01-01'::timestamp, 'infinity'::timestamp)"
        ),
        "-infinity"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT age('infinity'::timestamp, 'infinity'::timestamp)"
        ),
        "22008"
    );
    assert_eq!(rows(&mut s, "SELECT age(NULL::timestamp)"), "~");
    assert_eq!(
        rows(&mut s, "SELECT age('2026-01-01'::date, NULL::date)"),
        "~"
    );

    // Session timezone sensitivity for timestamptz
    // 2026-01-01 01:00:00+00 is 2025-12-31 20:00:00 in America/New_York
    run(&mut s, "SET TIME ZONE 'UTC'");
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2026-01-01 01:00:00+00'::timestamptz, '2026-01-01 00:00:00+00'::timestamptz)"
        ),
        "01:00:00"
    );
    run(&mut s, "SET TIME ZONE 'America/New_York'");
    assert_eq!(
        rows(
            &mut s,
            "SELECT age('2026-03-01 04:00:00+00'::timestamptz, '2026-02-01 04:00:00+00'::timestamptz)"
        ),
        "28 days"
    );
    run(&mut s, "SET TIME ZONE 'UTC'");

    // Types
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_typeof(age('2026-05-01'::date, '2025-01-01'::date))"
        ),
        "interval"
    );
    assert_param_and_result_types(
        &s,
        "SELECT age($1::timestamp, $2)",
        &[DataType::Timestamp, DataType::Timestamp],
        DataType::Interval,
    );
}

#[test]
fn justify_interval_functions() {
    let st = store();
    let mut s = sess(&st);

    assert_eq!(
        rows(&mut s, "SELECT justify_days(interval '35 days')"),
        "1 mon 5 days"
    );
    assert_eq!(
        rows(&mut s, "SELECT justify_days(interval '1 mon -5 days')"),
        "25 days"
    );
    assert_eq!(
        rows(&mut s, "SELECT justify_days(interval '-1 mon 5 days')"),
        "-25 days"
    );
    assert_eq!(
        rows(&mut s, "SELECT justify_hours(interval '27 hours')"),
        "1 day 03:00:00"
    );
    assert_eq!(
        rows(&mut s, "SELECT justify_hours(interval '1 day -2 hours')"),
        "22:00:00"
    );
    assert_eq!(
        rows(&mut s, "SELECT justify_hours(interval '-1 day 2 hours')"),
        "-22:00:00"
    );
    assert_eq!(
        rows(&mut s, "SELECT justify_interval(interval '1 mon -1 hour')"),
        "29 days 23:00:00"
    );
    assert_eq!(
        rows(&mut s, "SELECT justify_interval(interval '-1 mon 1 hour')"),
        "-29 days -23:00:00"
    );
    assert_eq!(
        rows(&mut s, "SELECT justify_interval(interval 'infinity')"),
        "infinity"
    );
    assert_eq!(rows(&mut s, "SELECT justify_days(NULL::interval)"), "~");
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_typeof(justify_interval(interval '1 day'))"
        ),
        "interval"
    );
}

#[test]
fn named_arg_syntax_validation_for_udfs_and_builtins() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE FUNCTION f_named(a int, b int DEFAULT 10) RETURNS int LANGUAGE sql
         AS $$ SELECT a * 100 + b $$",
    );
    assert_eq!(rows(&mut s, "SELECT f_named(b => 3, a => 2)"), "203");
    assert_eq!(rows(&mut s, "SELECT f_named(2, b => 3)"), "203");
    // Positional after named and duplicate names must fail with 42601 for all functions
    assert_eq!(code(&mut s, "SELECT f_named(a => 2, 3)"), "42601");
    assert_eq!(code(&mut s, "SELECT f_named(a => 2, a => 3)"), "42601");
    // Named arguments on built-ins without named parameter support fail cleanly
    assert_eq!(code(&mut s, "SELECT abs(x => 1)"), "0A000");
}

#[test]
fn review_regressions_named_args_and_format_parsing() {
    let st = store();
    let mut s = sess(&st);

    // Critical #1: Named arguments with subqueries, session functions, and UDFs preserve names
    assert_eq!(
        rows(&mut s, "SELECT make_interval(days => (SELECT 7))"),
        "7 days"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_date(day => (SELECT 1), month => 5, year => 2026)"
        ),
        "2026-05-01"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_timestamptz(2026, 5, 1, 14, 30, 15.5, timezone => (SELECT 'UTC'))"
        ),
        "2026-05-01 14:30:15.5+00"
    );
    run(&mut s, "SET app.days = '9'");
    assert_eq!(
        rows(
            &mut s,
            "SELECT make_interval(days => current_setting('app.days')::int)"
        ),
        "9 days"
    );
    run(
        &mut s,
        "CREATE FUNCTION my_days_udf() RETURNS int LANGUAGE sql AS $$ SELECT 11 $$",
    );
    assert_eq!(
        rows(&mut s, "SELECT make_interval(days => my_days_udf())"),
        "11 days"
    );
    assert_eq!(code(&mut s, "SELECT abs(x => (SELECT 1))"), "0A000");

    // Major #2: HH12 without AM/PM defaults to AM (12 -> 00), and HH24 rejects 24
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01 12:30:00', 'YYYY-MM-DD HH12:MI:SS')"
        ),
        "2026-05-01 00:30:00+00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01 12:30:00', 'YYYY-MM-DD HH:MI:SS')"
        ),
        "2026-05-01 00:30:00+00"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT to_timestamp('2026-05-01 24:00:00', 'YYYY-MM-DD HH24:MI:SS')"
        ),
        "22008"
    );

    // Minor #3: Named args on unsupported built-ins fail at resolve time (0A000),
    // including scalar built-ins that insert implicit casts and 0-row table scans
    run(&mut s, "CREATE TABLE empty_named_t (id INT PRIMARY KEY)");
    assert_eq!(code(&mut s, "SELECT to_timestamp(x => 1)"), "0A000");
    assert_eq!(code(&mut s, "SELECT age(x => '2026-01-01'::date)"), "0A000");
    assert_eq!(
        code(&mut s, "SELECT abs(x => 1) FROM empty_named_t"),
        "0A000"
    );
    assert_eq!(
        code(&mut s, "SELECT lower(x => 'abc') FROM empty_named_t"),
        "0A000"
    );

    // Minor #4: TZ resolves session abbreviation at the parsed date (not epoch 0 / 1970)
    // In 1970, UK stayed on BST year-round (no GMT) and Sweden had no DST (no CEST);
    // in 2026, both resolve properly at the parsed date.
    run(&mut s, "SET TIME ZONE 'Europe/London'");
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-01-15 12:00:00 GMT', 'YYYY-MM-DD HH24:MI:SS TZ') AT TIME ZONE 'UTC'"
        ),
        "2026-01-15 12:00:00"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-07-01 12:00:00 BST', 'YYYY-MM-DD HH24:MI:SS TZ') AT TIME ZONE 'UTC'"
        ),
        "2026-07-01 11:00:00"
    );
    run(&mut s, "SET TIME ZONE 'Europe/Stockholm'");
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-07-01 12:00:00 CEST', 'YYYY-MM-DD HH24:MI:SS TZ') AT TIME ZONE 'UTC'"
        ),
        "2026-07-01 10:00:00"
    );
    run(&mut s, "SET TIME ZONE 'Asia/Shanghai'");
    assert_eq!(
        rows(
            &mut s,
            "SELECT to_timestamp('2026-05-01 12:00:00 CST', 'YYYY-MM-DD HH24:MI:SS TZ') AT TIME ZONE 'UTC'"
        ),
        "2026-05-01 04:00:00"
    );
    run(&mut s, "SET TIME ZONE 'UTC'");

    // Minor #5: YYY / IYY partial-year adjustment matches PostgreSQL adjust_partial_year_to_2020
    assert_eq!(
        rows(&mut s, "SELECT to_date('099-05-01', 'YYY-MM-DD')"),
        "1999-05-01"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_date('99-05-01', 'YYY-MM-DD')"),
        "1999-05-01"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_date('069-05-01', 'YYY-MM-DD')"),
        "2069-05-01"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_date('026-05-01', 'YYY-MM-DD')"),
        "2026-05-01"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_date('520-05-01', 'YYY-MM-DD')"),
        "1520-05-01"
    );
    assert_eq!(
        rows(&mut s, "SELECT to_date('099-01-1', 'IYY-IW-ID')"),
        "1999-01-04"
    );

    // Minor #6: Mixed Gregorian/ISO fields (22007) and timezone patterns in to_date (0A000)
    assert_eq!(
        code(&mut s, "SELECT to_timestamp('2026-01-1', 'YYYY-IW-ID')"),
        "22007"
    );
    assert_eq!(
        code(&mut s, "SELECT to_date('2026-01-1', 'YYYY-IW-ID')"),
        "22007"
    );
    assert_eq!(
        code(&mut s, "SELECT to_date('2026-05-01', 'IYYY-MM-DD')"),
        "22007"
    );
    assert_eq!(
        code(&mut s, "SELECT to_date('2026-05-01 UTC', 'YYYY-MM-DD TZ')"),
        "0A000"
    );
    assert_eq!(
        code(
            &mut s,
            "SELECT to_date('2026-05-01 +02:00', 'YYYY-MM-DD OF')"
        ),
        "0A000"
    );
    assert_eq!(
        code(&mut s, "SELECT to_date('2026-05-01 +02', 'YYYY-MM-DD TZH')"),
        "0A000"
    );
    assert_eq!(
        code(&mut s, "SELECT to_date('2026-05-01 00', 'YYYY-MM-DD TZM')"),
        "0A000"
    );
}
