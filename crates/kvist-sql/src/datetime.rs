//! Date/time built-in functions: `date_trunc`, `extract`, `date_part`, `make_*`,
//! `to_timestamp(double precision)`, and `age`.

use chrono::{Datelike, NaiveDate};

use crate::ast::Expr;
use crate::clock::PgTimeTz;
use crate::error::{SqlError, SqlResult};
use crate::format::{DATE_RANGE, MIN_TIMESTAMP, civil_from_days, infinity_of_micros};
use crate::interval::{
    MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MIN, MICROS_PER_SEC, PgInterval,
};
use crate::numeric::PgNumeric;
use crate::parser::{VARIADIC_ARG, named_arg_parts};
use crate::types::{DataType, Value};

pub(crate) fn is_leap_year(astro_year: i64) -> bool {
    (astro_year % 4 == 0 && astro_year % 100 != 0) || astro_year % 400 == 0
}

pub(crate) fn days_in_month(astro_year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(astro_year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Days since 1970-01-01 from proleptic Gregorian `(astro_year, month, day)`.
/// Exact inverse of [`crate::format::civil_from_days`] across PostgreSQL's full date range.
pub(crate) fn days_from_civil_unchecked(y: i64, m: u32, d: u32) -> i64 {
    let y = y - i64::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(m);
    let d = i64::from(d);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Validate a calendar date where `year < 0` is BC (`-1` = 1 BC = astro year 0) and `year == 0`
/// is rejected. Returns days since 1970-01-01.
pub(crate) fn civil_days_checked(year: i32, month: i32, day: i32) -> SqlResult<i64> {
    if year == 0 || !(1..=12).contains(&month) {
        return Err(SqlError::datetime_range(format!(
            "date field value out of range: {year}-{month:02}-{day:02}"
        )));
    }
    let astro_year = if year < 0 {
        i64::from(year) + 1
    } else {
        i64::from(year)
    };
    let max_day = days_in_month(astro_year, month as u32) as i32;
    if !(1..=max_day).contains(&day) {
        return Err(SqlError::datetime_range(format!(
            "date field value out of range: {year}-{month:02}-{day:02}"
        )));
    }
    let days = days_from_civil_unchecked(astro_year, month as u32, day as u32);
    if !DATE_RANGE.contains(&days) {
        return Err(SqlError::datetime_range(format!(
            "date out of range: {year}-{month:02}-{day:02}"
        )));
    }
    Ok(days)
}

fn days_from_civil(year: i64, month: u32, day: u32) -> SqlResult<i64> {
    if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) {
        return Err(SqlError::datetime_range("timestamp out of range"));
    }
    let days = days_from_civil_unchecked(year, month, day);
    if !DATE_RANGE.contains(&days) {
        return Err(SqlError::datetime_range("timestamp out of range"));
    }
    Ok(days)
}

fn bad_unit(field: &str, supported: bool, ty: &str) -> SqlError {
    let (code, what) = if supported {
        ("0A000", "not supported")
    } else {
        ("22023", "not recognized")
    };
    SqlError::Pg {
        code,
        message: format!("unit \"{field}\" {what} for type {ty}"),
    }
}

/// Long name of a unit, or `None` if there is no such unit.
fn unit_name(field: &str) -> Option<&'static str> {
    Some(match field.to_ascii_lowercase().as_str() {
        "microseconds" | "microsecond" | "usec" | "us" => "microseconds",
        "milliseconds" | "millisecond" | "msec" | "ms" => "milliseconds",
        "second" | "seconds" | "sec" | "secs" | "s" => "second",
        "minute" | "minutes" | "min" | "mins" | "m" => "minute",
        "hour" | "hours" | "hr" | "hrs" | "h" => "hour",
        "day" | "days" | "d" => "day",
        "week" | "weeks" | "w" => "week",
        "month" | "months" | "mon" | "mons" => "month",
        "quarter" | "quarters" | "qtr" => "quarter",
        "year" | "years" | "yr" | "yrs" | "y" => "year",
        "decade" | "decades" => "decade",
        "century" | "centuries" | "cent" | "c" => "century",
        "millennium" | "millennia" | "mil" | "mils" => "millennium",
        "dow" => "dow",
        "isodow" => "isodow",
        "doy" => "doy",
        "isoyear" => "isoyear",
        "epoch" => "epoch",
        "julian" => "julian",
        "timezone" => "timezone",
        "timezone_hour" => "timezone_hour",
        "timezone_minute" => "timezone_minute",
        _ => return None,
    })
}

/// PostgreSQL knows these for `date_trunc`, but the other units only for `extract`.
fn is_time_zone(unit: &str) -> bool {
    unit.starts_with("timezone")
}

/// First year of the period of `len` years that contains `year`. Periods start at year 1.
fn period_start(year: i64, len: i64) -> i64 {
    (year - 1).div_euclid(len) * len + 1
}

/// `date_trunc(field, v [, zone])`. Without a zone, it is the one of the session.
pub fn date_trunc(field: &str, v: &Value, zone: Option<&Value>) -> SqlResult<Value> {
    if zone.is_some() {
        return date_trunc_of(field, &v.cast_to(&DataType::Timestamptz)?, zone);
    }
    if let Value::Interval(iv) = v {
        return trunc_interval(field, *iv).map(Value::Interval);
    }
    if let Value::Time(us) = v {
        return trunc_interval(field, PgInterval::new(0, 0, *us)).map(Value::Interval);
    }
    if let Value::Timetz(_) = v {
        return Err(SqlError::Pg {
            code: "42883",
            message: "function date_trunc(unknown, time with time zone) does not exist".into(),
        });
    }
    date_trunc_of(field, v, None)
}

fn date_trunc_of(field: &str, v: &Value, zone: Option<&Value>) -> SqlResult<Value> {
    let local = matches!(v, Value::LocalTimestamp(_));
    let ty = if local {
        DataType::Timestamp
    } else {
        DataType::Timestamptz
    };
    let Some(us) = v.cast_to(&ty)?.as_timestamp_us() else {
        return Ok(Value::Null);
    };
    let infinite = infinity_of_micros(us).map(|_| us);
    // Any time will do for finding out if the unit is right.
    let us = if infinite.is_some() { 0 } else { us };
    let ty = ty.pg_display_name();
    let unit = unit_name(field).ok_or_else(|| bad_unit(field, false, &ty))?;
    let out = if local {
        trunc_clock(field, unit, us, &ty)?
    } else {
        let is_short = matches!(
            unit,
            "microseconds" | "milliseconds" | "second" | "minute" | "hour"
        );
        crate::time_zone::on_clock(us, zone, is_short, |us| trunc_clock(field, unit, us, &ty))?
    };
    if out < MIN_TIMESTAMP {
        return Err(SqlError::datetime_range("timestamp out of range"));
    }
    let out = infinite.unwrap_or(out);
    Ok(if local {
        Value::LocalTimestamp(out)
    } else {
        Value::Timestamp(out)
    })
}

/// `date_trunc` for what a clock shows.
fn trunc_clock(field: &str, unit: &str, us: i64, ty: &str) -> SqlResult<i64> {
    let days = us.div_euclid(MICROS_PER_DAY);
    let (y, m, _) = civil_from_days(days);
    let floor = |len: i64| Ok(us.div_euclid(len) * len);
    let start = |y, m| Ok(days_from_civil(y, m, 1)? * MICROS_PER_DAY);
    match unit {
        "microseconds" => Ok(us),
        "milliseconds" => floor(1_000),
        "second" => floor(MICROS_PER_SEC),
        "minute" => floor(MICROS_PER_MIN),
        "hour" => floor(MICROS_PER_HOUR),
        "day" => floor(MICROS_PER_DAY),
        // 1970-01-01 was a Thursday; weeks start on Monday.
        "week" => Ok((days - (days + 3).rem_euclid(7)) * MICROS_PER_DAY),
        "month" => start(y, m),
        "quarter" => start(y, (m - 1) / 3 * 3 + 1),
        "year" => start(y, 1),
        "decade" => start(y.div_euclid(10) * 10, 1),
        "century" => start(period_start(y, 100), 1),
        "millennium" => start(period_start(y, 1000), 1),
        _ => Err(bad_unit(field, is_time_zone(unit), ty)),
    }
}

fn trunc_interval(field: &str, iv: PgInterval) -> SqlResult<PgInterval> {
    let unit = unit_name(field).ok_or_else(|| bad_unit(field, false, "interval"))?;
    let truncated = truncated_interval(field, unit, iv)?;
    Ok(if iv.infinity().is_some() {
        iv
    } else {
        truncated
    })
}

fn truncated_interval(field: &str, unit: &str, iv: PgInterval) -> SqlResult<PgInterval> {
    let months = |n: i32| PgInterval::new(iv.months / n * n, 0, 0);
    let time = |n: i64| PgInterval::new(iv.months, iv.days, iv.micros / n * n);
    Ok(match unit {
        "millennium" => months(12_000),
        "century" => months(1_200),
        "decade" => months(120),
        "year" => months(12),
        "quarter" => months(3),
        "month" => months(1),
        "day" => PgInterval::new(iv.months, iv.days, 0),
        "hour" => time(MICROS_PER_HOUR),
        "minute" => time(MICROS_PER_MIN),
        "second" => time(MICROS_PER_SEC),
        "milliseconds" => time(1_000),
        "microseconds" => iv,
        "week" => {
            let detail = "Months usually have fractional weeks.";
            return Err(bad_unit(field, true, "interval").with_detail(detail));
        }
        _ => return Err(bad_unit(field, is_time_zone(unit), "interval")),
    })
}

/// `n / 10^scale` with exactly `scale` decimals.
fn decimal(n: i128, scale: u16) -> PgNumeric {
    let sign = if n < 0 { "-" } else { "" };
    let (n, unit) = (n.unsigned_abs(), 10u128.pow(u32::from(scale)));
    let width = usize::from(scale);
    let text = match scale {
        0 => format!("{sign}{n}"),
        _ => format!("{sign}{}.{:0width$}", n / unit, n % unit),
    };
    PgNumeric::parse(&text).unwrap_or_else(|_| PgNumeric::zero())
}

/// `EXTRACT(field FROM v)`.
pub fn extract(field: &str, v: &Value) -> SqlResult<Option<PgNumeric>> {
    let int = |n: i64| Ok(Some(PgNumeric::from_i64(n)));
    let (us, ty) = match v {
        Value::Null => return Ok(None),
        Value::Interval(iv) => return extract_interval(field, *iv),
        Value::Time(us) => return extract_time(field, PgTimeTz::utc(*us), false).map(Some),
        Value::Timetz(t) => return extract_time(field, *t, true).map(Some),
        Value::Date(d) => (i64::from(*d).saturating_mul(MICROS_PER_DAY), "date"),
        Value::LocalTimestamp(us) => (*us, "timestamp without time zone"),
        v => match v.cast_to(&DataType::Timestamptz)?.as_timestamp_us() {
            Some(us) => (us, "timestamp with time zone"),
            None => return Ok(None),
        },
    };
    let unit = unit_name(field).ok_or_else(|| bad_unit(field, false, ty))?;
    let infinity = v.infinity().or(infinity_of_micros(us));
    // What clocks show, unless this is a point in time.
    let (instant, offset) = (us, crate::time_zone::session_offset(us));
    let is_zoned = ty == "timestamp with time zone";
    let offset = if is_zoned { offset } else { 0 };
    let (days, time) = crate::time_zone::clock_parts(us, offset);
    let days = match v {
        _ if infinity.is_some() => 0,
        Value::Date(d) => i64::from(*d),
        _ => days,
    };
    let (y, m, d) = civil_from_days(days);
    let is_date = ty == "date";
    if is_date
        && matches!(
            unit,
            "microseconds" | "milliseconds" | "second" | "minute" | "hour"
        )
    {
        return Err(bad_unit(field, true, ty));
    }
    if let Some(positive) = infinity {
        // Only what always grows has a value.
        return Ok(match unit {
            "year" | "isoyear" | "decade" | "century" | "millennium" | "julian" | "epoch" => {
                Some(infinite(positive))
            }
            _ => None,
        });
    }
    let iso_week = || {
        (i32::try_from(y).ok())
            .and_then(|y| NaiveDate::from_ymd_opt(y, m, d))
            .map(|d| d.iso_week())
            .ok_or_else(|| SqlError::datetime_range("timestamp out of range"))
    };
    // There is no year 0.
    let shown = |y: i64| if y > 0 { y } else { y - 1 };
    // Centuries count from 1, and from -1 before our era.
    let period = |len: i64| {
        if y > 0 {
            (y + len - 1) / len
        } else {
            -((len - 1 - y + 1) / len)
        }
    };
    match unit {
        "microseconds" => int(time % MICROS_PER_MIN),
        "milliseconds" => Ok(Some(decimal((time % MICROS_PER_MIN).into(), 3))),
        "second" => Ok(Some(decimal((time % MICROS_PER_MIN).into(), 6))),
        "minute" => int(time / MICROS_PER_MIN % 60),
        "hour" => int(time / MICROS_PER_HOUR),
        "day" => int(d.into()),
        "month" => int(m.into()),
        "quarter" => int(i64::from((m - 1) / 3 + 1)),
        "week" => int(iso_week()?.week().into()),
        "year" => int(shown(y)),
        "isoyear" => int(shown(iso_week()?.year().into())),
        "decade" => int(y.div_euclid(10)),
        "century" => int(period(100)),
        "millennium" => int(period(1000)),
        "dow" => int((days + 4).rem_euclid(7)),
        "isodow" => int((days + 3).rem_euclid(7) + 1),
        "doy" => int(days - days_from_civil(y, 1, 1)? + 1),
        "epoch" if is_date => int(days * 86_400),
        "epoch" => Ok(Some(decimal(instant.into(), 6))),
        "julian" if is_date => int(days + 2_440_588),
        "timezone" if is_zoned => int(offset),
        "timezone_hour" if is_zoned => int(offset / 3600),
        "timezone_minute" if is_zoned => int(offset / 60 % 60),
        _ => Err(bad_unit(field, true, ty)),
    }
}

fn extract_time(field: &str, t: PgTimeTz, zoned: bool) -> SqlResult<PgNumeric> {
    let ty = match zoned {
        true => "time with time zone",
        false => "time without time zone",
    };
    let unit = unit_name(field).ok_or_else(|| bad_unit(field, false, ty))?;
    let int = PgNumeric::from_i64;
    let offset = i64::from(t.offset);
    Ok(match unit {
        "microseconds" => int(t.micros % MICROS_PER_MIN),
        "milliseconds" => decimal((t.micros % MICROS_PER_MIN).into(), 3),
        "second" => decimal((t.micros % MICROS_PER_MIN).into(), 6),
        "minute" => int(t.micros / MICROS_PER_MIN % 60),
        "hour" => int(t.micros / MICROS_PER_HOUR),
        "epoch" => decimal(t.utc_micros().into(), 6),
        "timezone" if zoned => int(offset),
        "timezone_hour" if zoned => int(offset / 3600),
        "timezone_minute" if zoned => int(offset / 60 % 60),
        _ => return Err(bad_unit(field, true, ty)),
    })
}

fn infinite(positive: bool) -> PgNumeric {
    match positive {
        true => PgNumeric::pos_inf(),
        false => PgNumeric::neg_inf(),
    }
}

fn extract_interval(field: &str, iv: PgInterval) -> SqlResult<Option<PgNumeric>> {
    let unit = unit_name(field).ok_or_else(|| bad_unit(field, false, "interval"))?;
    let part = interval_part(field, unit, iv)?;
    Ok(match (iv.infinity(), unit) {
        (None, _) => Some(part),
        // Only what always grows has a value.
        (
            Some(positive),
            "year" | "decade" | "century" | "millennium" | "hour" | "day" | "epoch",
        ) => Some(infinite(positive)),
        _ => None,
    })
}

fn interval_part(field: &str, unit: &str, iv: PgInterval) -> SqlResult<PgNumeric> {
    let (years, months) = (i64::from(iv.months / 12), i64::from(iv.months % 12));
    let int = PgNumeric::from_i64;
    Ok(match unit {
        "microseconds" => int(iv.micros % MICROS_PER_MIN),
        "milliseconds" => decimal((iv.micros % MICROS_PER_MIN).into(), 3),
        "second" => decimal((iv.micros % MICROS_PER_MIN).into(), 6),
        "minute" => int(iv.micros / MICROS_PER_MIN % 60),
        "hour" => int(iv.micros / MICROS_PER_HOUR),
        "day" => int(iv.days.into()),
        "week" => int(i64::from(iv.days / 7)),
        "month" => int(months),
        "quarter" => int(if months >= 0 {
            months / 3 + 1
        } else {
            months / 3 - 1
        }),
        "year" => int(years),
        "decade" => int(years / 10),
        "century" => int(years / 100),
        "millennium" => int(years / 1000),
        // A year has 365.25 days here, and a month 30.
        "epoch" => {
            let days =
                i128::from(years) * 1461 + i128::from(months) * 120 + i128::from(iv.days) * 4;
            decimal(
                days * i128::from(MICROS_PER_DAY / 4) + i128::from(iv.micros),
                6,
            )
        }
        _ => return Err(bad_unit(field, true, "interval")),
    })
}

// ---- Named-argument built-in date/time constructors ----

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParamType {
    Int4,
    Float8,
    Text,
}

impl ParamType {
    pub(crate) fn data_type(self) -> DataType {
        match self {
            Self::Int4 => DataType::Int4,
            Self::Float8 => DataType::Float8,
            Self::Text => DataType::Text,
        }
    }

    pub(crate) fn accepts(self, from: &DataType) -> bool {
        match self {
            Self::Int4 => matches!(from, DataType::Int2 | DataType::Int4),
            Self::Float8 => matches!(
                from,
                DataType::Int2
                    | DataType::Int4
                    | DataType::Int8
                    | DataType::Numeric
                    | DataType::Float4
                    | DataType::Float8
            ),
            Self::Text => *from == DataType::Text,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct NamedParam {
    pub name: &'static str,
    pub ty: ParamType,
    pub has_default: bool,
}

const MAKE_INTERVAL_PARAMS: &[NamedParam] = &[
    NamedParam {
        name: "years",
        ty: ParamType::Int4,
        has_default: true,
    },
    NamedParam {
        name: "months",
        ty: ParamType::Int4,
        has_default: true,
    },
    NamedParam {
        name: "weeks",
        ty: ParamType::Int4,
        has_default: true,
    },
    NamedParam {
        name: "days",
        ty: ParamType::Int4,
        has_default: true,
    },
    NamedParam {
        name: "hours",
        ty: ParamType::Int4,
        has_default: true,
    },
    NamedParam {
        name: "mins",
        ty: ParamType::Int4,
        has_default: true,
    },
    NamedParam {
        name: "secs",
        ty: ParamType::Float8,
        has_default: true,
    },
];

const MAKE_DATE_PARAMS: &[NamedParam] = &[
    NamedParam {
        name: "year",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "month",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "day",
        ty: ParamType::Int4,
        has_default: false,
    },
];

const MAKE_TIME_PARAMS: &[NamedParam] = &[
    NamedParam {
        name: "hour",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "min",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "sec",
        ty: ParamType::Float8,
        has_default: false,
    },
];

const MAKE_TIMESTAMP_PARAMS: &[NamedParam] = &[
    NamedParam {
        name: "year",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "month",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "day",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "hour",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "min",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "sec",
        ty: ParamType::Float8,
        has_default: false,
    },
];

const MAKE_TIMESTAMPTZ_PARAMS: &[NamedParam] = &[
    NamedParam {
        name: "year",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "month",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "day",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "hour",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "min",
        ty: ParamType::Int4,
        has_default: false,
    },
    NamedParam {
        name: "sec",
        ty: ParamType::Float8,
        has_default: false,
    },
    NamedParam {
        name: "timezone",
        ty: ParamType::Text,
        has_default: true,
    },
];

/// Parameter list for built-in functions that accept PostgreSQL named arguments (`name => value`).
pub(crate) fn named_params(name: &str) -> Option<&'static [NamedParam]> {
    match name {
        "make_interval" => Some(MAKE_INTERVAL_PARAMS),
        "make_date" => Some(MAKE_DATE_PARAMS),
        "make_time" => Some(MAKE_TIME_PARAMS),
        "make_timestamp" => Some(MAKE_TIMESTAMP_PARAMS),
        "make_timestamptz" => Some(MAKE_TIMESTAMPTZ_PARAMS),
        _ => None,
    }
}

fn undefined_named_call(name: &str, args: &[Expr], types: Option<&[Option<DataType>]>) -> SqlError {
    let shown: Vec<String> = args
        .iter()
        .enumerate()
        .map(|(i, arg)| {
            let ty = types
                .and_then(|t| t.get(i))
                .and_then(|t| t.as_ref())
                .map_or_else(|| "unknown".into(), DataType::pg_display_name);
            match named_arg_parts(arg) {
                Some((param, _)) => format!("{param} => {ty}"),
                None => ty,
            }
        })
        .collect();
    SqlError::Pg {
        code: "42883",
        message: format!("function {name}({}) does not exist", shown.join(", ")),
    }
    .with_hint(
        "No function matches the given name and argument types. You might need to add explicit \
         type casts.",
    )
}

/// Bind positional and named arguments (`name => expr`) to the declared parameter slots of `name`.
/// Returns a vector of length `params.len()` where each entry is `Some(arg_index)` or `None` if
/// omitted and defaulted.
pub(crate) fn bind_named_args(
    name: &str,
    args: &[Expr],
    types: Option<&[Option<DataType>]>,
) -> SqlResult<Vec<Option<usize>>> {
    let Some(params) = named_params(name) else {
        return Err(undefined_named_call(name, args, types));
    };
    let mut slots: Vec<Option<usize>> = vec![None; params.len()];
    let mut seen_named = false;
    let mut seen_names: Vec<&str> = Vec::new();
    for (i, arg) in args.iter().enumerate() {
        if matches!(arg, Expr::Function { name, .. } if name == VARIADIC_ARG) {
            return Err(undefined_named_call(name, args, types));
        }
        if let Some((pname, _)) = named_arg_parts(arg) {
            if seen_names.contains(&pname) {
                return Err(SqlError::syntax(format!(
                    "argument name \"{pname}\" used more than once"
                )));
            }
            seen_named = true;
            seen_names.push(pname);
            let Some(slot) = params.iter().position(|p| p.name == pname) else {
                return Err(undefined_named_call(name, args, types));
            };
            if slots[slot].is_some() {
                return Err(undefined_named_call(name, args, types));
            }
            slots[slot] = Some(i);
        } else {
            if seen_named {
                return Err(SqlError::syntax(
                    "positional argument cannot follow named argument",
                ));
            }
            if i >= params.len() {
                return Err(undefined_named_call(name, args, types));
            }
            slots[i] = Some(i);
        }
    }
    for (slot_idx, param) in params.iter().enumerate() {
        match slots[slot_idx] {
            None if !param.has_default => return Err(undefined_named_call(name, args, types)),
            Some(arg_idx) => {
                if let Some(tys) = types
                    && let Some(Some(t)) = tys.get(arg_idx)
                    && !param.ty.accepts(t)
                {
                    return Err(undefined_named_call(name, args, types));
                }
            }
            None => {}
        }
    }
    Ok(slots)
}

fn require_i32(v: &Value) -> SqlResult<i32> {
    let n = v
        .cast_to(&DataType::Int4)?
        .as_i64()?
        .ok_or_else(|| SqlError::invalid_value("expected integer"))?;
    i32::try_from(n).map_err(|_| SqlError::out_of_range("integer"))
}

fn require_f64(v: &Value) -> SqlResult<f64> {
    v.cast_to(&DataType::Float8)?
        .as_f64()?
        .ok_or_else(|| SqlError::invalid_value("expected double precision"))
}

/// Evaluate `make_interval`, `make_date`, `make_time`, `make_timestamp`, or `make_timestamptz`
/// given the bound argument slot indices and the already-evaluated argument values.
pub(crate) fn eval_make(name: &str, slots: &[Option<usize>], values: &[Value]) -> SqlResult<Value> {
    if values.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let get_i32 = |slot: usize, default: i32| -> SqlResult<i32> {
        match slots[slot] {
            Some(i) => require_i32(&values[i]),
            None => Ok(default),
        }
    };
    let get_f64 = |slot: usize, default: f64| -> SqlResult<f64> {
        match slots[slot] {
            Some(i) => require_f64(&values[i]),
            None => Ok(default),
        }
    };
    match name {
        "make_interval" => {
            let iv = PgInterval::make(
                get_i32(0, 0)?,
                get_i32(1, 0)?,
                get_i32(2, 0)?,
                get_i32(3, 0)?,
                get_i32(4, 0)?,
                get_i32(5, 0)?,
                get_f64(6, 0.0)?,
            )?;
            Ok(Value::Interval(iv))
        }
        "make_date" => {
            let days = make_date(get_i32(0, 0)?, get_i32(1, 0)?, get_i32(2, 0)?)?;
            Ok(Value::Date(days))
        }
        "make_time" => {
            let us = make_time(get_i32(0, 0)?, get_i32(1, 0)?, get_f64(2, 0.0)?)?;
            Ok(Value::Time(us))
        }
        "make_timestamp" => {
            let us = make_timestamp(
                get_i32(0, 0)?,
                get_i32(1, 0)?,
                get_i32(2, 0)?,
                get_i32(3, 0)?,
                get_i32(4, 0)?,
                get_f64(5, 0.0)?,
            )?;
            Ok(Value::LocalTimestamp(us))
        }
        "make_timestamptz" => {
            let zone = slots[6].map(|i| &values[i]);
            let us = make_timestamptz(
                get_i32(0, 0)?,
                get_i32(1, 0)?,
                get_i32(2, 0)?,
                get_i32(3, 0)?,
                get_i32(4, 0)?,
                get_f64(5, 0.0)?,
                zone,
            )?;
            Ok(Value::Timestamp(us))
        }
        _ => Err(SqlError::internal(format!(
            "unexpected make function: {name}"
        ))),
    }
}

/// `make_date(year, month, day)`.
pub fn make_date(year: i32, month: i32, day: i32) -> SqlResult<i32> {
    Ok(civil_days_checked(year, month, day)? as i32)
}

/// `make_time(hour, min, sec)`.
pub fn make_time(hour: i32, min: i32, sec: f64) -> SqlResult<i64> {
    if !sec.is_finite()
        || !(0..=24).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0.0..60.0).contains(&sec)
        || (hour == 24 && (min > 0 || sec > 0.0))
    {
        return Err(SqlError::datetime_range(format!(
            "time field value out of range: {hour}:{min:02}:{sec}"
        )));
    }
    let sec_us = (sec * 1e6).round_ties_even() as i64;
    let us = (i64::from(hour) * 60 + i64::from(min)) * MICROS_PER_MIN + sec_us;
    if !(0..=MICROS_PER_DAY).contains(&us) {
        return Err(SqlError::datetime_range(format!(
            "time field value out of range: {hour}:{min:02}:{sec}"
        )));
    }
    Ok(us)
}

/// `make_timestamp(year, month, day, hour, min, sec)`.
pub fn make_timestamp(
    year: i32,
    month: i32,
    day: i32,
    hour: i32,
    min: i32,
    sec: f64,
) -> SqlResult<i64> {
    let days = civil_days_checked(year, month, day)?;
    let time_us = make_time(hour, min, sec)?;
    days.checked_mul(MICROS_PER_DAY)
        .and_then(|d| d.checked_add(time_us))
        .filter(|us| (MIN_TIMESTAMP..i64::MAX).contains(us))
        .ok_or_else(|| SqlError::datetime_range("timestamp out of range"))
}

/// `make_timestamptz(year, month, day, hour, min, sec [, timezone])`.
pub fn make_timestamptz(
    year: i32,
    month: i32,
    day: i32,
    hour: i32,
    min: i32,
    sec: f64,
    zone: Option<&Value>,
) -> SqlResult<i64> {
    let local_us = make_timestamp(year, month, day, hour, min, sec)?;
    match zone {
        Some(tz) => {
            let _guard = crate::time_zone::use_named(tz)?;
            crate::time_zone::from_local(local_us)
        }
        None => crate::time_zone::from_local(local_us),
    }
}

/// `to_timestamp(double precision)` — Unix epoch seconds to `timestamptz`.
pub fn to_timestamp_epoch(secs: f64) -> SqlResult<i64> {
    if secs.is_nan() {
        return Err(SqlError::datetime_range("timestamp cannot be NaN"));
    }
    if secs.is_infinite() {
        return Ok(if secs.is_sign_positive() {
            i64::MAX
        } else {
            i64::MIN
        });
    }
    if secs.abs() > 1e13 {
        return Err(SqlError::datetime_range("timestamp out of range"));
    }
    let us = (secs.trunc() as i128) * i128::from(MICROS_PER_SEC)
        + (secs.fract() * 1e6).round_ties_even() as i128;
    if !(i128::from(MIN_TIMESTAMP)..i128::from(i64::MAX)).contains(&us) {
        return Err(SqlError::datetime_range("timestamp out of range"));
    }
    Ok(us as i64)
}

/// `age(x)` (1-arg: `current_date` at midnight minus `x`) and `age(x, y)` (2-arg: `x - y`).
pub fn age_values(a: &Value, b: Option<&Value>) -> SqlResult<Value> {
    if a.is_null() || b.is_some_and(Value::is_null) {
        return Ok(Value::Null);
    }
    match b {
        None => {
            let today =
                Value::Timestamp(crate::eval::effective_now_us()).cast_to(&DataType::Date)?;
            let Value::Date(today_days) = today else {
                unreachable!()
            };
            let today_parts = (i64::from(today_days), 0);
            let iv = match a {
                Value::LocalTimestamp(us) => age_from_instant_pair(today_parts, *us, false)?,
                Value::Timestamp(us) => age_from_instant_pair(today_parts, *us, true)?,
                Value::Date(d) => {
                    if let Some(pos) = crate::format::infinity_of_days(*d) {
                        if pos {
                            PgInterval::NEG_INFINITY
                        } else {
                            PgInterval::INFINITY
                        }
                    } else {
                        age_from_parts(today_parts, (i64::from(*d), 0))?
                    }
                }
                other => {
                    let Value::Timestamp(us) = other.cast_to(&DataType::Timestamptz)? else {
                        return Ok(Value::Null);
                    };
                    age_from_instant_pair(today_parts, us, true)?
                }
            };
            Ok(Value::Interval(iv))
        }
        Some(b) => {
            let iv = match (a, b) {
                (Value::LocalTimestamp(us1), Value::LocalTimestamp(us2)) => {
                    age_timestamps(*us1, *us2, false)?
                }
                (Value::Timestamp(us1), Value::Timestamp(us2)) => age_timestamps(*us1, *us2, true)?,
                (Value::Date(d1), Value::Date(d2)) => age_dates(*d1, *d2)?,
                (Value::Timestamp(_), _) | (_, Value::Timestamp(_)) => {
                    let (Some(us1), Some(us2)) = (
                        a.cast_to(&DataType::Timestamptz)?.as_timestamp_us(),
                        b.cast_to(&DataType::Timestamptz)?.as_timestamp_us(),
                    ) else {
                        return Ok(Value::Null);
                    };
                    age_timestamps(us1, us2, true)?
                }
                _ => {
                    let (Some(us1), Some(us2)) = (
                        a.cast_to(&DataType::Timestamp)?.as_timestamp_us(),
                        b.cast_to(&DataType::Timestamp)?.as_timestamp_us(),
                    ) else {
                        return Ok(Value::Null);
                    };
                    age_timestamps(us1, us2, false)?
                }
            };
            Ok(Value::Interval(iv))
        }
    }
}

fn age_dates(d1: i32, d2: i32) -> SqlResult<PgInterval> {
    match (
        crate::format::infinity_of_days(d1),
        crate::format::infinity_of_days(d2),
    ) {
        (Some(a), Some(b)) if a == b => {
            Err(SqlError::datetime_range("cannot subtract infinite dates"))
        }
        (Some(true), _) | (_, Some(false)) => Ok(PgInterval::INFINITY),
        (Some(false), _) | (_, Some(true)) => Ok(PgInterval::NEG_INFINITY),
        (None, None) => age_from_parts((i64::from(d1), 0), (i64::from(d2), 0)),
    }
}

fn age_from_instant_pair(
    first_parts: (i64, i64),
    second_us: i64,
    zoned: bool,
) -> SqlResult<PgInterval> {
    if let Some(positive) = infinity_of_micros(second_us) {
        return Ok(if positive {
            PgInterval::NEG_INFINITY
        } else {
            PgInterval::INFINITY
        });
    }
    let second_parts = wall_clock_parts(second_us, zoned);
    age_from_parts(first_parts, second_parts)
}

fn wall_clock_parts(us: i64, zoned: bool) -> (i64, i64) {
    if zoned {
        crate::time_zone::clock_parts(us, crate::time_zone::session_offset(us))
    } else {
        (us.div_euclid(MICROS_PER_DAY), us.rem_euclid(MICROS_PER_DAY))
    }
}

/// PostgreSQL `timestamp_age` / `timestamptz_age` symbolic calendar subtraction (`us1 - us2`).
pub fn age_timestamps(us1: i64, us2: i64, zoned: bool) -> SqlResult<PgInterval> {
    match (infinity_of_micros(us1), infinity_of_micros(us2)) {
        (Some(a), Some(b)) if a == b => {
            return Err(SqlError::datetime_range(
                "cannot subtract infinite timestamps",
            ));
        }
        (Some(true), _) | (_, Some(false)) => return Ok(PgInterval::INFINITY),
        (Some(false), _) | (_, Some(true)) => return Ok(PgInterval::NEG_INFINITY),
        (None, None) => {}
    }
    age_from_parts(wall_clock_parts(us1, zoned), wall_clock_parts(us2, zoned))
}

fn age_from_parts((days1, time1): (i64, i64), (days2, time2): (i64, i64)) -> SqlResult<PgInterval> {
    let (y1, m1, d1) = civil_from_days(days1);
    let (y2, m2, d2) = civil_from_days(days2);
    let negative = (y1, m1, d1, time1) < (y2, m2, d2, time2);
    let ((hi_y, hi_m, hi_d, hi_t), (lo_y, lo_m, lo_d, lo_t)) = if negative {
        ((y2, m2, d2, time2), (y1, m1, d1, time1))
    } else {
        ((y1, m1, d1, time1), (y2, m2, d2, time2))
    };
    let mut year = hi_y - lo_y;
    let mut mon = i64::from(hi_m) - i64::from(lo_m);
    let mut day = i64::from(hi_d) - i64::from(lo_d);
    let mut time = hi_t - lo_t;
    if time < 0 {
        time += MICROS_PER_DAY;
        day -= 1;
    }
    if day < 0 {
        day += i64::from(days_in_month(lo_y, lo_m));
        mon -= 1;
    }
    if mon < 0 {
        mon += 12;
        year -= 1;
    }
    let total_months = year
        .checked_mul(12)
        .and_then(|m| m.checked_add(mon))
        .and_then(|m| if negative { m.checked_neg() } else { Some(m) })
        .and_then(|m| i32::try_from(m).ok())
        .ok_or_else(|| SqlError::datetime_range("interval out of range"))?;
    let total_days = if negative { -day } else { day };
    let total_days =
        i32::try_from(total_days).map_err(|_| SqlError::datetime_range("interval out of range"))?;
    let total_micros = if negative { -time } else { time };
    let iv = PgInterval::new(total_months, total_days, total_micros);
    if iv.infinity().is_some() {
        return Err(SqlError::datetime_range("interval out of range"));
    }
    Ok(iv)
}
