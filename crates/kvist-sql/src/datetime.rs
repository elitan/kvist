//! `date_trunc`, `extract` and `date_part`.

use chrono::{Datelike, NaiveDate};

use crate::clock::PgTimeTz;
use crate::error::{SqlError, SqlResult};
use crate::format::{MIN_TIMESTAMP, civil_from_days, infinity_of_micros};
use crate::interval::{
    MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MIN, MICROS_PER_SEC, PgInterval,
};
use crate::numeric::PgNumeric;
use crate::types::{DataType, Value};

fn days_from_civil(year: i64, month: u32, day: u32) -> SqlResult<i64> {
    i32::try_from(year)
        .ok()
        .and_then(|y| NaiveDate::from_ymd_opt(y, month, day))
        .map(|d| (d - NaiveDate::default()).num_days())
        .ok_or_else(|| SqlError::datetime_range("timestamp out of range"))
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
