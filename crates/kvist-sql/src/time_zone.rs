//! Time zones: the one of the session, and `AT TIME ZONE`.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::Arc;

use chrono::{DateTime, Datelike, LocalResult, NaiveDateTime, Offset, TimeZone, Utc};
use chrono_tz::{OffsetName, TZ_VARIANTS, Tz};

use crate::ast::Expr;
use crate::clock::PgTimeTz;
use crate::error::{SqlError, SqlResult};
use crate::format::{MIN_TIMESTAMP, clock_text_of, infinity_of_micros, timestamp_text};
use crate::interval::{MICROS_PER_DAY, PgInterval};
use crate::types::{DataType, Value};
use crate::typing::TypeEnv;

const SECOND: i64 = 1_000_000;

/// The time zone of a session. It is what `timestamptz` values are read and shown in.
#[derive(Debug)]
pub struct SessionZone {
    zone: Zone,
    /// The name of a zone that always has the same offset.
    abbreviation: String,
    /// What `SHOW TimeZone` says.
    name: String,
}

thread_local! {
    /// The time zone of the statement that runs on this thread. `None` is UTC.
    static SESSION: RefCell<Option<Arc<SessionZone>>> = const { RefCell::new(None) };
}

/// Until this is dropped, the thread works in a time zone.
#[must_use]
pub struct ZoneGuard {
    before: Option<Arc<SessionZone>>,
    /// It has to be dropped on the same thread.
    _not_send: PhantomData<*const ()>,
}

impl Drop for ZoneGuard {
    fn drop(&mut self) {
        SESSION.set(self.before.take());
    }
}

/// Work in `zone`, or in UTC.
pub fn use_zone(zone: Option<Arc<SessionZone>>) -> ZoneGuard {
    ZoneGuard {
        before: SESSION.replace(zone),
        _not_send: PhantomData,
    }
}

/// Work in `zone` until the last [`ZoneGuard`] is dropped.
pub(crate) fn switch_to(zone: Option<Arc<SessionZone>>) {
    SESSION.set(zone);
}

/// Run `f` in UTC, for what is stored: it may not depend on the session.
pub(crate) fn in_utc<R>(f: impl FnOnce() -> R) -> R {
    let _zone = use_zone(None);
    f()
}

/// The zone that this thread works in.
pub(crate) fn current() -> Option<Arc<SessionZone>> {
    SESSION.with_borrow(Clone::clone)
}

fn with<R>(utc: R, f: impl FnOnce(&SessionZone) -> R) -> R {
    SESSION.with_borrow(|zone| zone.as_ref().map_or(utc, |z| f(z)))
}

pub fn is_utc() -> bool {
    with(true, |z| matches!(z.zone, Zone::Fixed(0)))
}

/// What `SHOW TimeZone` says.
pub(crate) fn session_name() -> String {
    with(None, |z| Some(z.name.clone())).unwrap_or_else(|| "UTC".into())
}

/// Whether the offset of the session is always the same.
pub(crate) fn is_fixed() -> bool {
    with(true, |z| matches!(z.zone, Zone::Fixed(_)))
}

/// Seconds east of UTC of the session at a point in time.
pub(crate) fn session_offset(us: i64) -> i64 {
    with(0, |z| z.zone.offset_at(us))
}

/// The offset when clocks of the session show `us`.
pub(crate) fn session_offset_of_local(us: i64) -> i64 {
    with(0, |z| z.zone.offset_of_local(us))
}

/// The offset of the session right now, which is the one of a time without a date.
pub(crate) fn offset_today() -> i64 {
    match is_utc() {
        true => 0,
        false => session_offset(crate::eval::effective_now_us()),
    }
}

/// What the zone is called at a point in time, like `CET`.
pub(crate) fn session_abbreviation(us: i64) -> String {
    with(None, |z| Some(z.abbreviation_at(us))).unwrap_or_else(|| "UTC".into())
}

/// The offset of an abbreviation in the zone of the session, when clocks there show `local`.
/// It goes before the common ones: `CST` is another time in `Asia/Shanghai`.
pub(crate) fn session_abbreviation_offset(name: &str, local: i64) -> Option<i64> {
    with(None, |z| {
        let half_a_year = 182 * MICROS_PER_DAY;
        [0, -half_a_year, half_a_year].into_iter().find_map(|away| {
            let us = local.saturating_add(away);
            (z.abbreviation_at(us).eq_ignore_ascii_case(name)).then(|| z.zone.offset_at(us))
        })
    })
}

/// What clocks of the session show at a point in time.
pub(crate) fn to_local(us: i64) -> SqlResult<i64> {
    if infinity_of_micros(us).is_some() || is_utc() {
        return Ok(us);
    }
    (us.checked_add(session_offset(us) * SECOND))
        .filter(|us| (MIN_TIMESTAMP..i64::MAX).contains(us))
        .ok_or_else(out_of_range)
}

/// When clocks of the session show `local`.
pub(crate) fn from_local(local: i64) -> SqlResult<i64> {
    if infinity_of_micros(local).is_some() || is_utc() {
        return Ok(local);
    }
    (local.checked_sub(session_offset_of_local(local) * SECOND))
        .filter(|us| (MIN_TIMESTAMP..i64::MAX).contains(us))
        .ok_or_else(out_of_range)
}

/// Like [`from_local`], for comparing. That works beyond the range of `timestamptz` too.
pub(crate) fn instant_of_local(local: i64) -> i64 {
    match infinity_of_micros(local).is_some() || is_utc() {
        true => local,
        false => (local.saturating_sub(session_offset_of_local(local) * SECOND))
            .clamp(i64::MIN + 1, i64::MAX - 1),
    }
}

/// The last local time that is not after `us` for the session, in steps of `unit` like a day, and
/// whether it is the same moment.
pub(crate) fn local_floor(us: i64, unit: i64) -> SqlResult<(i64, bool)> {
    if infinity_of_micros(us).is_some() {
        return Ok((us, true));
    }
    let mut local = to_local(us)?.div_euclid(unit) * unit;
    if instant_of_local(local) > us {
        // Clocks show this again later, which is the time that it stands for.
        let (mut before, mut after) = (us, instant_of_local(local));
        while after - before > 1 {
            let middle = before + (after - before) / 2;
            match session_offset(middle) == session_offset(us) {
                true => before = middle,
                false => after = middle,
            }
        }
        // Clocks went back to this.
        let start = after + session_offset(after) * SECOND;
        local = (start - 1).div_euclid(unit) * unit;
    }
    Ok((local, instant_of_local(local) == us))
}

/// Work in the zone that `v` names, as `AT TIME ZONE` does.
pub(crate) fn use_named(v: &Value) -> SqlResult<ZoneGuard> {
    Ok(use_zone(Some(Arc::new(SessionZone {
        zone: Zone::of(v)?,
        abbreviation: String::new(),
        name: String::new(),
    }))))
}

/// Work in a zone that is always `seconds` east of UTC.
pub(crate) fn use_fixed(seconds: i64) -> ZoneGuard {
    use_zone(Some(Arc::new(SessionZone {
        zone: Zone::Fixed(seconds),
        abbreviation: String::new(),
        name: String::new(),
    })))
}

/// The days since 1970 and the microseconds since midnight that clocks show `offset` seconds east
/// of UTC. Unlike `us + offset`, this works up to the last timestamp.
pub(crate) fn clock_parts(us: i64, offset: i64) -> (i64, i64) {
    let time = us.rem_euclid(MICROS_PER_DAY) + offset * SECOND;
    let days = us.div_euclid(MICROS_PER_DAY) + time.div_euclid(MICROS_PER_DAY);
    (days, time.rem_euclid(MICROS_PER_DAY))
}

/// Apply `change` to what clocks show, in `zone` or in that of the session. The result has the same
/// offset as `us`, or the one that belongs to it.
pub(crate) fn on_clock(
    us: i64,
    zone: Option<&Value>,
    keep_offset: bool,
    change: impl FnOnce(i64) -> SqlResult<i64>,
) -> SqlResult<i64> {
    let _zone = zone.map(use_named).transpose()?;
    let offset = session_offset(us);
    let local = change((us.checked_add(offset * SECOND)).ok_or_else(out_of_range)?)?;
    let offset = match keep_offset {
        true => offset,
        false => session_offset_of_local(local),
    };
    (local.checked_sub(offset * SECOND)).ok_or_else(out_of_range)
}

/// `us + interval`. Months and days are those of the calendar of the session, so a day can have 23
/// or 25 hours.
pub(crate) fn add_interval(us: i64, interval: PgInterval) -> SqlResult<i64> {
    let is_simple = interval.months == 0 && interval.days == 0;
    if is_simple || is_fixed() || infinity_of_micros(us).is_some() || interval.infinity().is_some()
    {
        return interval.add_to_timestamp_us(us);
    }
    let mut us = us;
    for part in [
        PgInterval::new(interval.months, 0, 0),
        PgInterval::new(0, interval.days, 0),
    ] {
        if part.months != 0 || part.days != 0 {
            us = from_local(part.add_to_timestamp_us(to_local(us)?)?)?;
        }
    }
    PgInterval::new(0, 0, interval.micros).add_to_timestamp_us(us)
}

/// A `timestamptz` as the session shows it.
pub fn timestamptz_text(us: i64) -> String {
    if infinity_of_micros(us).is_some() || is_utc() {
        return timestamp_text(us, "+00");
    }
    let offset = session_offset(us);
    clock_text_of(clock_parts(us, offset), &offset_text(offset))
}

/// `+02`, `-03:30` or `+00:53:28`.
pub(crate) fn offset_text(seconds: i64) -> String {
    let sign = if seconds < 0 { '-' } else { '+' };
    format!("{sign}{}", clock_text(seconds.abs()))
}

fn clock_text(seconds: i64) -> String {
    let (h, m, s) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    let mut out = format!("{h:02}");
    if m > 0 || s > 0 {
        out += &format!(":{m:02}");
    }
    if s > 0 {
        out += &format!(":{s:02}");
    }
    out
}

impl SessionZone {
    /// The zone with a name from [`canonical_name`]. The caller knows what `UTC` is.
    pub fn of_name(name: &str) -> Option<Arc<Self>> {
        let zone = match (TZ_VARIANTS.iter()).find(|z| z.name().eq_ignore_ascii_case(name)) {
            Some(
                Tz::UTC
                | Tz::UCT
                | Tz::Universal
                | Tz::Zulu
                | Tz::Etc__UTC
                | Tz::Etc__UCT
                | Tz::Etc__Universal
                | Tz::Etc__Zulu,
            ) => Self {
                zone: Zone::Fixed(0),
                abbreviation: "UTC".into(),
                name: name.into(),
            },
            Some(zone) => Self {
                zone: Zone::Named(*zone),
                abbreviation: String::new(),
                name: name.into(),
            },
            None => {
                let (abbreviation, offset) = posix_parts(name)?;
                Self {
                    zone: Zone::Fixed(posix_offset(&with_sign(offset))?),
                    abbreviation: abbreviation.into(),
                    name: name.into(),
                }
            }
        };
        Some(Arc::new(zone))
    }

    fn abbreviation_at(&self, us: i64) -> String {
        let Zone::Named(zone) = &self.zone else {
            return self.abbreviation.clone();
        };
        let offset = zone.offset_from_utc_datetime(&naive(in_tables(*zone, us)));
        match offset.abbreviation() {
            Some(name) => name.to_string(),
            None => offset_text(offset.fix().local_minus_utc().into()).replace(':', ""),
        }
    }
}

#[derive(Debug)]
enum Zone {
    /// Seconds east of UTC.
    Fixed(i64),
    Named(Tz),
}

/// The common ones of PostgreSQL. Unlike names, they do not know about daylight saving time.
const ABBREVIATIONS: &[(&str, i64)] = &[
    ("utc", 0),
    ("gmt", 0),
    ("z", 0),
    ("zulu", 0),
    ("wet", 0),
    ("west", 1),
    ("bst", 1),
    ("cet", 1),
    ("cest", 2),
    ("eet", 2),
    ("eest", 3),
    ("msk", 3),
    ("jst", 9),
    ("kst", 9),
    ("est", -5),
    ("edt", -4),
    ("cst", -6),
    ("cdt", -5),
    ("mst", -7),
    ("mdt", -6),
    ("pst", -8),
    ("pdt", -7),
];

/// Seconds east of UTC of a zone like `PST`.
pub(crate) fn abbreviation_offset(name: &str) -> Option<i64> {
    let (_, hours) = (ABBREVIATIONS.iter()).find(|(short, _)| short.eq_ignore_ascii_case(name))?;
    Some(hours * 3600)
}

impl Zone {
    fn parse(name: &str) -> SqlResult<Self> {
        let name = name.trim();
        if let Some(offset) = abbreviation_offset(name) {
            return Ok(Self::Fixed(offset));
        }
        if let Ok(zone) = name.parse::<Tz>() {
            return Ok(Self::Named(zone));
        }
        if let Some(zone) = (TZ_VARIANTS.iter()).find(|z| z.name().eq_ignore_ascii_case(name)) {
            return Ok(Self::Named(*zone));
        }
        let fixed = posix_offset(name).map(Self::Fixed);
        fixed.ok_or_else(|| SqlError::Pg {
            code: "22023",
            message: format!("time zone \"{name}\" not recognized"),
        })
    }

    fn of(v: &Value) -> SqlResult<Self> {
        let Value::Interval(i) = v else {
            return Self::parse(&v.to_pg_text());
        };
        if i.months != 0 || i.days != 0 {
            return Err(SqlError::Pg {
                code: "22023",
                message: format!(
                    "interval time zone \"{}\" must not include months or days",
                    v.to_pg_text()
                ),
            });
        }
        Ok(Self::Fixed(i.micros / SECOND))
    }

    /// Seconds east of UTC at a point in time.
    fn offset_at(&self, us: i64) -> i64 {
        match self {
            Self::Fixed(offset) => *offset,
            Self::Named(zone) => {
                let us = in_tables(*zone, us);
                let offset = zone.offset_from_utc_datetime(&naive(us)).fix();
                offset.local_minus_utc().into()
            }
        }
    }

    /// The offset when clocks in the zone show `us`.
    fn offset_of_local(&self, us: i64) -> i64 {
        let Self::Named(zone) = self else {
            return self.offset_at(us);
        };
        match zone.offset_from_local_datetime(&naive(in_tables(*zone, us))) {
            LocalResult::Single(offset) => offset.fix().local_minus_utc().into(),
            // Clocks were set back, so they showed it twice. The second one is standard time.
            LocalResult::Ambiguous(_, last) => last.fix().local_minus_utc().into(),
            // Clocks were set forward and never showed it.
            LocalResult::None => self.offset_at(us - MICROS_PER_DAY),
        }
    }
}

/// `UTC+3` or `-5:30`. Unlike anywhere else, these are to the west of UTC if positive.
fn posix_offset(name: &str) -> Option<i64> {
    let digits = name.trim_start_matches(|c: char| c.is_ascii_alphabetic());
    let (sign, digits) = match digits.split_at_checked(1)? {
        ("+", rest) => (-1, rest),
        ("-", rest) => (1, rest),
        _ => return None,
    };
    let mut seconds = 0;
    let mut parts = digits.split(':');
    for unit in [3600, 60, 1] {
        let Some(part) = parts.next() else { break };
        if !(1..=if unit == 3600 { 3 } else { 2 }).contains(&part.len())
            || !part.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let n: i64 = part.parse().ok()?;
        if n > if unit == 3600 { 167 } else { 59 } {
            return None;
        }
        seconds += n * unit;
    }
    parts.next().is_none().then_some(sign * seconds)
}

/// What `SHOW TimeZone` says once `value` is set, or `None` if it is not a time zone. Unlike for
/// `AT TIME ZONE`, abbreviations like `PST` are not.
pub(crate) fn canonical_name(value: &str) -> Option<String> {
    // `INTERVAL '-08:00' HOUR TO MINUTE`, which counts to the east.
    if let Some((word, rest)) = value.split_at_checked("interval".len())
        && word.eq_ignore_ascii_case("interval")
    {
        let (interval, unit) = rest.trim_start().strip_prefix('\'')?.split_once('\'')?;
        let unit = unit.split_whitespace().last().unwrap_or("second");
        let interval = PgInterval::parse_with_unit(interval, unit).ok()?;
        let seconds = interval.micros / SECOND;
        let is_near = interval.months == 0 && interval.days == 0 && seconds.abs() < 168 * 3600;
        return is_near.then(|| fixed_name(seconds));
    }
    // Hours to the east.
    if let Ok(hours) = value.parse::<f64>() {
        let is_near = hours.abs() < 168.0;
        return is_near.then(|| fixed_name((hours * 3600.0).round() as i64));
    }
    if let Some(zone) = (TZ_VARIANTS.iter()).find(|z| z.name().eq_ignore_ascii_case(value)) {
        return Some(zone.name().to_string());
    }
    is_posix(value).then(|| value.to_ascii_uppercase())
}

/// Is this like `<+03>-03`, `UTC+3` or `CET-1CEST`?
fn is_posix(value: &str) -> bool {
    posix_parts(value).is_some_and(|(_, offset)| {
        let summer = summer_part(offset);
        let is_name = |c: char| c.is_ascii_alphabetic() || c == '<';
        posix_offset(&with_sign(&offset[..offset.len() - summer.len()])).is_some()
            && (summer.is_empty() || summer.starts_with(is_name))
    })
}

/// Whether this is a POSIX name that has a summer time, like `CET-1CEST`. Only zones of the time
/// zone database can have one here.
pub(crate) fn has_posix_summer_time(name: &str) -> bool {
    is_posix(name)
        && !(TZ_VARIANTS.iter()).any(|z| z.name().eq_ignore_ascii_case(name))
        && posix_parts(name).is_some_and(|(_, offset)| !summer_part(offset).is_empty())
}

/// The abbreviation and the offset of a POSIX name like `<+03>-03` or `UTC+3`.
fn posix_parts(name: &str) -> Option<(&str, &str)> {
    match name.strip_prefix('<') {
        Some(quoted) => quoted.split_once('>'),
        None => {
            let offset = name.trim_start_matches(|c: char| c.is_ascii_alphabetic());
            Some(name.split_at(name.len() - offset.len()))
        }
    }
}

fn summer_part(offset: &str) -> &str {
    offset.trim_start_matches(|c: char| c.is_ascii_digit() || "+-:".contains(c))
}

fn with_sign(offset: &str) -> String {
    match offset.starts_with(['+', '-']) {
        true => offset.to_string(),
        false => format!("+{offset}"),
    }
}

/// The POSIX name of a zone that is always `seconds` east of UTC, like `<+05:30>-05:30`.
fn fixed_name(seconds: i64) -> String {
    let offset = clock_text(seconds.abs());
    let (east, west) = if seconds < 0 { ('-', '+') } else { ('+', '-') };
    format!("<{east}{offset}>{west}{offset}")
}

fn out_of_range() -> SqlError {
    SqlError::datetime_range("timestamp out of range")
}

fn naive(us: i64) -> NaiveDateTime {
    let time = DateTime::from_timestamp_micros(us).unwrap_or(DateTime::<Utc>::MIN_UTC);
    time.naive_utc()
}

/// The start of 2100, where the tables of `chrono_tz` end.
const END_OF_TABLES: i64 = 4_102_444_800 * SECOND;

/// A time with the same offset as `us` that is in the tables of `chrono_tz`. Their last rules go
/// on for ever, so it is in a year with the same calendar.
fn in_tables(zone: Tz, us: i64) -> i64 {
    if us < END_OF_TABLES {
        return us;
    }
    let last = |month: i64| END_OF_TABLES - month * 30 * MICROS_PER_DAY;
    let offset = |us| zone.offset_from_utc_datetime(&naive(us)).fix();
    if offset(last(6)) == offset(last(0)) {
        return last(0);
    }
    // The calendar repeats after 400 years.
    let cycle = 146_097 * MICROS_PER_DAY;
    let us = END_OF_TABLES + (us - END_OF_TABLES) % cycle;
    let start = |year| chrono::NaiveDate::from_ymd_opt(year, 1, 1).unwrap_or_default();
    let first = start(naive(us).year());
    let same = (2072..2100)
        .map(start)
        .find(|other| other.leap_year() == first.leap_year() && other.weekday() == first.weekday());
    us - (first - same.unwrap_or(first)).num_days() * MICROS_PER_DAY
}

/// Does `expr` depend on today's daylight saving offset? `timezone(zone, time|timetz)` with a
/// non-interval zone is `STABLE` in PostgreSQL because it looks up the zone's current offset.
#[inline(never)]
pub(crate) fn uses_today(expr: &Expr, env: &TypeEnv<'_>) -> bool {
    let mut found = matches!(
        expr,
        Expr::Function { name, args, .. }
            if name.eq_ignore_ascii_case("timezone")
                && args.len() == 2
                && crate::typing::static_type(&args[0], env) != Some(DataType::Interval)
                && matches!(
                    crate::typing::static_type(&args[1], env),
                    Some(DataType::Time | DataType::Timetz)
                )
    );
    crate::executor::for_each_child(expr, &mut |e| found = found || uses_today(e, env));
    found
}

/// `timezone(zone, v)`: what clocks in `zone` show at a point in time, or the other way around for
/// a `timestamp without time zone`. For a time of day, the offset of the zone is the one of today.
pub(crate) fn at_time_zone(zone: &Value, v: Value) -> SqlResult<Value> {
    if zone.is_null() || v.is_null() {
        return Ok(Value::Null);
    }
    let zone = Zone::of(zone)?;
    let time_of_day = |t: PgTimeTz| {
        let offset = zone.offset_at(crate::eval::effective_now_us());
        t.at_offset(offset).map(Value::Timetz)
    };
    let v = match v {
        Value::Time(us) => return time_of_day(PgTimeTz::of_today(us)),
        Value::Timetz(t) => return time_of_day(t),
        v @ (Value::Timestamp(_) | Value::LocalTimestamp(_)) => v,
        v @ (Value::Date(_) | Value::Text(_)) => v.cast_to(&DataType::Timestamptz)?,
        other => {
            let ty = other.data_type().pg_display_name();
            return Err(SqlError::Pg {
                code: "42883",
                message: format!("function timezone(unknown, {ty}) does not exist"),
            });
        }
    };
    let shift = |us: i64, seconds: i64| us.checked_add(seconds * SECOND).ok_or_else(out_of_range);
    match v {
        // Infinity stays what it is.
        Value::Timestamp(us @ (i64::MAX | i64::MIN)) => Ok(Value::LocalTimestamp(us)),
        Value::LocalTimestamp(us @ (i64::MAX | i64::MIN)) => Ok(Value::Timestamp(us)),
        Value::Timestamp(us) => Ok(Value::LocalTimestamp(shift(us, zone.offset_at(us))?)),
        Value::LocalTimestamp(us) => Ok(Value::Timestamp(shift(us, -zone.offset_of_local(us))?)),
        _ => Err(SqlError::internal("expected a timestamp")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(zone: &str, text: &str, ty: DataType) -> String {
        let v = Value::Text(text.into()).into_type(&ty).unwrap();
        at_time_zone(&Value::Text(zone.into()), v)
            .unwrap()
            .to_pg_text()
    }

    #[test]
    fn daylight_saving_time() {
        let (local, utc) = (DataType::Timestamp, DataType::Timestamptz);
        for (text, zone, expected) in [
            (
                "2024-07-01 12:00:00",
                "America/New_York",
                "2024-07-01 16:00:00+00",
            ),
            (
                "2024-01-01 12:00:00",
                "america/new_york",
                "2024-01-01 17:00:00+00",
            ),
            // Did not exist.
            (
                "2024-03-31 02:30:00",
                "Europe/Stockholm",
                "2024-03-31 01:30:00+00",
            ),
            // Was there twice.
            (
                "2024-10-27 02:30:00",
                "Europe/Stockholm",
                "2024-10-27 01:30:00+00",
            ),
            ("2024-07-01 12:00:00", "CET", "2024-07-01 11:00:00+00"),
            ("2024-07-01 12:00:00", "UTC+3", "2024-07-01 15:00:00+00"),
            ("2024-07-01 12:00:00", "-05:30", "2024-07-01 06:30:00+00"),
        ] {
            assert_eq!(at(zone, text, local.clone()), expected, "{text} {zone}");
        }
        for (text, zone, expected) in [
            (
                "2024-07-01 12:00:00+00",
                "Europe/Stockholm",
                "2024-07-01 14:00:00",
            ),
            (
                "2024-01-01 12:00:00+00",
                "Asia/Kolkata",
                "2024-01-01 17:30:00",
            ),
        ] {
            assert_eq!(at(zone, text, utc.clone()), expected, "{text} {zone}");
        }
        let e = at_time_zone(&Value::Text("Mars/Base".into()), Value::Timestamp(0)).unwrap_err();
        assert_eq!(e.sqlstate(), "22023");
    }
}
