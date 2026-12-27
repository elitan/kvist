//! `time` and `timetz`: times of day without a date. Their input is also a part of that of
//! timestamps, which use [`clock`] and [`zone_offset`].

use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::ast::BinaryOp;
use crate::error::{SqlError, SqlResult};
use crate::format::time_text;
use crate::interval::{MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_SEC, PgInterval};
use crate::time_zone::{
    abbreviation_offset, offset_text, offset_today, session_abbreviation_offset,
    session_offset_of_local,
};
use crate::types::{DataType, Value, parse_datetime};

/// A `timetz`. As in PostgreSQL, two of them are only equal if they also have the same offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgTimeTz {
    /// What the clock shows, in microseconds since midnight.
    pub micros: i64,
    /// Seconds east of UTC.
    pub offset: i32,
}

impl PgTimeTz {
    pub const fn utc(micros: i64) -> Self {
        Self { micros, offset: 0 }
    }

    /// The time for the clocks of the session today.
    pub(crate) fn of_today(micros: i64) -> Self {
        Self {
            micros,
            offset: offset_today() as i32,
        }
    }

    /// The time in UTC. It can be before midnight, or after the end of the day.
    pub fn utc_micros(self) -> i64 {
        self.micros - i64::from(self.offset) * MICROS_PER_SEC
    }

    /// The same time on clocks that are `offset` seconds east of UTC.
    pub(crate) fn at_offset(self, offset: i64) -> SqlResult<Self> {
        if offset.unsigned_abs() >= MAX_OFFSET as u64 {
            return Err(SqlError::Pg {
                code: "22009",
                message: "time zone displacement out of range".into(),
            });
        }
        Ok(Self {
            micros: (self.utc_micros() + offset * MICROS_PER_SEC).rem_euclid(MICROS_PER_DAY),
            offset: offset as i32,
        })
    }

    pub fn to_pg_text(self) -> String {
        time_text(self.micros) + &offset_text(self.offset.into())
    }

    /// The time, and then the offset in seconds to the west.
    pub fn to_pg_binary(self) -> [u8; 12] {
        let mut out = [0; 12];
        out[..8].copy_from_slice(&self.micros.to_be_bytes());
        out[8..].copy_from_slice(&self.offset.wrapping_neg().to_be_bytes());
        out
    }

    pub fn from_pg_binary(bytes: [u8; 12]) -> SqlResult<Self> {
        let [micros @ .., a, b, c, d] = bytes;
        let west = i32::from_be_bytes([a, b, c, d]);
        if i64::from(west).abs() >= MAX_OFFSET {
            return Err(SqlError::Pg {
                code: "22009",
                message: "time zone displacement out of range".into(),
            });
        }
        Ok(Self {
            micros: time_from_pg_binary(micros)?,
            offset: -west,
        })
    }

    /// Decode bytes written into row storage by [`Self::to_pg_binary`], without client-input
    /// validation so stored rows remain readable.
    pub(crate) fn from_stored(bytes: [u8; 12]) -> Self {
        let [micros @ .., a, b, c, d] = bytes;
        Self {
            micros: i64::from_be_bytes(micros),
            offset: i32::from_be_bytes([a, b, c, d]).wrapping_neg(),
        }
    }

    pub(crate) fn encode_sort_key(self, out: &mut Vec<u8>) {
        let flip = |n: i64| (n as u64) ^ (1 << 63);
        out.extend_from_slice(&flip(self.utc_micros()).to_be_bytes());
        out.extend_from_slice(&(self.offset.wrapping_neg() as u32 ^ (1 << 31)).to_be_bytes());
    }
}

impl PartialOrd for PgTimeTz {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PgTimeTz {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.utc_micros().cmp(&other.utc_micros())).then(other.offset.cmp(&self.offset))
    }
}

/// Decode a binary `time`.
pub fn time_from_pg_binary(bytes: [u8; 8]) -> SqlResult<i64> {
    let micros = i64::from_be_bytes(bytes);
    match (0..=MICROS_PER_DAY).contains(&micros) {
        true => Ok(micros),
        false => Err(SqlError::datetime_range("time out of range")),
    }
}

/// Offsets from UTC are smaller than this, in seconds.
const MAX_OFFSET: i64 = 16 * 3600;

/// Why some text is not a date or time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Problem {
    Syntax,
    Range,
    Offset,
}

impl Problem {
    /// The error for the input `s` of type `ty`.
    pub fn of(self, s: &str, ty: &str) -> SqlError {
        let (code, message) = match self {
            Self::Syntax => ("22007", format!("invalid input syntax for type {ty}")),
            Self::Range => ("22008", "date/time field value out of range".into()),
            Self::Offset => ("22009", "time zone displacement out of range".into()),
        };
        SqlError::Pg {
            code,
            message: format!("{message}: \"{s}\""),
        }
    }
}

/// The number at the start of `t`, and the text after it.
pub(crate) fn digits(t: &str) -> Option<(i64, &str)> {
    let n = t.bytes().take_while(u8::is_ascii_digit).count();
    Some((t.get(..n)?.parse().ok()?, &t[n..]))
}

/// Read `HH:MM[:SS[.fff]]` at the start of `t`: the microseconds since midnight, and the text after
/// it. 24:00:00 is the end of the day, and :60 the start of the next minute.
pub(crate) fn clock(t: &str) -> Result<(i64, &str), Problem> {
    let (h, t) = digits(t).ok_or(Problem::Syntax)?;
    let (m, mut rest) = (t.strip_prefix(':').and_then(digits)).ok_or(Problem::Syntax)?;
    let (mut sec, mut frac) = (0, 0);
    if let Some(t) = rest.strip_prefix(':') {
        (sec, rest) = digits(t).ok_or(Problem::Syntax)?;
        (frac, rest) = fraction(rest);
    }
    Ok((micros(h, m, sec, frac)?, rest))
}

/// Microseconds, if there is a `.fff`.
fn fraction(t: &str) -> (i64, &str) {
    let Some(t) = t.strip_prefix('.') else {
        return (0, t);
    };
    let n = t.bytes().take_while(u8::is_ascii_digit).count();
    let f: f64 = format!("0.{}", &t[..n]).parse().unwrap_or(0.0);
    ((f * 1e6).round_ties_even() as i64, &t[n..])
}

fn micros(h: i64, m: i64, sec: i64, frac: i64) -> Result<i64, Problem> {
    if h > 24 || m > 59 || sec > 60 || (h == 24 && (m, sec, frac) != (0, 0, 0)) {
        return Err(Problem::Range);
    }
    Ok(((h * 60 + m) * 60 + sec) * MICROS_PER_SEC + frac)
}

/// Seconds east of UTC of `+02`, `+0230`, `+02:30`, `+02:30:15` or an abbreviation like `PST`, when
/// clocks show `local`.
pub(crate) fn zone_offset(zone: &str, local: i64) -> Result<i64, Problem> {
    if zone.starts_with(|c: char| c.is_ascii_alphabetic())
        && let Some(offset) =
            session_abbreviation_offset(zone, local).or_else(|| abbreviation_offset(zone))
    {
        return Ok(offset);
    }
    let (sign, t) = match zone.split_at_checked(1) {
        Some(("+", t)) => (1, t),
        Some(("-", t)) => (-1, t),
        _ => return Err(Problem::Syntax),
    };
    let parts: Vec<&str> = match t.len() {
        4 if !t.contains(':') && t.is_ascii() => vec![&t[..2], &t[2..]],
        _ => t.split(':').collect(),
    };
    let mut secs = 0;
    for (part, unit) in parts.iter().zip([3600, 60, 1]) {
        let Some((n, "")) = digits(part) else {
            return Err(Problem::Syntax);
        };
        if n > 59 {
            return Err(Problem::Offset);
        }
        secs += n * unit;
    }
    if parts.len() > 3 {
        return Err(Problem::Range);
    }
    if secs >= MAX_OFFSET {
        return Err(Problem::Offset);
    }
    Ok(sign * secs)
}

/// Parse a `time`. An offset is ignored.
pub fn parse_time(s: &str) -> SqlResult<i64> {
    Ok(parse(s, "time")?.micros)
}

/// Parse a `timetz`. Without an offset it is in the time zone of the session.
pub fn parse_timetz(s: &str) -> SqlResult<PgTimeTz> {
    parse(s, "time with time zone")
}

/// `04:05:06.7`, `0405`, `040506`, `4:05 PM` or `allballs`, with an optional offset at the end, and
/// an optional date in front.
fn parse(s: &str, ty: &str) -> SqlResult<PgTimeTz> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("allballs") {
        return Ok(PgTimeTz::utc(0));
    }
    let after_number = t.trim_start_matches(|c: char| c.is_ascii_digit());
    let is_date = after_number.len() < t.len()
        && after_number.starts_with('-')
        // `0405-08` has an offset.
        && after_number[1..].contains('-');
    if is_date {
        let parsed = parse_datetime(s, ty)?;
        let micros = parsed.time_us.ok_or_else(|| Problem::Syntax.of(s, ty))?;
        if micros > MICROS_PER_DAY {
            return Err(Problem::Range.of(s, ty));
        }
        return Ok(PgTimeTz {
            micros,
            offset: match parsed.offset {
                Some(offset) => (offset / MICROS_PER_SEC) as i32,
                None => session_offset_of_local(parsed.local) as i32,
            },
        });
    }
    parse_alone(t).map_err(|problem| problem.of(s, ty))
}

fn parse_alone(t: &str) -> Result<PgTimeTz, Problem> {
    let (mut micros, rest) = match digits(t) {
        Some((n, rest)) if !rest.starts_with(':') => compact_clock(n, t.len() - rest.len(), rest)?,
        _ => clock(t)?,
    };
    let mut rest = rest.trim_start();
    if let Some((half, after)) = rest.split_at_checked(2)
        && !after.starts_with(|c: char| c.is_ascii_alphabetic())
        && (half.eq_ignore_ascii_case("am") || half.eq_ignore_ascii_case("pm"))
    {
        let hour = micros / MICROS_PER_HOUR;
        if hour > 12 {
            return Err(Problem::Range);
        }
        micros += match (hour, half.eq_ignore_ascii_case("pm")) {
            (12, false) => -12 * MICROS_PER_HOUR,
            (0..12, true) => 12 * MICROS_PER_HOUR,
            _ => 0,
        };
        rest = after.trim_start();
    }
    if micros > MICROS_PER_DAY {
        return Err(Problem::Range);
    }
    let offset = match rest {
        "" => offset_today() as i32,
        zone => zone_offset(zone, crate::eval::effective_now_us())? as i32,
    };
    Ok(PgTimeTz { micros, offset })
}

/// The number `HHMM` or `HHMMSS`, which has `len` digits, and what follows it.
fn compact_clock(n: i64, len: usize, rest: &str) -> Result<(i64, &str), Problem> {
    match len {
        4 => Ok((micros(n / 100, n % 100, 0, 0)?, rest)),
        6 => {
            let (frac, rest) = fraction(rest);
            Ok((micros(n / 10_000, n / 100 % 100, n % 100, frac)?, rest))
        }
        _ => Err(Problem::Syntax),
    }
}

fn plus(micros: i64, interval: PgInterval) -> i64 {
    (micros + interval.micros % MICROS_PER_DAY).rem_euclid(MICROS_PER_DAY)
}

/// `+`, `-`, `*` or `/` where at least one side is a time of day. The result starts over at
/// midnight, and only the hours of an interval count.
#[inline(never)]
pub(crate) fn arithmetic(op: BinaryOp, l: Value, r: Value) -> SqlResult<Value> {
    use BinaryOp::{Add, Sub};
    let undefined = |l: &Value, r: &Value| {
        crate::typing::undefined_operator(&l.data_type(), op, &r.data_type())
    };
    let (l, r) = with_literals(op, l, r)?;
    if let (Add | Sub, Value::Time(_) | Value::Timetz(_), Value::Interval(iv))
    | (Add, Value::Interval(iv), Value::Time(_) | Value::Timetz(_)) = (op, &l, &r)
        && iv.infinity().is_some()
    {
        return Err(SqlError::datetime_range(match op {
            Add => "cannot add infinite interval to time",
            _ => "cannot subtract infinite interval from time",
        }));
    }
    Ok(match (op, l, r) {
        (Add, Value::Date(d), Value::Time(us)) | (Add, Value::Time(us), Value::Date(d)) => {
            Value::LocalTimestamp(on_day(d, us)?)
        }
        (Add, Value::Date(d), Value::Timetz(t)) | (Add, Value::Timetz(t), Value::Date(d)) => {
            Value::Timestamp(on_day(d, t.utc_micros())?)
        }
        (Add, Value::Time(us), Value::Interval(iv))
        | (Add, Value::Interval(iv), Value::Time(us)) => Value::Time(plus(us, iv)),
        (Add, Value::Timetz(t), Value::Interval(iv))
        | (Add, Value::Interval(iv), Value::Timetz(t)) => Value::Timetz(PgTimeTz {
            micros: plus(t.micros, iv),
            ..t
        }),
        (Sub, l @ (Value::Time(_) | Value::Timetz(_)), Value::Interval(iv)) => {
            // Without the days, which could not be negated either.
            let hours = PgInterval::new(0, 0, -(iv.micros % MICROS_PER_DAY));
            return arithmetic(Add, l, Value::Interval(hours));
        }
        (Sub, Value::Time(a), Value::Time(b)) => Value::Interval(PgInterval::new(0, 0, a - b)),
        (_, l @ Value::Time(_), r @ Value::Time(_)) => return Err(undefined(&l, &r)),
        // Everywhere else, a `time` becomes an interval.
        (_, Value::Time(us), r) => return crate::eval::eval_binary(op, time_as_interval(us), r),
        (_, l, Value::Time(us)) => return crate::eval::eval_binary(op, l, time_as_interval(us)),
        (_, l, r) => return Err(undefined(&l, &r)),
    })
}

/// A string next to a time of day is what PostgreSQL takes it for.
fn with_literals(op: BinaryOp, l: Value, r: Value) -> SqlResult<(Value, Value)> {
    let ty = match (op, &l, &r) {
        (BinaryOp::Sub, Value::Time(_), Value::Text(_))
        | (BinaryOp::Sub, Value::Text(_), Value::Time(_)) => DataType::Time,
        (BinaryOp::Add | BinaryOp::Sub, ..) => DataType::Interval,
        _ => DataType::Float8,
    };
    let convert = |v: Value| match v {
        Value::Text(_) => v.cast_to(&ty),
        v => Ok(v),
    };
    Ok((convert(l)?, convert(r)?))
}

fn time_as_interval(micros: i64) -> Value {
    Value::Interval(PgInterval::new(0, 0, micros))
}

fn on_day(day: i32, micros: i64) -> SqlResult<i64> {
    let midnight = crate::eval::date_as_timestamp(day)?;
    if crate::format::infinity_of_micros(midnight).is_some() {
        return Ok(midnight);
    }
    midnight
        .checked_add(micros)
        .filter(|us| *us >= crate::format::MIN_TIMESTAMP)
        .ok_or_else(|| SqlError::datetime_range("timestamp out of range"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_read_like_postgres_does() {
        for (text, expected) in [
            ("00:00", "00:00:00"),
            (" 4:5 ", "04:05:00"),
            ("04:05:06.1234567", "04:05:06.123457"),
            ("040506", "04:05:06"),
            ("040506.5-0730", "04:05:06.5"),
            ("0405", "04:05:00"),
            ("0405-08", "04:05:00"),
            ("04:05 PM", "16:05:00"),
            ("12:00 am", "00:00:00"),
            ("12:30pm", "12:30:00"),
            ("04:05 PST", "04:05:00"),
            ("24:00:00", "24:00:00"),
            ("23:59:60", "24:00:00"),
            ("AllBalls", "00:00:00"),
            ("2003-04-12 04:05:06", "04:05:06"),
            ("2003-04-12 24:00", "24:00:00"),
            ("2003-04-12 23:59:60", "24:00:00"),
        ] {
            assert_eq!(time_text(parse_time(text).unwrap()), expected, "{text}");
        }
        for (text, code) in [
            ("", "22007"),
            ("x", "22007"),
            ("12", "22007"),
            ("12:", "22007"),
            ("12:00 xm", "22007"),
            ("12:00 America/New_York", "22007"),
            ("å", "22007"),
            ("12:00 å", "22007"),
            ("2003-04-12", "22007"),
            ("25:00", "22008"),
            ("12:60", "22008"),
            ("24:00:01", "22008"),
            ("23:59:60.5", "22008"),
            ("2003-04-12 23:59:60.5", "22008"),
            ("13:00 PM", "22008"),
            ("13:00 AM", "22008"),
            ("12:00+16", "22009"),
        ] {
            assert_eq!(parse_time(text).unwrap_err().sqlstate(), code, "{text}");
        }
    }

    #[test]
    fn times_with_offsets() {
        for (text, expected) in [
            ("04:05", "04:05:00+00"),
            ("04:05-08", "04:05:00-08"),
            ("04:05 +05:30", "04:05:00+05:30"),
            ("04:05 PST", "04:05:00-08"),
            ("04:05Z", "04:05:00+00"),
            ("4:05 pm -0230", "16:05:00-02:30"),
            ("04:05:06.5+01:02:03", "04:05:06.5+01:02:03"),
            ("04:05+15:59", "04:05:00+15:59"),
            ("2003-04-12 04:05:06+02", "04:05:06+02"),
            ("2003-04-12 24:00+02", "24:00:00+02"),
            ("2003-04-12 23:59:60-05", "24:00:00-05"),
        ] {
            let t = parse_timetz(text).unwrap();
            assert_eq!(t.to_pg_text(), expected, "{text}");
            assert_eq!(PgTimeTz::from_pg_binary(t.to_pg_binary()).unwrap(), t);
        }
        for text in ["2003-04-12", "2003-04-12+02"] {
            assert_eq!(
                parse_timetz(text).unwrap_err().sqlstate(),
                "22007",
                "{text}"
            );
        }
    }

    #[test]
    fn at_offset_bounds_and_stored_decode() {
        let base = PgTimeTz::utc(10 * MICROS_PER_HOUR);
        assert_eq!(
            base.at_offset(MAX_OFFSET - 1).unwrap().offset,
            (MAX_OFFSET - 1) as i32
        );
        assert_eq!(
            base.at_offset(-(MAX_OFFSET - 1)).unwrap().offset,
            -(MAX_OFFSET - 1) as i32
        );
        for bad in [
            MAX_OFFSET,
            -MAX_OFFSET,
            i64::from(i32::MIN),
            i64::from(i32::MAX),
            i64::MIN,
            i64::MAX,
        ] {
            assert_eq!(
                base.at_offset(bad).unwrap_err().sqlstate(),
                "22009",
                "{bad}"
            );
        }
        // Client binary input still rejects |offset| >= 16h, while storage decoding stays readable.
        for raw_offset in [20 * 3600, -20 * 3600, i32::MIN] {
            let t = PgTimeTz {
                micros: 0,
                offset: raw_offset,
            };
            let bytes = t.to_pg_binary();
            assert_eq!(
                PgTimeTz::from_pg_binary(bytes).unwrap_err().sqlstate(),
                "22009"
            );
            assert_eq!(PgTimeTz::from_stored(bytes), t);
        }
    }

    #[test]
    fn keys_sort_like_values() {
        let texts = [
            "00:00+15",
            "10:00+00",
            "12:00+02",
            "08:00-02",
            "24:00-15",
            "10:00:00.000001+00",
        ];
        let times = texts.map(|t| parse_timetz(t).unwrap());
        for a in times {
            for b in times {
                let key = |t: PgTimeTz| {
                    let mut out = Vec::new();
                    t.encode_sort_key(&mut out);
                    out
                };
                assert_eq!(key(a).cmp(&key(b)), a.cmp(&b), "{a:?} {b:?}");
            }
        }
        assert!(times[2] < times[1] && times[1] < times[3]);
    }
}
