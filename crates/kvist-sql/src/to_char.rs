//! `to_char` for dates, intervals and numbers. This follows `formatting.c` of PostgreSQL, with the
//! names of months and days in English.

use crate::error::{SqlError, SqlResult};
use crate::format::{civil_from_days, infinity_of_micros};
use crate::interval::{MICROS_PER_HOUR, MICROS_PER_MIN, MICROS_PER_SEC, PgInterval};
use crate::numeric::{MAX_DSCALE, PgNumeric};
use crate::time_zone::{session_abbreviation, session_offset};
use crate::types::{DataType, Value};

/// `to_char(v, pattern)`. A float shows at most `float_digits` digits.
#[inline(never)]
pub(crate) fn to_char(v: &Value, pattern: &str, float_digits: u32) -> SqlResult<Value> {
    let text = match v {
        Value::Interval(iv) if pattern.is_empty() || iv.infinity().is_some() => None,
        Value::Interval(iv) => Some(date_text(&Moment::of_interval(*iv), pattern)?),
        Value::Date(_) | Value::Timestamp(_) | Value::LocalTimestamp(_) => {
            let v = match v {
                // PostgreSQL does this too.
                Value::Date(_) => v.cast_to(&DataType::Timestamptz)?,
                v => v.clone(),
            };
            let us = v.as_timestamp_us().unwrap_or(i64::MAX);
            match pattern.is_empty() || infinity_of_micros(us).is_some() {
                true => None,
                false => {
                    let zoned = matches!(v, Value::Timestamp(_));
                    Some(date_text(&Moment::of_timestamp(us, zoned), pattern)?)
                }
            }
        }
        Value::Int64(n) => Some(number_text(Number::Int(*n), pattern)?),
        Value::Numeric(n) => Some(number_text(Number::Numeric(n), pattern)?),
        Value::Float64(f) => {
            let digits = float_digits as usize;
            Some(number_text(Number::Float(*f, digits), pattern)?)
        }
        _ => {
            return Err(SqlError::Pg {
                code: "42883",
                message: format!(
                    "function to_char({}, text) does not exist",
                    v.data_type().pg_display_name()
                ),
            });
        }
    };
    Ok(text.map_or(Value::Null, Value::Text))
}

/// A part of a pattern.
enum Node<K> {
    Keyword(K),
    Char(char),
}

/// Reads what is not a keyword at the start of `rest`: one character, or a text in quotes.
/// Returns what follows.
fn literal<'a, K>(rest: &'a str, nodes: &mut Vec<Node<K>>) -> &'a str {
    if let Some(quoted) = rest.strip_prefix('"') {
        let mut chars = quoted.chars();
        while let Some(c) = chars.next() {
            let c = match c {
                '"' => break,
                '\\' => chars.next().unwrap_or('\\'),
                c => c,
            };
            nodes.push(Node::Char(c));
        }
        return chars.as_str();
    }
    let rest = match rest.starts_with("\\\"") {
        true => &rest[1..],
        false => rest,
    };
    let mut chars = rest.chars();
    nodes.extend(chars.next().map(Node::Char));
    chars.as_str()
}

/// `ST`, `ND`, `RD` or `TH` for a number.
fn ordinal(number: &str) -> &'static str {
    let mut last = number.bytes().rev();
    match (last.next(), last.next()) {
        (_, Some(b'1')) => "TH",
        (Some(b'1'), _) => "ST",
        (Some(b'2'), _) => "ND",
        (Some(b'3'), _) => "RD",
        _ => "TH",
    }
}

// ---- Dates and intervals ----

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];
const ROMAN_MONTHS: [&str; 12] = [
    "I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII",
];

/// Longer ones come before those that they start with. These also work in lower case, and the names
/// `Month`, `Mon`, `Day` and `Dy` with only a capital.
const DATE_KEYWORDS: &[&str] = &[
    "A.D.", "A.M.", "AD", "AM", "B.C.", "BC", "CC", "DAY", "DDD", "DD", "DY", "D", "FF1", "FF2",
    "FF3", "FF4", "FF5", "FF6", "FX", "HH24", "HH12", "HH", "IDDD", "ID", "IW", "IYYY", "IYY",
    "IY", "I", "J", "MI", "MM", "MONTH", "MON", "MS", "OF", "P.M.", "PM", "Q", "RM", "SSSSS",
    "SSSS", "SS", "TZH", "TZM", "TZ", "US", "WW", "W", "Y,YYY", "YYYY", "YYY", "YY", "Y",
];

#[derive(Clone, Copy, PartialEq)]
enum Case {
    Upper,
    Capital,
    Lower,
}

impl Case {
    fn apply(self, name: &str) -> String {
        match self {
            Self::Upper => name.to_ascii_uppercase(),
            Self::Capital => name.into(),
            Self::Lower => name.to_ascii_lowercase(),
        }
    }
}

struct DateKeyword {
    name: &'static str,
    case: Case,
    /// After `FM`: no spaces or zeros that fill up the width.
    fill: bool,
    /// `TM`, which also has no spaces after names.
    translated: bool,
    /// `TH` or `th` follows.
    ordinal: Option<Case>,
}

fn parse_date_pattern(pattern: &str) -> Vec<Node<DateKeyword>> {
    let mut nodes = Vec::new();
    let mut rest = pattern;
    while !rest.is_empty() {
        let (mut fill, mut translated) = (false, false);
        if let Some(prefix) = rest.get(..2) {
            match prefix {
                "FM" | "fm" => fill = true,
                "TM" | "tm" => translated = true,
                _ => {}
            }
            if fill || translated {
                rest = &rest[2..];
            }
        }
        let keyword = DATE_KEYWORDS.iter().find_map(|name| {
            let text = rest.get(..name.len())?;
            let is_capital = || {
                matches!(*name, "MONTH" | "MON" | "DAY" | "DY")
                    && text.get(..1) == name.get(..1)
                    && text[1..] == name[1..].to_ascii_lowercase()
            };
            let case = if text == *name {
                Case::Upper
            } else if is_capital() {
                Case::Capital
            } else if text == name.to_ascii_lowercase() {
                Case::Lower
            } else {
                return None;
            };
            Some((*name, case))
        });
        let Some((name, case)) = keyword else {
            rest = literal(rest, &mut nodes);
            continue;
        };
        rest = &rest[name.len()..];
        let ordinal = match rest.get(..2) {
            Some("TH") => Some(Case::Upper),
            Some("th") => Some(Case::Lower),
            _ => None,
        };
        if ordinal.is_some() || rest.starts_with("SP") {
            rest = &rest[2..];
        }
        nodes.push(Node::Keyword(DateKeyword {
            name,
            case,
            fill,
            translated,
            ordinal,
        }));
    }
    nodes
}

/// The fields of a timestamp or interval.
struct Moment {
    /// Year 0 is 1 BC.
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    minute: i64,
    second: i64,
    micros: i64,
    day_of_year: i64,
    kind: MomentKind,
    /// Seconds east of UTC.
    offset: i64,
    /// What the time zone is called, like `CET`.
    zone: String,
}

#[derive(Clone, Copy, PartialEq)]
enum MomentKind {
    Interval,
    Timestamp,
    Timestamptz,
}

impl Moment {
    fn with_time(us: i64, kind: MomentKind) -> Self {
        Self {
            year: 0,
            month: 0,
            day: 0,
            hour: us / MICROS_PER_HOUR,
            minute: us / MICROS_PER_MIN % 60,
            second: us / MICROS_PER_SEC % 60,
            micros: us % MICROS_PER_SEC,
            day_of_year: 0,
            kind,
            offset: 0,
            zone: String::new(),
        }
    }

    fn of_timestamp(us: i64, zoned: bool) -> Self {
        let kind = match zoned {
            true => MomentKind::Timestamptz,
            false => MomentKind::Timestamp,
        };
        let (offset, zone) = match zoned {
            true => (session_offset(us), session_abbreviation(us)),
            false => (0, String::new()),
        };
        let (days, time) = crate::time_zone::clock_parts(us, offset);
        let (year, month, day) = civil_from_days(days);
        let (month, day) = (i64::from(month), i64::from(day));
        Self {
            year,
            month,
            day,
            day_of_year: julian(year, month, day) - julian(year, 1, 1) + 1,
            offset,
            zone,
            ..Self::with_time(time, kind)
        }
    }

    fn of_interval(iv: PgInterval) -> Self {
        let (months, day) = (i64::from(iv.months), i64::from(iv.days));
        Self {
            year: months / 12,
            month: months % 12,
            day,
            day_of_year: months * 30 + day,
            ..Self::with_time(iv.micros, MomentKind::Interval)
        }
    }

    /// The year as it is written.
    fn shown_year(&self, year: i64) -> i64 {
        match self.kind {
            MomentKind::Interval => year,
            _ if year <= 0 => 1 - year,
            _ => year,
        }
    }

    fn day_of_week(&self) -> i64 {
        (julian(self.year, self.month, self.day) + 1).rem_euclid(7)
    }

    /// The ISO year, its week and the day in it.
    fn iso(&self) -> (i64, i64, i64) {
        let day = julian(self.year, self.month, self.day);
        let mut year = self.year;
        let mut start = iso_year_start(year);
        if day < start {
            year -= 1;
            start = iso_year_start(year);
        } else if day >= iso_year_start(year + 1) {
            year += 1;
            start = iso_year_start(year);
        }
        (year, (day - start) / 7 + 1, day - start + 1)
    }
}

/// The Julian day of a date, also for the months and days of intervals, which can be out of range.
fn julian(year: i64, month: i64, day: i64) -> i64 {
    let (month, year) = match month > 2 {
        true => (month + 1, year + 4800),
        false => (month + 13, year + 4799),
    };
    let century = year / 100;
    year * 365 - 32_167 + year / 4 - century + century / 4 + 7834 * month / 256 + day
}

/// The Monday of week 1, which has January 4th.
fn iso_year_start(year: i64) -> i64 {
    let day4 = julian(year, 1, 4);
    day4 - day4.rem_euclid(7)
}

fn date_text(t: &Moment, pattern: &str) -> SqlResult<String> {
    let mut out = String::new();
    for node in parse_date_pattern(pattern) {
        match node {
            Node::Char(c) => out.push(c),
            Node::Keyword(k) => write_date(t, &k, &mut out)?,
        }
    }
    Ok(out)
}

fn write_date(t: &Moment, k: &DateKeyword, out: &mut String) -> SqlResult<()> {
    let is_interval = t.kind == MomentKind::Interval;
    let is_name = matches!(
        k.name,
        "A.D." | "AD" | "B.C." | "BC" | "MONTH" | "MON" | "DAY" | "DY"
    );
    let is_date_only = matches!(k.name, "D" | "ID" | "TZ" | "TZH" | "TZM" | "OF");
    if is_interval && (is_name || is_date_only) {
        return Err(SqlError::Pg {
            code: "22007",
            message: "invalid format specification for an interval value".into(),
        }
        .with_hint("Intervals are not tied to specific calendar dates."));
    }
    // Fills up to `width`, with one more for the sign.
    let padded = |n: i64, width: usize| match k.fill {
        true => n.to_string(),
        false => format!("{n:0width$}", width = width + usize::from(n < 0)),
    };
    // Fills up to `width`, with the sign inside of it.
    let fixed = |n: i64, width: usize| match k.fill {
        true => n.to_string(),
        false => format!("{n:0width$}"),
    };
    let name = |name: &str, width: usize| {
        let width = if k.fill || k.translated { 0 } else { width };
        format!("{:width$}", k.case.apply(name))
    };
    let year = t.shown_year(t.year);
    let iso_year = t.shown_year(t.iso().0);
    let sign = if t.offset < 0 { '-' } else { '+' };
    let (hours, minutes) = (t.offset.abs() / 3600, t.offset.abs() / 60 % 60);
    let month_name = || (t.month != 0).then(|| MONTHS[t.month as usize - 1]);
    let text = match k.name {
        "A.M." | "P.M." => k
            .case
            .apply(match t.hour.rem_euclid(24) >= 12 && t.hour >= 0 {
                true => "P.M.",
                false => "A.M.",
            }),
        "AM" | "PM" => k
            .case
            .apply(match t.hour.rem_euclid(24) >= 12 && t.hour >= 0 {
                true => "PM",
                false => "AM",
            }),
        "A.D." | "B.C." => k.case.apply(if t.year <= 0 { "B.C." } else { "A.D." }),
        "AD" | "BC" => k.case.apply(if t.year <= 0 { "BC" } else { "AD" }),
        "TZ" if k.case == Case::Lower => t.zone.to_ascii_lowercase(),
        "TZ" => t.zone.clone(),
        "FX" => String::new(),
        "TZH" => format!("{sign}{hours:02}"),
        "TZM" => format!("{minutes:02}"),
        "OF" => {
            let hours = match k.fill {
                true => hours.to_string(),
                false => format!("{hours:02}"),
            };
            match t.offset % 3600 {
                0 => format!("{sign}{hours}"),
                _ => format!("{sign}{hours}:{minutes:02}"),
            }
        }
        "MONTH" => month_name().map_or(String::new(), |m| name(m, 9)),
        "MON" => month_name().map_or(String::new(), |m| k.case.apply(&m[..3])),
        "DAY" => name(DAYS[t.day_of_week() as usize], 9),
        "DY" => k.case.apply(&DAYS[t.day_of_week() as usize][..3]),
        "RM" => {
            // Months of negative intervals count back from December.
            let month = match (t.month, t.year) {
                (0, 0) => return Ok(()),
                (0, 1..) => 12,
                (0, _) => 1,
                (m, _) if m < 0 => 13 + m,
                (m, _) => m,
            };
            let width = if k.fill { 0 } else { 4 };
            format!("{:width$}", k.case.apply(ROMAN_MONTHS[month as usize - 1]))
        }
        number => {
            let mut text = match number {
                "HH" | "HH12" => {
                    let hour = if t.hour % 12 == 0 { 12 } else { t.hour % 12 };
                    let width = if t.hour < 0 { 3 } else { 2 };
                    fixed(hour, width)
                }
                "HH24" => padded(t.hour, 2),
                "MI" => padded(t.minute, 2),
                "SS" => padded(t.second, 2),
                "FF1" => format!("{:01}", t.micros / 100_000),
                "FF2" => format!("{:02}", t.micros / 10_000),
                "MS" | "FF3" => format!("{:03}", t.micros / 1_000),
                "FF4" => format!("{:04}", t.micros / 100),
                "FF5" => format!("{:05}", t.micros / 10),
                "US" | "FF6" => format!("{:06}", t.micros),
                "SSSS" | "SSSSS" => (t.hour * 3600 + t.minute * 60 + t.second).to_string(),
                "MM" => padded(t.month, 2),
                "DDD" => fixed(t.day_of_year, 3),
                "IDDD" => fixed(t.iso().2, 3),
                "DD" => fixed(t.day, 2),
                "D" => (t.day_of_week() + 1).to_string(),
                "ID" => match t.day_of_week() {
                    0 => 7.to_string(),
                    day => day.to_string(),
                },
                "WW" => fixed((t.day_of_year - 1) / 7 + 1, 2),
                "IW" => fixed(t.iso().1, 2),
                "W" => ((t.day - 1) / 7 + 1).to_string(),
                "Q" if t.month == 0 => return Ok(()),
                "Q" => ((t.month - 1) / 3 + 1).to_string(),
                "CC" => {
                    let century = match t.year {
                        y if is_interval => y / 100,
                        y if y > 0 => (y - 1) / 100 + 1,
                        y => y / 100 - 1,
                    };
                    padded(century, 2)
                }
                "Y,YYY" => {
                    let thousands = year / 1000;
                    format!("{thousands},{:03}", year - thousands * 1000)
                }
                "YYYY" => padded(year, 4),
                "YYY" => padded(year % 1000, 3),
                "YY" => padded(year % 100, 2),
                "Y" => (year % 10).to_string(),
                // The sign of the year decides about their width, not their own.
                "IYYY" => fixed(iso_year, 4 + usize::from(year < 0)),
                "IYY" => fixed(iso_year % 1000, 3 + usize::from(year < 0)),
                "IY" => fixed(iso_year % 100, 2 + usize::from(year < 0)),
                "I" => (iso_year % 10).to_string(),
                // `J`
                _ => julian(t.year, t.month, t.day).to_string(),
            };
            if let Some(case) = k.ordinal {
                text.push_str(&case.apply(ordinal(&text)));
            }
            text
        }
    };
    out.push_str(&text);
    Ok(())
}

// ---- Numbers ----

#[derive(Clone, Copy)]
enum Number<'a> {
    Int(i64),
    Numeric(&'a PgNumeric),
    /// With the number of digits that it shows.
    Float(f64, usize),
}

/// Longer ones come before those that they start with. These also work in lower case.
const NUMBER_KEYWORDS: &[&str] = &[
    ",", ".", "0", "9", "B", "C", "D", "EEEE", "FM", "G", "L", "MI", "PL", "PR", "RN", "SG", "SP",
    "S", "TH", "V",
];

type NumberNode = Node<(&'static str, Case)>;

/// Where the sign of an `S` goes.
#[derive(Clone, Copy, PartialEq)]
enum SignPlace {
    Before,
    After,
}

/// What a pattern says about the number.
#[derive(Default)]
struct NumberPattern {
    /// Digits before and after the point.
    pre: usize,
    post: usize,
    /// Digits after `V`.
    multi: usize,
    /// Digits before the first `0`, and up to the last one.
    zero_start: Option<usize>,
    zero_end: usize,
    sign: Option<SignPlace>,
    /// Digits before the `S`.
    pre_sign: usize,
    fill: bool,
    decimal: bool,
    minus: bool,
    plus: bool,
    brackets: bool,
    roman: bool,
    shifts: bool,
    scientific: bool,
    blank: bool,
}

fn pattern_error(message: &str) -> SqlError {
    SqlError::Pg {
        code: "42601",
        message: message.into(),
    }
}

impl NumberPattern {
    fn parse(pattern: &str) -> SqlResult<(Self, Vec<NumberNode>)> {
        let mut found = Self::default();
        let mut nodes = Vec::new();
        let mut rest = pattern;
        while !rest.is_empty() {
            let keyword = NUMBER_KEYWORDS.iter().find_map(|name| {
                let case = match rest.get(..name.len())? {
                    text if text == *name => Case::Upper,
                    text if text == name.to_ascii_lowercase() => Case::Lower,
                    _ => return None,
                };
                Some((*name, case))
            });
            let Some((name, case)) = keyword else {
                rest = literal(rest, &mut nodes);
                continue;
            };
            found.add(name)?;
            nodes.push(Node::Keyword((name, case)));
            rest = &rest[name.len()..];
        }
        let is_plain = found.sign.is_none()
            && !(found.decimal
                || found.minus
                || found.plus
                || found.brackets
                || found.shifts
                || found.scientific
                || found.blank
                || found.zero_start.is_some());
        if found.roman && !is_plain {
            return Err(pattern_error("\"RN\" is incompatible with other formats")
                .with_detail("\"RN\" may only be used together with \"FM\"."));
        }
        Ok((found, nodes))
    }

    fn add(&mut self, name: &str) -> SqlResult<()> {
        if self.scientific && name != "EEEE" {
            return Err(pattern_error("\"EEEE\" must be the last pattern used"));
        }
        match name {
            "9" | "0" if self.brackets => {
                let message = format!("\"{name}\" must be ahead of \"PR\"");
                return Err(pattern_error(&message));
            }
            "9" if self.shifts => self.multi += 1,
            "9" if self.decimal => self.post += 1,
            "9" => self.pre += 1,
            "0" => {
                if self.decimal {
                    self.post += 1;
                } else {
                    self.zero_start.get_or_insert(self.pre);
                    self.pre += 1;
                }
                self.zero_end = self.pre + self.post;
            }
            "B" => self.blank |= self.pre == 0 && self.post == 0 && self.zero_start.is_none(),
            "D" | "." => {
                if self.decimal {
                    return Err(pattern_error("multiple decimal points"));
                }
                if self.shifts {
                    return Err(pattern_error("cannot use \"V\" and decimal point together"));
                }
                self.decimal = true;
            }
            "FM" => self.fill = true,
            "S" => {
                if self.sign.is_some() {
                    return Err(pattern_error("cannot use \"S\" twice"));
                }
                if self.plus || self.minus || self.brackets {
                    return Err(pattern_error(
                        "cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together",
                    ));
                }
                self.pre_sign = self.pre;
                self.sign = Some(match self.decimal {
                    true => SignPlace::After,
                    false => SignPlace::Before,
                });
            }
            "MI" | "PL" | "SG" => {
                if self.sign.is_some() {
                    let message = format!("cannot use \"S\" and \"{name}\" together");
                    return Err(pattern_error(&message));
                }
                self.minus |= name != "PL";
                self.plus |= name != "MI";
            }
            "PR" => {
                if self.sign.is_some() || self.plus || self.minus {
                    return Err(pattern_error(
                        "cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together",
                    ));
                }
                self.brackets = true;
            }
            "RN" => {
                if self.roman {
                    return Err(pattern_error("cannot use \"RN\" twice"));
                }
                self.roman = true;
            }
            "V" => {
                if self.decimal {
                    return Err(pattern_error("cannot use \"V\" and decimal point together"));
                }
                self.shifts = true;
            }
            "EEEE" => {
                if self.scientific {
                    return Err(pattern_error("cannot use \"EEEE\" twice"));
                }
                let others = self.blank
                    || self.fill
                    || self.sign.is_some()
                    || self.brackets
                    || self.minus
                    || self.plus
                    || self.roman
                    || self.shifts;
                if others {
                    return Err(
                        pattern_error("\"EEEE\" is incompatible with other formats").with_detail(
                            "\"EEEE\" may only be used together with digit and decimal point patterns.",
                        ),
                    );
                }
                self.scientific = true;
            }
            _ => {}
        }
        Ok(())
    }
}

/// The most characters of a Roman number below 4000.
const ROMAN_WIDTH: usize = 15;

fn roman(n: Option<i64>) -> String {
    let Some(mut n) = n.filter(|n| (1..4000).contains(n)) else {
        return "#".repeat(ROMAN_WIDTH);
    };
    let mut out = String::new();
    for (value, digits) in [
        (1000, "M"),
        (900, "CM"),
        (500, "D"),
        (400, "CD"),
        (100, "C"),
        (90, "XC"),
        (50, "L"),
        (40, "XL"),
        (10, "X"),
        (9, "IX"),
        (5, "V"),
        (4, "IV"),
        (1, "I"),
    ] {
        while n >= value {
            out.push_str(digits);
            n -= value;
        }
    }
    out
}

/// `1.5e+03`, with a space in the place of a plus.
fn scientific_text(number: Number, pattern: &NumberPattern) -> SqlResult<String> {
    // More digits than any number has. The others are zeros.
    let post = pattern.post.min(MAX_DSCALE.into());
    let zeros = "0".repeat(pattern.post - post);
    let of_float = |f: f64| {
        let text = format!("{f:.post$e}");
        let (digits, exponent) = text.split_once('e').unwrap_or((&text, "0"));
        let exponent: i32 = exponent.parse().unwrap_or_default();
        let space = if f.is_sign_negative() { "" } else { " " };
        format!("{space}{digits}{zeros}e{exponent:+03}")
    };
    let is_finite = match number {
        Number::Int(_) => true,
        Number::Numeric(n) => n.is_finite(),
        Number::Float(f, _) => f.is_finite(),
    };
    if !is_finite {
        let after = "#".repeat(pattern.post + 4);
        return Ok(format!(" {}.{after}", "#".repeat(pattern.pre)));
    }
    let n = match number {
        Number::Float(f, _) => return Ok(of_float(f)),
        Number::Int(n) => return Ok(of_float(n as f64)),
        Number::Numeric(n) => n,
    };
    let mut exponent = 0;
    if !n.is_zero() {
        let digits = n.digits.first().map_or(1, |d| d.to_string().len() as i32);
        exponent = i32::from(n.weight) * 4 + digits - 1;
    }
    let unit = PgNumeric::parse(&format!("1e{exponent}"))?;
    // The digits are not shifted again if this rounds up to 10.
    let digits = n.div_with_scale(&unit, post as u16)?;
    let space = if n.neg { "" } else { " " };
    let digits = digits.to_pg_text();
    Ok(format!("{space}{digits}{zeros}e{exponent:+03}"))
}

fn number_text(number: Number, pattern: &str) -> SqlResult<String> {
    let (mut pattern, nodes) = NumberPattern::parse(pattern)?;
    if pattern.scientific {
        return scientific_text(number, &pattern);
    }
    if pattern.roman {
        let whole = match number {
            Number::Int(n) => Some(n),
            Number::Numeric(n) => n.to_i64().ok(),
            Number::Float(f, _) => f.is_finite().then(|| f.round_ties_even() as i64),
        };
        let digits = roman(whole);
        pattern = NumberPattern {
            fill: pattern.fill,
            roman: true,
            ..NumberPattern::default()
        };
        return Writer::new(&pattern, '+', &digits, 0).write(&nodes);
    }
    if pattern.shifts {
        pattern.pre += pattern.multi;
    }
    let text = match number {
        Number::Float(f, digits) => {
            let f = f * 10f64.powi(pattern.multi as i32);
            // No more digits than the type has.
            let whole = plain_float(f.abs(), 0).len();
            pattern.post = pattern.post.min(digits.saturating_sub(whole));
            plain_float(f, pattern.post)
        }
        Number::Int(_) | Number::Numeric(_) => {
            let n = match number {
                Number::Numeric(n) => n.clone(),
                Number::Int(n) => PgNumeric::from_i64(n),
                Number::Float(..) => unreachable!(),
            };
            let n = match pattern.multi {
                0 => n,
                multi => n.mul(&PgNumeric::parse(&format!("1e{multi}"))?)?,
            };
            n.round(pattern.post as i32)?.to_pg_text()
        }
    };
    let (sign, digits) = match text.strip_prefix('-') {
        Some(digits) => ('-', digits.to_string()),
        None => ('+', text),
    };
    let whole = digits.find('.').unwrap_or(digits.len());
    let digits = match whole > pattern.pre {
        // It does not fit.
        true => format!("{}.{}", "#".repeat(pattern.pre), "#".repeat(pattern.post)),
        false => digits,
    };
    let spaces = pattern.pre.saturating_sub(whole);
    Writer::new(&pattern, sign, &digits, spaces).write(&nodes)
}

fn plain_float(f: f64, digits: usize) -> String {
    if f.is_finite() {
        format!("{f:.digits$}")
    } else {
        Value::Float64(f)
            .cast_to(&DataType::Text)
            .map_or(String::new(), |v| v.to_pg_text())
    }
}

/// `NUMProc` of PostgreSQL: writes a number into its pattern.
struct Writer<'a> {
    pattern: &'a NumberPattern,
    sign: char,
    sign_place: Option<SignPlace>,
    brackets: bool,
    sign_wrote: bool,
    /// The digits with their point.
    number: Vec<char>,
    /// The next one of them.
    next: usize,
    /// Digits of the pattern in front of the number.
    spaces: usize,
    /// How many digits of the pattern were there.
    current: usize,
    count: usize,
    /// The last digit to write, with `FM`.
    last: Option<usize>,
    /// If the last thing was a digit.
    in_number: bool,
    out: String,
}

impl<'a> Writer<'a> {
    fn new(pattern: &'a NumberPattern, sign: char, number: &str, spaces: usize) -> Self {
        let number: Vec<char> = number.chars().collect();
        let mut brackets = pattern.brackets;
        let mut sign_place = pattern.sign;
        let sign_wrote = if pattern.plus || pattern.minus {
            pattern.minus
        } else {
            if sign != '-' && pattern.fill {
                brackets = false;
            }
            if sign_place == Some(SignPlace::Before) && pattern.pre == pattern.pre_sign {
                sign_place = Some(SignPlace::After);
            }
            sign == '+' && pattern.fill && sign_place.is_none()
        };
        let mut last = None;
        if pattern.fill && pattern.decimal {
            let point = number.iter().position(|c| *c == '.');
            last = point.map(|point| {
                let digit = number.iter().rposition(|c| *c != '0');
                let last = digit.map_or(point, |digit| digit.max(point));
                // Zeros that the pattern asks for stay.
                match pattern.zero_end > spaces {
                    true => last.max((number.len() - 1).min(pattern.zero_end - spaces)),
                    false => last,
                }
            });
        }
        let count = pattern.pre + pattern.post + usize::from(!sign_wrote && spaces == 0);
        Self {
            pattern,
            sign,
            sign_place,
            brackets,
            sign_wrote,
            number,
            next: 0,
            spaces,
            current: 0,
            count: count.saturating_sub(1),
            last,
            in_number: false,
            out: String::new(),
        }
    }

    fn write(mut self, nodes: &[NumberNode]) -> SqlResult<String> {
        let fill = self.pattern.fill;
        for node in nodes {
            let (name, case) = match node {
                Node::Char(c) => {
                    self.out.push(*c);
                    continue;
                }
                Node::Keyword(k) => *k,
            };
            // What stands there if there is no need for it.
            let blank = if fill { "" } else { " " };
            match name {
                "9" | "0" | "." | "D" if self.pattern.roman => {}
                "9" | "0" | "." | "D" => self.digit(name),
                "," | "G" => self.out.push_str(if self.in_number { "," } else { blank }),
                "L" => self.out.push(' '),
                "MI" => self
                    .out
                    .push_str(if self.sign == '-' { "-" } else { blank }),
                "PL" => self
                    .out
                    .push_str(if self.sign == '+' { "+" } else { blank }),
                "SG" => self.out.push(self.sign),
                "RN" => {
                    let digits: String = self.number.iter().collect();
                    let digits = match case {
                        Case::Lower => digits.to_lowercase(),
                        _ => digits,
                    };
                    let width = if fill { 0 } else { ROMAN_WIDTH };
                    self.out.push_str(&format!("{digits:>width$}"));
                }
                "TH" => {
                    let has_none = self.pattern.roman
                        || self.number.first() == Some(&'#')
                        || self.sign == '-'
                        || self.pattern.decimal;
                    if !has_none {
                        let digits: String = self.number.iter().collect();
                        if !digits.ends_with(|c: char| c.is_ascii_digit()) {
                            return Err(SqlError::Pg {
                                code: "22P02",
                                message: format!("\"{digits}\" is not a number"),
                            });
                        }
                        self.out.push_str(&case.apply(ordinal(&digits)));
                    }
                }
                _ => {}
            }
        }
        // PostgreSQL stops at the first digit that a float does not have.
        if let Some(end) = self.out.find('\0') {
            self.out.truncate(end);
        }
        Ok(self.out)
    }

    /// The point is at the last digit to write, so there is nothing after it.
    fn ends_at_point(&self) -> bool {
        self.last.is_some_and(|last| self.number[last] == '.')
    }

    fn digit(&mut self, name: &str) {
        let zero_start = self.pattern.zero_start;
        let fill = self.pattern.fill;
        // `0.1` with `9.9` is ` .1`.
        let before_point = zero_start.is_none()
            && self.next == 0
            && self.number.first() == Some(&'0')
            && self.pattern.post != 0;
        self.in_number = false;
        if !self.sign_wrote
            && (self.current >= self.spaces || zero_start == Some(self.current))
            && (!before_point || self.ends_at_point())
        {
            self.first_sign();
        }
        if self.current < self.spaces {
            if zero_start.is_some_and(|start| start <= self.current) {
                self.out.push('0');
                self.in_number = true;
            } else if !fill {
                self.out.push(' ');
            }
        } else {
            let digit = self.number.get(self.next).copied();
            if digit == Some('.') {
                if fill || !self.ends_at_point() {
                    self.out.push('.');
                }
            } else if self.last.is_some_and(|last| self.next > last) && name != "0" {
                // A zero at the end.
            } else if before_point {
                if !fill {
                    self.out.push(' ');
                } else if self.ends_at_point() {
                    self.out.push('0');
                }
            } else {
                self.out.push(digit.unwrap_or('\0'));
                self.in_number = true;
            }
            self.next += usize::from(digit.is_some());
        }
        let mut end =
            self.count + usize::from(self.spaces != 0) + usize::from(self.pattern.decimal);
        if self.last == Some(self.next) {
            end = self.current;
        }
        if self.current + 1 == end {
            if self.sign_wrote && self.brackets {
                self.out.push(if self.sign == '+' { ' ' } else { '>' });
            } else if self.sign_place == Some(SignPlace::After) {
                self.out.push(self.sign);
            }
        }
        self.current += 1;
    }

    /// The sign in front of the first digit.
    fn first_sign(&mut self) {
        match self.sign_place {
            Some(SignPlace::Before) => self.out.push(self.sign),
            // It comes last.
            Some(SignPlace::After) => return,
            None if self.brackets => self.out.push(if self.sign == '+' { ' ' } else { '<' }),
            None if self.sign == '-' => self.out.push('-'),
            None if !self.pattern.fill => self.out.push(' '),
            None => {}
        }
        self.sign_wrote = true;
    }
}
