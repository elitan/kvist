//! The types of columns and the values that go into them.

use crate::known::works;
use crate::random::Random;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Type {
    Int,
    BigInt,
    Numeric,
    Text,
    Bool,
    Timestamptz,
    Date,
    Time,
    Jsonb,
    Uuid,
    Inet,
    IntArray,
    TextArray,
    Mood,
    SmallInt,
    Double,
    Varchar,
    Timestamp,
    Interval,
    Bytea,
}

impl Type {
    pub const ALL: [Self; 20] = [
        Self::Int,
        Self::BigInt,
        Self::Numeric,
        Self::Text,
        Self::Bool,
        Self::Timestamptz,
        Self::Date,
        Self::Time,
        Self::Jsonb,
        Self::Uuid,
        Self::Inet,
        Self::IntArray,
        Self::TextArray,
        Self::Mood,
        Self::SmallInt,
        Self::Double,
        Self::Varchar,
        Self::Timestamp,
        Self::Interval,
        Self::Bytea,
    ];

    pub fn sql(self) -> &'static str {
        match self {
            Self::Int => "int",
            Self::BigInt => "bigint",
            // A fixed scale, so that equal values also look the same.
            Self::Numeric => "numeric(12,2)",
            Self::Text => "text",
            Self::Bool => "bool",
            Self::Timestamptz => "timestamptz",
            Self::Date => "date",
            Self::Time => "time",
            Self::Jsonb => "jsonb",
            Self::Uuid => "uuid",
            Self::Inet => "inet",
            Self::IntArray => "int[]",
            Self::TextArray => "text[]",
            Self::Mood => "mood",
            Self::SmallInt => "smallint",
            Self::Double => "double precision",
            Self::Varchar => "varchar(5)",
            Self::Timestamp => "timestamp",
            Self::Interval => "interval",
            Self::Bytea => "bytea",
        }
    }

    /// Few values, so that rows often match, and then the ones at the limits.
    fn values(self) -> (&'static [&'static str], &'static [&'static str]) {
        match self {
            Self::Int => (
                &["0", "1", "2", "3", "4", "5", "7", "-1", "-3"],
                &["2147483647", "-2147483648"],
            ),
            Self::BigInt => (
                &["0", "1", "2", "3", "5", "-1", "3000000000"],
                &["9223372036854775807", "-9223372036854775808"],
            ),
            Self::Numeric => (
                &["0.00", "1.00", "1.50", "2.00", "-0.01", "3.25"],
                &["9999999999.99", "-9999999999.99", "NaN"],
            ),
            Self::Text => (
                &["a", "A", "ab", "b", "abc", "B a", "1"],
                &["", "a%", "a_c", "å", " a ", "\\", "null", "\"q\"", "ß,x"],
            ),
            Self::Bool => (&["true", "false"], &["true"]),
            Self::Timestamptz => (
                &[
                    "2024-01-31 12:00:00+00",
                    "2024-02-29 23:59:59.999999+00",
                    "2024-03-10 00:00:00+02",
                    "1999-12-31 23:00:00-01",
                ],
                &["infinity", "-infinity", "1969-12-31 23:59:59.5+00"],
            ),
            Self::Date => (
                &["2024-01-31", "2024-02-29", "2024-03-10", "1999-12-31"],
                &["infinity", "-infinity", "0001-01-01"],
            ),
            Self::Time => (
                &["00:00:00", "12:30:00", "23:59:59.999999", "08:15:30.5"],
                &["24:00:00"],
            ),
            Self::Jsonb => (
                &[
                    "{}",
                    r#"{"k": 1}"#,
                    r#"{"k": "a", "n": null}"#,
                    "[1, 2]",
                    r#"["a", "b"]"#,
                    "1",
                    r#""a""#,
                ],
                &["null", r#"{"k": {"x": [1, null]}}"#, "[]", "true", "-0.5"],
            ),
            Self::Uuid => (
                &[
                    "00000000-0000-0000-0000-000000000001",
                    "00000000-0000-0000-0000-000000000002",
                    "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
                ],
                &["ffffffff-ffff-ffff-ffff-ffffffffffff"],
            ),
            Self::Inet => (
                &["10.0.0.1", "10.0.0.0/8", "192.168.1.5/24", "10.0.0.2"],
                &["::1", "2001:db8::/32", "0.0.0.0/0"],
            ),
            Self::IntArray => (
                &["{}", "{1}", "{1,2}", "{2,1}", "{3,1,2}"],
                &["{NULL}", "{1,NULL,3}", "{{1,2},{3,4}}"],
            ),
            Self::TextArray => (
                &["{}", "{a}", "{a,b}", "{b,a}"],
                &["{NULL}", r#"{"",a}"#, r#"{"a b","NULL"}"#, r#"{"x,y"}"#],
            ),
            Self::Mood => (&["sad", "ok", "happy"], &["ok"]),
            Self::SmallInt => (&["0", "1", "2", "3", "-1"], &["32767", "-32768"]),
            Self::Double => (
                &["0", "1", "1.5", "-2.25", "0.1", "100000"],
                &[
                    "1e300",
                    "1e-7",
                    "Infinity",
                    "-Infinity",
                    "NaN",
                    "123456789012345680",
                ],
            ),
            Self::Varchar => (&["a", "ab", "b", "abcde"], &["", "å ß", "a   "]),
            Self::Timestamp => (
                &[
                    "2024-01-31 12:00:00",
                    "2024-02-29 23:59:59.999999",
                    "1999-12-31 00:00:00",
                ],
                &["infinity", "1969-12-31 23:59:59.5"],
            ),
            // One way to write each length, as `24:00` is equal to `1 day`.
            Self::Interval => (
                &["1 day", "2 hours", "1 mon", "00:00:01.5", "-3 days"],
                &["1 year 2 mons 3 days 04:05:06", "00:00:00"],
            ),
            Self::Bytea => (&["\\x", "\\x00", "\\x61", "\\x6162"], &["\\xff00"]),
        }
    }

    /// A value as text, without quotes.
    pub fn value(self, random: &mut Random) -> &'static str {
        let (common, rare) = self.values();
        let from = if random.percent(12) { rare } else { common };
        let value = *random.pick(from);
        if (value.ends_with("infinity") && !works("infinity"))
            || (value.starts_with("{{") && !works("compare arrays of arrays"))
        {
            return common[1];
        }
        value
    }

    /// A value that PostgreSQL knows the type of.
    pub fn literal(self, random: &mut Random) -> String {
        let value = self.value(random);
        let digits = value.bytes().all(|b| b.is_ascii_digit()) && value.len() < 10;
        match self {
            Self::Int if digits => value.into(),
            Self::Bool => value.into(),
            _ => format!("'{value}'::{}", self.sql()),
        }
    }

    /// A value for a column of this type, or `NULL`.
    pub fn column_value(self, random: &mut Random, nulls: usize) -> String {
        if random.percent(nulls) {
            "NULL".into()
        } else if random.percent(50) {
            format!("'{}'", self.value(random))
        } else {
            self.literal(random)
        }
    }
}
