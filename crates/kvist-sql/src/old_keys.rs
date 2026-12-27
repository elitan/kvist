//! Keys that older versions wrote for values that have another key now.
//!
//! The first version stored `NUMERIC` as floats and `INTERVAL` as text, and later ones added real
//! ones to the same keys and indexes. Older versions also had other keys for `-0.0` than for `0.0`,
//! and for every kind of NaN. No version writes such keys any more.
//!
//! A lookup reads the other keys of its values too, and compares what it finds.

use std::collections::{BTreeMap, HashMap};
use std::ops::Range;

use kvist_store::next_prefix;

use crate::catalog::{INDEX_PREFIX_LEN, KvView};
use crate::error::{SqlError, SqlResult};
use crate::interval::PgInterval;
use crate::numeric::PgNumeric;
use crate::types::{DataType, Value, encode_sort_key, sort_key_value_len};

/// What `encode_sort_key` starts with.
pub(crate) const FLOAT: u8 = 0x03;
pub(crate) const TEXT: u8 = 0x04;
/// Arrays, rows, and all types without a tag of their own.
const OTHER: u8 = 0x09;
pub(crate) const NUMERIC: u8 = 0x0A;
pub(crate) const INTERVAL: u8 = 0x0B;
const NULL: u8 = 0xFF;

type KeyRange = (Vec<u8>, Vec<u8>);
type Entry = (Vec<u8>, Vec<u8>);

/// Keys of `-0.0`, and of NaNs that are not the one that is used now. The ends are not included.
const NEGATIVE_ZERO: (u64, u64) = (0x7FFF_FFFF_FFFF_FFFF, 0x8000_0000_0000_0000);
const ODD_NANS: [(u64, u64); 2] = [
    (0, 0x000F_FFFF_FFFF_FFFF),
    (0xFFF0_0000_0000_0001, 0xFFF8_0000_0000_0000),
];
/// All after it are NaNs too.
const NAN: u64 = 0xFFF8_0000_0000_0000;

fn float_key(bits: u64) -> Vec<u8> {
    [&[FLOAT][..], &bits.to_be_bytes()].concat()
}

/// Where keys can be that do not belong to a column whose values start with `tag`. `before` is the
/// key up to the column.
pub(crate) fn odd_ranges(before: &[u8], tag: u8) -> Vec<KeyRange> {
    let at = |rest: &[u8]| [before, rest].concat();
    let float = |bits: u64| at(&float_key(bits));
    let [low, high] = ODD_NANS;
    match tag {
        FLOAT => vec![
            (at(&[]), float(low.1)),
            (float(NEGATIVE_ZERO.0), float(NEGATIVE_ZERO.1)),
            (float(high.0), float(high.1)),
            (float(NAN + 1), at(&[NULL])),
        ],
        TEXT | NUMERIC | INTERVAL => {
            vec![(at(&[]), at(&[tag])), (at(&[tag + 1]), at(&[NULL]))]
        }
        _ => Vec::new(),
    }
}

/// Can the row of this index entry have other values now? `row_key` is the end of the entry. When a
/// `-0.0` was replaced, older versions left its entry behind.
pub(crate) fn may_be_left_over(entry: &[u8], row_key: &[u8]) -> bool {
    let is_odd = |bits: u64| {
        let [low, high] = ODD_NANS;
        let mut ranges = [NEGATIVE_ZERO, low, high].into_iter();
        bits > NAN || ranges.any(|(from, to)| (from..to).contains(&bits))
    };
    let values = entry.len() - row_key.len();
    let mut key = entry.get(INDEX_PREFIX_LEN..values).unwrap_or_default();
    while let Some(&tag) = key.first() {
        let Some((value, rest)) = sort_key_value_len(key).and_then(|n| key.split_at_checked(n))
        else {
            return true;
        };
        match (tag, value[1..].try_into()) {
            (FLOAT, Ok(bits)) if is_odd(u64::from_be_bytes(bits)) => return true,
            // The floats of arrays and rows are not easy to see.
            (OTHER, _) => return true,
            _ => key = rest,
        }
    }
    false
}

/// All entries in the [`odd_ranges`].
pub(crate) fn odd_entries(view: &dyn KvView, before: &[u8], tag: u8) -> SqlResult<Vec<Entry>> {
    read(view, odd_ranges(before, tag))
}

/// Is there an entry in the [`odd_ranges`]?
pub(crate) fn has_odd_keys(view: &dyn KvView, before: &[u8], tag: u8) -> SqlResult<bool> {
    for (from, to) in odd_ranges(before, tag) {
        if !view
            .kv_range_limit(Some(&from), Some(&to), Some(1))?
            .is_empty()
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn read(view: &dyn KvView, ranges: Vec<KeyRange>) -> SqlResult<Vec<Entry>> {
    let mut found = Vec::new();
    for (from, to) in ranges {
        found.extend(view.kv_range_limit(Some(&from), Some(&to), None)?);
    }
    Ok(found)
}

/// The tag of the other type that the values of a column can have.
fn other_tag(tag: u8) -> Option<u8> {
    Some(match tag {
        FLOAT => NUMERIC,
        NUMERIC => FLOAT,
        TEXT => INTERVAL,
        INTERVAL => TEXT,
        _ => return None,
    })
}

fn sort_key(value: Value) -> Vec<u8> {
    let mut key = Vec::new();
    encode_sort_key(&[value], &mut key);
    key
}

/// The number of a key. `None` if it is of another type.
fn float_of(key: &[u8]) -> Option<f64> {
    match key.split_first()? {
        (&FLOAT, bits) => {
            let bits = u64::from_be_bytes(bits.try_into().ok()?);
            let is_positive = bits >> 63 == 1;
            Some(f64::from_bits(if is_positive {
                bits ^ 1 << 63
            } else {
                !bits
            }))
        }
        (&NUMERIC, digits) => Some(PgNumeric::from_sort_key(digits)?.to_f64()),
        _ => None,
    }
}

/// Where other keys of the same type are for `0` and NaN.
fn other_floats(f: f64) -> Vec<KeyRange> {
    let range = |(from, to)| (float_key(from), float_key(to));
    match f {
        0.0 => vec![range(NEGATIVE_ZERO)],
        f if f.is_nan() => {
            let mut found = ODD_NANS.map(range).to_vec();
            found.push((float_key(NAN + 1), vec![FLOAT + 1]));
            found
        }
        _ => Vec::new(),
    }
}

/// The key of the interval that a text stands for.
fn interval_of(text_key: &[u8]) -> Option<Vec<u8>> {
    // Bytes that are 0 have a mark after them, and two are at the end.
    let text = text_key.strip_prefix(&[TEXT])?.strip_suffix(&[0, 0])?;
    let interval = PgInterval::parse(std::str::from_utf8(text).ok()?).ok()?;
    Some(sort_key(Value::Interval(interval)))
}

/// Where the keys of the [`other_tag`] are that can stand for the same value as `key`, and maybe
/// some of other values. `None` if there are none, or for an interval, see [`OtherType::Texts`].
fn keys_of_other_type(key: &[u8]) -> Option<KeyRange> {
    let (from, last) = match key.split_first()? {
        // All numbers that are rounded to this float are between these.
        (&FLOAT, _) => {
            let f = float_of(key)?;
            let numeric = |f| Some(sort_key(Value::Numeric(PgNumeric::from_f64(f).ok()?)));
            (numeric(f.next_down())?, numeric(f.next_up())?)
        }
        (&NUMERIC, _) => {
            let key = sort_key(Value::Float64(float_of(key)?));
            (key.clone(), key)
        }
        (&TEXT, _) => {
            let key = interval_of(key)?;
            (key.clone(), key)
        }
        _ => return None,
    };
    Some((from, next_prefix(&last)?))
}

/// A key that is the same for equal values, whichever of the two types they have. Texts for the same
/// interval have the same one too, although they differ.
pub(crate) fn common_key<'a>(columns: impl Iterator<Item = (&'a Value, &'a DataType)>) -> Vec<u8> {
    let mut key = Vec::new();
    for (v, dt) in columns {
        let common = match (v, dt) {
            (Value::Numeric(n), DataType::Float8) => Some(Value::Float64(n.to_f64())),
            (Value::Text(t), DataType::Interval | DataType::Text) => {
                PgInterval::parse(t).ok().map(Value::Interval)
            }
            _ => None,
        };
        encode_sort_key(std::slice::from_ref(common.as_ref().unwrap_or(v)), &mut key);
    }
    key
}

/// Did the first version store `v` in a column that has the type `dt` now, or the other way around?
pub(crate) fn is_other_type(v: &Value, dt: &DataType) -> bool {
    matches!(
        (v, dt),
        (Value::Float64(_), DataType::Numeric)
            | (Value::Numeric(_), DataType::Float8)
            | (Value::Text(_), DataType::Interval)
            | (Value::Interval(_), DataType::Text)
    )
}

/// May the text in this key be an interval? Those start with a number, or with `P` and a number.
/// This is quick, as most texts are something else.
fn may_be_interval(text: &[u8]) -> bool {
    let is_number = |b: u8| b.is_ascii_digit() || b == b'.';
    let start = text
        .iter()
        .position(|&b| b >= 0x80 || b.is_ascii_alphanumeric() || b == b'.');
    match start.map(|i| &text[i..]) {
        Some([b'P', next, ..]) => is_number(*next) || matches!(next, b'-' | b'T'),
        Some([first, ..]) => is_number(*first) || *first >= 0x80,
        _ => false,
    }
}

/// Reads the other keys of the values in one or several keys. What it finds holds until something
/// adds keys of the other type, and entries may be gone by then.
#[derive(Default)]
pub(crate) struct OddKeys {
    /// By the key up to a column and the tag of the other type.
    starts: BTreeMap<Vec<u8>, OtherType>,
    /// The one to look for, kept so that each does not take new memory.
    start: Vec<u8>,
}

/// Which keys of the other type a column has.
enum OtherType {
    None,
    Some,
    /// Many texts can be the same interval, so this has all of them by the key of their interval.
    Texts(HashMap<Vec<u8>, Vec<Entry>>),
}

/// How many different starts to remember.
const MAX_STARTS: usize = 10_000;

impl OddKeys {
    /// All entries with another key for the same values as `key`, and maybe some with other values.
    /// The values begin at `start`.
    pub fn next_to(
        &mut self,
        view: &dyn KvView,
        key: &[u8],
        start: usize,
    ) -> SqlResult<Vec<Entry>> {
        let mut found = Vec::new();
        let mut at = start;
        while at < key.len() {
            let len = sort_key_value_len(&key[at..])
                .ok_or_else(|| SqlError::internal("corrupt lookup key"))?;
            let (before, value) = (&key[..at], &key[at..at + len]);
            if let Some(tag) = other_tag(value[0])
                && (value[0] != TEXT || may_be_interval(&value[1..]))
            {
                self.read(view, before, value, tag, &mut found)?;
            }
            at += len;
        }
        Ok(found)
    }

    /// Is there any key of the other type next to one of the `values` in `key`?
    pub fn has_other_type(
        &mut self,
        view: &dyn KvView,
        key: &[u8],
        values: Range<usize>,
    ) -> SqlResult<bool> {
        let mut at = values.start;
        while at < values.end {
            if let Some(tag) = other_tag(key[at])
                && !matches!(self.after(view, &key[..at], tag)?, OtherType::None)
            {
                return Ok(true);
            }
            at += sort_key_value_len(&key[at..])
                .ok_or_else(|| SqlError::internal("corrupt index key"))?;
        }
        Ok(false)
    }

    /// Which keys there are after `before` and a tag.
    fn after(&mut self, view: &dyn KvView, before: &[u8], tag: u8) -> SqlResult<&OtherType> {
        self.start.clear();
        self.start.extend_from_slice(before);
        self.start.push(tag);
        if !self.starts.contains_key(&self.start) {
            if self.starts.len() >= MAX_STARTS {
                self.starts.clear();
            }
            let other = other_type(view, &self.start)?;
            self.starts.insert(self.start.clone(), other);
        }
        Ok(&self.starts[&self.start])
    }

    fn read(
        &mut self,
        view: &dyn KvView,
        before: &[u8],
        value: &[u8],
        other_tag: u8,
        found: &mut Vec<Entry>,
    ) -> SqlResult<()> {
        let other = self.after(view, before, other_tag)?;
        let after = |(from, to): KeyRange| ([before, &from].concat(), [before, &to].concat());
        if value[0] == FLOAT || matches!(other, OtherType::Some) {
            let floats = float_of(value).map(other_floats).unwrap_or_default();
            found.extend(read(view, floats.into_iter().map(after).collect())?);
        }
        match other {
            OtherType::None => {}
            OtherType::Some => {
                let range = keys_of_other_type(value).map(after);
                found.extend(read(view, range.into_iter().collect())?);
            }
            OtherType::Texts(texts) => {
                found.extend(texts.get(value).into_iter().flatten().cloned())
            }
        }
        Ok(())
    }
}

/// What is there after `start`, which ends with a tag.
fn other_type(view: &dyn KvView, start: &[u8]) -> SqlResult<OtherType> {
    let is_text = start.last() == Some(&TEXT);
    let limit = (!is_text).then_some(1);
    let entries = view.kv_range_limit(Some(start), next_prefix(start).as_deref(), limit)?;
    if entries.is_empty() {
        return Ok(OtherType::None);
    }
    if !is_text {
        return Ok(OtherType::Some);
    }
    let mut texts: HashMap<_, Vec<_>> = HashMap::new();
    for entry in entries {
        let value = &entry.0[start.len() - 1..];
        let interval = sort_key_value_len(value).and_then(|len| interval_of(&value[..len]));
        if let Some(interval) = interval {
            texts.entry(interval).or_default().push(entry);
        }
    }
    Ok(OtherType::Texts(texts))
}

/// See [`OddKeys::next_to`].
pub(crate) fn odd_keys(view: &dyn KvView, key: &[u8], start: usize) -> SqlResult<Vec<Entry>> {
    OddKeys::default().next_to(view, key, start)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The key of the first version.
    fn old_key(v: &Value) -> Vec<u8> {
        match v {
            Value::Float64(f) => {
                let bits = f.to_bits();
                float_key(if bits >> 63 == 1 {
                    !bits
                } else {
                    bits ^ 1 << 63
                })
            }
            v => new_key(v),
        }
    }

    fn new_key(v: &Value) -> Vec<u8> {
        let mut key = Vec::new();
        encode_sort_key(std::slice::from_ref(v), &mut key);
        key
    }

    #[test]
    fn entries_with_a_negative_zero_may_be_left_over() {
        let odd = |values: &[Vec<u8>]| {
            let entry = [&[0; INDEX_PREFIX_LEN][..], &values.concat(), b"row"].concat();
            may_be_left_over(&entry, b"row")
        };
        let int = sort_key(Value::Int64(3));
        let text = sort_key(Value::Text("\u{3}\u{7f}".into()));
        for f in [0.0, 1.5, -1.5, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            assert!(!odd(&[
                int.clone(),
                text.clone(),
                sort_key(Value::Float64(f))
            ]));
        }
        for bits in [0x7FFF_FFFF_FFFF_FFFF, 0, 0xFFF0_0000_0000_0001, NAN + 1] {
            assert!(odd(&[int.clone(), float_key(bits)]));
            assert!(odd(&[text.clone(), float_key(bits), int.clone()]));
        }
        assert!(odd(&[
            int,
            sort_key(Value::Array(vec![Value::Float64(0.0)]))
        ]));
    }

    #[test]
    fn equal_values_are_found_by_their_other_keys() {
        let mut values = Vec::new();
        let floats = [
            0.0,
            5e-324,
            0.1,
            0.30000000000000004,
            1.0,
            1.5,
            9999.0,
            10000.0,
            123456.789,
            9007199254740992.0,
            1.5e-9,
            1e22,
            1e23,
            f64::MAX,
            f64::INFINITY,
            f64::NAN,
        ];
        for f in floats.into_iter().flat_map(|f| [f, -f]) {
            for f in [f, f.next_up(), f.next_down()] {
                values.push(Value::Float64(f));
                let n = PgNumeric::from_f64(f).unwrap();
                values.push(Value::Numeric(n.clone()));
                // Halfway to the next float, and on both sides of that.
                let next = PgNumeric::from_f64(f.next_up()).unwrap();
                let half = PgNumeric::parse("0.5").unwrap();
                if let Ok(middle) = n.add(&next).and_then(|sum| sum.mul(&half)) {
                    let text = middle.to_pg_text();
                    let digit = if text.contains('.') { "1" } else { ".1" };
                    let more = PgNumeric::parse(&format!("{text}{digit}"));
                    values.extend(more.ok().map(Value::Numeric));
                    values.push(Value::Numeric(middle));
                }
            }
        }
        values.push(Value::Float64(f64::from_bits(0x7FF0_0000_0000_0001)));
        values.push(Value::Float64(f64::from_bits(0x7FFF_FFFF_FFFF_FFFF)));
        values.push(Value::Float64(f64::from_bits(0xFFFF_FFFF_FFFF_FFFF)));
        for text in [
            "1 day", "24:00:00", "24 hours", "-1 mon", "-30 days", "5", "x", "", "a\0b",
        ] {
            values.push(Value::Text(text.into()));
            values.extend(PgInterval::parse(text).ok().map(Value::Interval));
        }
        let mut found = 0;
        for a in &values {
            let own = new_key(a);
            let mut others: Vec<_> = float_of(&own).map(other_floats).unwrap_or_default();
            others.extend(keys_of_other_type(&own));
            for b in values.iter().filter(|b| a == *b) {
                let key = old_key(b);
                let is_text = |v: &Value| matches!(v, Value::Text(_));
                if key == own || (is_text(a) && is_text(b)) {
                    continue;
                }
                let is_found = others.iter().any(|(from, to)| (from..to).contains(&&key))
                    || interval_of(&key).is_some_and(|k| k == own);
                assert!(is_found, "{a:?} {b:?}");
                found += 1;
            }
        }
        assert!(found > 200, "{found}");
    }
    #[test]
    fn texts_that_are_intervals_are_not_left_out() {
        let parts = [
            "", " ", "\u{a0}", "\u{b}", "P", "p", "T", "-", "+", ".", "@", "5", "1.5", "3:00",
            "1-2", "day", "ago", "D", "H", "Y", "\0",
        ];
        let mut found = 0;
        for a in parts {
            for b in parts {
                for c in parts {
                    for d in parts {
                        let text = [a, b, c, d].concat();
                        if PgInterval::parse(&text).is_ok() {
                            let key = new_key(&Value::Text(text.clone()));
                            assert!(may_be_interval(&key[1..]), "{text:?}");
                            found += 1;
                        }
                    }
                }
            }
        }
        assert!(found > 1000, "{found}");
        for text in ["user@example.com", "", "Peter", "abc-12", "(a)", "Zürich"] {
            assert!(
                !may_be_interval(&new_key(&Value::Text(text.into()))[1..]),
                "{text:?}"
            );
        }
    }
}
