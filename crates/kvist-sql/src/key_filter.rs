//! Leaving out rows of a joined table while it is read, if no row on the other side has their key.

use std::hash::{DefaultHasher, Hasher};

use crate::error::SqlResult;
use crate::interrupt::Interrupt;
use crate::types::{DataType, Value};
use crate::vectorized::{JoinKeys, kinds};

/// A column of the table that has to equal one on the left side of the join.
pub(crate) struct KeyColumn {
    left: usize,
    column: usize,
    /// See [`kinds`].
    left_kinds: u32,
    as_float: bool,
}

impl KeyColumn {
    /// `None` for types that `=` may convert first.
    pub fn new(
        (left, left_type): (usize, &DataType),
        (column, right_type): (usize, &DataType),
    ) -> Option<Self> {
        let is_float = |t: &DataType| matches!(t, DataType::Float4 | DataType::Float8);
        let is_number = |t: &DataType| {
            use DataType::*;
            is_float(t) || matches!(t, Int2 | Int4 | Oid | Int8 | Numeric)
        };
        let alike = left_type == right_type || is_number(left_type) && is_number(right_type);
        alike.then(|| Self {
            left,
            column,
            left_kinds: 0,
            as_float: is_float(left_type) || is_float(right_type),
        })
    }

    /// Hash `v`, a value of the table. `false` if it may equal one with another hash.
    fn hash(&self, v: &Value, state: &mut DefaultHasher) -> bool {
        // The values can be of other kinds than their column in databases of older versions.
        let as_float = JoinKeys::for_kinds(self.left_kinds, kinds(v)).are_enough();
        // Numbers that are equal are also equal as floats.
        let has_hash = as_float.is_some_and(|as_float| self.as_float || !as_float);
        if has_hash {
            JoinKeys::for_hashes(self.as_float).hash(v, state);
        }
        has_hash
    }
}

/// The keys of all rows on the left side, as a Bloom filter: two bits for the hash of each. It is
/// small, and a row that passes by mistake is left out by the join.
pub(crate) struct KeyFilter {
    columns: Vec<KeyColumn>,
    bits: Vec<u64>,
}

/// With two bits for each key, about 1 in 70 other keys passes.
const BITS_PER_KEY: usize = 16;

impl KeyFilter {
    /// Fails if a key was left out when the rows on the left were read.
    pub fn new(
        mut columns: Vec<KeyColumn>,
        left: &[Vec<Value>],
        interrupt: &Interrupt,
    ) -> SqlResult<Self> {
        for c in &mut columns {
            for row in left {
                interrupt.tick()?;
                c.left_kinds |= kinds(row[c.left].loaded()?);
            }
        }
        let words = (left.len() * BITS_PER_KEY).div_ceil(64).next_power_of_two();
        let mut bits = vec![0; words];
        for row in left {
            interrupt.tick()?;
            // NULL equals nothing.
            if columns.iter().any(|c| row[c.left].is_null()) {
                continue;
            }
            let mut state = DefaultHasher::new();
            for c in &columns {
                JoinKeys::for_hashes(c.as_float).hash(&row[c.left], &mut state);
            }
            for (word, bit) in places(state.finish(), words) {
                bits[word] |= bit;
            }
        }
        Ok(Self { columns, bits })
    }

    /// The columns of the table that [`Self::may_match`] needs.
    pub fn columns(&self) -> impl Iterator<Item = usize> {
        self.columns.iter().map(|c| c.column)
    }

    /// `false` if `row` of the table has no match on the left.
    pub fn may_match(&self, row: &[Value]) -> bool {
        let mut state = DefaultHasher::new();
        for c in &self.columns {
            match &row[c.column] {
                Value::Null => return false,
                // The join reports that.
                Value::NotLoaded { .. } => return true,
                v if !c.hash(v, &mut state) => return true,
                _ => {}
            }
        }
        places(state.finish(), self.bits.len()).all(|(word, bit)| self.bits[word] & bit != 0)
    }
}

/// Two bits: the word that each is in, and its value there. `words` is a power of two.
fn places(hash: u64, words: usize) -> impl Iterator<Item = (usize, u64)> {
    [hash, hash.rotate_left(32)]
        .into_iter()
        .map(move |h| ((h >> 6) as usize & (words - 1), 1 << (h & 63)))
}

/// Rows to test at a time. If most of them match, a pause follows, and a longer one if that is so
/// again: rows with a match are often next to each other.
const TESTED: u32 = 32;
const SHORTEST_PAUSE: u32 = 2 * TESTED;
const LONGEST_PAUSE: u32 = 64 * TESTED;

/// Tests rows of one part of the table, but not all if few are left out: then the test costs more
/// than it saves.
pub(crate) struct KeyProbe<'a> {
    filters: &'a [KeyFilter],
    tested: u32,
    passed: u32,
    /// Rows that still pass without a test.
    untested: u32,
    pause: u32,
}

impl<'a> KeyProbe<'a> {
    pub fn new(filters: &'a [KeyFilter]) -> Self {
        Self {
            filters,
            tested: 0,
            passed: 0,
            untested: 0,
            pause: SHORTEST_PAUSE,
        }
    }

    /// Shall the next row be tested?
    pub fn is_on(&mut self) -> bool {
        if self.untested > 0 {
            self.untested -= 1;
            return false;
        }
        !self.filters.is_empty()
    }

    pub fn may_match(&mut self, row: &[Value]) -> bool {
        let passes = self.filters.iter().all(|f| f.may_match(row));
        self.tested += 1;
        self.passed += u32::from(passes);
        if self.tested == TESTED {
            if self.passed > TESTED / 4 * 3 {
                self.untested = self.pause;
                self.pause = (2 * self.pause).min(LONGEST_PAUSE);
            } else {
                self.pause = SHORTEST_PAUSE;
            }
            (self.tested, self.passed) = (0, 0);
        }
        passes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Keys `keys` on the left; how many of the rows of the table pass.
    fn passing(keys: std::ops::Range<i64>, rows: &[Vec<Value>]) -> Vec<i64> {
        let left: Vec<Vec<Value>> = keys.map(|k| vec![Value::Int64(k)]).collect();
        let int = DataType::Int8;
        let column = KeyColumn::new((0, &int), (0, &int)).unwrap();
        let filters = [KeyFilter::new(vec![column], &left, &Interrupt::default()).unwrap()];
        let mut probe = KeyProbe::new(&filters);
        let passes = |row: &&Vec<Value>| !probe.is_on() || probe.may_match(row);
        let rows = rows.iter().filter(passes);
        rows.map(|r| r[0].as_i64().unwrap().unwrap()).collect()
    }

    #[test]
    fn rows_are_tested_again_after_a_part_where_most_match() {
        let rows: Vec<_> = (0..200_000).map(|k| vec![Value::Int64(k)]).collect();
        // Few are tested, but all others are, too, soon after the matches end.
        let found = passing(0..50_000, &rows);
        assert_eq!(found[..50_000], (0..50_000).collect::<Vec<_>>());
        let wrong = found.len() - 50_000;
        assert!(
            wrong < LONGEST_PAUSE as usize + 150_000 / 30,
            "{wrong} rows too many"
        );
        let found = passing(0..100, &rows[..1000]);
        assert!(found.len() < 300, "{} rows of a small table", found.len());
        // Spread over the whole table
        let sparse: Vec<_> = (0..200_000).map(|k| vec![Value::Int64(k * 7)]).collect();
        let found = passing(0..200_000, &sparse);
        let matches = 200_000 / 7 + 1;
        assert!(found.len() >= matches && found.len() < matches + 6000);
    }
}
