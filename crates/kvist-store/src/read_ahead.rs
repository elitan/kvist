//! Asks the disk for the pages of the next keys while a query still reads the ones before, so that
//! it does not wait for each of them alone. This never changes what is read, only when.

use std::cell::Cell;
use std::time::{Duration, Instant};

/// A page that took longer than this came from a disk, not from the memory of the system.
const SLOW: Duration = Duration::from_micros(20);
/// Look at how the reads go once for so many keys.
const STEP: usize = 8;
/// So many slow reads in a step are no accident.
const MIN_SLOW: u64 = 2;
/// Fewer keys are not worth it.
const MIN_KEYS: usize = 2 * STEP;
/// The most keys to look ahead.
const MAX_WINDOW: usize = 32;
/// After so many keys, there have to be slow reads again: the system may have the other pages.
const MAX_KEYS: usize = 1024;

thread_local! {
    static SLOW_READS: Cell<u64> = const { Cell::new(0) };
}

/// Run `read`, and remember if it was slow.
pub(crate) fn timed<R>(read: impl FnOnce() -> R) -> R {
    let start = Instant::now();
    let res = read();
    if start.elapsed() > SLOW {
        SLOW_READS.set(SLOW_READS.get() + 1);
    }
    res
}

/// For a reader that gets many keys one by one, all in the same thread.
#[derive(Debug, Default)]
pub struct ReadAhead {
    /// How many keys were read.
    at: usize,
    slow_reads: u64,
    /// How many keys to look ahead. 0: not now.
    window: usize,
    /// So many of the next keys were asked for.
    asked: usize,
    until: usize,
}

impl ReadAhead {
    /// Call this before getting each key. `left` keys are not read yet, and `key` gives them.
    /// `ask` is for [`ReadSnapshot::will_get`](crate::ReadSnapshot::will_get).
    #[inline]
    pub fn step<'k>(
        &mut self,
        left: usize,
        key: impl Fn(usize) -> &'k [u8],
        ask: impl FnOnce(&[&'k [u8]]) -> usize,
    ) {
        let at = self.at;
        self.at += 1;
        let asked = self.asked;
        self.asked = asked.saturating_sub(1);
        if !at.is_multiple_of(STEP) || at + left < MIN_KEYS {
            return;
        }
        let before = std::mem::replace(&mut self.slow_reads, SLOW_READS.get());
        if at == 0 {
            return;
        }
        if at >= self.until {
            self.window = 0;
        }
        if self.window == 0 {
            if self.slow_reads - before < MIN_SLOW {
                return;
            }
            self.until = at + MAX_KEYS;
        }
        self.window = (2 * self.window).clamp(STEP, MAX_WINDOW);
        let to = self.window.min(left);
        if asked >= to {
            return;
        }
        let keys: Vec<_> = std::iter::once(0)
            .chain(asked.max(1)..to)
            .map(key)
            .collect();
        self.asked = to - 1;
        if ask(&keys) == 0 {
            self.window = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use super::*;

    /// Which keys are asked for before each of `total` keys, if reading key `i` is slow when
    /// `is_slow(i)`.
    fn asked(
        total: usize,
        is_slow: impl Fn(usize) -> bool,
        pages: usize,
    ) -> Vec<(usize, Range<usize>)> {
        let keys: Vec<_> = (0..total).map(|i| i.to_be_bytes()).collect();
        let mut ahead = ReadAhead::default();
        let mut log = Vec::new();
        for at in 0..total {
            ahead.step(
                total - at,
                |i| &keys[at + i][..],
                |next| {
                    assert_eq!(next[0], keys[at]);
                    let index = |key: &[u8]| usize::from_be_bytes(key.try_into().unwrap());
                    log.push((at, index(next[1])..index(next[next.len() - 1]) + 1));
                    assert_eq!(log.last().unwrap().1.len(), next.len() - 1);
                    pages
                },
            );
            if is_slow(at) {
                SLOW_READS.set(SLOW_READS.get() + 1);
            }
        }
        log
    }

    #[test]
    fn starts_after_slow_reads_and_grows() {
        assert_eq!(asked(1_000_000, |_| false, 8), []);
        assert_eq!(asked(15, |_| true, 8), []);
        assert_eq!(asked(5_000, |i| i % 8 == 3, 8), []);
        assert_eq!(
            asked(50, |i| i < 2, 8),
            [(8, 9..16), (16, 17..32), (24, 32..50)]
        );
        // Nothing to ask for: everything is in the cache now.
        assert_eq!(
            asked(500, |i| i < 2 || i / 2 == 50, 0),
            [(8, 9..16), (104, 105..112)]
        );
        // No key is asked for twice, and hardly any is left out.
        let all = asked(5_000, |_| true, 8);
        assert!(
            all.is_sorted_by(|(_, a), (_, b)| a.end <= b.start),
            "{all:?}"
        );
        let left_out = 5_000 - all.iter().map(|(_, keys)| keys.len()).sum::<usize>();
        assert!(left_out < 20, "{left_out}");
    }

    #[test]
    fn stops_if_no_read_is_slow_any_more() {
        let once = asked(10_000, |i| i < 2, 8);
        assert!(once.last().unwrap().0 < 8 + MAX_KEYS, "{once:?}");
    }
}
