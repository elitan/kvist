//! Reads many keys in fewer steps if they are on the disk: the next ones are known, so it can fetch
//! them while this goes on with the ones before.

use std::time::{Duration, Instant};

use kvist_store::{PagesAhead, pages_read};

use crate::catalog::{KvView, RowDecoder};
use crate::error::SqlResult;
use crate::interrupt::Interrupt;
use crate::types::Value;

/// Keys until it is clear where they are.
const FIRST_KEYS: usize = 2;
const MOST_KEYS: usize = 256;
/// Finding out which pages are missing takes time too, so that has to be worth it. If this many keys
/// are on each page that is read, they lie in order, and the system reads ahead by itself.
const KEYS_PER_READ: u64 = 16;
/// A page that takes longer comes from the disk, and not from the memory of the system.
const FROM_DISK: Duration = Duration::from_micros(30);

/// For going through a list of keys, some of them at a time.
#[derive(Default)]
pub(crate) struct ReadAhead {
    /// Keys that are read before the next look, and how many of them are left.
    keys: usize,
    left: usize,
    /// When the first of them was read, and how many pages before that.
    start: Option<(Instant, u64)>,
    /// The disk was told of these keys, except for the first. How long that one takes shows if it
    /// was worth it.
    told: bool,
    /// The keys before these were on the disk.
    is_cold: bool,
    ahead: PagesAhead,
}

impl ReadAhead {
    /// Call this before reading a key. `next` are all that follow, from this one on.
    #[inline]
    pub(crate) fn before<'k>(&mut self, view: &dyn KvView, next: impl Iterator<Item = &'k [u8]>) {
        if self.left == 0 {
            self.next_keys(view, next);
        } else if self.told && self.left + 1 == self.keys {
            let (read, from_disk) = self.look();
            self.is_cold = read == 0 || from_disk;
        }
        self.left -= 1;
    }

    /// Call this if it takes a while until the next key. Others need to know of their pages too.
    pub(crate) fn pause(&mut self) {
        self.ahead = PagesAhead::default();
    }

    /// How many pages were read since the start, and did they come from the disk?
    fn look(&self) -> (u64, bool) {
        self.start.map_or((0, false), |(time, pages)| {
            let read = pages_read() - pages;
            (read, time.elapsed() >= FROM_DISK * read as u32)
        })
    }

    fn next_keys<'k>(&mut self, view: &dyn KvView, next: impl Iterator<Item = &'k [u8]>) {
        self.ahead = PagesAhead::default();
        let (read, from_disk) = self.look();
        self.is_cold = read > 0
            && read * KEYS_PER_READ >= self.keys as u64
            && if self.told { self.is_cold } else { from_disk };
        self.told = self.is_cold;
        self.keys = (4 * self.keys).clamp(FIRST_KEYS, MOST_KEYS);
        if self.told {
            let next: Vec<_> = next.take(self.keys).collect();
            self.keys = next.len().max(1);
            self.ahead = view.kv_read_ahead(next);
        }
        self.left = self.keys;
        self.start = Some((Instant::now(), pages_read()));
    }
}

/// The rows with these keys, without those that are gone.
pub(crate) fn read_rows(
    view: &dyn KvView,
    rows: &RowDecoder,
    mut keys: Vec<Vec<u8>>,
    interrupt: &Interrupt,
) -> SqlResult<Vec<(Vec<u8>, Vec<Value>)>> {
    let mut scan_mem = crate::memory::MemoryReservation::new();
    let mut out = Vec::with_capacity(keys.len());
    let mut ahead = ReadAhead::default();
    for i in 0..keys.len() {
        interrupt.tick()?;
        ahead.before(view, keys[i..].iter().map(Vec::as_slice));
        if let Some(raw) = view.kv_get(&keys[i])? {
            let row = rows.decode(&raw)?;
            let key_len = keys[i].len();
            scan_mem.try_grow_with(|| key_len + crate::memory::estimate_row_bytes(&row))?;
            out.push((std::mem::take(&mut keys[i]), row));
        }
    }
    Ok(out)
}
