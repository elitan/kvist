//! Reading several parts of a large result at a time, on the cores that are free now.
//!
//! Each call of `RowStream::next_part` reads one round: threads take pieces of the table one after the
//! other until enough rows are found, and end before it returns. So there is no thread while the client
//! takes the rows, and no more in memory than one round.

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use kvist_store::PAGE_SIZE;

use super::parallel_filter::is_row_condition;
use super::stream::{
    Check, Decode, Give, Output, RowStream, Source, all_hold, rest_of, scan_error, settle,
};
use super::*;

/// How many parts one round has at most.
pub(super) const MOST_PARTS: usize = 4;
/// Small ones, as all that were begun have to be ended.
const PIECES_PER_PART: usize = 2;

/// What a thread has found in its piece.
#[derive(Default)]
struct Found {
    rows: Vec<Vec<Value>>,
    /// How many it has read for that.
    seen: usize,
    /// The last key that was read, if the piece goes on after it.
    stopped_at: Option<Vec<u8>>,
    /// What failed for the row after `rows`.
    failed: Option<SqlError>,
}

/// The next rows, and what comes after them.
pub(super) struct Round {
    pub(super) rows: Vec<Vec<Value>>,
    pub(super) rest: Option<Source>,
    pub(super) failed: Option<SqlError>,
    /// Rows read, and those that meet the conditions.
    pub(super) seen: usize,
    pub(super) kept: usize,
    /// How many parts this is.
    pub(super) parts: usize,
    /// Then one thread has to read the next part.
    pub(super) has_large_rows: bool,
}

/// What each row of the table goes through.
pub(super) struct Reader<'a> {
    pub(super) snapshot: &'a ReadSnapshot,
    pub(super) decode: &'a Decode<'a>,
    pub(super) conditions: &'a [Check],
    pub(super) outputs: &'a [Output],
    /// Of the result.
    pub(super) types: &'a [ColumnInfo],
    pub(super) columns: &'a Columns<'a>,
    pub(super) env: &'a RowEnv<'a>,
    pub(super) interrupt: &'a Interrupt,
}

impl Reader<'_> {
    /// Read a piece, until its rows have `max_bytes` or `is_over`.
    fn read(
        &self,
        range: (Option<&[u8]>, Option<&[u8]>),
        max_bytes: usize,
        is_over: impl Fn() -> bool,
    ) -> (Found, usize) {
        let (mut found, mut bytes) = (Found::default(), 0);
        let mut row = vec![Value::Null; self.env.col_names.len()];
        let shorten = |row: &mut ValueReader<'_>| self.columns.shorten(row);
        let mut give = Give {
            outputs: self.outputs,
            env: self.env,
            skip: &mut 0,
            limit: &mut None,
            out: &mut found.rows,
        };
        let (mut stopped_at, mut seen) = (None, 0);
        let read = self.snapshot.for_each_in_range(
            range,
            false,
            Some(&shorten),
            |key, raw| -> SqlResult<bool> {
                self.interrupt.tick()?;
                if is_over() {
                    return Ok(false);
                }
                seen += 1;
                let has_all = self.decode.start(raw, &mut row)?;
                if !all_hold(self.conditions, &row, self.env)? {
                    return Ok(true);
                }
                if !has_all {
                    self.decode.others(raw, &mut row)?;
                }
                give.row(&mut row, None)?;
                bytes += raw.len();
                if bytes >= max_bytes {
                    stopped_at = Some(key.to_vec());
                }
                Ok(bytes < max_bytes)
            },
        );
        (found.stopped_at, found.seen) = (stopped_at, seen);
        found.failed = read.map_err(scan_error).err();
        if let Err(e) = settle(self.types, &mut found.rows) {
            found.rows.clear();
            found.failed = Some(e);
        }
        (found, bytes)
    }

    /// The rows of the next `parts`, read by several threads, or of one part if no core is free for a
    /// second one. An error is kept until these rows were taken.
    pub(super) fn round(
        &self,
        (start, end): (Option<&[u8]>, Option<&[u8]>),
        parts: usize,
    ) -> SqlResult<Round> {
        let part_bytes = PART_BYTES.load(Relaxed);
        let leaves = part_bytes / (PIECES_PER_PART * PAGE_SIZE);
        let max_bytes = part_bytes.saturating_mul(parts);
        let all_bytes = AtomicUsize::new(0);
        // The first piece that ends before its last row. What later ones find is of no use.
        let last = AtomicUsize::new(usize::MAX);
        let share_state = thread_state::share();
        let scan = |i: usize, range: (Option<&[u8]>, Option<&[u8]>)| {
            share_state();
            // Values outside of the leaves can make a piece much larger than its pages.
            let (found, bytes) = self.read(range, part_bytes, || i > last.load(Relaxed));
            if found.failed.is_some() || found.stopped_at.is_some() {
                last.fetch_min(i, Relaxed);
            }
            let all = all_bytes.fetch_add(bytes, Relaxed) + bytes;
            let goes_on = all < max_bytes && last.load(Relaxed) == usize::MAX;
            (found, goes_on)
        };
        let threads = PIECES_PER_PART * parts;
        let shared = match parts {
            1 => None,
            _ => (self.snapshot).scan_pieces((start, end), leaves, threads, scan),
        };
        let parts = if shared.is_some() { parts } else { 1 };
        let (pieces, next) = shared.unwrap_or_else(|| {
            let (found, bytes) = self.read((start, end), part_bytes, || false);
            all_bytes.store(bytes, Relaxed);
            (vec![found], None)
        });
        // A thread that had to stop says nothing about its row.
        self.interrupt.check()?;
        let mut round = Round {
            rows: Vec::with_capacity(pieces.iter().map(|p| p.rows.len()).sum()),
            rest: None,
            failed: None,
            seen: pieces.iter().map(|p| p.seen).sum(),
            kept: pieces.iter().map(|p| p.rows.len()).sum(),
            parts,
            has_large_rows: false,
        };
        let rest_after = |key| rest_of(None, end.map(<[u8]>::to_vec), key, false);
        for found in pieces {
            round.rows.extend(found.rows);
            if found.failed.is_some() {
                round.failed = found.failed;
                return Ok(round);
            }
            if let Some(key) = found.stopped_at {
                round.rest = Some(Source::Table(rest_after(key), false));
                // A piece is smaller than a part, but for values outside of the leaves.
                round.has_large_rows = parts > 1
                    || all_bytes.into_inner() > round.rows.len().saturating_mul(PAGE_SIZE);
                return Ok(round);
            }
        }
        round.rest = next.map(|key| Source::Table((Some(key), end.map(<[u8]>::to_vec)), false));
        Ok(round)
    }
}

impl RowStream {
    /// Can threads that know nothing of the session compute all that this needs?
    pub(super) fn needs_only_rows(&self) -> bool {
        let is_fine = |e: &Expr| is_row_condition(e, &self.names);
        self.joined.is_none()
            && self.conditions.iter().all(|(_, e)| is_fine(e))
            && (self.outputs.iter()).all(|output| match output {
                Output::Take(_) | Output::Copy(_) => true,
                Output::Joined(..) => false,
                Output::Expr(e) => is_fine(&e.1),
            })
    }
}
