//! Transaction and intra-statement write overlay supporting both point writes and O(height)
//! half-open `[start, end)` range deletes.
//!
//! Both `pending` and `deleted_ranges` are private so every read, scan, fold, estimate, undo, and
//! commit path must go through [`Overlay`] and cannot forget `deleted_ranges`.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use kvist_store::btree::sample_positions;
use kvist_store::{KvOp, ReadSnapshot, Shorten, WriteBatch};

use super::scanned_span;
use crate::catalog::KvView;
use crate::error::{SqlError, SqlResult};
use crate::interrupt::Interrupt;
use crate::thread_state;
use crate::types::Columns;

pub(super) type OverlayValue = Option<Vec<u8>>;

/// Result of looking up a single physical key in an [`Overlay`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OverlayLookup<'a> {
    Put(&'a [u8]),
    Deleted,
    Unchanged,
}

type RangeInsertUndo = (Vec<u8>, Vec<(Vec<u8>, Vec<u8>)>);

/// Sorted, disjoint, non-adjacent half-open `[start, end)` byte ranges backed by a `BTreeMap`
/// (`start -> end`) so lookup, overlap check, insertion/merge, and delta undo are all O(log R).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct RangeSet {
    ranges: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl RangeSet {
    pub(super) fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.ranges.len()
    }

    pub(super) fn contains(&self, key: &[u8]) -> bool {
        self.ranges
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .is_some_and(|(_, e)| key < e.as_slice())
    }

    pub(super) fn overlaps(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
        if self.ranges.is_empty() {
            return false;
        }
        if let (Some(s), Some(e)) = (start, end)
            && s >= e
        {
            return false;
        }
        if let Some(s) = start
            && self
                .ranges
                .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(s)))
                .next_back()
                .is_some_and(|(_, de)| de.as_slice() > s)
        {
            return true;
        }
        let lo = start.map_or(Bound::Unbounded, Bound::Included);
        let Some((ds, _)) = self.ranges.range::<[u8], _>((lo, Bound::Unbounded)).next() else {
            return false;
        };
        end.is_none_or(|e| ds.as_slice() < e)
    }

    /// Insert `[start, end)`, coalescing any overlapping or adjacent ranges.
    /// Returns `(merged_start, replaced_ranges)` so undo removes only `merged_start` and restores
    /// `replaced_ranges` in O((k + 1) log R) without cloning untouched ranges.
    pub(super) fn insert_with_undo(&mut self, start: Vec<u8>, end: Vec<u8>) -> RangeInsertUndo {
        debug_assert!(start < end);
        let mut to_remove: Vec<Vec<u8>> = Vec::new();
        if let Some((ds, de)) = self
            .ranges
            .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(start.as_slice())))
            .next_back()
            && de.as_slice() >= start.as_slice()
        {
            to_remove.push(ds.clone());
        }
        for (ds, _) in self.ranges.range::<[u8], _>((
            Bound::Included(start.as_slice()),
            Bound::Included(end.as_slice()),
        )) {
            to_remove.push(ds.clone());
        }
        let mut merged_start = start;
        let mut merged_end = end;
        let mut replaced = Vec::with_capacity(to_remove.len());
        for k in to_remove {
            if let Some((ds, de)) = self.ranges.remove_entry(&k) {
                if ds < merged_start {
                    merged_start = ds.clone();
                }
                if de > merged_end {
                    merged_end = de.clone();
                }
                replaced.push((ds, de));
            }
        }
        self.ranges.insert(merged_start.clone(), merged_end);
        (merged_start, replaced)
    }

    pub(super) fn insert(&mut self, start: Vec<u8>, end: Vec<u8>) {
        if start < end {
            let _ = self.insert_with_undo(start, end);
        }
    }

    pub(super) fn undo_insert(&mut self, merged_start: &[u8], replaced: Vec<(Vec<u8>, Vec<u8>)>) {
        self.ranges.remove(merged_start);
        for (s, e) in replaced {
            self.ranges.insert(s, e);
        }
    }

    pub(super) fn into_iter(self) -> impl Iterator<Item = (Vec<u8>, Vec<u8>)> {
        self.ranges.into_iter()
    }

    /// Iterate all ranges that intersect `[start, end)` in ascending `start` order in O(log R + m).
    fn overlapping<'a>(
        &'a self,
        start: Option<&'a [u8]>,
        end: Option<&'a [u8]>,
    ) -> impl Iterator<Item = (&'a Vec<u8>, &'a Vec<u8>)> + 'a {
        let pred = start.and_then(|s| {
            self.ranges
                .range::<[u8], _>((Bound::Unbounded, Bound::Excluded(s)))
                .next_back()
                .filter(|(_, de)| de.as_slice() > s)
        });
        let lo = start.map_or(Bound::Unbounded, Bound::Included);
        let hi = end.map_or(Bound::Unbounded, Bound::Excluded);
        pred.into_iter()
            .chain(self.ranges.range::<[u8], _>((lo, hi)))
    }
}

/// Undo record for a single mutation applied to an [`Overlay`].
#[derive(Debug, Clone)]
pub(super) enum OverlayUndo {
    Key {
        key: Vec<u8>,
        old: Option<OverlayValue>,
    },
    Range {
        removed: Vec<(Vec<u8>, OverlayValue)>,
        merged_start: Vec<u8>,
        replaced_ranges: Vec<(Vec<u8>, Vec<u8>)>,
        added_range: (Vec<u8>, Vec<u8>),
    },
}

/// Summary of keys and ranges modified in a forked function session.
#[derive(Default)]
pub(super) struct FunctionChanges {
    pub keys: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    pub deleted_ranges: RangeSet,
}

impl FunctionChanges {
    pub(super) fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.deleted_ranges.is_empty()
    }

    pub(super) fn touches_key(&self, key: &[u8]) -> bool {
        self.keys.contains_key(key) || self.deleted_ranges.contains(key)
    }

    pub(super) fn touches_range(&self, start: &[u8], end: &[u8]) -> bool {
        if start >= end {
            return false;
        }
        self.keys
            .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
            .next()
            .is_some()
            || self.deleted_ranges.overlaps(Some(start), Some(end))
    }

    pub(super) fn touches_prefix(&self, prefix: &[u8]) -> bool {
        let end = kvist_store::next_prefix(prefix);
        let hi = end.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
        self.keys
            .range::<[u8], _>((Bound::Included(prefix), hi))
            .next()
            .is_some()
            || self.deleted_ranges.overlaps(Some(prefix), end.as_deref())
    }
}

type KeyBounds = (Option<Vec<u8>>, Option<Vec<u8>>);
type MergeSegment = (Option<Vec<u8>>, Option<Vec<u8>>, bool);

/// Detached range snapshot of an [`Overlay`] so callers like `stream_table_rows` can drop the
/// borrow of `Session::tx` before invoking user callbacks.
pub(super) struct RangeOverlaySnapshot {
    live_subranges: Vec<KeyBounds>,
    writes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
}

impl RangeOverlaySnapshot {
    pub(super) fn for_each_in_range(
        self,
        snap: &ReadSnapshot,
        shorten: Option<&Shorten<'_>>,
        mut f: impl FnMut(&[u8], &[u8]) -> SqlResult<bool>,
    ) -> SqlResult<()> {
        let mut writes = self.writes.into_iter().peekable();
        let mut stopped = false;
        let scan_error = |e| match e {
            Ok(e) => SqlError::from(e),
            Err(e) => e,
        };
        for (sub_s, sub_e) in &self.live_subranges {
            if stopped {
                break;
            }
            let sub = (sub_s.as_deref(), sub_e.as_deref());
            // Emit any pending Puts strictly before this live subrange.
            if let Some(lo) = sub.0 {
                while let Some((pk, v)) = writes.next_if(|(pk, _)| pk.as_slice() < lo) {
                    if let Some(v) = v
                        && !f(&pk, &v)?
                    {
                        stopped = true;
                        break;
                    }
                }
                if stopped {
                    break;
                }
            }
            snap.for_each_in_range(sub, false, shorten, |k, raw| {
                while let Some((pk, v)) = writes.next_if(|(pk, _)| pk.as_slice() < k) {
                    if let Some(v) = v
                        && !f(&pk, &v)?
                    {
                        stopped = true;
                        return Ok(false);
                    }
                }
                let go_on = match writes.next_if(|(pk, _)| pk.as_slice() == k) {
                    Some((pk, Some(v))) => f(&pk, &v)?,
                    Some((_, None)) => true,
                    None => f(k, raw)?,
                };
                if !go_on {
                    stopped = true;
                }
                Ok(go_on)
            })
            .map_err(scan_error)?;
        }
        if !stopped {
            for (pk, v) in writes {
                if let Some(v) = v
                    && !f(&pk, &v)?
                {
                    break;
                }
            }
        }
        Ok(())
    }
}

/// Uncommitted writes of an open transaction or intra-statement view.
///
/// Semantics: `deleted_ranges` are applied to the base snapshot first, and `pending` entries
/// override both the base snapshot and `deleted_ranges`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Overlay {
    /// Latest point writes applied after any covering range in `deleted_ranges`.
    pending: BTreeMap<Vec<u8>, OverlayValue>,
    /// Sorted, disjoint, non-adjacent half-open `[start, end)` ranges deleted in this overlay.
    deleted_ranges: RangeSet,
    /// Keys inside `deleted_ranges` inserted concurrently after a `DELETE`'s snapshot (only ever
    /// non-empty in `READ COMMITTED` transactions; recomputed from `tx.staged` on snapshot refresh
    /// and savepoint rollback).
    concurrent_survivors: BTreeSet<Vec<u8>>,
}

/// Pending puts, and pending deletes, that `estimate_with` looks up at most.
const ESTIMATE_PENDING_WRITES: usize = 512;

impl Overlay {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.deleted_ranges.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.pending.len() + self.deleted_ranges.len()
    }

    pub(super) fn has_deleted_ranges(&self) -> bool {
        !self.deleted_ranges.is_empty()
    }

    pub(super) fn deleted_ranges_overlap(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
        self.deleted_ranges.overlaps(start, end)
    }

    /// Total key + value bytes in `pending` (called only when `len() <= 64`).
    pub(super) fn pending_bytes(&self) -> usize {
        self.pending
            .iter()
            .map(|(k, v)| k.len() + v.as_ref().map_or(0, Vec::len))
            .sum()
    }

    pub(super) fn concurrent_survivors(&self) -> &BTreeSet<Vec<u8>> {
        &self.concurrent_survivors
    }

    pub(super) fn set_concurrent_survivors(&mut self, keys: BTreeSet<Vec<u8>>) {
        self.concurrent_survivors = keys;
    }

    /// True if `key` is covered by a `DeleteRange` in this overlay (and not a concurrent survivor).
    pub(super) fn is_range_deleted(&self, key: &[u8]) -> bool {
        self.deleted_ranges.contains(key) && !self.concurrent_survivors.contains(key)
    }

    /// Look up `key` in this overlay, honoring both `pending` and `deleted_ranges`.
    pub(super) fn lookup(&self, key: &[u8]) -> OverlayLookup<'_> {
        if let Some(v) = self.pending.get(key) {
            return match v {
                Some(bytes) => OverlayLookup::Put(bytes.as_slice()),
                None => OverlayLookup::Deleted,
            };
        }
        if self.is_range_deleted(key) {
            OverlayLookup::Deleted
        } else {
            OverlayLookup::Unchanged
        }
    }

    /// True if this overlay wrote or deleted `key` (point or range).
    pub(super) fn contains_key(&self, key: &[u8]) -> bool {
        self.pending.contains_key(key) || self.is_range_deleted(key)
    }

    /// True if any pending write or deleted range intersects `[start, end)`.
    pub(super) fn has_changes_in(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
        self.ranges_overlap(start, end) || self.pending_range(start, end).next().is_some()
    }

    /// True if any non-counter key in `[start, end)` was written or range-deleted.
    pub(super) fn has_non_counter_change_in(
        &self,
        start: &[u8],
        end: &[u8],
        is_counter: impl Fn(&[u8]) -> bool,
    ) -> bool {
        if self.ranges_overlap(Some(start), Some(end)) {
            return true;
        }
        self.pending_range(Some(start), Some(end))
            .any(|(k, _)| !is_counter(k))
    }

    /// See [`KvView::kv_pending_writes`].
    pub(super) fn pending_writes(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        far: usize,
    ) -> usize {
        if self.ranges_overlap(start, end) {
            return far.max(self.pending.len());
        }
        let n = self.pending_range(start, end).take(far).count();
        if n < far { n } else { self.pending.len() }
    }

    /// Live uncommitted `Put` entries in `[start, end)` (any entry wiped by a later `DeleteRange`
    /// has already been removed from `pending`).
    pub(super) fn pending_puts_in<'a>(
        &'a self,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> impl Iterator<Item = (&'a Vec<u8>, &'a [u8])> + use<'a> {
        self.pending_range(Some(start), end)
            .filter_map(|(k, v)| v.as_deref().map(|raw| (k, raw)))
    }

    /// Pending FTS document-length changes under `[docs_prefix, end)`, plus whether the FTS index
    /// totals key `totals_key` was wiped by a `DeleteRange`.
    pub(super) fn fts_changes<'a>(
        &'a self,
        totals_key: &[u8],
        docs_prefix: &[u8],
        end: Option<&[u8]>,
    ) -> (
        bool,
        impl DoubleEndedIterator<Item = (&'a Vec<u8>, &'a Option<Vec<u8>>)> + use<'a>,
    ) {
        (
            self.is_range_deleted(totals_key),
            self.pending_range(Some(docs_prefix), end),
        )
    }

    /// Apply a borrowed `WriteBatch` into this overlay (for intra-statement `OverlayView`).
    pub(super) fn apply_batch_ref(&mut self, batch: &WriteBatch) {
        for op in batch.ops() {
            match op {
                KvOp::Put { key, value } => {
                    self.pending.insert(key.clone(), Some(value.clone()));
                }
                KvOp::Delete { key } => {
                    self.pending.insert(key.clone(), None);
                }
                KvOp::DeleteRange { start, end } if start < end => {
                    let _ = self.apply_delete_range(start.clone(), end.clone());
                }
                KvOp::DeleteRange { .. } => {}
            }
        }
    }

    /// Apply an owned `WriteBatch` into this overlay and record undo entries into `undo_out`.
    pub(super) fn apply_batch_into(&mut self, batch: WriteBatch, undo_out: &mut Vec<OverlayUndo>) {
        for op in batch.into_ops() {
            match op {
                KvOp::Put { key, value } => {
                    let old = self.pending.insert(key.clone(), Some(value));
                    undo_out.push(OverlayUndo::Key { key, old });
                }
                KvOp::Delete { key } => {
                    let old = self.pending.insert(key.clone(), None);
                    undo_out.push(OverlayUndo::Key { key, old });
                }
                KvOp::DeleteRange { start, end } if start < end => {
                    undo_out.push(self.apply_delete_range(start, end));
                }
                KvOp::DeleteRange { .. } => {}
            }
        }
    }

    fn apply_delete_range(&mut self, start: Vec<u8>, end: Vec<u8>) -> OverlayUndo {
        let removed_keys: Vec<Vec<u8>> = self
            .pending_range(Some(&start), Some(&end))
            .map(|(k, _)| k.clone())
            .collect();
        let mut removed = Vec::with_capacity(removed_keys.len());
        for k in removed_keys {
            if let Some(v) = self.pending.remove(&k) {
                removed.push((k, v));
            }
        }
        let (merged_start, replaced_ranges) = self
            .deleted_ranges
            .insert_with_undo(start.clone(), end.clone());
        OverlayUndo::Range {
            removed,
            merged_start,
            replaced_ranges,
            added_range: (start, end),
        }
    }

    /// Undo a single [`OverlayUndo`] entry in reverse order.
    pub(super) fn undo_one(&mut self, entry: OverlayUndo) {
        match entry {
            OverlayUndo::Key { key, old } => match old {
                Some(old) => {
                    self.pending.insert(key, old);
                }
                None => {
                    self.pending.remove(&key);
                }
            },
            OverlayUndo::Range {
                removed,
                merged_start,
                replaced_ranges,
                ..
            } => {
                self.deleted_ranges
                    .undo_insert(&merged_start, replaced_ranges);
                self.pending.extend(removed);
            }
        }
    }

    /// Emit all deleted ranges first, followed by all pending point writes, into `wb`.
    pub(super) fn into_batch(self, wb: &mut WriteBatch) {
        for (start, end) in self.deleted_ranges.into_iter() {
            wb.delete_range(start, end);
        }
        for (k, v) in self.pending {
            match v {
                Some(v) => wb.put(k, v),
                None => wb.delete(k),
            };
        }
    }

    /// Snapshot the range `[start, end)` so callers can release `&TxState` before running callbacks.
    pub(super) fn snapshot_range(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> RangeOverlaySnapshot {
        let live_subranges = self.live_subranges(start, end);
        let writes = self
            .pending_range(start, end)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        RangeOverlaySnapshot {
            live_subranges,
            writes,
        }
    }

    /// Check whether `self.deleted_ranges` overlaps `[start, end)`.
    fn ranges_overlap(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> bool {
        self.deleted_ranges.overlaps(start, end)
    }

    /// Subtract `self.deleted_ranges` from `[start, end)`, yielding sorted non-empty live subranges
    /// of `base` that have NOT been wiped by a `DeleteRange`.
    fn live_subranges(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Vec<KeyBounds> {
        if let (Some(s), Some(e)) = (start, end)
            && s >= e
        {
            return Vec::new();
        }
        if !self.ranges_overlap(start, end) {
            return vec![(start.map(Vec::from), end.map(Vec::from))];
        }
        let mut out = Vec::new();
        let mut cur_start: Option<Vec<u8>> = start.map(Vec::from);
        for (ds, de) in self.deleted_ranges.overlapping(start, end) {
            // Live piece before `ds`?
            let before = match cur_start.as_deref() {
                None => true,
                Some(cs) => cs < ds.as_slice(),
            };
            if before {
                out.push((cur_start.take(), Some(ds.clone())));
            }
            // Concurrent survivors inside the clipped deleted span stay visible from `base`.
            if !self.concurrent_survivors.is_empty() {
                let gap_lo = match start {
                    Some(s) if s > ds.as_slice() => s,
                    _ => ds.as_slice(),
                };
                let gap_hi = match end {
                    Some(e) if e < de.as_slice() => e,
                    _ => de.as_slice(),
                };
                if gap_lo < gap_hi {
                    for k in self
                        .concurrent_survivors
                        .range::<[u8], _>((Bound::Included(gap_lo), Bound::Excluded(gap_hi)))
                    {
                        let mut k_end = Vec::with_capacity(k.len() + 1);
                        k_end.extend_from_slice(k);
                        k_end.push(0);
                        out.push((Some(k.clone()), Some(k_end)));
                    }
                }
            }
            // Advance past `de`.
            if let Some(e) = end
                && de.as_slice() >= e
            {
                return out;
            }
            cur_start = Some(de.clone());
        }
        let tail = match (cur_start.as_deref(), end) {
            (Some(cs), Some(e)) => cs < e,
            _ => true,
        };
        if tail {
            out.push((cur_start, end.map(Vec::from)));
        }
        out
    }

    /// Entries of `self.pending` with `start <= key < end`.
    pub(super) fn pending_range<'a>(
        &'a self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> impl DoubleEndedIterator<Item = (&'a Vec<u8>, &'a Option<Vec<u8>>)> + use<'a> {
        let lo = start.map_or(Bound::Unbounded, Bound::Included);
        let empty = matches!((start, end), (Some(s), Some(e)) if s >= e);
        let hi = match end {
            _ if empty => lo.map(|_| start.unwrap_or_default()),
            Some(e) => Bound::Excluded(e),
            None => Bound::Unbounded,
        };
        self.pending
            .range::<[u8], _>((lo, hi))
            .filter(move |_| !empty)
    }

    /// Scan `base` with this overlay applied on top, backward if `rev`.
    pub(super) fn scan_with(
        &self,
        base: &dyn KvView,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
        rev: bool,
        columns: Option<&Columns<'_>>,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let limit = limit.unwrap_or(usize::MAX);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let scan = |start: Option<&[u8]>, end: Option<&[u8]>, n: usize| match columns {
            Some(columns) if rev => base.kv_range_rev_columns(start, end, n, columns),
            Some(columns) => base.kv_range_columns(start, end, Some(n), columns),
            None if rev => base.kv_range_rev_limit(start, end, n),
            None => base.kv_range_limit(start, end, Some(n)),
        };

        if !self.has_changes_in(start, end) {
            return scan(start, end, limit);
        }

        let live = self.live_subranges(start, end);
        if live.is_empty() {
            // Entire scanned range was wiped by `DeleteRange` — skip `base` in O(1)!
            let pending = self.pending_range(start, end);
            let iter: Box<dyn Iterator<Item = _>> = if rev {
                Box::new(pending.rev())
            } else {
                Box::new(pending)
            };
            return Ok(iter
                .filter_map(|(k, v)| v.as_ref().map(|v| (k.clone(), v.clone())))
                .take(limit)
                .collect());
        }

        if live.len() == 1 && live[0].0.as_deref() == start && live[0].1.as_deref() == end {
            return self.scan_live_span(&scan, start, end, limit, rev);
        }

        // General case: partition `[start, end)` into alternating live subranges and deleted gaps,
        // scanning each live subrange and taking only pending Puts from deleted gaps.
        let mut segments: Vec<MergeSegment> = Vec::new();
        let mut cursor = start.map(Vec::from);
        for (ls, le) in live {
            if cursor != ls {
                segments.push((cursor, ls.clone(), false));
            }
            segments.push((ls, le.clone(), true));
            cursor = le;
        }
        let end_owned = end.map(Vec::from);
        if cursor != end_owned {
            segments.push((cursor, end_owned, false));
        }
        if rev {
            segments.reverse();
        }
        let mut out = Vec::new();
        for (seg_s, seg_e, is_live) in segments {
            if out.len() >= limit {
                break;
            }
            let rem = limit - out.len();
            if is_live {
                out.extend(self.scan_live_span(
                    &scan,
                    seg_s.as_deref(),
                    seg_e.as_deref(),
                    rem,
                    rev,
                )?);
            } else {
                let pending = self.pending_range(seg_s.as_deref(), seg_e.as_deref());
                let iter: Box<dyn Iterator<Item = _>> = if rev {
                    Box::new(pending.rev())
                } else {
                    Box::new(pending)
                };
                out.extend(
                    iter.filter_map(|(k, v)| v.as_ref().map(|v| (k.clone(), v.clone())))
                        .take(rem),
                );
            }
        }
        Ok(out)
    }

    fn scan_live_span(
        &self,
        scan: &impl Fn(Option<&[u8]>, Option<&[u8]>, usize) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>>,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
        rev: bool,
    ) -> SqlResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if self.pending_range(start, end).next().is_none() {
            return scan(start, end, limit);
        }
        let (mut lo, mut hi) = (start.map(Vec::from), end.map(Vec::from));
        let mut out = Vec::new();
        // Pending deletes hide entries of `base`, so one page of it may not be enough.
        let mut page = limit.max(64);
        loop {
            let rows = scan(lo.as_deref(), hi.as_deref(), page)?;
            let last = (rows.last().map(|(k, _)| k.clone())).filter(|_| rows.len() == page);
            let covered = scanned_span(lo.as_deref(), hi.as_deref(), last.as_deref(), rev);
            let pending = self.pending_range(covered.0.as_deref(), covered.1.as_deref());
            let mut pending: Box<dyn Iterator<Item = _>> = match rev {
                true => Box::new(pending.rev()),
                false => Box::new(pending),
            };
            let mut next = pending.next();
            let mut rows = rows.into_iter().peekable();
            while out.len() < limit {
                let order = match (rows.peek(), next) {
                    (None, None) => break,
                    (Some(_), None) => Ordering::Less,
                    (None, Some(_)) => Ordering::Greater,
                    (Some((k, _)), Some((p, _))) if rev => p.cmp(k),
                    (Some((k, _)), Some((p, _))) => k.cmp(p),
                };
                if order.is_le() {
                    let row = rows.next();
                    out.extend(row.filter(|_| order.is_lt()));
                }
                if order.is_ge() {
                    out.extend(next.and_then(|(k, v)| Some((k.clone(), v.clone()?))));
                    next = pending.next();
                }
            }
            match last {
                Some(k) if out.len() < limit && rev => hi = Some(k),
                Some(mut k) if out.len() < limit => {
                    k.push(0);
                    lo = Some(k);
                }
                _ => return Ok(out),
            }
            page = page.saturating_mul(2);
        }
    }

    /// Exact count of visible keys in `[start, end)` on `base` with this overlay applied.
    pub(super) fn count_with(
        &self,
        base: &ReadSnapshot,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        interrupt: &Interrupt,
    ) -> SqlResult<u64> {
        let mut total = 0u64;
        let live = self.live_subranges(start, end);
        let mut any_base_rows = false;
        for (sub_s, sub_e) in &live {
            let n = base
                .count_in_range((sub_s.as_deref(), sub_e.as_deref()), || interrupt.tick())
                .map_err(|e| match e {
                    Ok(store_err) => SqlError::from(store_err),
                    Err(sql_err) => sql_err,
                })?;
            total += n;
            any_base_rows |= n > 0;
        }
        for (k, v) in self.pending_range(start, end) {
            interrupt.tick()?;
            if self.is_range_deleted(k) {
                if v.is_some() {
                    total += 1;
                }
            } else {
                let in_base = any_base_rows && base.contains_key(k)?;
                match (v.is_some(), in_base) {
                    (true, false) => total += 1,
                    (false, true) => total = total.saturating_sub(1),
                    _ => {}
                }
            }
        }
        Ok(total)
    }

    /// `kv_estimate_range` of `base` with this overlay applied on top.
    pub(super) fn estimate_with(
        &self,
        base: &dyn KvView,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> SqlResult<u64> {
        let live = self.live_subranges(start, end);
        let mut count = 0.0f64;
        for (sub_s, sub_e) in &live {
            count += base.kv_estimate_range(sub_s.as_deref(), sub_e.as_deref())? as f64;
        }
        let (mut live_puts, mut live_deletes) = (Vec::new(), Vec::new());
        let mut deleted_gap_puts = 0usize;
        for (k, v) in self.pending_range(start, end) {
            if self.is_range_deleted(k) {
                if v.is_some() {
                    deleted_gap_puts += 1;
                }
            } else if v.is_some() {
                live_puts.push(k.as_slice());
            } else {
                live_deletes.push(k.as_slice());
            }
        }
        count += deleted_gap_puts as f64;
        count += live_puts.len() as f64 - estimate_existing(base, &live_puts)?;
        count -= estimate_existing(base, &live_deletes)?;
        Ok(count.round().max(0.0) as u64)
    }

    /// Visit rows in `[start, end)` in ascending key order on this thread, stopping if `visit`
    /// returns `Ok(false)`.
    pub(super) fn for_each_in_range(
        &self,
        base: &ReadSnapshot,
        (start, end): (Option<&[u8]>, Option<&[u8]>),
        shorten: Option<&Shorten<'_>>,
        mut visit: impl FnMut(&[u8], &[u8]) -> SqlResult<bool>,
    ) -> SqlResult<()> {
        let scan_error = |e| match e {
            Ok(e) => SqlError::from(e),
            Err(e) => e,
        };
        let live = self.live_subranges(start, end);
        let mut writes = self.pending_range(start, end).peekable();
        if live.is_empty() {
            for (pk, v) in writes {
                if let Some(v) = v
                    && !visit(pk, v)?
                {
                    break;
                }
            }
            return Ok(());
        }
        let mut stopped = false;
        for (sub_s, sub_e) in &live {
            if stopped {
                break;
            }
            let sub = (sub_s.as_deref(), sub_e.as_deref());
            if let Some(lo) = sub.0 {
                while let Some((pk, v)) = writes.next_if(|(pk, _)| pk.as_slice() < lo) {
                    if let Some(v) = v
                        && !visit(pk, v)?
                    {
                        stopped = true;
                        break;
                    }
                }
                if stopped {
                    break;
                }
            }
            base.for_each_in_range(sub, false, shorten, |k, raw| {
                while let Some((pk, v)) = writes.next_if(|(pk, _)| pk.as_slice() < k) {
                    if let Some(v) = v
                        && !visit(pk, v)?
                    {
                        stopped = true;
                        return Ok(false);
                    }
                }
                let go_on = match writes.next_if(|(pk, _)| pk.as_slice() == k) {
                    Some((_, Some(v))) => visit(k, v)?,
                    Some((_, None)) => true,
                    None => visit(k, raw)?,
                };
                if !go_on {
                    stopped = true;
                }
                Ok(go_on)
            })
            .map_err(scan_error)?;
        }
        if !stopped {
            for (pk, v) in writes {
                if let Some(v) = v
                    && !visit(pk, v)?
                {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Fold over every row in `[start, end)` in `base` with this overlay applied on top, on
    /// several cores (or on the current thread when `single_core` is true).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn fold_rows_until<Acc: Send>(
        &self,
        base: &ReadSnapshot,
        (start, end): (Option<&[u8]>, Option<&[u8]>),
        shorten: Option<&Shorten<'_>>,
        row_cost: usize,
        single_core: bool,
        init: impl Fn() -> Acc + Sync,
        fold: impl Fn(&mut Acc, &[u8], &[u8]) -> SqlResult<bool> + Sync,
    ) -> SqlResult<Vec<Acc>> {
        let live = self.live_subranges(start, end);
        if live.is_empty() {
            let mut acc = init();
            for (pk, v) in self.pending_range(start, end) {
                if let Some(v) = v
                    && !fold(&mut acc, pk, v)?
                {
                    break;
                }
            }
            return Ok(vec![acc]);
        }
        if single_core {
            let mut acc = init();
            self.for_each_in_range(base, (start, end), shorten, |k, raw| fold(&mut acc, k, raw))?;
            return Ok(vec![acc]);
        }

        let scan_error = |e| match e {
            Ok(e) => SqlError::from(e),
            Err(e) => e,
        };
        let share_worker = thread_state::share_worker();

        let mut out = Vec::new();
        let mut gap_writes = self.pending_range(start, end).peekable();
        for (sub_s, sub_e) in &live {
            let sub = (sub_s.as_deref(), sub_e.as_deref());
            // Emit any pending Puts in the deleted gap before this live subrange.
            if let Some(lo) = sub.0 {
                let mut acc = init();
                let mut any = false;
                let mut stopped = false;
                while let Some((pk, v)) = gap_writes.next_if(|(pk, _)| pk.as_slice() < lo) {
                    if let Some(v) = v {
                        any = true;
                        if !fold(&mut acc, pk, v)? {
                            stopped = true;
                            break;
                        }
                    }
                }
                if any {
                    out.push(acc);
                }
                if stopped {
                    return Ok(out);
                }
            }

            let mut sub_writes = self.pending_range(sub.0, sub.1).peekable();
            if sub_writes.peek().is_none() {
                out.extend(
                    base.parallel_for_each_in_range_with_worker(
                        sub,
                        shorten,
                        row_cost,
                        &share_worker,
                        &init,
                        &fold,
                    )
                    .map_err(scan_error)?,
                );
            } else {
                let workers = base
                    .parallel_for_each_in_range_with_worker(
                        sub,
                        shorten,
                        row_cost,
                        &share_worker,
                        || (init(), None),
                        |(acc, state), k, raw| {
                            let (_, writes) = state.get_or_insert_with(|| {
                                let writes = self.pending_range(Some(k), sub.1).peekable();
                                (k.to_vec(), writes)
                            });
                            while let Some((pk, v)) = writes.next_if(|(pk, _)| pk.as_slice() < k) {
                                if let Some(v) = v
                                    && !fold(acc, pk, v)?
                                {
                                    return Ok(false);
                                }
                            }
                            match writes.next_if(|(pk, _)| pk.as_slice() == k) {
                                Some((_, Some(v))) => fold(acc, k, v),
                                Some((_, None)) => Ok(true),
                                None => fold(acc, k, raw),
                            }
                        },
                    )
                    .map_err(scan_error)?;

                out.push(init());
                let mut stopped = false;
                'gaps: for (acc, state) in workers {
                    let Some((first_key, rest)) = state else {
                        continue;
                    };
                    while let Some((pk, v)) = sub_writes.next_if(|(pk, _)| **pk < first_key) {
                        if let (Some(v), Some(acc)) = (v, out.last_mut())
                            && !fold(acc, pk, v)?
                        {
                            stopped = true;
                            break 'gaps;
                        }
                    }
                    out.push(acc);
                    sub_writes = rest;
                }
                if !stopped {
                    for (pk, v) in sub_writes {
                        if let (Some(v), Some(acc)) = (v, out.last_mut())
                            && !fold(acc, pk, v)?
                        {
                            break;
                        }
                    }
                }
            }
            // Advance `gap_writes` past this live subrange.
            if let Some(hi) = sub.1 {
                while gap_writes.next_if(|(pk, _)| pk.as_slice() < hi).is_some() {}
            } else {
                while gap_writes.next().is_some() {}
            }
        }
        // Any remaining pending Puts in a deleted tail gap after the last live subrange.
        if gap_writes.peek().is_some() {
            let mut acc = init();
            let mut any = false;
            for (pk, v) in gap_writes {
                if let Some(v) = v {
                    any = true;
                    if !fold(&mut acc, pk, v)? {
                        break;
                    }
                }
            }
            if any {
                out.push(acc);
            }
        }
        if out.is_empty() {
            out.push(init());
        }
        Ok(out)
    }

    /// Like [`Self::fold_rows_until`], for associative in-order prefix folding and merging.
    /// When only one thread is granted and there are no pending writes or deleted ranges in the
    /// range, all parts fold directly into a single accumulator; otherwise per-part accumulators
    /// are merged in key order.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn fold_rows_merged<Acc: Send>(
        &self,
        base: &ReadSnapshot,
        (start, end): (Option<&[u8]>, Option<&[u8]>),
        shorten: Option<&Shorten<'_>>,
        row_cost: usize,
        single_core: bool,
        init: impl Fn() -> Acc + Sync,
        fold: impl Fn(&mut Acc, &[u8], &[u8]) -> SqlResult<()> + Sync,
        mut merge: impl FnMut(&mut Acc, Acc) -> SqlResult<()>,
    ) -> SqlResult<Option<Acc>> {
        let scan_error = |e| match e {
            Ok(e) => SqlError::from(e),
            Err(e) => e,
        };
        if !single_core && !self.has_changes_in(start, end) {
            let share_worker = thread_state::share_worker();
            return base
                .parallel_fold_in_range_with_worker(
                    (start, end),
                    shorten,
                    row_cost,
                    share_worker,
                    init,
                    fold,
                    merge,
                )
                .map_err(scan_error);
        }
        let parts = self.fold_rows_until(
            base,
            (start, end),
            shorten,
            row_cost,
            single_core,
            init,
            |acc, k, raw| fold(acc, k, raw).map(|()| true),
        )?;
        let mut iter = parts.into_iter();
        let Some(mut out) = iter.next() else {
            return Ok(None);
        };
        for part in iter {
            merge(&mut out, part)?;
        }
        Ok(Some(out))
    }
}

/// How many of `keys` exist in `base`, exact up to `ESTIMATE_PENDING_WRITES` keys.
fn estimate_existing(base: &dyn KvView, keys: &[&[u8]]) -> SqlResult<f64> {
    if keys.is_empty() {
        return Ok(0.0);
    }
    let looked_up = keys.len().min(ESTIMATE_PENDING_WRITES);
    let mut found = 0usize;
    let mut key_end = Vec::new();
    for i in sample_positions(keys.len(), looked_up) {
        key_end.clear();
        key_end.extend_from_slice(keys[i]);
        key_end.push(0);
        // Counts the key without reading its value.
        found += usize::from(base.kv_estimate_range(Some(keys[i]), Some(&key_end))? > 0);
    }
    Ok(found as f64 * (keys.len() as f64 / looked_up as f64))
}

/// How to get an [`Overlay`] back to what it was at a savepoint.
#[derive(Default)]
pub(super) struct UndoLog {
    /// Fast path when no `DeleteRange` occurred since this savepoint:
    /// keys the overlay did not have, and the first value replaced since.
    added: Vec<Vec<u8>>,
    replaced: BTreeMap<Vec<u8>, OverlayValue>,
    /// Chronological log used whenever at least one `DeleteRange` occurred since this savepoint,
    /// preserving exact ordering across `Put`/`Delete`/`DeleteRange` interleavings.
    chronological: Vec<OverlayUndo>,
}

impl UndoLog {
    pub(super) fn len(&self) -> usize {
        self.added.len() + self.replaced.len() + self.chronological.len()
    }

    /// Add what a statement changed, in chronological order.
    pub(super) fn record(&mut self, ops: Vec<OverlayUndo>) {
        let has_range = !self.chronological.is_empty()
            || ops.iter().any(|op| matches!(op, OverlayUndo::Range { .. }));
        if !has_range {
            for op in ops {
                if let OverlayUndo::Key { key, old } = op {
                    match old {
                        Some(old) => _ = self.replaced.entry(key).or_insert(old),
                        None => self.added.push(key),
                    }
                }
            }
            return;
        }
        self.chronological.extend(ops);
    }

    /// Add the log of the next savepoint, which is being released.
    pub(super) fn absorb(&mut self, mut newer: UndoLog) {
        if !self.chronological.is_empty() || !newer.chronological.is_empty() {
            // Preserve exact order: `self`'s compact part happened before `self.chronological`,
            // which happened before `newer`'s compact part, which happened before `newer.chronological`.
            // Move `newer`'s compact entries into `self.chronological` in forward order so
            // reversing `self.chronological` restores `replaced` before removing `added`.
            for key in newer.added {
                self.chronological.push(OverlayUndo::Key { key, old: None });
            }
            for (key, old) in newer.replaced {
                self.chronological.push(OverlayUndo::Key {
                    key,
                    old: Some(old),
                });
            }
            self.chronological.append(&mut newer.chronological);
            return;
        }
        if newer.added.len() > self.added.len() {
            std::mem::swap(&mut self.added, &mut newer.added);
        }
        self.added.append(&mut newer.added);
        if newer.replaced.len() > self.replaced.len() {
            for (key, old) in std::mem::take(&mut self.replaced) {
                newer.replaced.insert(key, old);
            }
            self.replaced = newer.replaced;
        } else {
            for (key, old) in newer.replaced {
                self.replaced.entry(key).or_insert(old);
            }
        }
    }

    /// Convert into undo entries to transfer from a forked function session to its caller.
    pub(super) fn into_undo_ops(self) -> Vec<OverlayUndo> {
        let mut out =
            Vec::with_capacity(self.replaced.len() + self.added.len() + self.chronological.len());
        // Undo replays entries in reverse order: emit `added` first (removed last), then
        // `replaced` (restored before `added` removals), then `chronological` (undone first).
        for key in self.added {
            out.push(OverlayUndo::Key { key, old: None });
        }
        for (key, old) in self.replaced {
            out.push(OverlayUndo::Key {
                key,
                old: Some(old),
            });
        }
        out.extend(self.chronological);
        out
    }

    pub(super) fn undo(self, overlay: &mut Overlay) {
        for op in self.chronological.into_iter().rev() {
            overlay.undo_one(op);
        }
        overlay.pending.extend(self.replaced);
        // Last, because some of these were replaced after they had been added.
        for key in self.added {
            overlay.pending.remove(&key);
        }
    }

    /// Collect all non-counter keys and deleted ranges touched by this log, paired with their
    /// current values in `overlay` (for `functions::changed_by_functions`).
    pub(super) fn collect_changes(
        &self,
        overlay: &Overlay,
        is_counter: impl Fn(&[u8]) -> bool,
        out: &mut FunctionChanges,
    ) {
        let mut record_key = |key: &Vec<u8>| {
            if is_counter(key) {
                return;
            }
            let val = match overlay.lookup(key) {
                OverlayLookup::Put(v) => Some(v.to_vec()),
                OverlayLookup::Deleted | OverlayLookup::Unchanged => None,
            };
            out.keys.insert(key.clone(), val);
        };
        for key in self.added.iter().chain(self.replaced.keys()) {
            record_key(key);
        }
        for op in &self.chronological {
            match op {
                OverlayUndo::Key { key, .. } => record_key(key),
                OverlayUndo::Range {
                    removed,
                    added_range,
                    ..
                } => {
                    for (k, _) in removed {
                        record_key(k);
                    }
                    out.deleted_ranges
                        .insert(added_range.0.clone(), added_range.1.clone());
                }
            }
        }
    }
}
