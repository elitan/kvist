use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomicOrdering};

use parking_lot::Mutex;

use crate::cache::{FxBuildHasher, FxHashMap, FxHashSet, Hit, PageCache};
use crate::dag::MergeStrategy;
use crate::error::{Result, StoreError};
use crate::io::StorageIo;
use crate::page::{
    HEADER_SIZE, Hash128, Hasher128, LeafValueOwned, LeafValueRef, MAX_INLINE_VAL_LEN, MAX_KEY_LEN,
    PAGE_SIZE, Page, PageId, PageKind, mix64,
};
use crate::read_ahead::PagesAhead;
use crate::wal::KvOp;

/// Structural diff entry between two CoW B+Tree roots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiffEntry {
    Added {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Removed {
        key: Vec<u8>,
        old_value: Vec<u8>,
    },
    Modified {
        key: Vec<u8>,
        old_value: Vec<u8>,
        new_value: Vec<u8>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffStats {
    pub pages_visited: usize,
    pub subtrees_skipped: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeConflict {
    pub key: Vec<u8>,
    pub base: Option<Vec<u8>>,
    pub target: Option<Vec<u8>>,
    pub source: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct MergeOutcome {
    pub merged_root: PageId,
    pub applied: usize,
    pub conflicts: Vec<MergeConflict>,
}

pub enum PageRef<'a> {
    Staged(&'a Page),
    Cached(Arc<Page>),
}

impl Deref for PageRef<'_> {
    type Target = Page;
    #[inline]
    fn deref(&self) -> &Page {
        match self {
            PageRef::Staged(p) => p,
            PageRef::Cached(p) => p,
        }
    }
}

/// How deep functions recurse into a tree. A tree has less than ten levels, but older versions could
/// add hundreds: see [`merge_small_child`]. Threads have enough stack for this many. Reading works
/// for higher trees too, and writers call [`btree_flatten_if_high`].
const MAX_HEIGHT: usize = 400;

/// Following a damaged tree can lead in circles. No tree has this many levels.
const MAX_DEPTH: usize = 1 << 16;

fn check_height(pid: PageId, height: usize) -> Result<()> {
    check_below(pid, height, MAX_HEIGHT)
}

fn check_depth(pid: PageId, depth: usize) -> Result<()> {
    check_below(pid, depth, MAX_DEPTH)
}

fn check_below(pid: PageId, height: usize, max: usize) -> Result<()> {
    if height < max {
        Ok(())
    } else {
        Err(corrupt(pid, "the tree is too high"))
    }
}

/// Makes sure that each leaf only has keys after those of the leaf before. Otherwise a damaged tree
/// could return rows twice, or the same few pages over and over.
#[derive(Default)]
struct LeafOrder(Option<Vec<u8>>);

impl LeafOrder {
    fn check(&mut self, pid: PageId, leaf: &Page) -> Result<()> {
        let n = leaf.entry_count();
        if n == 0 {
            return Err(corrupt(pid, "empty leaf"));
        }
        if self
            .0
            .as_deref()
            .is_some_and(|last| last >= leaf.leaf_key(0))
        {
            return Err(corrupt(pid, "keys out of order"));
        }
        let last = self.0.get_or_insert_default();
        last.clear();
        last.extend_from_slice(leaf.leaf_key(n - 1));
        Ok(())
    }
}

/// Mutable view of [`SharedPagePool`] passed to exclusive `prep_gate.write()` callers.
pub(crate) struct PagePoolMut<'a> {
    pub(crate) next_page_id: &'a mut PageId,
    pub(crate) free_pages: &'a mut Vec<PageId>,
    /// `true` when `free_pages` is known to be sorted strictly descending (largest at index 0,
    /// smallest popped from the back). Cleared on `PageAlloc::release` / `rollback`.
    pub(crate) free_pages_sorted: &'a mut bool,
}

/// Read-only view of [`SharedPagePool`].
pub(crate) struct PagePoolRef<'a> {
    pub(crate) next_page_id: PageId,
    pub(crate) free_pages: &'a [PageId],
}

struct FreeList {
    free_pages: Vec<PageId>,
    free_pages_sorted: bool,
}

/// Thread-safe leaf page allocator shared by parallel CoW writers and online checkpoints.
///
/// Fast path: when `free_pages` is empty (`free_count == 0`), [`Self::alloc_one`] bumps
/// `next_page_id` with a single lock-free `fetch_add(1)` (zero mutex contention across cores).
/// Lock hierarchy: leaf lock (Level 8, below `dag`, never acquires any other lock).
pub(crate) struct SharedPagePool {
    next_page_id: AtomicU64,
    free_count: AtomicUsize,
    free: Mutex<FreeList>,
}

impl SharedPagePool {
    pub(crate) fn new(next_page_id: PageId, free_pages: Vec<PageId>) -> Self {
        let free_count = free_pages.len();
        Self {
            next_page_id: AtomicU64::new(next_page_id),
            free_count: AtomicUsize::new(free_count),
            free: Mutex::new(FreeList {
                free_pages,
                free_pages_sorted: false,
            }),
        }
    }

    #[inline]
    pub(crate) fn pages_in_use_approx(&self) -> u64 {
        self.next_page_id
            .load(AtomicOrdering::Relaxed)
            .saturating_sub(self.free_count.load(AtomicOrdering::Relaxed) as u64)
    }

    #[inline]
    pub(crate) fn alloc_one(&self) -> PageId {
        if self.free_count.load(AtomicOrdering::Acquire) != 0 {
            let mut fl = self.free.lock();
            if let Some(pid) = fl.free_pages.pop() {
                self.free_count
                    .store(fl.free_pages.len(), AtomicOrdering::Release);
                return pid;
            }
            self.free_count.store(0, AtomicOrdering::Release);
        }
        self.next_page_id.fetch_add(1, AtomicOrdering::Relaxed)
    }

    pub(crate) fn alloc_many(&self, n: usize) -> Vec<PageId> {
        if n == 0 {
            return Vec::new();
        }
        let mut pages = Vec::with_capacity(n);
        if self.free_count.load(AtomicOrdering::Acquire) != 0 {
            let mut fl = self.free.lock();
            while pages.len() < n {
                let Some(pid) = fl.free_pages.pop() else {
                    break;
                };
                pages.push(pid);
            }
            self.free_count
                .store(fl.free_pages.len(), AtomicOrdering::Release);
        }
        let rem = n - pages.len();
        if rem > 0 {
            let start = self
                .next_page_id
                .fetch_add(rem as u64, AtomicOrdering::Relaxed);
            pages.extend(start..start + rem as u64);
        }
        pages
    }

    #[inline]
    pub(crate) fn release_one(&self, pid: PageId) {
        let mut fl = self.free.lock();
        fl.free_pages.push(pid);
        fl.free_pages_sorted = false;
        self.free_count
            .store(fl.free_pages.len(), AtomicOrdering::Release);
    }

    pub(crate) fn release_many(&self, pids: impl IntoIterator<Item = PageId>) {
        let mut fl = self.free.lock();
        let before = fl.free_pages.len();
        fl.free_pages.extend(pids);
        if fl.free_pages.len() != before {
            fl.free_pages_sorted = false;
            self.free_count
                .store(fl.free_pages.len(), AtomicOrdering::Release);
        }
    }

    /// Exclusive mutation of `next_page_id` and `free_pages`.
    ///
    /// Caller MUST hold `checkpoint_lock` + `prep_gate.write()` + `write_state`, ensuring no
    /// concurrent `alloc_one`/`alloc_many`/`release_*` calls can race on `next_page_id`.
    #[inline]
    pub(crate) fn with_locked<R>(&self, f: impl FnOnce(&mut PagePoolMut<'_>) -> R) -> R {
        let mut fl_guard = self.free.lock();
        let fl = &mut *fl_guard;
        let mut next_page_id = self.next_page_id.load(AtomicOrdering::Acquire);
        let mut view = PagePoolMut {
            next_page_id: &mut next_page_id,
            free_pages: &mut fl.free_pages,
            free_pages_sorted: &mut fl.free_pages_sorted,
        };
        let out = f(&mut view);
        self.next_page_id
            .store(next_page_id, AtomicOrdering::Release);
        self.free_count
            .store(fl.free_pages.len(), AtomicOrdering::Release);
        out
    }

    #[inline]
    pub(crate) fn read_locked<R>(&self, f: impl FnOnce(PagePoolRef<'_>) -> R) -> R {
        let fl = self.free.lock();
        let next_page_id = self.next_page_id.load(AtomicOrdering::Acquire);
        f(PagePoolRef {
            next_page_id,
            free_pages: &fl.free_pages,
        })
    }
}

enum PageSource<'a> {
    Direct {
        next_page_id: &'a mut PageId,
        free_pages: &'a mut Vec<PageId>,
        free_pages_sorted: Option<&'a mut bool>,
    },
    Pooled(&'a SharedPagePool),
}

impl PageSource<'_> {
    #[inline]
    fn alloc_one(&mut self) -> PageId {
        match self {
            PageSource::Direct {
                next_page_id,
                free_pages,
                ..
            } => free_pages.pop().unwrap_or_else(|| {
                let pid = **next_page_id;
                **next_page_id += 1;
                pid
            }),
            PageSource::Pooled(pool) => pool.alloc_one(),
        }
    }

    #[inline]
    fn release_one(&mut self, pid: PageId) {
        match self {
            PageSource::Direct {
                free_pages,
                free_pages_sorted,
                ..
            } => {
                free_pages.push(pid);
                if let Some(sorted) = free_pages_sorted.as_deref_mut() {
                    *sorted = false;
                }
            }
            PageSource::Pooled(pool) => pool.release_one(pid),
        }
    }

    fn release_many(&mut self, pids: impl IntoIterator<Item = PageId>) {
        match self {
            PageSource::Direct {
                free_pages,
                free_pages_sorted,
                ..
            } => {
                let before = free_pages.len();
                free_pages.extend(pids);
                if free_pages.len() != before
                    && let Some(sorted) = free_pages_sorted.as_deref_mut()
                {
                    *sorted = false;
                }
            }
            PageSource::Pooled(pool) => pool.release_many(pids),
        }
    }
}

/// Owned transient CoW page state detached from a [`PageAlloc`] so a same-branch coalescing wave
/// can safely pass in-flight CoW pages across threads (zero `unsafe`).
pub(crate) struct StagedPages {
    pub(crate) tx_id: u64,
    pub(crate) owned_in_tx: FxHashSet<PageId>,
    pub(crate) staged: FxHashMap<PageId, Page>,
    pub(crate) wrote_overflow: bool,
    pub(crate) flushed_to_cache: bool,
}

impl StagedPages {
    /// Release all uncommitted pooled pages back to `pool` (and evict from `cache` if flushed).
    pub(crate) fn rollback_with(&mut self, cache: &PageCache, pool: &SharedPagePool) {
        let owned = std::mem::take(&mut self.owned_in_tx);
        self.staged.clear();
        let flushed = std::mem::replace(&mut self.flushed_to_cache, false);
        self.wrote_overflow = false;
        if !owned.is_empty() {
            if flushed {
                for &pid in &owned {
                    cache.remove(pid);
                }
            }
            pool.release_many(owned);
        }
    }
}

/// Page allocation context for a single CoW write transaction.
/// Pages allocated inside the current `tx_id` live in `staged` (zero cache locks, zero Arc clones!)
/// and have their Merkle-lite subtree hashes refreshed ONCE at batch commit (`finish_batch`).
pub struct PageAlloc<'a> {
    pub io: &'a dyn StorageIo,
    pub cache: &'a PageCache,
    source: PageSource<'a>,
    pub tx_id: u64,
    pub owned_in_tx: FxHashSet<PageId>,
    pub staged: FxHashMap<PageId, Page>,
    pub defer_hashes: bool,
    pub skip_hashes: bool,
    /// Asked now and then during a long change, which fails if this returns true.
    pub stop: Option<&'a dyn Fn() -> bool>,
    /// Whether values may need [`Self::release_overflow`].
    wrote_overflow: bool,
    /// True once any owned page in this tx has been inserted into `self.cache`.
    flushed_to_cache: bool,
    /// When `true` (set by `new_pooled`), dropping `PageAlloc` without calling [`Self::commit`]
    /// automatically invokes [`Self::rollback`] so panic unwinds never leak pooled pages or orphan
    /// dirty cache entries.
    auto_rollback_on_drop: bool,
}

impl<'a> PageAlloc<'a> {
    pub fn new(
        io: &'a dyn StorageIo,
        cache: &'a PageCache,
        next_page_id: &'a mut PageId,
        free_pages: &'a mut Vec<PageId>,
        tx_id: u64,
    ) -> Self {
        Self {
            io,
            cache,
            source: PageSource::Direct {
                next_page_id,
                free_pages,
                free_pages_sorted: None,
            },
            tx_id,
            owned_in_tx: FxHashSet::with_hasher(FxBuildHasher),
            staged: FxHashMap::with_hasher(FxBuildHasher),
            defer_hashes: false,
            skip_hashes: false,
            stop: None,
            wrote_overflow: false,
            flushed_to_cache: false,
            auto_rollback_on_drop: false,
        }
    }

    pub(crate) fn new_pooled(
        io: &'a dyn StorageIo,
        cache: &'a PageCache,
        pool: &'a SharedPagePool,
        tx_id: u64,
    ) -> Self {
        Self {
            io,
            cache,
            source: PageSource::Pooled(pool),
            tx_id,
            owned_in_tx: FxHashSet::with_hasher(FxBuildHasher),
            staged: FxHashMap::with_hasher(FxBuildHasher),
            defer_hashes: false,
            skip_hashes: false,
            stop: None,
            wrote_overflow: false,
            flushed_to_cache: false,
            auto_rollback_on_drop: true,
        }
    }

    /// Reattach detached [`StagedPages`] to a pooled [`PageAlloc`] with `skip_hashes = true` and
    /// automatic unwind rollback armed.
    pub(crate) fn from_staged(
        io: &'a dyn StorageIo,
        cache: &'a PageCache,
        pool: &'a SharedPagePool,
        staged: StagedPages,
    ) -> Self {
        Self {
            io,
            cache,
            source: PageSource::Pooled(pool),
            tx_id: staged.tx_id,
            owned_in_tx: staged.owned_in_tx,
            staged: staged.staged,
            defer_hashes: false,
            skip_hashes: true,
            stop: None,
            wrote_overflow: staged.wrote_overflow,
            flushed_to_cache: staged.flushed_to_cache,
            auto_rollback_on_drop: true,
        }
    }

    /// Detach owned transient CoW page state without triggering rollback on drop.
    pub(crate) fn into_staged(mut self) -> StagedPages {
        self.auto_rollback_on_drop = false;
        StagedPages {
            tx_id: self.tx_id,
            owned_in_tx: std::mem::take(&mut self.owned_in_tx),
            staged: std::mem::take(&mut self.staged),
            wrote_overflow: self.wrote_overflow,
            flushed_to_cache: self.flushed_to_cache,
        }
    }

    /// Disarm automatic rollback on drop once the transaction's new root has been published.
    #[inline]
    pub fn commit(&mut self) {
        self.auto_rollback_on_drop = false;
        self.owned_in_tx.clear();
    }

    pub fn alloc_page(&mut self) -> PageId {
        let pid = self.source.alloc_one();
        self.owned_in_tx.insert(pid);
        pid
    }

    fn check_stop(&self) -> Result<()> {
        match self.stop.is_some_and(|stop| stop()) {
            true => Err(StoreError::Stopped),
            false => Ok(()),
        }
    }

    /// Make a page reusable that this transaction allocated and does not need after all. Does
    /// nothing for pages of earlier commits: others still read them, until GC frees them.
    fn release(&mut self, pid: PageId) -> bool {
        let owned = self.owned_in_tx.remove(&pid);
        if owned {
            if self.staged.remove(&pid).is_none() && self.flushed_to_cache {
                self.cache.remove(pid);
            }
            self.source.release_one(pid);
        }
        owned
    }

    /// Call this before the value at `idx` of `leaf` goes away.
    fn release_overflow(&mut self, leaf: &Page, idx: usize) -> Result<()> {
        if self.wrote_overflow
            && let LeafValueRef::Overflow { mut first_page, .. } = leaf.leaf_entry(idx).1
        {
            while self.owned_in_tx.contains(&first_page) {
                let next = self.read_page(first_page)?.extra();
                self.release(first_page);
                first_page = next;
            }
        }
        Ok(())
    }

    /// Give back everything after a failure. Nothing may refer to pages of this transaction.
    pub fn rollback(&mut self) {
        let owned = std::mem::take(&mut self.owned_in_tx);
        self.staged.clear();
        let flushed = std::mem::replace(&mut self.flushed_to_cache, false);
        self.wrote_overflow = false;
        if !owned.is_empty() {
            if flushed {
                for &pid in &owned {
                    self.cache.remove(pid);
                }
            }
            self.source.release_many(owned);
        }
    }

    pub fn read_page(&self, pid: PageId) -> Result<PageRef<'_>> {
        if let Some(p) = self.staged.get(&pid) {
            return Ok(PageRef::Staged(p));
        }
        Ok(PageRef::Cached(self.cache.get(self.io, pid)?))
    }

    #[inline]
    pub fn store_page(&mut self, pid: PageId, mut page: Page) -> Result<()> {
        if self.defer_hashes || self.skip_hashes {
            if self.skip_hashes {
                page.set_subtree_hash(Hash128(0, 0));
            }
            self.staged.insert(pid, page);
            return Ok(());
        }
        let h = match page.kind() {
            PageKind::Leaf => compute_leaf_hash(self.io, self.cache, &page)?,
            PageKind::Internal => compute_internal_hash(self.io, self.cache, &page)?,
            _ => page.subtree_hash(),
        };
        page.set_subtree_hash(h);
        self.flushed_to_cache = true;
        self.cache.put_dirty(pid, page);
        Ok(())
    }

    /// Return a writable `(PageId, Page)`: reuses `pid` in-place from `staged` (zero lock, zero copy!)
    /// if allocated inside this exact write transaction, otherwise CoW-clones into a fresh `PageId`.
    pub fn cow_page(&mut self, pid: PageId) -> Result<(PageId, Page)> {
        if let Some(page) = self.staged.remove(&pid) {
            return Ok((pid, page));
        }
        if self.owned_in_tx.contains(&pid) {
            let page = self.cache.take_mut(self.io, pid)?;
            Ok((pid, page))
        } else {
            let mut page = self.cache.with_page(self.io, pid, |p| p.clone())?;
            let new_id = self.alloc_page();
            page.set_tx_id(self.tx_id);
            Ok((new_id, page))
        }
    }

    /// Compute Merkle-lite subtree hashes ONCE bottom-up for all staged pages reachable from `root`
    /// (skipped when `skip_hashes` is set for OLTP fast commits), then flush all staged pages into
    /// the shared `PageCache`.
    pub fn finish_batch(&mut self, root: PageId) -> Result<()> {
        if self.staged.is_empty() {
            return Ok(());
        }
        if !self.skip_hashes && root != 0 {
            self.rehash_staged_recursive(root, 0)?;
        }
        self.flushed_to_cache = true;
        for (pid, page) in self.staged.drain() {
            self.cache.put_dirty(pid, page);
        }
        Ok(())
    }

    fn rehash_staged_recursive(&mut self, pid: PageId, height: usize) -> Result<Hash128> {
        check_height(pid, height)?;
        let Some(kind) = self.staged.get(&pid).map(|p| p.kind()) else {
            return self.cache.get_subtree_hash(self.io, pid);
        };
        match kind {
            PageKind::Leaf => {
                let h = {
                    let page = self.staged.get(&pid).unwrap();
                    compute_leaf_hash(self.io, self.cache, page)?
                };
                self.staged.get_mut(&pid).unwrap().set_subtree_hash(h);
                Ok(h)
            }
            PageKind::Internal => {
                let (children, seps, right) = {
                    let page = self.staged.get(&pid).unwrap();
                    let n = page.entry_count();
                    let mut children = Vec::with_capacity(n);
                    let mut seps = Vec::with_capacity(n);
                    for i in 0..n {
                        let (sep, c) = page.internal_entry(i);
                        seps.push(sep.to_vec());
                        children.push(c);
                    }
                    (children, seps, page.extra())
                };
                let mut h = Hasher128::new(0x107e_20a1);
                h.update_u64(children.len() as u64);
                let mut any_unhashed = false;
                for (sep, child) in seps.iter().zip(children.iter()) {
                    h.update_bytes(sep);
                    let ch = self.rehash_staged_recursive(*child, height + 1)?;
                    if ch == Hash128(0, 0) {
                        any_unhashed = true;
                    }
                    h.update_u64(ch.0);
                    h.update_u64(ch.1);
                }
                let rh = self.rehash_staged_recursive(right, height + 1)?;
                if rh == Hash128(0, 0) {
                    any_unhashed = true;
                }
                h.update_u64(rh.0);
                h.update_u64(rh.1);
                let out = if any_unhashed {
                    Hash128(0, 0)
                } else {
                    h.finish()
                };
                self.staged.get_mut(&pid).unwrap().set_subtree_hash(out);
                Ok(out)
            }
            _ => Ok(self.staged.get(&pid).unwrap().subtree_hash()),
        }
    }

    /// The value of a new entry in a leaf.
    fn new_value<'v>(&mut self, key: &[u8], value: &'v [u8]) -> Result<LeafValueRef<'v>> {
        if key.len() > MAX_KEY_LEN {
            return Err(StoreError::KeyTooLarge {
                len: key.len(),
                max: MAX_KEY_LEN,
            });
        }
        if value.len() <= MAX_INLINE_VAL_LEN {
            return Ok(LeafValueRef::Inline(value));
        }
        Ok(LeafValueRef::Overflow {
            total_len: value.len() as u32,
            first_page: self.write_overflow(value),
        })
    }

    pub fn write_overflow(&mut self, bytes: &[u8]) -> PageId {
        self.wrote_overflow = true;
        let chunks: Vec<&[u8]> = bytes.chunks(Page::OVERFLOW_CAPACITY).collect();
        let mut next_pid = 0u64;
        for chunk in chunks.into_iter().rev() {
            let pid = self.alloc_page();
            let mut page = Page::new(PageKind::Overflow, self.tx_id);
            page.set_payload(chunk, next_pid);
            let mut h = Hasher128::new(0x0f0f);
            h.update_bytes(chunk);
            h.update_u64(next_pid);
            page.set_subtree_hash(h.finish());
            if self.skip_hashes {
                self.staged.insert(pid, page);
            } else {
                self.flushed_to_cache = true;
                self.cache.put_dirty(pid, page);
            }
            next_pid = pid;
        }
        next_pid
    }
}

impl Drop for PageAlloc<'_> {
    fn drop(&mut self) {
        if self.auto_rollback_on_drop {
            self.rollback();
        }
    }
}

fn corrupt(page_id: PageId, reason: impl Into<String>) -> StoreError {
    StoreError::CorruptPage {
        page_id,
        reason: reason.into(),
    }
}

/// The pages of a large value. A chain that does not have exactly as many bytes as expected is an
/// error, and never a value that is cut off.
struct PageChain<'a> {
    io: &'a dyn StorageIo,
    cache: &'a PageCache,
    kind: PageKind,
    hit: Hit,
    first: PageId,
    next: PageId,
    /// Bytes in the pages from `next` on.
    left: usize,
    // Brent's algorithm: `seen` moves on at each power of two, so that a cycle leads back to it.
    seen: PageId,
    count: usize,
}

impl<'a> PageChain<'a> {
    fn new(
        io: &'a dyn StorageIo,
        cache: &'a PageCache,
        first: PageId,
        total_len: usize,
        kind: PageKind,
    ) -> Self {
        Self::with_hint(io, cache, first, total_len, kind, Hit::Normal)
    }

    fn with_hint(
        io: &'a dyn StorageIo,
        cache: &'a PageCache,
        first: PageId,
        total_len: usize,
        kind: PageKind,
        hit: Hit,
    ) -> Self {
        Self {
            io,
            cache,
            kind,
            hit,
            first,
            next: first,
            left: total_len,
            seen: 0,
            count: 0,
        }
    }

    fn next_page(&mut self) -> Result<Arc<Page>> {
        let pid = self.next;
        if pid == 0 || pid == self.seen {
            return Err(corrupt(self.first, "the chain of pages is broken"));
        }
        self.count += 1;
        if self.count.is_power_of_two() {
            self.seen = pid;
        }
        let page = self.cache.get_with_hint(self.io, pid, self.hit)?;
        let len = self.left.min(Page::OVERFLOW_CAPACITY);
        let is_last = len == self.left;
        if page.kind() != self.kind || page.payload_len() != len || (page.extra() == 0) != is_last {
            return Err(corrupt(pid, "does not belong into this chain of pages"));
        }
        self.left -= len;
        self.next = page.extra();
        Ok(page)
    }
}

/// Read the `total_len` bytes stored in the pages from `first` on.
fn read_chain(
    io: &dyn StorageIo,
    cache: &PageCache,
    first: PageId,
    total_len: usize,
    kind: PageKind,
) -> Result<Vec<u8>> {
    read_chain_with_hint(io, cache, first, total_len, kind, Hit::Normal)
}

fn read_chain_with_hint(
    io: &dyn StorageIo,
    cache: &PageCache,
    first: PageId,
    total_len: usize,
    kind: PageKind,
    hit: Hit,
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(total_len.min(1 << 20));
    let mut chain = PageChain::with_hint(io, cache, first, total_len, kind, hit);
    while chain.left > 0 {
        out.extend_from_slice(chain.next_page()?.payload_slice());
    }
    Ok(out)
}

pub fn read_overflow(
    io: &dyn StorageIo,
    cache: &PageCache,
    pid: PageId,
    total_len: usize,
) -> Result<Vec<u8>> {
    read_chain(io, cache, pid, total_len, PageKind::Overflow)
}

/// Reads a stored value from front to back. The pages of a large value are only read when it gets
/// to them.
pub struct ValueReader<'a> {
    value: LeafValueRef<'a>,
    /// The value itself if it is stored in the leaf.
    inline: &'a [u8],
    chain: PageChain<'a>,
    page: Option<Arc<Page>>,
    /// Position in `page`, or in `inline` if there is no page.
    pos: usize,
    left: usize,
}

/// Builds a shorter version of a stored value for a reader that needs only a part of it. `None`
/// reads the whole value instead.
pub type Shorten<'a> = dyn Fn(&mut ValueReader<'_>) -> Result<Option<Vec<u8>>> + Sync + 'a;

impl<'a> ValueReader<'a> {
    fn new(io: &'a dyn StorageIo, cache: &'a PageCache, value: &LeafValueRef<'a>) -> Self {
        let (inline, first_page, chain_len) = match *value {
            LeafValueRef::Inline(b) => (b, 0, 0),
            LeafValueRef::Overflow {
                total_len,
                first_page,
            } => (&[][..], first_page, total_len as usize),
        };
        Self {
            value: value.clone(),
            inline,
            chain: PageChain::new(io, cache, first_page, chain_len, PageKind::Overflow),
            page: None,
            pos: 0,
            left: inline.len() + chain_len,
        }
    }

    /// Whether the value is stored in pages of its own.
    pub fn is_large(&self) -> bool {
        matches!(self.value, LeafValueRef::Overflow { .. })
    }

    /// Start again with the first byte.
    pub fn rewind(&mut self) {
        *self = Self::new(self.chain.io, self.chain.cache, &self.value.clone());
    }

    /// The next bytes, as far as they can be read without another page.
    pub fn buffered(&self) -> &[u8] {
        let chunk = (self.page.as_deref()).map_or(self.inline, Page::payload_slice);
        let rest = &chunk[self.pos..];
        &rest[..rest.len().min(self.left)]
    }

    /// `false` if the value has fewer than `n` bytes left.
    fn advance(&mut self, mut n: usize, mut keep: impl FnMut(&[u8])) -> Result<bool> {
        if n > self.left {
            return Ok(false);
        }
        self.left -= n;
        while n > 0 {
            let chunk = (self.page.as_deref()).map_or(self.inline, Page::payload_slice);
            let rest = &chunk[self.pos..];
            if rest.is_empty() {
                self.page = Some(self.chain.next_page()?);
                self.pos = 0;
                continue;
            }
            let part = &rest[..n.min(rest.len())];
            keep(part);
            self.pos += part.len();
            n -= part.len();
        }
        Ok(true)
    }

    /// Append the next `n` bytes to `out`. `false` if there are not that many.
    pub fn read(&mut self, n: usize, out: &mut Vec<u8>) -> Result<bool> {
        out.reserve(n.min(self.left));
        self.advance(n, |part| out.extend_from_slice(part))
    }

    /// The next `N` bytes, or `None` if there are not that many.
    pub fn array<const N: usize>(&mut self) -> Result<Option<[u8; N]>> {
        let mut out = [0; N];
        let mut at = 0;
        let ok = self.advance(N, |part| {
            out[at..at + part.len()].copy_from_slice(part);
            at += part.len();
        })?;
        Ok(ok.then_some(out))
    }

    /// Move past the next `n` bytes without copying them. `false` if there are not that many.
    pub fn skip(&mut self, n: usize) -> Result<bool> {
        self.advance(n, |_| {})
    }
}

fn read_value(
    io: &dyn StorageIo,
    cache: &PageCache,
    value: &LeafValueRef<'_>,
    shorten: Option<&Shorten<'_>>,
) -> Result<Vec<u8>> {
    if let Some(shorten) = shorten
        && let Some(short) = shorten(&mut ValueReader::new(io, cache, value))?
    {
        return Ok(short);
    }
    match *value {
        LeafValueRef::Inline(b) => Ok(b.to_vec()),
        LeafValueRef::Overflow {
            total_len,
            first_page,
        } => read_overflow(io, cache, first_page, total_len as usize),
    }
}

pub fn read_meta_blob(
    io: &dyn StorageIo,
    cache: &PageCache,
    pid: PageId,
    total_len: usize,
) -> Result<Vec<u8>> {
    read_chain(io, cache, pid, total_len, PageKind::Meta)
}

fn resolve_leaf_value_owned(
    io: &dyn StorageIo,
    cache: &PageCache,
    v: LeafValueOwned,
) -> Result<Vec<u8>> {
    match v {
        LeafValueOwned::Inline(b) => Ok(b),
        LeafValueOwned::Overflow {
            total_len,
            first_page,
        } => read_chain_with_hint(
            io,
            cache,
            first_page,
            total_len as usize,
            PageKind::Overflow,
            Hit::Once,
        ),
    }
}

fn compute_leaf_hash(io: &dyn StorageIo, cache: &PageCache, page: &Page) -> Result<Hash128> {
    let mut h = Hasher128::new(0x1eaf_cafe);
    let n = page.entry_count();
    h.update_u64(n as u64);
    for i in 0..n {
        let (k, v) = page.leaf_entry(i);
        h.update_bytes(k);
        match v {
            LeafValueRef::Inline(b) => h.update_bytes(b),
            LeafValueRef::Overflow {
                total_len,
                first_page,
            } => {
                let ov = cache.get(io, first_page)?;
                h.update_u64(total_len as u64);
                let ovh = ov.subtree_hash();
                h.update_u64(ovh.0);
                h.update_u64(ovh.1);
            }
        }
    }
    Ok(h.finish())
}

fn compute_internal_hash(io: &dyn StorageIo, cache: &PageCache, page: &Page) -> Result<Hash128> {
    let mut h = Hasher128::new(0x107e_20a1);
    let n = page.entry_count();
    h.update_u64(n as u64);
    for i in 0..n {
        let (sep, child) = page.internal_entry(i);
        h.update_bytes(sep);
        let ch = cache.get_subtree_hash(io, child)?;
        if ch == Hash128(0, 0) {
            return Ok(Hash128(0, 0));
        }
        h.update_u64(ch.0);
        h.update_u64(ch.1);
    }
    let right = page.extra();
    let rh = cache.get_subtree_hash(io, right)?;
    if rh == Hash128(0, 0) {
        return Ok(Hash128(0, 0));
    }
    h.update_u64(rh.0);
    h.update_u64(rh.1);
    Ok(h.finish())
}

/// Zero-copy, zero-`Arc`-clone point lookup: visits `&Page` directly from the 64-shard `PageCache`
/// and passes `&[u8]` directly from the 4KB leaf page without cloning `Arc<Page>` or `Vec<u8>`!
pub fn btree_get_with<R>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    key: &[u8],
    f: impl FnOnce(&[u8]) -> R,
) -> Result<Option<R>> {
    get_and_pass(io, cache, root, key, f, |_, _| {})
}

/// The keys from one that a tree does not have up to the next one it may have.
#[derive(Default)]
pub struct Gap {
    /// None if there are no more keys.
    end: Option<Vec<u8>>,
    is_known: bool,
    #[cfg(debug_assertions)]
    last_key: Vec<u8>,
}

/// Like [`btree_get_with`], for keys that are looked up in ascending order in the same tree: those
/// in the gap that the lookup before has found are not in the tree either.
pub fn btree_get_ascending<R>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    key: &[u8],
    gap: &mut Gap,
    f: impl FnOnce(&[u8]) -> R,
) -> Result<Option<R>> {
    #[cfg(debug_assertions)]
    {
        debug_assert!(*gap.last_key <= *key, "the keys must be in order");
        gap.last_key = key.to_vec();
    }
    if gap.is_known && gap.end.as_deref().is_none_or(|end| key < end) {
        return Ok(None);
    }
    let mut end = gap.end.take();
    let mut has_end = false;
    // Every key or separator is closer than the one before.
    let found = get_and_pass(io, cache, root, key, f, |page, idx| {
        if idx < page.entry_count() {
            let next = match page.kind() {
                PageKind::Leaf => page.leaf_key(idx),
                _ => page.internal_key(idx),
            };
            let end = end.get_or_insert_default();
            end.clear();
            end.extend_from_slice(next);
            has_end = true;
        }
    })?;
    gap.end = end.filter(|_| has_end);
    gap.is_known = found.is_none();
    Ok(found)
}

/// Calls `pass` with the pages on the way to `key` and the index of their first entry after it, but
/// not with the leaf if that has the key.
fn get_and_pass<R>(
    io: &dyn StorageIo,
    cache: &PageCache,
    mut root: PageId,
    key: &[u8],
    f: impl FnOnce(&[u8]) -> R,
    mut pass: impl FnMut(&Page, usize),
) -> Result<Option<R>> {
    if root == 0 {
        return Ok(None);
    }
    enum Step<R> {
        Next(PageId),
        FoundInline(R),
        FoundOverflow(u32, PageId),
        NotFound,
        Corrupt(PageKind),
    }
    let mut f_opt = Some(f);
    for height in 0.. {
        check_depth(root, height)?;
        let step = cache.with_page(io, root, |page| match page.kind() {
            PageKind::Leaf => match page.leaf_search(key) {
                Ok(idx) => {
                    let (_, vref) = page.leaf_entry(idx);
                    match vref {
                        LeafValueRef::Inline(b) => {
                            let func = f_opt.take().unwrap();
                            Step::FoundInline(func(b))
                        }
                        LeafValueRef::Overflow {
                            total_len,
                            first_page,
                        } => Step::FoundOverflow(total_len, first_page),
                    }
                }
                Err(idx) => {
                    pass(page, idx);
                    Step::NotFound
                }
            },
            PageKind::Internal => {
                let (idx, child) = page.internal_find_child(key);
                pass(page, idx);
                Step::Next(child)
            }
            other => Step::Corrupt(other),
        })?;
        match step {
            Step::Next(child) => root = child,
            Step::FoundInline(r) => return Ok(Some(r)),
            Step::FoundOverflow(total_len, first_page) => {
                let len = total_len as usize;
                let func = f_opt.take().unwrap();
                if len <= Page::OVERFLOW_CAPACITY && first_page != 0 {
                    let res = cache.with_page(io, first_page, |ov| {
                        if ov.kind() != PageKind::Overflow
                            || ov.payload_len() != len
                            || ov.extra() != 0
                        {
                            return Err(corrupt(
                                first_page,
                                "does not belong into this chain of pages",
                            ));
                        }
                        Ok(func(ov.payload_slice()))
                    })??;
                    return Ok(Some(res));
                }
                let buf = read_overflow(io, cache, first_page, len)?;
                return Ok(Some(func(&buf)));
            }
            Step::NotFound => return Ok(None),
            Step::Corrupt(other) => {
                return Err(StoreError::CorruptPage {
                    page_id: root,
                    reason: format!("unexpected page kind {other:?} during get"),
                });
            }
        }
    }
    unreachable!()
}

/// Collect up to `>= min_subtrees` disjoint subtrees covering `[start, end)` for parallel
/// multi-core lock-free B+Tree scanning!
pub fn btree_collect_range_subtrees(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    min_subtrees: usize,
) -> Result<Vec<PageId>> {
    if root == 0 {
        return Ok(Vec::new());
    }
    let mut frontier = vec![root];
    let mut height = 0;
    while frontier.len() < min_subtrees {
        check_depth(root, height)?;
        height += 1;
        let mut next = Vec::with_capacity(frontier.len() * 8);
        let mut expanded_any = false;
        for &pid in &frontier {
            let page = cache.get_no_promote(io, pid)?;
            if page.kind() != PageKind::Internal {
                next.push(pid);
                continue;
            }
            expanded_any = true;
            let n = page.entry_count();
            let start_child = match start {
                Some(s) => page.internal_find_child(s).0,
                None => 0,
            };
            for i in start_child..=n {
                if i > 0
                    && let Some(e) = end
                    && page.internal_entry(i - 1).0 >= e
                {
                    break;
                }
                let child = if i < n {
                    page.internal_entry(i).1
                } else {
                    page.extra()
                };
                next.push(child);
            }
        }
        frontier = next;
        if !expanded_any || frontier.is_empty() {
            break;
        }
    }
    Ok(frontier)
}

/// How long it takes to scan some subtrees.
#[derive(Debug, PartialEq)]
pub(crate) struct ScanWork {
    /// As a number of narrow rows: 20,000 take a millisecond or less.
    pub rows: usize,
    /// Most of the leaves, or of the values with their own pages, are not in the cache. So the scan
    /// mostly waits for the disk.
    pub is_cold: bool,
}

/// Looks at a few leaves of `subtrees`, which the scan needs anyway. What the scan does with a row
/// takes `row_cost` times as long as counting it.
pub(crate) fn btree_scan_work(
    io: &dyn StorageIo,
    cache: &PageCache,
    subtrees: &[PageId],
    shorten: Option<&Shorten<'_>>,
    row_cost: usize,
) -> Result<ScanWork> {
    const LEAVES: usize = 8;
    // The pages of wide rows are read much faster than those of narrow ones, but not for free.
    const ROWS_PER_PAGE: usize = 5;
    // Copying this much of a value that has its own pages takes about as long as a row.
    const OVERFLOW_BYTES_PER_ROW: usize = 1024;
    // How far `shorten` reads into a value. The first one with its own pages stands for the others.
    let mut read_up_to = shorten.is_none().then_some(usize::MAX);
    let (mut rows, mut missing) = (0_usize, 0);
    let leaves = subtrees.len().min(LEAVES);
    for i in 0..leaves {
        // Spread out, and not at the ends: those can hold rows of other tables.
        let mut pid = subtrees[(2 * i + 1) * subtrees.len() / (2 * leaves)];
        let mut is_cached = cache.contains(pid);
        let mut page = cache.get_no_promote(io, pid)?;
        let mut depth = 0;
        while page.kind() == PageKind::Internal {
            check_depth(pid, depth)?;
            depth += 1;
            // There are many rows below. If this page was not in the cache, neither are they.
            rows = usize::MAX;
            if is_cached {
                pid = page.internal_child_at(page.entry_count() / 2);
                is_cached = cache.contains(pid);
            }
            if !is_cached {
                break;
            }
            page = cache.get_no_promote(io, pid)?;
        }
        if page.kind() == PageKind::Internal {
            missing += 1;
            continue;
        }
        rows = rows.saturating_add(ROWS_PER_PAGE + row_cost * page.entry_count());
        let mut is_first = true;
        for i in 0..page.entry_count() {
            let value = page.leaf_entry(i).1;
            if let LeafValueRef::Overflow {
                total_len,
                first_page,
            } = value
            {
                let is_value_cached = !is_first || cache.contains(first_page);
                is_first = false;
                let end = match (read_up_to, shorten) {
                    (Some(end), _) => end,
                    (None, Some(shorten)) => {
                        let mut reader = ValueReader::new(io, cache, &value);
                        let is_shortened = shorten(&mut reader)?.is_some();
                        let end = total_len as usize - reader.left;
                        *read_up_to.insert(if is_shortened { end } else { usize::MAX })
                    }
                    (None, None) => usize::MAX,
                };
                is_cached &= is_value_cached || end == 0;
                if end > 0 {
                    let copied = end.min(total_len as usize) / OVERFLOW_BYTES_PER_ROW;
                    rows = rows.saturating_add(ROWS_PER_PAGE + copied);
                }
            }
        }
        missing += usize::from(!is_cached);
    }
    Ok(ScanWork {
        rows: rows.saturating_mul(subtrees.len()) / leaves.max(1),
        is_cold: 2 * missing > leaves,
    })
}

/// Roughly how many entries `[start, end)` holds, for choosing a plan for each query. Reads about one
/// page per tree level, while [`btree_estimate_range`] is closer but may read hundreds: the fan-out of
/// one node stands for that of its siblings.
pub fn btree_rough_range_size(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> Result<u64> {
    if root == 0 {
        return Ok(0);
    }
    let mut nodes = vec![root];
    let mut total = 0u64;
    let mut scale = 1u64;
    let mut depth = 0;
    loop {
        check_depth(nodes[0], depth)?;
        depth += 1;
        let mut entries = 0u64;
        let mut children = Vec::new();
        for &pid in &nodes {
            let page = cache.get_no_promote(io, pid)?;
            let n = page.entry_count();
            match page.kind() {
                PageKind::Leaf => {
                    let at = |key: &[u8]| match page.leaf_search(key) {
                        Ok(i) | Err(i) => i,
                    };
                    let last = end.map_or(n, at);
                    entries += last.saturating_sub(start.map_or(0, at)) as u64;
                }
                PageKind::Internal => {
                    let first = start.map_or(0, |s| page.internal_find_child(s).0);
                    let last = end.map_or(n, |e| page.internal_find_child(e).0);
                    children.extend((first..=last).map(|i| page.internal_child_at(i)));
                }
                other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
            }
        }
        // In trees written by older versions, a level can hold both leaves and internal pages.
        total = total.saturating_add(entries.saturating_mul(scale));
        if children.is_empty() {
            return Ok(total);
        }
        // The outer nodes may lie mostly outside the range, those between them never do.
        if children.len() > 2 {
            scale = scale.saturating_mul(children.len() as u64 - 1);
            children = vec![children[children.len() / 2]];
        }
        nodes = children;
    }
}

/// Keys that cut `[start, end)` into parts of roughly the same size, in order. At least `parts - 1` if
/// the range is that many pages long. Reads about one page per tree level, and at most `parts` more.
pub fn btree_split_keys(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    parts: usize,
) -> Result<Vec<Vec<u8>>> {
    let mut nodes = vec![root];
    // What lies between the nodes of a level.
    let mut keys: Vec<Vec<u8>> = Vec::new();
    let mut depth = 0;
    while root != 0 && keys.len() + 1 < parts {
        check_depth(root, depth)?;
        depth += 1;
        let (mut children, mut finer) = (Vec::new(), Vec::new());
        for (i, &pid) in nodes.iter().enumerate() {
            if i > 0 {
                finer.push(keys[i - 1].clone());
            }
            let page = cache.get(io, pid)?;
            if page.kind() != PageKind::Internal {
                // Older versions could leave leaves next to internal pages.
                children.push(pid);
                continue;
            }
            let first = start.map_or(0, |s| page.internal_find_child(s).0);
            let last = end.map_or(page.entry_count(), |e| page.internal_find_child(e).0);
            for child in first..=last {
                if child > first {
                    finer.push(page.internal_entry(child - 1).0.to_vec());
                }
                children.push(page.internal_child_at(child));
            }
        }
        if children == nodes {
            break;
        }
        (nodes, keys) = (children, finer);
    }
    Ok(keys)
}

/// Zero-copy streaming prefix scan: visits every `(key, val)` in `[start, end)` directly from 4KB
/// leaf pages without allocating `Vec<(Vec<u8>, Vec<u8>)>`! Return `Ok(false)` from `f` to stop early.
/// `shorten` applies to values outside of the leaf only.
pub fn btree_for_each_range<E>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    shorten: Option<&Shorten<'_>>,
    f: &mut impl FnMut(&[u8], &[u8]) -> std::result::Result<bool, E>,
) -> std::result::Result<bool, std::result::Result<StoreError, E>> {
    btree_visit_range(io, cache, root, start, end, &mut |k, value| match value {
        LeafValueRef::Inline(b) => f(k, b).map_err(Err),
        LeafValueRef::Overflow { .. } => {
            let buf = read_value(io, cache, &value, shorten).map_err(Ok)?;
            f(k, &buf).map_err(Err)
        }
    })
}

/// Zero-copy streaming prefix scan of keys only in `[start, end)` without reading overflow
/// values. Return `Ok(false)` from `f` to stop early.
pub fn btree_for_each_key_in_range<E>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    f: &mut impl FnMut(&[u8]) -> std::result::Result<bool, E>,
) -> std::result::Result<bool, std::result::Result<StoreError, E>> {
    btree_visit_range(io, cache, root, start, end, &mut |k, _| f(k).map_err(Err))
}

/// [`btree_for_each_range`] from the other end, in descending key order.
pub fn btree_for_each_range_rev<E>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    shorten: Option<&Shorten<'_>>,
    f: &mut impl FnMut(&[u8], &[u8]) -> std::result::Result<bool, E>,
) -> std::result::Result<bool, std::result::Result<StoreError, E>> {
    btree_visit_range_rev(io, cache, root, start, end, &mut |k, value| match value {
        LeafValueRef::Inline(b) => f(k, b).map_err(Err),
        LeafValueRef::Overflow { .. } => {
            let buf = read_value(io, cache, &value, shorten).map_err(Ok)?;
            f(k, &buf).map_err(Err)
        }
    })
}

/// Like [`btree_for_each_range`], without reading values that are not in the leaf.
fn btree_visit_range<E>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    f: &mut impl FnMut(
        &[u8],
        LeafValueRef<'_>,
    ) -> std::result::Result<bool, std::result::Result<StoreError, E>>,
) -> std::result::Result<bool, std::result::Result<StoreError, E>> {
    if root == 0 {
        return Ok(true);
    }
    let mut order = LeafOrder::default();
    // The internal pages above the next one, each with the index of its next child.
    let mut stack: Vec<(Arc<Page>, usize)> = Vec::with_capacity(8);
    let mut pid = root;
    loop {
        check_depth(pid, stack.len()).map_err(Ok)?;
        let page = cache.get(io, pid).map_err(Ok)?;
        match page.kind() {
            PageKind::Leaf => {
                order.check(pid, &page).map_err(Ok)?;
                let n = page.entry_count();
                let first = match start {
                    Some(s) => match page.leaf_search(s) {
                        Ok(i) | Err(i) => i,
                    },
                    None => 0,
                };
                for i in first..n {
                    let (k, vref) = page.leaf_entry(i);
                    if let Some(e) = end
                        && k >= e
                    {
                        return Ok(false);
                    }
                    if !f(k, vref)? {
                        return Ok(false);
                    }
                }
            }
            PageKind::Internal => {
                let first = start.map_or(0, |s| page.internal_find_child(s).0);
                stack.push((page, first));
            }
            other => {
                return Err(Ok(corrupt(pid, format!("unexpected page kind {other:?}"))));
            }
        }
        pid = loop {
            let Some((page, next)) = stack.last_mut() else {
                return Ok(true);
            };
            let i = *next;
            if i > page.entry_count() {
                stack.pop();
                continue;
            }
            if i > 0
                && let Some(e) = end
                && page.internal_key(i - 1) >= e
            {
                return Ok(false);
            }
            *next += 1;
            break page.internal_child_at(i);
        };
    }
}

/// Count the exact number of keys in `[start, end)` by summing leaf entry counts without reading
/// any values or overflow pages. Calls `tick` once per leaf page so timeouts and cancels stay
/// responsive.
pub fn btree_count_range<E>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    tick: &mut impl FnMut() -> std::result::Result<(), E>,
) -> std::result::Result<u64, std::result::Result<StoreError, E>> {
    if root == 0 {
        return Ok(0);
    }
    if let (Some(s), Some(e)) = (start, end)
        && s >= e
    {
        return Ok(0);
    }
    let mut count = 0u64;
    let mut order = LeafOrder::default();
    let mut stack: Vec<(Arc<Page>, usize)> = Vec::with_capacity(8);
    let mut pid = root;
    loop {
        check_depth(pid, stack.len()).map_err(Ok)?;
        let page = cache.get_no_promote(io, pid).map_err(Ok)?;
        match page.kind() {
            PageKind::Leaf => {
                tick().map_err(Err)?;
                order.check(pid, &page).map_err(Ok)?;
                let n = page.entry_count();
                if n > 0 {
                    let lo = match start {
                        Some(s) if page.leaf_key(0) < s => match page.leaf_search(s) {
                            Ok(i) | Err(i) => i,
                        },
                        _ => 0,
                    };
                    if let Some(e) = end
                        && page.leaf_key(n - 1) >= e
                    {
                        let hi = match page.leaf_search(e) {
                            Ok(i) | Err(i) => i,
                        };
                        count += hi.saturating_sub(lo) as u64;
                        return Ok(count);
                    }
                    count += (n - lo) as u64;
                }
            }
            PageKind::Internal => {
                let first = start.map_or(0, |s| page.internal_find_child(s).0);
                stack.push((page, first));
            }
            other => {
                return Err(Ok(corrupt(pid, format!("unexpected page kind {other:?}"))));
            }
        }
        pid = loop {
            let Some((page, next)) = stack.last_mut() else {
                return Ok(count);
            };
            let i = *next;
            if i > page.entry_count() {
                stack.pop();
                continue;
            }
            if i > 0
                && let Some(e) = end
                && page.internal_key(i - 1) >= e
            {
                return Ok(count);
            }
            *next += 1;
            break page.internal_child_at(i);
        };
    }
}

/// Lock-free point existence check in a CoW B+Tree rooted at `root` without reading overflow
/// values.
pub fn btree_contains_key(
    io: &dyn StorageIo,
    cache: &PageCache,
    mut root: PageId,
    key: &[u8],
) -> Result<bool> {
    if root == 0 {
        return Ok(false);
    }
    for height in 0.. {
        check_depth(root, height)?;
        let page = cache.get_no_promote(io, root)?;
        match page.kind() {
            PageKind::Leaf => return Ok(page.leaf_search(key).is_ok()),
            PageKind::Internal => {
                let (_, child) = page.internal_find_child(key);
                root = child;
            }
            other => {
                return Err(StoreError::CorruptPage {
                    page_id: root,
                    reason: format!("unexpected page kind {other:?} in B+Tree"),
                });
            }
        }
    }
    unreachable!()
}

/// Lock-free parallel-safe point lookup in a CoW B+Tree rooted at `root`.
pub fn btree_get(
    io: &dyn StorageIo,
    cache: &PageCache,
    mut root: PageId,
    key: &[u8],
    shorten: Option<&Shorten<'_>>,
) -> Result<Option<Vec<u8>>> {
    if root == 0 {
        return Ok(None);
    }
    for height in 0.. {
        check_depth(root, height)?;
        let page = cache.get(io, root)?;
        match page.kind() {
            PageKind::Leaf => match page.leaf_search(key) {
                Ok(idx) => {
                    let (_, vref) = page.leaf_entry(idx);
                    return read_value(io, cache, &vref, shorten).map(Some);
                }
                Err(_) => return Ok(None),
            },
            PageKind::Internal => {
                let (_, child) = page.internal_find_child(key);
                root = child;
            }
            other => {
                return Err(StoreError::CorruptPage {
                    page_id: root,
                    reason: format!("unexpected page kind {other:?} in B+Tree"),
                });
            }
        }
    }
    unreachable!()
}

/// How many pages are above the leaf for this key. In trees written by older versions, that is not
/// the same for all leaves.
pub(crate) fn btree_levels_above(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    key: &[u8],
) -> Result<usize> {
    let mut pid = root;
    for height in 0.. {
        check_depth(pid, height)?;
        let page = cache.get_no_promote(io, pid)?;
        if page.kind() != PageKind::Internal {
            return Ok(height);
        }
        pid = page.internal_find_child(key).1;
    }
    unreachable!()
}

/// Have the leaves with these sorted keys read, and first the pages on the levels above them. This
/// waits for those, but only once for each level. Leaves on other levels are read later or here.
/// Leaves out the one with the key `first`, which is needed next. `in_order`: so are the others, as
/// sorted.
pub(crate) fn btree_read_ahead(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    levels_above: usize,
    keys: &[&[u8]],
    (first, in_order): (&[u8], bool),
    ahead: &mut PagesAhead,
) -> Result<()> {
    let mut nodes = vec![(root, keys)];
    for level in 1..=levels_above {
        let mut children = Vec::new();
        for (pid, mut keys) in nodes {
            let page = cache.get_no_promote(io, pid)?;
            if page.kind() != PageKind::Internal {
                continue;
            }
            while let Some(first) = keys.first() {
                let (i, child) = page.internal_find_child(first);
                let here = if i < page.entry_count() {
                    let end = page.internal_key(i);
                    keys.partition_point(|&key| key < end)
                } else {
                    keys.len()
                };
                children.push((child, &keys[..here]));
                keys = &keys[here..];
            }
        }
        let are_leaves = level == levels_above;
        let is_next = |keys: &[&[u8]]| are_leaves && keys.binary_search(&first).is_ok();
        let later = children.iter().filter(|(_, keys)| !is_next(keys));
        // All that were on their way have been read.
        let later = later.map(|(pid, _)| *pid).collect();
        cache.read_ahead(io, later, are_leaves && in_order, ahead);
        nodes = children;
    }
    Ok(())
}

/// Ordered range scan `[start, end)` with optional early-stop `limit` (reads only needed leaves!).
#[allow(clippy::too_many_arguments)]
pub fn btree_range_limit(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: Option<usize>,
    shorten: Option<&Shorten<'_>>,
    out: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<()> {
    let limit = limit.unwrap_or(usize::MAX);
    if out.len() >= limit {
        return Ok(());
    }
    let mut push = |k: &[u8], value: LeafValueRef<'_>| {
        let value = read_value(io, cache, &value, shorten).map_err(Ok)?;
        out.push((k.to_vec(), value));
        Ok(out.len() < limit)
    };
    match btree_visit_range::<Infallible>(io, cache, root, start, end, &mut push) {
        Ok(_) => Ok(()),
        Err(Ok(e)) => Err(e),
        Err(Err(never)) => match never {},
    }
}

/// Like [`btree_range_limit`] from the other end: the last `limit` entries of `[start, end)`, in
/// descending key order.
#[allow(clippy::too_many_arguments)]
pub fn btree_range_rev_limit(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: usize,
    shorten: Option<&Shorten<'_>>,
    out: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<()> {
    if out.len() >= limit {
        return Ok(());
    }
    let mut push = |k: &[u8], value: LeafValueRef<'_>| {
        out.push((
            k.to_vec(),
            read_value(io, cache, &value, shorten).map_err(Ok)?,
        ));
        Ok(out.len() < limit)
    };
    match btree_visit_range_rev::<Infallible>(io, cache, root, start, end, &mut push) {
        Ok(_) => Ok(()),
        Err(Ok(e)) => Err(e),
        Err(Err(never)) => match never {},
    }
}

/// [`btree_visit_range`] from the other end.
fn btree_visit_range_rev<E>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    f: &mut impl FnMut(
        &[u8],
        LeafValueRef<'_>,
    ) -> std::result::Result<bool, std::result::Result<StoreError, E>>,
) -> std::result::Result<bool, std::result::Result<StoreError, E>> {
    if root == 0 {
        return Ok(true);
    }
    // As in `btree_visit_range`, but with the number of children that are left, and the first
    // key of the leaf before.
    let mut stack: Vec<(Arc<Page>, usize)> = Vec::with_capacity(8);
    let mut above: Option<Vec<u8>> = None;
    let mut pid = root;
    loop {
        check_depth(pid, stack.len()).map_err(Ok)?;
        let page = cache.get(io, pid).map_err(Ok)?;
        match page.kind() {
            PageKind::Leaf => {
                let n = page.entry_count();
                if n == 0 {
                    return Err(Ok(corrupt(pid, "empty leaf")));
                }
                if (above.as_deref()).is_some_and(|k| page.leaf_key(n - 1) >= k) {
                    return Err(Ok(corrupt(pid, "keys out of order")));
                }
                above = Some(page.leaf_key(0).to_vec());
                let n = match end {
                    Some(e) => match page.leaf_search(e) {
                        Ok(i) | Err(i) => i,
                    },
                    None => n,
                };
                for i in (0..n).rev() {
                    let (k, vref) = page.leaf_entry(i);
                    if start.is_some_and(|s| k < s) || !f(k, vref)? {
                        return Ok(false);
                    }
                }
            }
            PageKind::Internal => {
                let last = end.map_or(page.entry_count(), |e| page.internal_find_child(e).0);
                stack.push((page, last + 1));
            }
            other => {
                return Err(Ok(corrupt(pid, format!("unexpected page kind {other:?}"))));
            }
        }
        pid = loop {
            let Some((page, left)) = stack.last_mut() else {
                return Ok(true);
            };
            if *left == 0 {
                stack.pop();
                continue;
            }
            *left -= 1;
            let i = *left;
            if i < page.entry_count() && start.is_some_and(|s| page.internal_key(i) <= s) {
                return Ok(false);
            }
            break page.internal_child_at(i);
        };
    }
}

/// Pages `btree_estimate_range` reads per tree level at most.
const ESTIMATE_PAGES_PER_LEVEL: usize = 256;
/// Pages it reads of a larger level that holds only leaves. They differ far less in size than
/// subtrees do, so a small sample is enough.
const ESTIMATE_LEAF_SAMPLE: usize = 32;

/// `count` positions in `0..len`, one in each of `count` equal slices. Where in the slice is
/// scattered, so that a repeating pattern in the data does not line up with the sample.
pub fn sample_positions(len: usize, count: usize) -> impl Iterator<Item = usize> {
    (0..count).map(move |i| {
        let (from, to) = (i * len / count, (i + 1) * len / count);
        from + mix64(i as u64) as usize % (to - from).max(1)
    })
}

/// Number of entries in `[start, end)`, without reading values. Exact while no tree level has more
/// than `ESTIMATE_PAGES_PER_LEVEL` pages in the range. Above that, a sample of the pages stands in
/// for the rest of their level, so the cost depends on the height of the tree and not on its size.
pub fn btree_estimate_range(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> Result<u64> {
    if root == 0 {
        return Ok(0);
    }
    let mut level = vec![root];
    // How many pages each page in `level` stands for.
    let mut scale = 1.0_f64;
    let mut total = 0.0_f64;
    // Following a damaged tree can lead in circles.
    let mut seen = FxHashSet::default();
    while !level.is_empty() {
        let most = level.len().min(ESTIMATE_PAGES_PER_LEVEL);
        let mut visit = most;
        if level.len() > ESTIMATE_PAGES_PER_LEVEL {
            visit = ESTIMATE_LEAF_SAMPLE;
        }
        let (mut entries, mut children) = read_level_sample(io, cache, &level, visit, start, end)?;
        if visit < most && !children.is_empty() {
            // Subtrees can differ a lot in size.
            visit = most;
            (entries, children) = read_level_sample(io, cache, &level, visit, start, end)?;
        }
        for pid in sample_positions(level.len(), visit).map(|i| level[i]) {
            if !seen.insert(pid) {
                return Err(corrupt(pid, "the tree uses this page twice"));
            }
        }
        scale *= level.len() as f64 / visit as f64;
        // Subtrees can differ in height, so one level can hold both leaves and internal pages.
        total += entries as f64 * scale;
        level = children;
    }
    Ok(total.round() as u64)
}

/// Entries and child pages in `[start, end)` of `visit` pages of `level`.
fn read_level_sample(
    io: &dyn StorageIo,
    cache: &PageCache,
    level: &[PageId],
    visit: usize,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> Result<(usize, Vec<PageId>)> {
    let mut entries = 0usize;
    let mut children = Vec::new();
    for pid in sample_positions(level.len(), visit).map(|i| level[i]) {
        let page = cache.get_no_promote(io, pid)?;
        match page.kind() {
            PageKind::Leaf => {
                let bound = |key: Option<&[u8]>, open: usize| match key {
                    Some(k) => page.leaf_search(k).unwrap_or_else(|i| i),
                    None => open,
                };
                let first = bound(start, 0);
                entries += bound(end, page.entry_count()).saturating_sub(first);
            }
            PageKind::Internal => {
                let first = start.map_or(0, |s| page.internal_find_child(s).0);
                // The child that `end` falls in may still hold smaller keys.
                let last = end.map_or(page.entry_count(), |e| page.internal_find_child(e).0);
                children.extend((first..=last).map(|c| page.internal_child_at(c)));
            }
            other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
        }
    }
    Ok((entries, children))
}

/// Summary returned by [`btree_sample_range`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SampleRangeStats {
    /// Exact entry count in `[start, end)` when `is_exact` is `true`, otherwise an unbiased
    /// Horvitz-Thompson estimate derived from the sampled B+Tree paths.
    pub estimated_rows: u64,
    /// Number of leaf pages visited (all via `get_no_promote`).
    pub leaves_visited: usize,
    /// `true` when every leaf in `[start, end)` was visited (small/medium range).
    pub is_exact: bool,
}

/// Maximum pages at a single B+Tree level scanned exhaustively by [`btree_sample_range`] (~4 MB of
/// 4 KB leaf pages, giving exact row counts for tables up to ~40k–60k narrow rows).
const SAMPLE_EXACT_LEAF_LIMIT: usize = 1024;

/// Maximum independent root-to-leaf probes made by [`btree_sample_range`] on large tables.
/// Keeps leaf I/O bounded (~8 MB max) while giving ~1,500–2,048 independent uniform row samples
/// with zero intra-leaf clustering bias.
const SAMPLE_LARGE_PROBES: usize = 2048;

struct SampleRng(u64);

impl SampleRng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        mix64(self.0)
    }

    #[inline]
    fn gen_range(&mut self, bound: u64) -> u64 {
        debug_assert!(bound > 0);
        let threshold = bound.wrapping_neg() % bound;
        loop {
            let r = self.next_u64();
            if r >= threshold {
                return r % bound;
            }
        }
    }

    #[inline]
    fn next_f64(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
    }
}

/// Exact uniform random `k`-subset of `0..n` without replacement, returned sorted ascending
/// (Floyd's Algorithm F2, O(k) time).
fn pick_distinct_sorted_u64(rng: &mut SampleRng, n: u64, k: usize) -> Vec<u64> {
    let k = (k as u64).min(n) as usize;
    if k == 0 {
        return Vec::new();
    }
    if k == 1 {
        return vec![rng.gen_range(n)];
    }
    if k <= 32 {
        let mut picked = Vec::with_capacity(k);
        for j in (n - k as u64)..n {
            let t = rng.gen_range(j + 1);
            if picked.contains(&t) {
                picked.push(j);
            } else {
                picked.push(t);
            }
        }
        picked.sort_unstable();
        return picked;
    }
    let mut set = FxHashSet::with_capacity_and_hasher(k, FxBuildHasher);
    for j in (n - k as u64)..n {
        let t = rng.gen_range(j + 1);
        if !set.insert(t) {
            set.insert(j);
        }
    }
    let mut picked: Vec<u64> = set.into_iter().collect();
    picked.sort_unstable();
    picked
}

#[inline]
fn leaf_range_slice(page: &Page, start: Option<&[u8]>, end: Option<&[u8]>) -> (usize, usize) {
    let bound = |key: Option<&[u8]>, open: usize| match key {
        Some(k) => page.leaf_search(k).unwrap_or_else(|i| i),
        None => open,
    };
    let first = bound(start, 0);
    let last = bound(end, page.entry_count());
    (first, last.saturating_sub(first))
}

fn emit_leaf_value<E>(
    io: &dyn StorageIo,
    cache: &PageCache,
    key: &[u8],
    value: LeafValueRef<'_>,
    f: &mut impl FnMut(&[u8], &[u8]) -> std::result::Result<bool, E>,
) -> std::result::Result<bool, std::result::Result<StoreError, E>> {
    match value {
        LeafValueRef::Inline(b) => f(key, b).map_err(Err),
        LeafValueRef::Overflow {
            total_len,
            first_page,
        } => {
            let buf = read_chain_with_hint(
                io,
                cache,
                first_page,
                total_len as usize,
                PageKind::Overflow,
                Hit::Once,
            )
            .map_err(Ok)?;
            f(key, &buf).map_err(Err)
        }
    }
}

/// Cached leaf slice retained across Pass 1 -> Pass 2 of [`btree_sample_range`].
type SampledLeaf = (Arc<Page>, usize, usize);
type SampleFrontierEntry = (PageId, Option<SampledLeaf>);

/// Scan-resistant, bounded-I/O B+Tree range sampler for `ANALYZE` and background auto-`ANALYZE`.
///
/// - Reads **all** internal, leaf, and overflow pages without promoting them in S3-FIFO
///   (`cache.get_no_promote` + `Hit::Once`), keeping hot OLTP working sets intact.
/// - For small/medium ranges (`<= SAMPLE_EXACT_LEAF_LIMIT` pages per level), visits every leaf
///   to return an **exact** row count and selects up to `target_samples` uniform random rows
///   without reading overflow chains for skipped rows.
/// - For large ranges, performs independent Olken-style root-to-leaf probes with Horvitz-Thompson
///   row-count estimation and probability-proportional-to-size (PPS) row acceptance, yielding
///   unbiased uniform random rows in **strictly ascending key order** (preserving Spearman
///   `correlation` and avoiding intra-leaf clustering bias on `n_distinct`).
#[allow(clippy::too_many_arguments)]
pub fn btree_sample_range<E>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    target_samples: usize,
    seed: u64,
    f: &mut impl FnMut(&[u8], &[u8]) -> std::result::Result<bool, E>,
) -> std::result::Result<SampleRangeStats, std::result::Result<StoreError, E>> {
    if root == 0 || matches!((start, end), (Some(s), Some(e)) if s >= e) {
        return Ok(SampleRangeStats {
            estimated_rows: 0,
            leaves_visited: 0,
            is_exact: true,
        });
    }

    // Each frontier entry holds `(pid, Option<(Arc<Page>, first, count)>)` where `Some` means
    // `pid` was already verified to be a `Leaf` with in-range entries `first..first + count`.
    // Retaining the `Arc<Page>` across Pass 1 -> Pass 2 avoids re-reading cold leaves from disk
    // under tight caches when `get_no_promote` evicts Pass 1 pages from S3-FIFO's Small queue.
    let mut frontier: Vec<SampleFrontierEntry> = vec![(root, None)];
    let mut seen = FxHashSet::default();
    let mut leaves_visited = 0usize;
    let mut height = 0usize;

    loop {
        check_depth(root, height).map_err(Ok)?;
        height += 1;
        let mut next: Vec<SampleFrontierEntry> = Vec::with_capacity(frontier.len());
        let mut expanded_any = false;

        for (pid, leaf_info) in frontier {
            if leaf_info.is_some() {
                next.push((pid, leaf_info));
                continue;
            }
            if !seen.insert(pid) {
                return Err(Ok(corrupt(pid, "the tree uses this page twice")));
            }
            let page = cache.get_no_promote(io, pid).map_err(Ok)?;
            match page.kind() {
                PageKind::Leaf => {
                    leaves_visited += 1;
                    let (first, count) = leaf_range_slice(&page, start, end);
                    next.push((pid, Some((page, first, count))));
                }
                PageKind::Internal => {
                    expanded_any = true;
                    let first = start.map_or(0, |s| page.internal_find_child(s).0);
                    let last = end.map_or(page.entry_count(), |e| page.internal_find_child(e).0);
                    if first > last {
                        return Err(Ok(corrupt(pid, "internal keys out of order")));
                    }
                    for c in first..=last {
                        next.push((page.internal_child_at(c), None));
                    }
                }
                other => {
                    return Err(Ok(corrupt(pid, format!("unexpected page kind {other:?}"))));
                }
            }
        }

        if !expanded_any {
            frontier = next;
            break;
        }
        if next.len() > SAMPLE_EXACT_LEAF_LIMIT {
            return sample_large_level(
                io,
                cache,
                root,
                next,
                height,
                leaves_visited,
                start,
                end,
                target_samples,
                seed,
                seen,
                f,
            );
        }
        frontier = next;
    }

    // Exact mode: every entry in `frontier` is a leaf in strict ascending key order.
    let mut exact_total = 0u64;
    let mut exact_leaves: Vec<(Arc<Page>, usize, usize)> = Vec::with_capacity(frontier.len());
    for (_, leaf_info) in frontier {
        let (page, first, count) = leaf_info.unwrap();
        if count > 0 {
            exact_total = exact_total.saturating_add(count as u64);
            exact_leaves.push((page, first, count));
        }
    }

    if exact_total == 0 || target_samples == 0 {
        return Ok(SampleRangeStats {
            estimated_rows: exact_total,
            leaves_visited,
            is_exact: true,
        });
    }

    if exact_total <= target_samples as u64 {
        'all: for (page, first, count) in exact_leaves {
            for i in first..first + count {
                let (k, vref) = page.leaf_entry(i);
                if !emit_leaf_value(io, cache, k, vref, f)? {
                    break 'all;
                }
            }
        }
    } else {
        let mut rng = SampleRng::new(seed);
        let chosen = pick_distinct_sorted_u64(&mut rng, exact_total, target_samples);
        let mut base = 0u64;
        let mut pos = 0usize;
        'sampled: for (page, first, count) in exact_leaves {
            let end_idx = base + count as u64;
            if pos >= chosen.len() {
                break;
            }
            while pos < chosen.len() && chosen[pos] < end_idx {
                let offset = (chosen[pos] - base) as usize;
                pos += 1;
                let (k, vref) = page.leaf_entry(first + offset);
                if !emit_leaf_value(io, cache, k, vref, f)? {
                    break 'sampled;
                }
            }
            base = end_idx;
        }
    }

    Ok(SampleRangeStats {
        estimated_rows: exact_total,
        leaves_visited,
        is_exact: true,
    })
}

#[allow(clippy::too_many_arguments)]
fn sample_large_level<E>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    nodes: Vec<SampleFrontierEntry>,
    mut height: usize,
    mut leaves_visited: usize,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    target_samples: usize,
    seed: u64,
    mut seen: FxHashSet<PageId>,
    f: &mut impl FnMut(&[u8], &[u8]) -> std::result::Result<bool, E>,
) -> std::result::Result<SampleRangeStats, std::result::Result<StoreError, E>> {
    struct ProbeGroup {
        pid: PageId,
        leaf_info: Option<(Arc<Page>, usize, usize)>,
        /// Inverse inclusion probability of one probe along this path (`product` of fanouts).
        weight: f64,
        /// Number of independent probes coalesced onto this node.
        draws: usize,
    }

    let mut rng = SampleRng::new(seed);
    let m = nodes.len();
    let num_probes = if target_samples == 0 {
        256
    } else {
        target_samples.min(SAMPLE_LARGE_PROBES)
    };

    // Draw `num_probes` independent indices in `0..m` with replacement, sort ascending to preserve
    // exact B+Tree key order, and coalesce duplicate picks so each page is read at most once.
    let mut picks: Vec<usize> = (0..num_probes)
        .map(|_| rng.gen_range(m as u64) as usize)
        .collect();
    picks.sort_unstable();

    let mut active: Vec<ProbeGroup> = Vec::with_capacity(num_probes);
    let mut i = 0;
    while i < picks.len() {
        let idx = picks[i];
        let mut cnt = 1;
        while i + cnt < picks.len() && picks[i + cnt] == idx {
            cnt += 1;
        }
        let (pid, ref leaf_info) = nodes[idx];
        active.push(ProbeGroup {
            pid,
            leaf_info: leaf_info.clone(),
            weight: m as f64,
            draws: cnt,
        });
        i += cnt;
    }
    drop(nodes);

    // Descend all probe groups in lock-step while preserving strict ascending key order.
    loop {
        check_depth(root, height).map_err(Ok)?;
        height += 1;
        let mut next_active: Vec<ProbeGroup> = Vec::with_capacity(active.len());
        let mut expanded_any = false;

        for group in active {
            if group.leaf_info.is_some() {
                next_active.push(group);
                continue;
            }
            if !seen.insert(group.pid) {
                return Err(Ok(corrupt(group.pid, "the tree uses this page twice")));
            }
            let page = cache.get_no_promote(io, group.pid).map_err(Ok)?;
            match page.kind() {
                PageKind::Leaf => {
                    leaves_visited += 1;
                    let (first, count) = leaf_range_slice(&page, start, end);
                    next_active.push(ProbeGroup {
                        pid: group.pid,
                        leaf_info: Some((page, first, count)),
                        weight: group.weight,
                        draws: group.draws,
                    });
                }
                PageKind::Internal => {
                    expanded_any = true;
                    let first = start.map_or(0, |s| page.internal_find_child(s).0);
                    let last = end.map_or(page.entry_count(), |e| page.internal_find_child(e).0);
                    if first > last {
                        return Err(Ok(corrupt(group.pid, "internal keys out of order")));
                    }
                    let span = last - first + 1;
                    let child_weight = group.weight * (span as f64);
                    if group.draws == 1 {
                        let pick = first + rng.gen_range(span as u64) as usize;
                        next_active.push(ProbeGroup {
                            pid: page.internal_child_at(pick),
                            leaf_info: None,
                            weight: child_weight,
                            draws: 1,
                        });
                    } else {
                        let mut child_picks: Vec<usize> = (0..group.draws)
                            .map(|_| first + rng.gen_range(span as u64) as usize)
                            .collect();
                        child_picks.sort_unstable();
                        let mut ci = 0;
                        while ci < child_picks.len() {
                            let c = child_picks[ci];
                            let mut ccnt = 1;
                            while ci + ccnt < child_picks.len() && child_picks[ci + ccnt] == c {
                                ccnt += 1;
                            }
                            next_active.push(ProbeGroup {
                                pid: page.internal_child_at(c),
                                leaf_info: None,
                                weight: child_weight,
                                draws: ccnt,
                            });
                            ci += ccnt;
                        }
                    }
                }
                other => {
                    return Err(Ok(corrupt(
                        group.pid,
                        format!("unexpected page kind {other:?}"),
                    )));
                }
            }
        }

        active = next_active;
        if !expanded_any {
            break;
        }
    }

    // Unbiased Horvitz-Thompson row count estimate across all `num_probes` independent probes.
    let mut total_mass = 0.0_f64;
    let mut max_draw_mass = 0.0_f64;
    let mut any_row = false;
    for g in &active {
        let (_, _, count) = g.leaf_info.as_ref().unwrap();
        if *count > 0 {
            any_row = true;
            let dm = g.weight * (*count as f64);
            total_mass += dm * (g.draws as f64);
            if dm > max_draw_mass {
                max_draw_mass = dm;
            }
        }
    }
    let estimated_rows = if !any_row {
        0
    } else {
        (total_mass / (num_probes as f64)).round().max(1.0) as u64
    };
    if !any_row || target_samples == 0 {
        return Ok(SampleRangeStats {
            estimated_rows,
            leaves_visited,
            is_exact: false,
        });
    }

    // Probability-proportional-to-size (PPS) row acceptance ensures every row in the B+Tree has
    // equal inclusion probability regardless of leaf density, row width, or internal fanout.
    // When `use_exact_pps` is false, systematic PPS rounding guarantees total selected rows never
    // overshoot `num_probes <= target_samples`, avoiding right-tail truncation bias.
    let expected_accepted = total_mass / max_draw_mass;
    let use_exact_pps = expected_accepted >= (num_probes as f64) * 0.4;
    let mut sys_acc = rng.next_f64();
    let mut sys_prev_floor = 0usize;
    let mut emitted = 0usize;

    'emit: for g in active {
        let (page, first, count) = g.leaf_info.unwrap();
        if count == 0 {
            continue;
        }
        let dm = g.weight * (count as f64);
        let take = if use_exact_pps {
            let p = dm / max_draw_mass;
            let mut k = 0usize;
            for _ in 0..g.draws {
                if p >= 1.0 || rng.next_f64() < p {
                    k += 1;
                }
            }
            k.min(count)
        } else {
            let expected_k = (num_probes as f64) * (dm * (g.draws as f64)) / total_mass;
            sys_acc += expected_k;
            let next_floor = sys_acc.floor() as usize;
            let delta = next_floor.saturating_sub(sys_prev_floor);
            sys_prev_floor = next_floor;
            delta.min(count)
        };
        let remaining = target_samples.saturating_sub(emitted);
        let take = take.min(remaining);
        if take == 0 {
            continue;
        }
        let slots = pick_distinct_sorted_u64(&mut rng, count as u64, take);
        for s in slots {
            let (k, vref) = page.leaf_entry(first + s as usize);
            let keep_going = emit_leaf_value(io, cache, k, vref, f)?;
            emitted += 1;
            if !keep_going || emitted >= target_samples {
                break 'emit;
            }
        }
    }

    Ok(SampleRangeStats {
        estimated_rows,
        leaves_visited,
        is_exact: false,
    })
}

pub fn btree_range(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    out: &mut Vec<(Vec<u8>, Vec<u8>)>,
) -> Result<()> {
    btree_range_limit(io, cache, root, start, end, None, None, out)
}

/// Lazy O(tree_height)-memory streaming cursor for 1,024-row vectorized HTAP scans!
pub struct BTreeCursor {
    io: Arc<dyn StorageIo>,
    cache: Arc<PageCache>,
    end: Option<Vec<u8>>,
    order: LeafOrder,
    /// Stack of `(page, next_index)` where `next_index` is the next child (Internal) or slot (Leaf).
    stack: Vec<(Arc<Page>, usize)>,
    /// Keeps the originating MVCC snapshot pinned so GC cannot recycle pages mid-scan.
    _pin: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

impl BTreeCursor {
    pub fn new(
        io: Arc<dyn StorageIo>,
        cache: Arc<PageCache>,
        root: PageId,
        start: Option<&[u8]>,
        end: Option<Vec<u8>>,
    ) -> Result<Self> {
        Self::with_pin(io, cache, root, start, end, None)
    }

    pub(crate) fn with_pin(
        io: Arc<dyn StorageIo>,
        cache: Arc<PageCache>,
        root: PageId,
        start: Option<&[u8]>,
        end: Option<Vec<u8>>,
        pin: Option<Arc<dyn std::any::Any + Send + Sync>>,
    ) -> Result<Self> {
        let mut cursor = Self {
            io,
            cache,
            end,
            order: LeafOrder::default(),
            stack: Vec::with_capacity(8),
            _pin: pin,
        };
        if root != 0 {
            cursor.seek(root, start)?;
        }
        Ok(cursor)
    }

    fn seek(&mut self, mut pid: PageId, start: Option<&[u8]>) -> Result<()> {
        loop {
            check_depth(pid, self.stack.len())?;
            let page = self.cache.get(&*self.io, pid)?;
            match page.kind() {
                PageKind::Leaf => {
                    self.order.check(pid, &page)?;
                    let idx = match start {
                        Some(s) => match page.leaf_search(s) {
                            Ok(i) | Err(i) => i,
                        },
                        None => 0,
                    };
                    self.stack.push((page, idx));
                    return Ok(());
                }
                PageKind::Internal => {
                    let child_idx = match start {
                        Some(s) => page.internal_find_child(s).0,
                        None => 0,
                    };
                    let child_pid = page.internal_child_at(child_idx);
                    self.stack.push((page, child_idx + 1));
                    pid = child_pid;
                }
                other => {
                    return Err(StoreError::CorruptPage {
                        page_id: pid,
                        reason: format!("unexpected page kind {other:?}"),
                    });
                }
            }
        }
    }

    /// Stream up to `max_entries` key-value pairs in sorted order using O(log N) memory!
    pub fn next_batch(&mut self, max_entries: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut batch = Vec::with_capacity(max_entries.min(1024));
        while batch.len() < max_entries {
            let Some((page, idx)) = self.stack.last_mut() else {
                break;
            };
            match page.kind() {
                PageKind::Leaf => {
                    if *idx >= page.entry_count() {
                        self.stack.pop();
                        continue;
                    }
                    let cur_idx = *idx;
                    *idx += 1;
                    let (k, vref) = page.leaf_entry(cur_idx);
                    if let Some(end) = &self.end
                        && k >= end.as_slice()
                    {
                        self.stack.clear();
                        break;
                    }
                    let val = match vref {
                        LeafValueRef::Inline(b) => b.to_vec(),
                        LeafValueRef::Overflow {
                            total_len,
                            first_page,
                        } => read_overflow(&*self.io, &self.cache, first_page, total_len as usize)?,
                    };
                    batch.push((k.to_vec(), val));
                }
                PageKind::Internal => {
                    let n_children = page.entry_count() + 1;
                    if *idx >= n_children {
                        self.stack.pop();
                        continue;
                    }
                    let next_child_idx = *idx;
                    *idx += 1;
                    if next_child_idx > 0
                        && let Some(end) = &self.end
                        && page.internal_key(next_child_idx - 1) >= end.as_slice()
                    {
                        self.stack.clear();
                        break;
                    }
                    let child_pid = page.internal_child_at(next_child_idx);
                    self.seek(child_pid, None)?;
                }
                _ => {
                    self.stack.pop();
                }
            }
        }
        Ok(batch)
    }
}

enum PutResult {
    Updated(PageId),
    Split {
        left: PageId,
        sep_key: Vec<u8>,
        right: PageId,
    },
}

/// Insert or update `(key, value)` in the CoW B+Tree, returning the new root `PageId`.
pub fn btree_put(
    alloc: &mut PageAlloc<'_>,
    root: PageId,
    key: &[u8],
    value: &[u8],
) -> Result<PageId> {
    let val_ref = alloc.new_value(key, value)?;

    if root == 0 {
        let pid = alloc.alloc_page();
        let mut leaf = Page::new(PageKind::Leaf, alloc.tx_id);
        let ok = leaf.leaf_put_ref(key, val_ref);
        assert!(ok, "single entry must fit in fresh leaf");
        alloc.store_page(pid, leaf)?;
        return Ok(pid);
    }

    match put_recursive(alloc, (root, 0), key, val_ref)? {
        PutResult::Updated(new_root) => Ok(new_root),
        PutResult::Split {
            left,
            sep_key,
            right,
        } => {
            let new_root = alloc.alloc_page();
            let internal = Page::rebuild_internal(alloc.tx_id, &[(sep_key, left)], right);
            alloc.store_page(new_root, internal)?;
            Ok(new_root)
        }
    }
}

/// Height of the *rightmost* spine (0 = empty, 1 = single leaf, 2 = internal -> leaf, ...).
/// In trees written by older versions, subtrees can have different heights, and `append_at_depth`
/// walks the rightmost one.
fn btree_height(alloc: &PageAlloc<'_>, mut pid: PageId) -> Result<usize> {
    if pid == 0 {
        return Ok(0);
    }
    for height in 1.. {
        check_height(pid, height)?;
        let page = alloc.read_page(pid)?;
        match page.kind() {
            PageKind::Leaf => return Ok(height),
            PageKind::Internal => pid = page.extra(),
            other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
        }
    }
    unreachable!()
}

/// Height of the *leftmost* spine (0 = empty, 1 = single leaf, ...), walked by `prepend_at_depth`.
fn btree_left_height(alloc: &PageAlloc<'_>, mut pid: PageId) -> Result<usize> {
    if pid == 0 {
        return Ok(0);
    }
    for height in 1.. {
        check_height(pid, height)?;
        let page = alloc.read_page(pid)?;
        match page.kind() {
            PageKind::Leaf => return Ok(height),
            PageKind::Internal => pid = page.internal_child_at(0),
            other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
        }
    }
    unreachable!()
}

/// Return the minimum key currently stored in `root` (descending leftmost spine in O(log N)).
fn btree_min_key(alloc: &PageAlloc<'_>, mut pid: PageId) -> Result<Option<Vec<u8>>> {
    if pid == 0 {
        return Ok(None);
    }
    for height in 0.. {
        check_height(pid, height)?;
        let page = alloc.read_page(pid)?;
        match page.kind() {
            PageKind::Leaf => {
                if page.entry_count() == 0 {
                    return Ok(None);
                }
                return Ok(Some(page.leaf_key(0).to_vec()));
            }
            PageKind::Internal => {
                pid = page.internal_child_at(0);
            }
            other => {
                return Err(StoreError::CorruptPage {
                    page_id: pid,
                    reason: format!("unexpected page kind {other:?} in btree_min_key"),
                });
            }
        }
    }
    unreachable!()
}

/// Strip leading 0-entry internal nodes so a standalone subtree never has a single-child root.
fn unwrap_single_child(alloc: &mut PageAlloc<'_>, mut pid: PageId) -> Result<PageId> {
    while pid != 0 {
        let only_child = {
            let page = alloc.read_page(pid)?;
            if page.kind() != PageKind::Internal || page.entry_count() > 0 {
                None
            } else {
                Some(page.extra())
            }
        };
        let Some(child) = only_child else { break };
        alloc.release(pid);
        pid = child;
    }
    Ok(pid)
}

/// Release any tree pages in `root`'s subtree that were allocated inside the current transaction.
/// Older committed pages are never touched so other branches and snapshots keep reading them.
/// Pass `release_overflow = true` only when the subtree's entries are discarded (e.g.
/// `btree_delete_range`); pass `false` when surviving entries were copied into a new leaf so their
/// intra-transaction overflow chains remain live.
fn release_owned_subtree(
    alloc: &mut PageAlloc<'_>,
    root: PageId,
    release_overflow: bool,
) -> Result<()> {
    if root == 0 || !alloc.owned_in_tx.contains(&root) {
        return Ok(());
    }
    let mut stack = vec![root];
    while let Some(pid) = stack.pop() {
        if !alloc.owned_in_tx.contains(&pid) {
            continue;
        }
        let owned_leaf = {
            let page = alloc.read_page(pid)?;
            match page.kind() {
                PageKind::Internal => {
                    for i in 0..=page.entry_count() {
                        let child = page.internal_child_at(i);
                        if alloc.owned_in_tx.contains(&child) {
                            stack.push(child);
                        }
                    }
                    None
                }
                PageKind::Leaf if release_overflow && alloc.wrote_overflow => Some(page.clone()),
                _ => None,
            }
        };
        if let Some(leaf) = owned_leaf {
            for i in 0..leaf.entry_count() {
                alloc.release_overflow(&leaf, i)?;
            }
        }
        alloc.release(pid);
    }
    Ok(())
}

/// Return the maximum key currently stored in `root` (descending rightmost spine in O(log N)).
fn btree_max_key(alloc: &PageAlloc<'_>, mut pid: PageId) -> Result<Option<Vec<u8>>> {
    if pid == 0 {
        return Ok(None);
    }
    for height in 0.. {
        check_height(pid, height)?;
        let page = alloc.read_page(pid)?;
        match page.kind() {
            PageKind::Leaf => {
                let n = page.entry_count();
                if n == 0 {
                    return Ok(None);
                }
                return Ok(Some(page.leaf_entry(n - 1).0.to_vec()));
            }
            PageKind::Internal => {
                pid = page.extra();
            }
            other => {
                return Err(StoreError::CorruptPage {
                    page_id: pid,
                    reason: format!("unexpected page kind {other:?} in btree_max_key"),
                });
            }
        }
    }
    unreachable!()
}

/// Build a balanced CoW B+Tree bottom-up in O(N) from strictly ascending `(key, value)` pairs!
/// Returns `(root_page_id, height)`.
fn build_sorted_subtree(
    alloc: &mut PageAlloc<'_>,
    sorted_kvs: &[(&[u8], &[u8])],
) -> Result<(PageId, usize)> {
    debug_assert!(!sorted_kvs.is_empty());

    // Pack sorted entries left-to-right into ~96%-full 4KB slotted leaf pages in ONE pass!
    let mut level: Vec<(Vec<u8>, PageId)> = Vec::new();
    let mut cur_leaf = Page::new(PageKind::Leaf, alloc.tx_id);
    let mut cur_first_key: Option<Vec<u8>> = None;

    for &(k, v) in sorted_kvs {
        let val = alloc.new_value(k, v)?;
        if !cur_leaf.leaf_put_ref(k, val.clone()) {
            alloc.check_stop()?;
            // Flush full leaf
            let pid = alloc.alloc_page();
            alloc.store_page(pid, cur_leaf)?;
            level.push((cur_first_key.take().unwrap(), pid));
            cur_leaf = Page::new(PageKind::Leaf, alloc.tx_id);
            let ok = cur_leaf.leaf_put_ref(k, val);
            assert!(ok, "single entry must fit in fresh leaf");
        }
        if cur_first_key.is_none() {
            cur_first_key = Some(k.to_vec());
        }
    }
    if cur_leaf.entry_count() > 0 {
        let pid = alloc.alloc_page();
        alloc.store_page(pid, cur_leaf)?;
        level.push((cur_first_key.unwrap(), pid));
    }
    build_internal_levels(alloc, level)
}

/// Build a tree on top of `level`, which has the first key and the id of each leaf. Returns the
/// root and the height.
fn build_internal_levels(
    alloc: &mut PageAlloc<'_>,
    mut level: Vec<(Vec<u8>, PageId)>,
) -> Result<(PageId, usize)> {
    // Internal usable space ~4030 bytes; keep a comfortable margin
    const MAX_INTERNAL_BYTES: usize = 3800;
    let mut height = 1usize;
    while level.len() > 1 {
        height += 1;
        // The children of each page, with their first keys. The first key is not stored.
        let mut groups: Vec<Vec<(Vec<u8>, PageId)>> = Vec::new();
        let mut used_bytes = 0usize;
        for child in level {
            let cell = 12 + child.0.len();
            match groups.last_mut() {
                Some(group) if used_bytes + cell <= MAX_INTERNAL_BYTES => {
                    group.push(child);
                    used_bytes += cell;
                }
                _ => {
                    groups.push(vec![child]);
                    used_bytes = 0;
                }
            }
        }
        // A page needs two children. A full one has at least four, so it can give one away.
        if let [.., full, last] = &mut groups[..]
            && last.len() == 1
        {
            last.splice(..0, full.pop());
        }
        level = Vec::with_capacity(groups.len());
        for group in groups {
            let mut children = group.into_iter();
            let (first_key, mut last_child) = children.next().unwrap();
            let entries: Vec<_> = children
                .map(|(sep, child)| (sep, std::mem::replace(&mut last_child, child)))
                .collect();
            let pid = alloc.alloc_page();
            let page = Page::rebuild_internal(alloc.tx_id, &entries, last_child);
            alloc.store_page(pid, page)?;
            level.push((first_key, pid));
        }
    }

    Ok((level[0].1, height))
}

/// Older versions could write trees that are too high to change. If the path to one of `keys` is that
/// long, build the internal pages again and return the new root. Leaves stay as they are.
///
/// Call this before the transaction changes the tree.
pub fn btree_flatten_if_high<'k>(
    alloc: &mut PageAlloc<'_>,
    root: PageId,
    keys: impl Iterator<Item = &'k [u8]>,
) -> Result<PageId> {
    // Leaves room for the levels that this transaction adds.
    const HIGH: usize = MAX_HEIGHT / 2;
    let mut is_high = false;
    for key in keys {
        let (mut pid, mut height) = (root, 0);
        while pid != 0 && height < HIGH {
            let page = alloc.read_page(pid)?;
            if page.kind() != PageKind::Internal {
                break;
            }
            pid = page.internal_find_child(key).1;
            height += 1;
        }
        if height == HIGH {
            is_high = true;
            break;
        }
    }
    if !is_high {
        return Ok(root);
    }

    let mut leaves = Vec::new();
    let mut order = LeafOrder::default();
    let mut seen = HashSet::new();
    let mut todo = vec![root];
    while let Some(pid) = todo.pop() {
        if !seen.insert(pid) {
            return Err(corrupt(pid, "the tree uses this page twice"));
        }
        let page = alloc.read_page(pid)?;
        match page.kind() {
            PageKind::Leaf => {
                order.check(pid, &page)?;
                leaves.push((page.leaf_key(0).to_vec(), pid));
            }
            PageKind::Internal => {
                let children = (0..=page.entry_count()).rev();
                todo.extend(children.map(|i| page.internal_child_at(i)));
            }
            other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
        }
    }
    Ok(build_internal_levels(alloc, leaves)?.0)
}

/// Splice `right` (height `hr`, all keys >= `sep_key`) onto the right side of `left` (height `hl`,
/// all keys < `sep_key`) in O(height) CoW page updates!
fn btree_concat_disjoint(
    alloc: &mut PageAlloc<'_>,
    left: PageId,
    hl: usize,
    right: PageId,
    hr: usize,
    sep_key: Vec<u8>,
) -> Result<PageId> {
    if hl == hr {
        let nr = alloc.alloc_page();
        let ip = Page::rebuild_internal(alloc.tx_id, &[(sep_key, left)], right);
        alloc.store_page(nr, ip)?;
        return Ok(nr);
    }
    if hr > hl {
        // Descend leftmost spine of `right` by `(hr - hl)` levels and prepend `(sep_key, left)`!
        match prepend_at_depth(alloc, right, hr - hl, left, sep_key)? {
            PutResult::Updated(nr) => Ok(nr),
            PutResult::Split {
                left: l,
                sep_key: sk,
                right: r,
            } => {
                let nr = alloc.alloc_page();
                let ip = Page::rebuild_internal(alloc.tx_id, &[(sk, l)], r);
                alloc.store_page(nr, ip)?;
                Ok(nr)
            }
        }
    } else {
        // Descend rightmost spine of `left` by `(hl - hr)` levels and append `(sep_key, right)`!
        match append_at_depth(alloc, left, hl - hr, right, sep_key)? {
            PutResult::Updated(nr) => Ok(nr),
            PutResult::Split {
                left: l,
                sep_key: sk,
                right: r,
            } => {
                let nr = alloc.alloc_page();
                let ip = Page::rebuild_internal(alloc.tx_id, &[(sk, l)], r);
                alloc.store_page(nr, ip)?;
                Ok(nr)
            }
        }
    }
}

fn prepend_at_depth(
    alloc: &mut PageAlloc<'_>,
    pid: PageId,
    depth: usize,
    new_left: PageId,
    sep_key: Vec<u8>,
) -> Result<PutResult> {
    let (new_pid, mut page) = alloc.cow_page(pid)?;
    if depth == 1 {
        if page.internal_insert_at(0, &sep_key, new_left) {
            alloc.store_page(new_pid, page)?;
            return Ok(PutResult::Updated(new_pid));
        }
        let (mut entries, rightmost) = page.internal_entries_owned();
        entries.insert(0, (sep_key, new_left));
        return split_internal_entries(alloc, new_pid, entries, rightmost);
    }
    let child0 = page.internal_child_at(0);
    match prepend_at_depth(alloc, child0, depth - 1, new_left, sep_key)? {
        PutResult::Updated(nc) => {
            page.internal_set_child_at(0, nc);
            alloc.store_page(new_pid, page)?;
            Ok(PutResult::Updated(new_pid))
        }
        PutResult::Split {
            left: l,
            sep_key: sk,
            right: r,
        } => {
            page.internal_set_child_at(0, r);
            if page.internal_insert_at(0, &sk, l) {
                alloc.store_page(new_pid, page)?;
                return Ok(PutResult::Updated(new_pid));
            }
            let (mut entries, rightmost) = page.internal_entries_owned();
            entries.insert(0, (sk, l));
            split_internal_entries(alloc, new_pid, entries, rightmost)
        }
    }
}

fn append_at_depth(
    alloc: &mut PageAlloc<'_>,
    pid: PageId,
    depth: usize,
    new_right: PageId,
    sep_key: Vec<u8>,
) -> Result<PutResult> {
    let (new_pid, mut page) = alloc.cow_page(pid)?;
    if depth == 1 {
        let old_right = page.extra();
        let n = page.entry_count();
        page.set_extra(new_right);
        if page.internal_insert_at(n, &sep_key, old_right) {
            alloc.store_page(new_pid, page)?;
            return Ok(PutResult::Updated(new_pid));
        }
        let (mut entries, _) = page.internal_entries_owned();
        entries.push((sep_key, old_right));
        return split_internal_entries(alloc, new_pid, entries, new_right);
    }
    let old_right = page.extra();
    match append_at_depth(alloc, old_right, depth - 1, new_right, sep_key)? {
        PutResult::Updated(nc) => {
            page.set_extra(nc);
            alloc.store_page(new_pid, page)?;
            Ok(PutResult::Updated(new_pid))
        }
        PutResult::Split {
            left: l,
            sep_key: sk,
            right: r,
        } => {
            let n = page.entry_count();
            page.set_extra(r);
            if page.internal_insert_at(n, &sk, l) {
                alloc.store_page(new_pid, page)?;
                return Ok(PutResult::Updated(new_pid));
            }
            let (mut entries, _) = page.internal_entries_owned();
            entries.push((sk, l));
            split_internal_entries(alloc, new_pid, entries, r)
        }
    }
}

/// Pick how many cells go left so that the fuller half is as small as possible.
/// `promoted` cells (0 for leaves, 1 for internal nodes) right after the cut go to the parent.
fn split_point(cells: impl Iterator<Item = usize>, promoted: usize) -> usize {
    let cells: Vec<usize> = cells.collect();
    let total: usize = cells.iter().sum();
    let mut best = (usize::MAX, 1);
    let mut left = 0;
    for mid in 1..cells.len().saturating_sub(promoted) {
        left += cells[mid - 1];
        let up: usize = cells[mid..mid + promoted].iter().sum();
        best = best.min((left.max(total - left - up), mid));
    }
    best.1
}

fn split_internal_entries(
    alloc: &mut PageAlloc<'_>,
    new_pid: PageId,
    mut entries: Vec<(Vec<u8>, PageId)>,
    rightmost: PageId,
) -> Result<PutResult> {
    let mid = split_point(entries.iter().map(|(k, _)| 12 + k.len()), 1);
    let right_part = entries.split_off(mid + 1);
    let (promoted_sep, left_rightmost) = entries.pop().unwrap();
    let left_page = Page::rebuild_internal(alloc.tx_id, &entries, left_rightmost);
    alloc.store_page(new_pid, left_page)?;
    let right_pid = alloc.alloc_page();
    let right_page = Page::rebuild_internal(alloc.tx_id, &right_part, rightmost);
    alloc.store_page(right_pid, right_page)?;
    Ok(PutResult::Split {
        left: new_pid,
        sep_key: promoted_sep,
        right: right_pid,
    })
}

/// Owned handle to a read-only page (zero-copy `Arc<Page>` when cached, cloned only if staged
/// in the current transaction) so callers can inspect entries while mutating `PageAlloc`.
enum OwnedPage {
    Cached(Arc<Page>),
    Staged(Page),
}

impl Deref for OwnedPage {
    type Target = Page;

    fn deref(&self) -> &Page {
        match self {
            Self::Cached(p) => p,
            Self::Staged(p) => p,
        }
    }
}

fn read_owned_page(alloc: &PageAlloc<'_>, pid: PageId) -> Result<OwnedPage> {
    if let Some(p) = alloc.staged.get(&pid) {
        return Ok(OwnedPage::Staged(p.clone()));
    }
    Ok(OwnedPage::Cached(alloc.cache.get(alloc.io, pid)?))
}

/// Concatenate two disjoint non-empty subtrees (`all keys in left < sep_key <= all keys in right`)
/// using their exact spine heights so all leaves stay at the same depth.
fn btree_concat_auto(
    alloc: &mut PageAlloc<'_>,
    left: PageId,
    right: PageId,
    sep_key: Vec<u8>,
) -> Result<PageId> {
    let left = unwrap_single_child(alloc, left)?;
    let right = unwrap_single_child(alloc, right)?;
    let hl = btree_height(alloc, left)?;
    let hr = btree_left_height(alloc, right)?;
    btree_concat_disjoint(alloc, left, hl, right, hr, sep_key)
}

/// Split the CoW B+Tree rooted at `root` at `split_key` in O(height) CoW page updates.
/// Returns `(left, right)` where every key in `left` is `< split_key` and every key in `right`
/// is `>= split_key`. Either side is `0` when empty.
fn btree_split_at(
    alloc: &mut PageAlloc<'_>,
    root: PageId,
    split_key: &[u8],
) -> Result<(PageId, PageId)> {
    if root == 0 {
        return Ok((0, 0));
    }
    let (l, r) = split_at_recursive(alloc, (root, 0), split_key)?;
    Ok((
        unwrap_single_child(alloc, l)?,
        unwrap_single_child(alloc, r)?,
    ))
}

fn split_at_recursive(
    alloc: &mut PageAlloc<'_>,
    (pid, height): (PageId, usize),
    split_key: &[u8],
) -> Result<(PageId, PageId)> {
    check_height(pid, height)?;
    let (kind, n, split_idx, child_pid) = {
        let page = alloc.read_page(pid)?;
        let kind = page.kind();
        let n = page.entry_count();
        match kind {
            PageKind::Leaf => {
                let cut = match page.leaf_search(split_key) {
                    Ok(i) | Err(i) => i,
                };
                (kind, n, cut, 0)
            }
            PageKind::Internal => {
                let (idx, child) = page.internal_find_child(split_key);
                (kind, n, idx, child)
            }
            other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
        }
    };

    if kind == PageKind::Leaf {
        if split_idx == 0 {
            return Ok((0, pid));
        }
        if split_idx == n {
            return Ok((pid, 0));
        }
        let entries = alloc.read_page(pid)?.leaf_entries_owned();
        if alloc.owned_in_tx.contains(&pid) {
            alloc.release(pid);
        }
        let left_pid = alloc.alloc_page();
        alloc.store_page(
            left_pid,
            Page::rebuild_leaf(alloc.tx_id, &entries[..split_idx]),
        )?;
        let right_pid = alloc.alloc_page();
        alloc.store_page(
            right_pid,
            Page::rebuild_leaf(alloc.tx_id, &entries[split_idx..]),
        )?;
        return Ok((left_pid, right_pid));
    }

    let (sub_l, sub_r) = split_at_recursive(alloc, (child_pid, height + 1), split_key)?;
    if split_idx == 0 && sub_l == 0 {
        return Ok((0, pid));
    }
    if split_idx == n && sub_r == 0 {
        return Ok((pid, 0));
    }

    let (entries, rightmost) = alloc.read_page(pid)?.internal_entries_owned();
    if alloc.owned_in_tx.contains(&pid) {
        alloc.release(pid);
    }

    let left_prefix = match split_idx {
        0 => 0,
        1 => entries[0].1,
        _ => {
            let lp = alloc.alloc_page();
            let last_child = entries[split_idx - 1].1;
            let page = Page::rebuild_internal(alloc.tx_id, &entries[..split_idx - 1], last_child);
            alloc.store_page(lp, page)?;
            lp
        }
    };
    let left = match (left_prefix, sub_l) {
        (0, 0) => 0,
        (lp, 0) => lp,
        (0, sl) => sl,
        (lp, sl) => btree_concat_auto(alloc, lp, sl, entries[split_idx - 1].0.clone())?,
    };

    let right_suffix = if split_idx == n {
        0
    } else if split_idx + 1 == n {
        rightmost
    } else {
        let rp = alloc.alloc_page();
        let page = Page::rebuild_internal(alloc.tx_id, &entries[split_idx + 1..], rightmost);
        alloc.store_page(rp, page)?;
        rp
    };
    let right = match (sub_r, right_suffix) {
        (0, 0) => 0,
        (sr, 0) => sr,
        (0, rp) => rp,
        (sr, rp) => btree_concat_auto(alloc, sr, rp, entries[split_idx].0.clone())?,
    };

    Ok((left, right))
}

/// Streaming bottom-up leaf packer matching `build_sorted_subtree`'s ~96% fill factor.
struct LeafPacker {
    level: Vec<(Vec<u8>, PageId)>,
    cur_leaf: Page,
    cur_first_key: Option<Vec<u8>>,
}

impl LeafPacker {
    fn new(tx_id: u64) -> Self {
        Self {
            level: Vec::new(),
            cur_leaf: Page::new(PageKind::Leaf, tx_id),
            cur_first_key: None,
        }
    }

    fn push(&mut self, alloc: &mut PageAlloc<'_>, key: &[u8], val: LeafValueRef<'_>) -> Result<()> {
        if !self.cur_leaf.leaf_put_ref(key, val.clone()) {
            alloc.check_stop()?;
            let pid = alloc.alloc_page();
            let full =
                std::mem::replace(&mut self.cur_leaf, Page::new(PageKind::Leaf, alloc.tx_id));
            alloc.store_page(pid, full)?;
            self.level.push((self.cur_first_key.take().unwrap(), pid));
            let ok = self.cur_leaf.leaf_put_ref(key, val);
            assert!(ok, "single entry must fit in fresh leaf");
        }
        if self.cur_first_key.is_none() {
            self.cur_first_key = Some(key.to_vec());
        }
        Ok(())
    }

    fn finish(mut self, alloc: &mut PageAlloc<'_>) -> Result<PageId> {
        if self.cur_leaf.entry_count() > 0 {
            let pid = alloc.alloc_page();
            alloc.store_page(pid, self.cur_leaf)?;
            self.level.push((self.cur_first_key.unwrap(), pid));
        }
        if self.level.is_empty() {
            return Ok(0);
        }
        Ok(build_internal_levels(alloc, self.level)?.0)
    }
}

/// Whether `[lo, hi_excl)` in `root` is small enough (at most `max_existing` rough entries) that
/// replacing the range in one packed pass beats per-key deletes and puts.
pub fn btree_is_dense_range(
    alloc: &PageAlloc<'_>,
    root: PageId,
    lo: &[u8],
    hi_excl: &[u8],
    max_existing: u64,
) -> Result<bool> {
    if root == 0 {
        return Ok(true);
    }
    if !alloc.staged.is_empty() {
        return Ok(false);
    }
    let existing = btree_rough_range_size(alloc.io, alloc.cache, root, Some(lo), Some(hi_excl))?;
    Ok(existing <= max_existing)
}

/// Return the rightmost leaf page of `pid` (O(height)).
fn rightmost_leaf(alloc: &PageAlloc<'_>, mut pid: PageId) -> Result<PageId> {
    for height in 0.. {
        check_height(pid, height)?;
        let page = alloc.read_page(pid)?;
        match page.kind() {
            PageKind::Leaf => return Ok(pid),
            PageKind::Internal => pid = page.extra(),
            other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
        }
    }
    unreachable!()
}

/// Return the leftmost leaf page of `pid` (O(height)).
fn leftmost_leaf(alloc: &PageAlloc<'_>, mut pid: PageId) -> Result<PageId> {
    for height in 0.. {
        check_height(pid, height)?;
        let page = alloc.read_page(pid)?;
        match page.kind() {
            PageKind::Leaf => return Ok(pid),
            PageKind::Internal => pid = page.internal_child_at(0),
            other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
        }
    }
    unreachable!()
}

/// Delete every key `k` with `start <= k < end` in O(height) CoW page updates without reading the
/// interior of the deleted subtree. Existing committed pages in `[start, end)` remain untouched
/// for concurrent/historical readers until GC reclaims them; intra-transaction pages in the cut
/// subtree are released immediately.
pub fn btree_delete_range(
    alloc: &mut PageAlloc<'_>,
    root: PageId,
    start: &[u8],
    end: &[u8],
) -> Result<PageId> {
    const MERGE_BOUNDARY_BYTES: usize = (PAGE_SIZE - HEADER_SIZE) * 85 / 100;
    if root == 0 || start >= end {
        return Ok(root);
    }
    let (mut left, rest) = btree_split_at(alloc, root, start)?;
    let (mid, mut right) = btree_split_at(alloc, rest, end)?;
    if mid != 0 {
        release_owned_subtree(alloc, mid, true)?;
    }

    // Merge underfull boundary leaves across the cut so repeated range deletes never leave sparse
    // one-row leaves behind (matching `btree_delete`'s sibling-merge invariant).
    let mut middle = 0;
    if left != 0 && right != 0 {
        let l_pid = rightmost_leaf(alloc, left)?;
        let r_pid = leftmost_leaf(alloc, right)?;
        let (l_used, l_cut) = {
            let l = alloc.read_page(l_pid)?;
            let cut = (l.entry_count() > 0).then(|| l.leaf_key(0).to_vec());
            (l.used_bytes(), cut)
        };
        let (r_used, r_cut) = {
            let r = alloc.read_page(r_pid)?;
            let n = r.entry_count();
            let cut = (n > 0).then(|| {
                let last = r.leaf_key(n - 1);
                let mut after = Vec::with_capacity(last.len() + 1);
                after.extend_from_slice(last);
                after.push(0);
                after
            });
            (r.used_bytes(), cut)
        };
        if l_used + r_used <= MERGE_BOUNDARY_BYTES
            && let (Some(l_cut), Some(r_cut)) = (l_cut, r_cut)
        {
            let mut packer = LeafPacker::new(alloc.tx_id);
            let (new_left, popped_l) = btree_split_at(alloc, left, &l_cut)?;
            left = new_left;
            if popped_l != 0 {
                let page = read_owned_page(alloc, popped_l)?;
                for i in 0..page.entry_count() {
                    let (k, val) = page.leaf_entry(i);
                    packer.push(alloc, k, val)?;
                }
                release_owned_subtree(alloc, popped_l, false)?;
            }
            let (popped_r, new_right) = btree_split_at(alloc, right, &r_cut)?;
            right = new_right;
            if popped_r != 0 {
                let page = read_owned_page(alloc, popped_r)?;
                for i in 0..page.entry_count() {
                    let (k, val) = page.leaf_entry(i);
                    packer.push(alloc, k, val)?;
                }
                release_owned_subtree(alloc, popped_r, false)?;
            }
            middle = packer.finish(alloc)?;
        }
    }

    let lm = match (left, middle) {
        (0, m) => m,
        (l, 0) => l,
        (l, m) => {
            let sep = btree_min_key(alloc, m)?.expect("non-empty merged leaf has min key");
            btree_concat_auto(alloc, l, m, sep)?
        }
    };
    let merged = match (lm, right) {
        (0, r) => r,
        (l, 0) => l,
        (l, r) => {
            let sep = btree_min_key(alloc, r)?.expect("non-empty right has min key");
            btree_concat_auto(alloc, l, r, sep)?
        }
    };
    unwrap_single_child(alloc, merged)
}

/// Bulk-replace a dense sorted slice of `Put`/`Delete` operations (`Some(val)` = Put, `None` =
/// Delete) in one pass: splits `root` at `[lo, hi_excl)` in O(log N), merge-scans any surviving
/// entries in the middle subtree directly into ~96%-full leaves, and splices back in O(log N).
pub fn btree_replace_range(
    alloc: &mut PageAlloc<'_>,
    root: PageId,
    sorted_ops: &[(&[u8], Option<&[u8]>)],
) -> Result<PageId> {
    const MERGE_BOUNDARY_BYTES: usize = (PAGE_SIZE - HEADER_SIZE) * 85 / 100;
    if sorted_ops.is_empty() {
        return Ok(root);
    }
    let lo = sorted_ops[0].0;
    let last_key = sorted_ops.last().unwrap().0;
    let mut hi = Vec::with_capacity(last_key.len() + 1);
    hi.extend_from_slice(last_key);
    hi.push(0);

    let (mut left, rest) = btree_split_at(alloc, root, lo)?;
    let (mid, mut right) = btree_split_at(alloc, rest, &hi)?;

    let has_puts = sorted_ops.iter().any(|(_, v)| v.is_some());
    let mut packer = LeafPacker::new(alloc.tx_id);

    // Absorb an underfull rightmost leaf of `left` into the packer so shrinking/deleting ranges
    // merges small boundary leaves instead of leaving sparse one-row leaves behind.
    if left != 0 && (mid != 0 || has_puts || right != 0) {
        let l_leaf_pid = rightmost_leaf(alloc, left)?;
        let l_cut = {
            let l_leaf = alloc.read_page(l_leaf_pid)?;
            (l_leaf.entry_count() > 0 && l_leaf.used_bytes() < MERGE_BOUNDARY_BYTES)
                .then(|| l_leaf.leaf_key(0).to_vec())
        };
        if let Some(cut) = l_cut {
            let (new_left, popped) = btree_split_at(alloc, left, &cut)?;
            left = new_left;
            if popped != 0 {
                let page = read_owned_page(alloc, popped)?;
                for i in 0..page.entry_count() {
                    let (k, val) = page.leaf_entry(i);
                    packer.push(alloc, k, val)?;
                }
                release_owned_subtree(alloc, popped, false)?;
            }
        }
    }

    let mut op_idx = 0usize;

    if mid != 0 {
        let mut stack: Vec<(PageId, usize)> = vec![(mid, 0)];
        while let Some((pid, depth)) = stack.pop() {
            check_height(pid, depth)?;
            alloc.check_stop()?;
            let page = read_owned_page(alloc, pid)?;
            match page.kind() {
                PageKind::Internal => {
                    for i in (0..=page.entry_count()).rev() {
                        stack.push((page.internal_child_at(i), depth + 1));
                    }
                }
                PageKind::Leaf => {
                    let n = page.entry_count();
                    for i in 0..n {
                        let old_key = page.leaf_key(i);
                        while let Some(&(op_key, op_val)) = sorted_ops.get(op_idx) {
                            if op_key >= old_key {
                                break;
                            }
                            if let Some(v) = op_val {
                                let val = alloc.new_value(op_key, v)?;
                                packer.push(alloc, op_key, val)?;
                            }
                            op_idx += 1;
                        }
                        if let Some(&(op_key, op_val)) = sorted_ops.get(op_idx)
                            && op_key == old_key
                        {
                            alloc.release_overflow(&page, i)?;
                            if let Some(v) = op_val {
                                let val = alloc.new_value(op_key, v)?;
                                packer.push(alloc, op_key, val)?;
                            }
                            op_idx += 1;
                        } else {
                            let (k, old_val) = page.leaf_entry(i);
                            packer.push(alloc, k, old_val)?;
                        }
                    }
                }
                other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
            }
        }
        release_owned_subtree(alloc, mid, false)?;
    }

    for &(op_key, op_val) in &sorted_ops[op_idx..] {
        if let Some(v) = op_val {
            let val = alloc.new_value(op_key, v)?;
            packer.push(alloc, op_key, val)?;
        }
    }

    // Absorb an underfull leftmost leaf of `right` symmetrically.
    if right != 0 && (left != 0 || mid != 0 || has_puts) {
        let r_leaf_pid = leftmost_leaf(alloc, right)?;
        let r_cut = {
            let r_leaf = alloc.read_page(r_leaf_pid)?;
            let n = r_leaf.entry_count();
            (n > 0 && r_leaf.used_bytes() < MERGE_BOUNDARY_BYTES).then(|| {
                let last = r_leaf.leaf_key(n - 1);
                let mut after = Vec::with_capacity(last.len() + 1);
                after.extend_from_slice(last);
                after.push(0);
                after
            })
        };
        if let Some(cut) = r_cut {
            let (popped, new_right) = btree_split_at(alloc, right, &cut)?;
            right = new_right;
            if popped != 0 {
                let page = read_owned_page(alloc, popped)?;
                for i in 0..page.entry_count() {
                    let (k, val) = page.leaf_entry(i);
                    packer.push(alloc, k, val)?;
                }
                release_owned_subtree(alloc, popped, false)?;
            }
        }
    }

    let new_mid = packer.finish(alloc)?;
    let lm = match (left, new_mid) {
        (0, m) => m,
        (l, 0) => l,
        (l, m) => {
            let sep = btree_min_key(alloc, m)?.expect("non-empty new_mid has min key");
            btree_concat_auto(alloc, l, m, sep)?
        }
    };
    let merged = match (lm, right) {
        (0, r) => r,
        (l, 0) => l,
        (l, r) => {
            let sep = btree_min_key(alloc, r)?.expect("non-empty right has min key");
            btree_concat_auto(alloc, l, r, sep)?
        }
    };
    unwrap_single_child(alloc, merged)
}

fn is_dense_delete_run(
    alloc: &PageAlloc<'_>,
    root: PageId,
    run: &[(&[u8], Option<&[u8]>)],
) -> Result<bool> {
    // Engage bulk range replace only when the run deletes at least 128 keys (e.g. ADD PRIMARY KEY,
    // TRUNCATE, DROP TABLE/INDEX, bulk DELETE) and touches a dense fraction of the existing range.
    if run.iter().filter(|(_, v)| v.is_none()).count() < 128 {
        return Ok(false);
    }
    let lo = run[0].0;
    let last = run.last().unwrap().0;
    let mut hi = Vec::with_capacity(last.len() + 1);
    hi.extend_from_slice(last);
    hi.push(0);
    btree_is_dense_range(alloc, root, lo, &hi, (run.len() as u64).saturating_mul(4))
}

#[cfg(test)]
std::thread_local! {
    static FORCE_KEY_BY_KEY_MIXED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Apply a large batch of mixed `Put`/`Delete` ops, replacing dense table/index ranges in bulk
/// via [`btree_replace_range`] while applying unrelated or sparse keys individually.
pub fn btree_apply_mixed_ops(
    alloc: &mut PageAlloc<'_>,
    mut root: PageId,
    ops: &[KvOp],
) -> Result<PageId> {
    #[cfg(test)]
    if FORCE_KEY_BY_KEY_MIXED.get() {
        for kv in ops {
            root = match kv {
                KvOp::Put { key, value } => btree_put(alloc, root, key, value)?,
                KvOp::Delete { key } => btree_delete(alloc, root, key)?.0,
                KvOp::DeleteRange { start, end } => btree_delete_range(alloc, root, start, end)?,
            };
        }
        return Ok(root);
    }
    let mut sorted: Vec<(&[u8], Option<&[u8]>)> = Vec::with_capacity(ops.len());
    for kv in ops {
        match kv {
            KvOp::Put { key, value } => sorted.push((key, Some(value))),
            KvOp::Delete { key } => sorted.push((key, None)),
            KvOp::DeleteRange { .. } => {
                unreachable!("apply_ops_staged splits DeleteRange before btree_apply_mixed_ops")
            }
        }
    }
    // Stable sort + dedup so the last op for any key wins (matching sequential semantics).
    sorted.sort_by(|a, b| a.0.cmp(b.0));
    sorted.dedup_by(|next, prev| {
        let same = next.0 == prev.0;
        if same {
            prev.1 = next.1;
        }
        same
    });

    // Partition by 5-byte prefix (SQL table row / index prefixes) so dense table ranges replace in
    // bulk without reading or rewriting unrelated tables or catalog pages.
    let mut bulk_runs: Vec<(usize, usize)> = Vec::new();
    let mut i = 0;
    while i < sorted.len() {
        let prefix = sorted[i].0.get(..5);
        let mut j = i + 1;
        if let Some(p) = prefix {
            while j < sorted.len() && sorted[j].0.get(..5) == Some(p) {
                j += 1;
            }
        }
        if j - i >= 128 && is_dense_delete_run(alloc, root, &sorted[i..j])? {
            bulk_runs.push((i, j));
        }
        i = j;
    }
    if bulk_runs.is_empty() && sorted.len() >= 128 && is_dense_delete_run(alloc, root, &sorted)? {
        bulk_runs.push((0, sorted.len()));
    }
    if bulk_runs.is_empty() {
        for &(key, val) in &sorted {
            root = match val {
                Some(v) => btree_put(alloc, root, key, v)?,
                None => btree_delete(alloc, root, key)?.0,
            };
        }
        return Ok(root);
    }

    for &(s, e) in &bulk_runs {
        root = btree_replace_range(alloc, root, &sorted[s..e])?;
    }
    let mut cursor = 0usize;
    for &(s, e) in &bulk_runs {
        for &(key, val) in &sorted[cursor..s] {
            root = match val {
                Some(v) => btree_put(alloc, root, key, v)?,
                None => btree_delete(alloc, root, key)?.0,
            };
        }
        cursor = e;
    }
    for &(key, val) in &sorted[cursor..] {
        root = match val {
            Some(v) => btree_put(alloc, root, key, v)?,
            None => btree_delete(alloc, root, key)?.0,
        };
    }
    Ok(root)
}

/// O(N) Sorted Bulk B+Tree Loader!
/// When inserting a large batch of strictly-ascending new keys beyond the current tree's max key
/// (e.g. `COPY FROM STDIN` or bulk `INSERT` into a new table), packs 96%-full leaves bottom-up
/// in ONE linear pass and splices into `root` in O(log N) — 50x faster than per-key `btree_put`!
/// Otherwise it goes once through the part of the tree that changes, see [`put_run`].
pub fn btree_bulk_put_sorted(
    alloc: &mut PageAlloc<'_>,
    root: PageId,
    sorted_kvs: &[(&[u8], &[u8])],
) -> Result<PageId> {
    if sorted_kvs.is_empty() {
        return Ok(root);
    }
    let can_bulk = if root == 0 {
        true
    } else if let Some(max_k) = btree_max_key(alloc, root)? {
        max_k.as_slice() < sorted_kvs[0].0
    } else {
        true
    };
    if can_bulk {
        let (bulk_root, hr) = build_sorted_subtree(alloc, sorted_kvs)?;
        if root == 0 {
            return Ok(bulk_root);
        }
        let hl = btree_height(alloc, root)?;
        return btree_concat_disjoint(alloc, root, hl, bulk_root, hr, sorted_kvs[0].0.to_vec());
    }
    let pages = put_run(alloc, (root, 0), sorted_kvs)?;
    Ok(build_internal_levels(alloc, pages)?.0)
}

/// Pages next to each other, with their first keys. That of the first page may be missing.
type Pages = Vec<(Vec<u8>, PageId)>;

/// Divides entries among pages. If they fit into one or two, that is what a split does. More pages
/// come from many new keys next to each other: those are filled, with some room for later keys.
struct Filling {
    /// Bytes of all entries from this page on.
    left: usize,
    /// Bytes of the entries in this page.
    used: usize,
    target: usize,
}

impl Filling {
    const CAPACITY: usize = PAGE_SIZE - HEADER_SIZE;
    const FULL: usize = Self::CAPACITY * 90 / 100;

    fn new(bytes: usize) -> Self {
        let mut first = Self {
            left: bytes,
            used: 0,
            target: 0,
        };
        first.start_page(0);
        first
    }

    /// `promoted` bytes go to the page above, and not into the next one.
    fn start_page(&mut self, promoted: usize) {
        self.left -= self.used + promoted;
        self.used = 0;
        self.target = if self.left <= Self::CAPACITY {
            Self::CAPACITY
        } else if self.left <= 2 * Self::FULL {
            self.left / 2
        } else {
            Self::FULL
        };
    }

    /// Does the next entry still belong into this page?
    fn has_room(&self, bytes: usize) -> bool {
        let with = self.used + bytes;
        let is_closer = with.abs_diff(self.target) < self.used.abs_diff(self.target);
        self.used == 0 || with <= Self::CAPACITY && is_closer
    }
}

/// The entries of a leaf together with a run of new ones, in order.
#[derive(Clone)]
struct Merged<'a> {
    page: &'a Page,
    idx: usize,
    run: &'a [(&'a [u8], &'a [u8])],
}

enum MergedEntry<'a> {
    Old(&'a [u8], LeafValueRef<'a>),
    New(&'a [u8], &'a [u8]),
}

impl MergedEntry<'_> {
    fn bytes(&self) -> usize {
        match self {
            Self::Old(key, val) => Page::leaf_cell_size_ref(key.len(), val) + 2,
            Self::New(key, val) => new_entry_bytes(key, val),
        }
    }
}

fn new_entry_bytes(key: &[u8], val: &[u8]) -> usize {
    9 + key.len() + inline_len(val)
}

/// How many bytes of a new value are in the leaf.
fn inline_len(val: &[u8]) -> usize {
    match val.len() {
        len @ ..=MAX_INLINE_VAL_LEN => len,
        _ => 8,
    }
}

impl<'a> Iterator for Merged<'a> {
    type Item = MergedEntry<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let has_old = self.idx < self.page.entry_count();
        if let Some((&(key, val), rest)) = self.run.split_first() {
            let order = match has_old {
                true => self.page.leaf_key(self.idx).cmp(key),
                false => Ordering::Greater,
            };
            if order != Ordering::Less {
                self.run = rest;
                self.idx += usize::from(order == Ordering::Equal);
                return Some(MergedEntry::New(key, val));
            }
        }
        has_old.then(|| {
            self.idx += 1;
            let (key, val) = self.page.leaf_entry(self.idx - 1);
            MergedEntry::Old(key, val)
        })
    }
}

/// Put a sorted run of different keys into the subtree `pid`, and return what takes its place. Every
/// page that changes is written once, and pages without new keys are not read.
///
/// A transaction can do this only once: values that it wrote before would not be given back.
fn put_run(
    alloc: &mut PageAlloc<'_>,
    (pid, height): (PageId, usize),
    run: &[(&[u8], &[u8])],
) -> Result<Pages> {
    if let [(key, value)] = run {
        return put_one(alloc, (pid, height), key, value);
    }
    check_height(pid, height)?;
    let (new_pid, page) = alloc.cow_page(pid)?;
    match page.kind() {
        PageKind::Leaf => put_run_in_leaf(alloc, new_pid, page, run),
        PageKind::Internal => put_run_below(alloc, (new_pid, height), page, run),
        other => Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
    }
}

#[inline(never)]
fn put_one(
    alloc: &mut PageAlloc<'_>,
    subtree: (PageId, usize),
    key: &[u8],
    value: &[u8],
) -> Result<Pages> {
    let val = alloc.new_value(key, value)?;
    Ok(match put_recursive(alloc, subtree, key, val)? {
        PutResult::Updated(pid) => vec![(Vec::new(), pid)],
        PutResult::Split {
            left,
            sep_key,
            right,
        } => vec![(Vec::new(), left), (sep_key, right)],
    })
}

#[inline(never)]
fn put_run_in_leaf(
    alloc: &mut PageAlloc<'_>,
    new_pid: PageId,
    mut page: Page,
    run: &[(&[u8], &[u8])],
) -> Result<Pages> {
    let bytes = |(k, v): &(&[u8], &[u8])| new_entry_bytes(k, v);
    let mut new_bytes: usize = run.iter().map(bytes).sum();
    if new_bytes > page.free_space() && run.len() <= page.entry_count() {
        // Values that are not longer than the old ones take their place.
        let is_added = |(k, v): &&(&[u8], &[u8])| !page.leaf_can_replace(k, inline_len(v));
        new_bytes = run.iter().filter(is_added).map(bytes).sum();
    }
    if new_bytes <= page.free_space() {
        for (key, value) in run {
            let val = alloc.new_value(key, value)?;
            let ok = page.leaf_put_ref(key, val);
            assert!(ok, "the leaf has enough room");
        }
        alloc.store_page(new_pid, page)?;
        return Ok(vec![(Vec::new(), new_pid)]);
    }
    let entries = Merged {
        page: &page,
        idx: 0,
        run,
    };
    let mut filling = Filling::new(entries.clone().map(|e| e.bytes()).sum());
    let mut pages = Pages::new();
    let (mut first_key, mut pid) = (Vec::new(), new_pid);
    let mut leaf = Page::new(PageKind::Leaf, alloc.tx_id);
    for entry in entries {
        let bytes = entry.bytes();
        let (key, val) = match entry {
            MergedEntry::Old(key, val) => (key, val),
            MergedEntry::New(key, value) => (key, alloc.new_value(key, value)?),
        };
        if !filling.has_room(bytes) {
            alloc.check_stop()?;
            let full = std::mem::replace(&mut leaf, Page::new(PageKind::Leaf, alloc.tx_id));
            alloc.store_page(pid, full)?;
            pages.push((std::mem::replace(&mut first_key, key.to_vec()), pid));
            pid = alloc.alloc_page();
            filling.start_page(0);
        }
        let ok = leaf.leaf_put_ref(key, val);
        assert!(ok, "the entry must fit in the leaf");
        filling.used += bytes;
    }
    alloc.store_page(pid, leaf)?;
    pages.push((first_key, pid));
    Ok(pages)
}

/// Trees of older versions can have hundreds of levels, and this is on the stack for each: whatever
/// needs more space is in a function that is done before or after the next level.
fn put_run_below(
    alloc: &mut PageAlloc<'_>,
    (new_pid, height): (PageId, usize),
    mut page: Page,
    mut run: &[(&[u8], &[u8])],
) -> Result<Pages> {
    let mut split: Vec<(usize, Pages)> = Vec::new();
    while !run.is_empty() {
        alloc.check_stop()?;
        let (idx, child, count) = first_child_of_run(&page, run);
        let pages = put_run(alloc, (child, height + 1), &run[..count])?;
        run = &run[count..];
        if pages.len() == 1 {
            page.internal_set_child_at(idx, pages[0].1);
        } else {
            split.push((idx, pages));
        }
    }
    add_children(alloc, new_pid, page, split)
}

/// The child of `page` for the first key of the run, and how many keys go there.
#[inline(never)]
fn first_child_of_run(page: &Page, run: &[(&[u8], &[u8])]) -> (usize, PageId, usize) {
    let (idx, child) = page.internal_find_child(run[0].0);
    if idx == page.entry_count() {
        return (idx, child, run.len());
    }
    // Few keys are for this child if they are spread over the whole tree.
    let end = page.internal_key(idx);
    let mut max = 1;
    while run.get(max).is_some_and(|(key, _)| *key < end) {
        max *= 2;
    }
    let count = run[..max.min(run.len())].partition_point(|(key, _)| *key < end);
    (idx, child, count)
}

/// Put the pages that `split` children have become into their parent, in order of their places.
#[inline(never)]
fn add_children(
    alloc: &mut PageAlloc<'_>,
    new_pid: PageId,
    mut page: Page,
    split: Vec<(usize, Pages)>,
) -> Result<Pages> {
    let entry_bytes = |key: &[u8]| 12 + key.len();
    let new_bytes: usize = (split.iter().flat_map(|(_, pages)| &pages[1..]))
        .map(|(key, _)| entry_bytes(key))
        .sum();
    if new_bytes <= page.free_space() {
        // From right to left, so that the places of the others stay the same.
        for (idx, pages) in split.into_iter().rev() {
            page.internal_set_child_at(idx, pages[pages.len() - 1].1);
            for (i, (key, _)) in pages.iter().enumerate().skip(1).rev() {
                let ok = page.internal_insert_at(idx, key, pages[i - 1].1);
                assert!(ok, "the page has enough room");
            }
        }
        alloc.store_page(new_pid, page)?;
        return Ok(vec![(Vec::new(), new_pid)]);
    }

    let (old, rightmost) = page.internal_entries_owned();
    let mut split = split.into_iter().peekable();
    let mut children = Pages::with_capacity(old.len() + 1);
    let mut first_key = Vec::new();
    let old = old.into_iter().map(|(end, child)| (Some(end), child));
    for (idx, (end, child)) in old.chain([(None, rightmost)]).enumerate() {
        match split.next_if(|(i, _)| *i == idx) {
            Some((_, mut pages)) => {
                pages[0].0 = first_key;
                children.extend(pages);
            }
            None => children.push((first_key, child)),
        }
        first_key = end.unwrap_or_default();
    }

    let bytes = children[1..].iter().map(|(key, _)| entry_bytes(key)).sum();
    let mut filling = Filling::new(bytes);
    let mut pages = Pages::new();
    let mut pid = new_pid;
    let mut children = children.into_iter();
    let (mut first_key, mut last_child) = children.next().unwrap();
    let mut entries = Pages::new();
    for (key, child) in children {
        let bytes = entry_bytes(&key);
        let left = std::mem::replace(&mut last_child, child);
        if filling.has_room(bytes) {
            entries.push((key, left));
            filling.used += bytes;
            continue;
        }
        alloc.store_page(pid, Page::rebuild_internal(alloc.tx_id, &entries, left))?;
        pages.push((std::mem::replace(&mut first_key, key), pid));
        entries.clear();
        pid = alloc.alloc_page();
        filling.start_page(bytes);
    }
    let last = Page::rebuild_internal(alloc.tx_id, &entries, last_child);
    alloc.store_page(pid, last)?;
    pages.push((first_key, pid));
    Ok(pages)
}

fn put_recursive(
    alloc: &mut PageAlloc<'_>,
    (pid, height): (PageId, usize),
    key: &[u8],
    val: LeafValueRef<'_>,
) -> Result<PutResult> {
    check_height(pid, height)?;
    let (new_pid, mut page) = alloc.cow_page(pid)?;
    match page.kind() {
        PageKind::Leaf => {
            if alloc.wrote_overflow
                && let Ok(idx) = page.leaf_search(key)
            {
                alloc.release_overflow(&page, idx)?;
            }
            if page.leaf_put_ref(key, val.clone()) {
                alloc.store_page(new_pid, page)?;
                return Ok(PutResult::Updated(new_pid));
            }
            // Split leaf by byte weight so variable-sized cells always fit cleanly!
            let val_owned = match val {
                LeafValueRef::Inline(b) => LeafValueOwned::Inline(b.to_vec()),
                LeafValueRef::Overflow {
                    total_len,
                    first_page,
                } => LeafValueOwned::Overflow {
                    total_len,
                    first_page,
                },
            };
            let mut entries = page.leaf_entries_owned();
            match entries.binary_search_by(|(k, _)| k.as_slice().cmp(key)) {
                Ok(i) => entries[i].1 = val_owned,
                Err(i) => entries.insert(i, (key.to_vec(), val_owned)),
            }
            let mid = split_point(
                entries
                    .iter()
                    .map(|(k, v)| Page::leaf_cell_size(k.len(), v) + 2),
                0,
            );
            let right_entries = entries.split_off(mid);
            let sep_key = right_entries[0].0.clone();

            let left_page = Page::rebuild_leaf(alloc.tx_id, &entries);
            alloc.store_page(new_pid, left_page)?;

            let right_pid = alloc.alloc_page();
            let right_page = Page::rebuild_leaf(alloc.tx_id, &right_entries);
            alloc.store_page(right_pid, right_page)?;

            Ok(PutResult::Split {
                left: new_pid,
                sep_key,
                right: right_pid,
            })
        }
        PageKind::Internal => {
            let (child_idx, child_pid) = page.internal_find_child(key);
            match put_recursive(alloc, (child_pid, height + 1), key, val)? {
                PutResult::Updated(new_child) => {
                    page.internal_set_child_at(child_idx, new_child);
                    alloc.store_page(new_pid, page)?;
                    Ok(PutResult::Updated(new_pid))
                }
                PutResult::Split {
                    left,
                    sep_key,
                    right,
                } => {
                    page.internal_set_child_at(child_idx, right);
                    if page.internal_insert_at(child_idx, &sep_key, left) {
                        alloc.store_page(new_pid, page)?;
                        return Ok(PutResult::Updated(new_pid));
                    }
                    let (mut entries, mut rightmost) = page.internal_entries_owned();
                    if child_idx < entries.len() {
                        entries[child_idx].1 = right;
                    } else {
                        rightmost = right;
                    }
                    entries.insert(child_idx, (sep_key, left));

                    split_internal_entries(alloc, new_pid, entries, rightmost)
                }
            }
        }
        other => Err(StoreError::CorruptPage {
            page_id: pid,
            reason: format!("unexpected page kind {other:?}"),
        }),
    }
}

/// Delete `key` from the CoW B+Tree with automatic underflow sibling merging!
/// Returns `(new_root, existed)`.
pub fn btree_delete(alloc: &mut PageAlloc<'_>, root: PageId, key: &[u8]) -> Result<(PageId, bool)> {
    if root == 0 {
        return Ok((0, false));
    }
    let (mut root, existed) = delete_recursive(alloc, (root, 0), key)?;
    while existed && root != 0 {
        let page = alloc.read_page(root)?;
        if page.kind() != PageKind::Internal || page.entry_count() > 0 {
            break;
        }
        let only_child = page.extra();
        alloc.release(root);
        root = only_child;
    }
    Ok((root, existed))
}

/// Merge the child of `page` at `idx` with one next to it if it has few entries and both fit into
/// one page.
///
/// Leaves always stay at the same depth: a page keeps its place in the tree even if it only has a
/// single child left. Moving that child up instead made some subtrees lower than others, and each
/// later bulk load could then add a level to the tree.
fn merge_small_child(alloc: &mut PageAlloc<'_>, page: &mut Page, idx: usize) -> Result<()> {
    const MAX_MERGED_BYTES: usize = (PAGE_SIZE - HEADER_SIZE) * 85 / 100;
    if alloc.read_page(page.internal_child_at(idx))?.entry_count() > 8 {
        return Ok(());
    }
    for left in [Some(idx), idx.checked_sub(1)].into_iter().flatten() {
        if left >= page.entry_count() {
            continue;
        }
        let (l, r) = (
            page.internal_child_at(left),
            page.internal_child_at(left + 1),
        );
        let merged = {
            let (lp, rp) = (alloc.read_page(l)?, alloc.read_page(r)?);
            // Trees written by older versions can have leaves next to internal pages.
            if lp.kind() != rp.kind() {
                continue;
            }
            let used = lp.used_bytes() + rp.used_bytes();
            if lp.kind() == PageKind::Leaf {
                if used > MAX_MERGED_BYTES {
                    continue;
                }
                let mut entries = lp.leaf_entries_owned();
                entries.extend(rp.leaf_entries_owned());
                Page::rebuild_leaf(alloc.tx_id, &entries)
            } else {
                let sep = page.internal_key(left);
                if used + 12 + sep.len() > MAX_MERGED_BYTES {
                    continue;
                }
                let (mut entries, middle) = lp.internal_entries_owned();
                let (right_entries, rightmost) = rp.internal_entries_owned();
                entries.push((sep.to_vec(), middle));
                entries.extend(right_entries);
                Page::rebuild_internal(alloc.tx_id, &entries, rightmost)
            }
        };
        alloc.release(l);
        alloc.release(r);
        let pid = alloc.alloc_page();
        alloc.store_page(pid, merged)?;
        page.internal_set_child_at(left + 1, pid);
        page.internal_remove_child(left);
        return Ok(());
    }
    Ok(())
}

fn delete_recursive(
    alloc: &mut PageAlloc<'_>,
    (pid, height): (PageId, usize),
    key: &[u8],
) -> Result<(PageId, bool)> {
    check_height(pid, height)?;
    let page_ro = alloc.read_page(pid)?;
    match page_ro.kind() {
        PageKind::Leaf => {
            let Ok(idx) = page_ro.leaf_search(key) else {
                return Ok((pid, false));
            };
            let (new_pid, mut page) = alloc.cow_page(pid)?;
            alloc.release_overflow(&page, idx)?;
            page.leaf_delete(key);
            if page.entry_count() == 0 {
                alloc.release(new_pid);
                return Ok((0, true));
            }
            alloc.store_page(new_pid, page)?;
            Ok((new_pid, true))
        }
        PageKind::Internal => {
            let (child_idx, child_pid) = page_ro.internal_find_child(key);
            let (new_child, existed) = delete_recursive(alloc, (child_pid, height + 1), key)?;
            if !existed {
                return Ok((pid, false));
            }
            let (new_pid, mut page) = alloc.cow_page(pid)?;
            if new_child != 0 {
                page.internal_set_child_at(child_idx, new_child);
                merge_small_child(alloc, &mut page, child_idx)?;
            } else if page.entry_count() > 0 {
                page.internal_remove_child(child_idx);
            } else {
                alloc.release(new_pid);
                return Ok((0, true));
            }
            alloc.store_page(new_pid, page)?;
            Ok((new_pid, true))
        }
        other => Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
    }
}

/// Collect all PageIds reachable from `root` (B+Tree + overflow chains) for epoch GC.
pub fn collect_reachable_pages(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
    reachable: &mut HashSet<PageId>,
) -> Result<()> {
    let mut todo = vec![root];
    while let Some(pid) = todo.pop() {
        if pid == 0 || !reachable.insert(pid) {
            continue;
        }
        linked_pages(&*cache.get_without_caching(io, pid)?, |p| todo.push(p));
    }
    Ok(())
}

/// Returns `true` if `target_pid` is a B+Tree internal or leaf page reachable from `base_root`
/// along the search path for `probe_key`.
fn base_contains_tree_page(
    io: &dyn StorageIo,
    cache: &PageCache,
    base_root: PageId,
    target_pid: PageId,
    probe_key: &[u8],
) -> Result<bool> {
    if base_root == 0 {
        return Ok(false);
    }
    let mut cur = base_root;
    let mut depth = 0usize;
    loop {
        if cur == target_pid {
            return Ok(true);
        }
        check_depth(cur, depth)?;
        depth += 1;
        let page = cache.get_without_caching(io, cur)?;
        match page.kind() {
            PageKind::Internal => {
                let (_, child) = page.internal_find_child(probe_key);
                cur = child;
            }
            PageKind::Leaf => return Ok(false),
            other => {
                return Err(corrupt(
                    cur,
                    format!("unexpected page kind {other:?} in base tree"),
                ));
            }
        }
    }
}

/// Returns `true` if `base_root` stores `key` with the exact same immutable overflow chain head
/// `first_page`.
fn base_has_overflow(
    io: &dyn StorageIo,
    cache: &PageCache,
    base_root: PageId,
    key: &[u8],
    first_page: PageId,
) -> Result<bool> {
    if base_root == 0 {
        return Ok(false);
    }
    let mut cur = base_root;
    let mut depth = 0usize;
    loop {
        check_depth(cur, depth)?;
        depth += 1;
        let page = cache.get_without_caching(io, cur)?;
        match page.kind() {
            PageKind::Internal => {
                let (_, child) = page.internal_find_child(key);
                cur = child;
            }
            PageKind::Leaf => {
                let Ok(idx) = page.leaf_search(key) else {
                    return Ok(false);
                };
                return Ok(matches!(
                    page.leaf_entry(idx).1,
                    LeafValueRef::Overflow { first_page: fp, .. } if fp == first_page
                ));
            }
            other => {
                return Err(corrupt(
                    cur,
                    format!("unexpected page kind {other:?} in base tree"),
                ));
            }
        }
    }
}

/// Find a probe key inside the subtree rooted at `first_child` (used when a non-root internal page
/// has `entry_count() == 0` and only a single `extra()` child).
fn find_subtree_probe_key(
    io: &dyn StorageIo,
    cache: &PageCache,
    staged: Option<&FxHashMap<PageId, Page>>,
    first_child: PageId,
) -> Result<Option<Vec<u8>>> {
    let mut cur = first_child;
    let mut depth = 0usize;
    while cur != 0 {
        check_depth(cur, depth)?;
        depth += 1;
        let page = if let Some(p) = staged.and_then(|s| s.get(&cur)) {
            PageRef::Staged(p)
        } else {
            PageRef::Cached(cache.get_without_caching(io, cur)?)
        };
        match page.kind() {
            PageKind::Internal => {
                if page.entry_count() > 0 {
                    return Ok(Some(page.internal_key(0).to_vec()));
                }
                cur = page.extra();
            }
            PageKind::Leaf => {
                return Ok((page.entry_count() > 0).then(|| page.leaf_key(0).to_vec()));
            }
            other => {
                return Err(corrupt(
                    cur,
                    format!("unexpected page kind {other:?} while probing subtree"),
                ));
            }
        }
    }
    Ok(None)
}

/// Count the exact number of pages reachable from `candidate_root` that are NOT reachable from
/// `base_root`, pruning unmodified subtrees shared with `base_root` in O(delta * height) time.
///
/// When `staged` is `Some`, uncommitted B+Tree pages for `candidate_root` are read from `staged`
/// first without flushing them into `cache`.
pub(crate) fn btree_count_exclusive_pages(
    io: &dyn StorageIo,
    cache: &PageCache,
    staged: Option<&FxHashMap<PageId, Page>>,
    candidate_root: PageId,
    base_root: PageId,
) -> Result<u64> {
    if candidate_root == 0 || candidate_root == base_root {
        return Ok(0);
    }
    let read_candidate = |pid: PageId| -> Result<PageRef<'_>> {
        if let Some(page) = staged.and_then(|s| s.get(&pid)) {
            return Ok(PageRef::Staged(page));
        }
        Ok(PageRef::Cached(cache.get_without_caching(io, pid)?))
    };

    let mut visited: FxHashSet<PageId> = FxHashSet::with_hasher(FxBuildHasher);
    let mut todo: Vec<PageId> = vec![candidate_root];
    let mut exclusive: u64 = 0;

    while let Some(pid) = todo.pop() {
        if pid == 0 || pid == base_root || !visited.insert(pid) {
            continue;
        }
        let page = read_candidate(pid)?;
        match page.kind() {
            PageKind::Internal => {
                let n = page.entry_count();
                if base_root != 0 {
                    let is_shared = if n > 0 {
                        base_contains_tree_page(io, cache, base_root, pid, page.internal_key(0))?
                    } else if let Some(probe) =
                        find_subtree_probe_key(io, cache, staged, page.extra())?
                    {
                        base_contains_tree_page(io, cache, base_root, pid, &probe)?
                    } else {
                        false
                    };
                    if is_shared {
                        continue;
                    }
                }
                exclusive += 1;
                for i in 0..=n {
                    todo.push(page.internal_child_at(i));
                }
            }
            PageKind::Leaf => {
                let n = page.entry_count();
                if base_root != 0
                    && n > 0
                    && base_contains_tree_page(io, cache, base_root, pid, page.leaf_key(0))?
                {
                    continue;
                }
                exclusive += 1;
                for i in 0..n {
                    if let (key, LeafValueRef::Overflow { first_page, .. }) = page.leaf_entry(i) {
                        if base_root != 0
                            && base_has_overflow(io, cache, base_root, key, first_page)?
                        {
                            continue;
                        }
                        let mut ov = first_page;
                        let mut ov_depth = 0usize;
                        while ov != 0 {
                            check_depth(ov, ov_depth)?;
                            ov_depth += 1;
                            if !visited.insert(ov) {
                                break;
                            }
                            exclusive += 1;
                            ov = read_candidate(ov)?.extra();
                        }
                    }
                }
            }
            PageKind::Overflow => {
                exclusive += 1;
                todo.push(page.extra());
            }
            PageKind::Meta => {
                return Err(corrupt(pid, "meta page referenced from B+Tree"));
            }
        }
    }
    Ok(exclusive)
}

/// Call `f` for every page that `page` refers to, and maybe for 0, which is none.
pub(crate) fn linked_pages(page: &Page, mut f: impl FnMut(PageId)) {
    let n = page.entry_count();
    match page.kind() {
        PageKind::Leaf => {
            for i in 0..n {
                if let LeafValueRef::Overflow { first_page, .. } = page.leaf_entry(i).1 {
                    f(first_page);
                }
            }
        }
        PageKind::Internal => (0..=n).for_each(|i| f(page.internal_child_at(i))),
        PageKind::Overflow | PageKind::Meta => f(page.extra()),
    }
}

/// Check every rule that the tree rooted at `root` must follow, and return the pages it uses.
/// Reads the whole tree: this is for tests and for looking into damaged databases.
pub fn btree_verify(
    io: &dyn StorageIo,
    cache: &PageCache,
    root: PageId,
) -> Result<HashSet<PageId>> {
    type Bound = Option<Vec<u8>>;
    let mut pages = HashSet::new();
    let mut leaf_depth = None;
    let mut todo: Vec<(PageId, Bound, Bound, usize)> = Vec::new();
    if root != 0 {
        todo.push((root, None, None, 0));
    }
    while let Some((pid, lo, hi, depth)) = todo.pop() {
        let bad = |reason: &str| Err(corrupt(pid, format!("{reason} (depth {depth})")));
        if !pages.insert(pid) {
            return bad("the tree uses this page twice");
        }
        let page = cache.get_without_caching(io, pid)?;
        page.check_layout().map_err(|e| corrupt(pid, e))?;
        let n = page.entry_count();
        let keys: Vec<&[u8]> = match page.kind() {
            PageKind::Leaf => (0..n).map(|i| page.leaf_key(i)).collect(),
            PageKind::Internal => (0..n).map(|i| page.internal_key(i)).collect(),
            _ => return bad("not a tree page"),
        };
        if let (Some(lo), Some(first)) = (&lo, keys.first())
            && *first < lo.as_slice()
        {
            return bad("a key is too small for its parent");
        }
        if let (Some(hi), Some(last)) = (&hi, keys.last())
            && *last >= hi.as_slice()
        {
            return bad("a key is too large for its parent");
        }
        if page.kind() == PageKind::Leaf {
            if *leaf_depth.get_or_insert(depth) != depth {
                return bad("leaves are not at the same depth");
            }
            for i in 0..n {
                if let LeafValueRef::Overflow {
                    total_len,
                    first_page,
                } = page.leaf_entry(i).1
                {
                    read_overflow(io, cache, first_page, total_len as usize)?;
                    let mut next = first_page;
                    while next != 0 {
                        if !pages.insert(next) {
                            return bad("two values share an overflow page");
                        }
                        next = cache.get_without_caching(io, next)?.extra();
                    }
                }
            }
            continue;
        }
        if depth == 0 && n == 0 {
            return bad("the root has a single child");
        }
        for i in 0..=n {
            let lo = i.checked_sub(1).map(|i| keys[i].to_vec()).or(lo.clone());
            let hi = keys.get(i).map(|k| k.to_vec()).or(hi.clone());
            todo.push((page.internal_child_at(i), lo, hi, depth + 1));
        }
    }
    Ok(pages)
}

/// Does what [`btree_verify`] does for the trees of many commits, but reads the pages that they
/// share only once.
#[derive(Default)]
pub struct TreeCheck {
    /// Trees and parts of trees without mistakes: a hash of the keys that were allowed in it, and
    /// its height. Between other keys, it can be wrong.
    good: FxHashMap<PageId, (u64, usize)>,
    /// Values in overflow pages: a hash of the key, and the length.
    values: FxHashMap<PageId, (u64, u64)>,
    /// Pages that no other place in the same tree may use, and that the keys do not tell apart.
    once: FxHashSet<PageId>,
    /// All pages that the trees use.
    pub pages: HashSet<PageId>,
}

impl TreeCheck {
    /// Trees are never this high.
    const MAX_DEPTH: usize = 64;

    /// Returns the same errors as [`btree_verify`].
    pub fn check(&mut self, io: &dyn StorageIo, cache: &PageCache, root: PageId) -> Result<()> {
        if root != 0 && self.part(io, cache, root, (None, None), 0).is_none() {
            // Something is wrong, or only looks like it from what other trees use.
            self.pages.extend(btree_verify(io, cache, root)?);
        }
        Ok(())
    }

    /// The height of the part of a tree below `pid`, with keys from `lo` (inclusive) to `hi`
    /// (exclusive). `None` if anything in it looks wrong.
    fn part(
        &mut self,
        io: &dyn StorageIo,
        cache: &PageCache,
        pid: PageId,
        (lo, hi): (Option<&[u8]>, Option<&[u8]>),
        depth: usize,
    ) -> Option<usize> {
        // The root has a rule of its own.
        let bounds = hash_of(&(lo, hi, depth == 0));
        if let Some(&(checked, height)) = self.good.get(&pid)
            && checked == bounds
        {
            return Some(height);
        }
        let page = cache.get_without_caching(io, pid).ok()?;
        page.check_layout().ok()?;
        let n = page.entry_count();
        let key = |i: usize| match page.kind() {
            PageKind::Leaf => page.leaf_key(i),
            _ => page.internal_key(i),
        };
        let is_leaf = match page.kind() {
            PageKind::Leaf => true,
            PageKind::Internal => false,
            _ => return None,
        };
        let too_small = n > 0 && lo.is_some_and(|lo| key(0) < lo);
        let too_large = n > 0 && hi.is_some_and(|hi| key(n - 1) >= hi);
        if too_small || too_large || depth > Self::MAX_DEPTH {
            return None;
        }
        let mut height = 0;
        if is_leaf {
            // It fits everywhere, so a second use would go unnoticed.
            if n == 0 && depth > 0 && !self.once.insert(pid) {
                return None;
            }
            for i in 0..n {
                if let LeafValueRef::Overflow {
                    total_len,
                    first_page,
                } = page.leaf_entry(i).1
                {
                    self.value(io, cache, key(i), first_page, total_len as u64)?;
                }
            }
        } else {
            if depth == 0 && n == 0 {
                return None;
            }
            for i in 0..=n {
                let lo = i.checked_sub(1).map(key).or(lo);
                let hi = (i < n).then(|| key(i)).or(hi);
                let child = page.internal_child_at(i);
                let below = self.part(io, cache, child, (lo, hi), depth + 1)?;
                if i > 0 && below + 1 != height {
                    return None;
                }
                height = below + 1;
            }
        }
        self.pages.insert(pid);
        if n > 0 || depth == 0 {
            self.good.insert(pid, (bounds, height));
        }
        Some(height)
    }

    fn value(
        &mut self,
        io: &dyn StorageIo,
        cache: &PageCache,
        key: &[u8],
        first_page: PageId,
        total_len: u64,
    ) -> Option<()> {
        let value = (hash_of(key), total_len);
        if let Some(checked) = self.values.get(&first_page) {
            return (*checked == value).then_some(());
        }
        read_overflow(io, cache, first_page, total_len as usize).ok()?;
        let mut next = first_page;
        while next != 0 {
            if !self.once.insert(next) {
                return None;
            }
            self.pages.insert(next);
            next = cache.get_without_caching(io, next).ok()?.extra();
        }
        self.values.insert(first_page, value);
        Some(())
    }
}

fn hash_of<T: std::hash::Hash + ?Sized>(value: &T) -> u64 {
    use std::hash::{DefaultHasher, Hasher};
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

/// Keys from `start` (inclusive) to `end` (exclusive). `None` leaves that side open.
#[derive(Clone, Copy, Default)]
pub struct DiffRange<'a> {
    pub start: Option<&'a [u8]>,
    pub end: Option<&'a [u8]>,
}

impl DiffRange<'_> {
    fn contains(&self, key: &[u8]) -> bool {
        self.start.is_none_or(|s| key >= s) && self.end.is_none_or(|e| key < e)
    }

    /// Can a subtree with keys from `lo` (inclusive) to `hi` (exclusive) hold keys of this range?
    fn overlaps(&self, lo: Option<&[u8]>, hi: Option<&[u8]>) -> bool {
        (self.start.zip(hi)).is_none_or(|(s, hi)| s < hi)
            && (self.end.zip(lo)).is_none_or(|(e, lo)| lo < e)
    }

    /// The children of `page` that can hold keys of this range, with the keys before and after
    /// them. Bounds outside of this range are `None`.
    fn children<'p>(&self, page: &'p Page) -> Vec<ChildRange<'p>> {
        let n = page.entry_count();
        (0..=n)
            .map(|i| {
                let lo = i.checked_sub(1).map(|i| page.internal_key(i));
                let hi = (i < n).then(|| page.internal_key(i));
                (lo, hi, page.internal_child_at(i))
            })
            .filter(|(lo, hi, _)| self.overlaps(*lo, *hi))
            .map(|(lo, hi, child)| {
                let lo = lo.filter(|lo| self.start.is_none_or(|s| *lo > s));
                let hi = hi.filter(|hi| self.end.is_none_or(|e| *hi < e));
                (lo, hi, child)
            })
            .collect()
    }
}

type ChildRange<'p> = (Option<&'p [u8]>, Option<&'p [u8]>, PageId);

/// O(delta) structural diff between two CoW B+Tree roots, limited to the keys in `range`.
/// Skips any subtree outside `range`, or where `PageId` or 128-bit `subtree_hash` matches!
pub fn btree_diff(
    io: &dyn StorageIo,
    cache: &PageCache,
    root_a: PageId,
    root_b: PageId,
    range: DiffRange<'_>,
) -> Result<(Vec<DiffEntry>, DiffStats)> {
    let mut diff = Diff {
        io,
        cache,
        range,
        a: DiffSide::default(),
        b: DiffSide::default(),
        stats: DiffStats {
            pages_visited: 0,
            subtrees_skipped: 0,
        },
    };
    diff.compare(root_a, root_b, 0)?;
    let Diff { a, b, stats, .. } = diff;
    let (map_a, map_b) = (a.rows, b.rows);

    let mut diffs = Vec::new();
    let mut it_a = map_a.into_iter().peekable();
    let mut it_b = map_b.into_iter().peekable();
    loop {
        match (it_a.peek(), it_b.peek()) {
            (None, None) => break,
            (Some(_), None) => {
                let (k, va) = it_a.next().unwrap();
                diffs.push(DiffEntry::Removed {
                    key: k,
                    old_value: va,
                });
            }
            (None, Some(_)) => {
                let (k, vb) = it_b.next().unwrap();
                diffs.push(DiffEntry::Added { key: k, value: vb });
            }
            (Some((ka, _)), Some((kb, _))) => match ka.cmp(kb) {
                Ordering::Less => {
                    let (k, va) = it_a.next().unwrap();
                    diffs.push(DiffEntry::Removed {
                        key: k,
                        old_value: va,
                    });
                }
                Ordering::Greater => {
                    let (k, vb) = it_b.next().unwrap();
                    diffs.push(DiffEntry::Added { key: k, value: vb });
                }
                Ordering::Equal => {
                    let (k, va) = it_a.next().unwrap();
                    let (_, vb) = it_b.next().unwrap();
                    if va != vb {
                        diffs.push(DiffEntry::Modified {
                            key: k,
                            old_value: va,
                            new_value: vb,
                        });
                    }
                }
            },
        }
    }
    Ok((diffs, stats))
}

/// The part of a tree that differs from the other one.
#[derive(Default)]
struct DiffSide {
    rows: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Damaged trees can lead to the same page over and over.
    seen: HashSet<PageId>,
}

struct Diff<'a> {
    io: &'a dyn StorageIo,
    cache: &'a PageCache,
    range: DiffRange<'a>,
    a: DiffSide,
    b: DiffSide,
    stats: DiffStats,
}

impl Diff<'_> {
    /// Add all rows of the tree at `pid` that are in the range to one side.
    fn collect(&mut self, pid: PageId, side: impl Fn(&mut Self) -> &mut DiffSide) -> Result<()> {
        let mut todo = vec![pid];
        while let Some(pid) = todo.pop() {
            if pid == 0 {
                continue;
            }
            if !side(self).seen.insert(pid) {
                return Err(corrupt(pid, "the tree uses this page twice"));
            }
            self.stats.pages_visited += 1;
            let page = self.cache.get_no_promote(self.io, pid)?;
            match page.kind() {
                PageKind::Leaf => {
                    for (k, v) in page.leaf_entries_owned() {
                        if self.range.contains(&k) {
                            let val = resolve_leaf_value_owned(self.io, self.cache, v)?;
                            side(self).rows.insert(k, val);
                        }
                    }
                }
                PageKind::Internal => {
                    todo.extend(
                        self.range
                            .children(&page)
                            .into_iter()
                            .map(|(.., child)| child),
                    );
                }
                other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
            }
        }
        Ok(())
    }

    fn collect_a(&mut self, pid: PageId) -> Result<()> {
        self.collect(pid, |d| &mut d.a)
    }

    fn collect_b(&mut self, pid: PageId) -> Result<()> {
        self.collect(pid, |d| &mut d.b)
    }

    /// Compare two trees that cover the same range of keys.
    fn compare(&mut self, pid_a: PageId, pid_b: PageId, height: usize) -> Result<()> {
        if pid_a == pid_b {
            self.stats.subtrees_skipped += 1;
            return Ok(());
        }
        // Trees written by older versions can be too high to recurse into.
        if pid_a == 0 || pid_b == 0 || height >= MAX_HEIGHT {
            self.collect_a(pid_a)?;
            return self.collect_b(pid_b);
        }
        let pa = self.cache.get_no_promote(self.io, pid_a)?;
        let pb = self.cache.get_no_promote(self.io, pid_b)?;
        let ha = pa.subtree_hash();
        if ha != Hash128(0, 0) && ha == pb.subtree_hash() && pa.kind() == pb.kind() {
            self.stats.pages_visited += 2;
            self.stats.subtrees_skipped += 1;
            return Ok(());
        }
        if (pa.kind(), pb.kind()) != (PageKind::Internal, PageKind::Internal) {
            self.collect_a(pid_a)?;
            return self.collect_b(pid_b);
        }
        self.stats.pages_visited += 2;
        if !self.a.seen.insert(pid_a) || !self.b.seen.insert(pid_b) {
            return Err(corrupt(pid_a, "a tree uses the same page twice"));
        }

        let (ca, cb) = (self.range.children(&pa), self.range.children(&pb));
        let (mut ia, mut ib) = (0, 0);
        while ia < ca.len() && ib < cb.len() {
            let ((lo_a, hi_a, child_a), (lo_b, hi_b, child_b)) = (ca[ia], cb[ib]);
            // `None` comes last.
            let order = match (hi_a, hi_b) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(a), Some(b)) => a.cmp(b),
            };
            if order == Ordering::Equal && lo_a == lo_b {
                self.compare(child_a, child_b, height + 1)?;
            } else {
                if order != Ordering::Greater {
                    self.collect_a(child_a)?;
                }
                if order != Ordering::Less {
                    self.collect_b(child_b)?;
                }
            }
            ia += usize::from(order != Ordering::Greater);
            ib += usize::from(order != Ordering::Less);
        }
        // The last children both end at `None`, so both sides are done.
        debug_assert!(ia == ca.len() && ib == cb.len());
        Ok(())
    }
}

/// A key whose values differ between two trees. `None` where a tree does not have the key.
pub struct Difference<'a> {
    pub key: &'a [u8],
    pub old: Option<DiffValue<'a>>,
    pub new: Option<DiffValue<'a>>,
}

/// A value of a [`Difference`]. The pages of a large one are only read when asked for.
pub struct DiffValue<'a> {
    io: &'a dyn StorageIo,
    cache: &'a PageCache,
    value: LeafValueOwned,
}

impl DiffValue<'_> {
    pub fn len(&self) -> usize {
        match &self.value {
            LeafValueOwned::Inline(v) => v.len(),
            LeafValueOwned::Overflow { total_len, .. } => *total_len as usize,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn read(&self) -> Result<Vec<u8>> {
        resolve_leaf_value_owned(self.io, self.cache, self.value.clone())
    }

    fn is_same(&self, other: &Self) -> Result<bool> {
        Ok(match (&self.value, &other.value) {
            (a, b) if a == b => true,
            (
                LeafValueOwned::Overflow { total_len: a, .. },
                LeafValueOwned::Overflow { total_len: b, .. },
            ) => a == b && self.read()? == other.read()?,
            _ => self.read()? == other.read()?,
        })
    }
}

/// Call `found` for each key in `range` that differs, in order, until it returns `false`.
///
/// Skips what both trees share like [`btree_diff`], but only holds the way down to the current
/// leaf of each tree instead of everything that differs.
pub fn btree_for_each_difference<E: From<StoreError>>(
    io: &dyn StorageIo,
    cache: &PageCache,
    root_a: PageId,
    root_b: PageId,
    range: DiffRange<'_>,
    mut found: impl FnMut(Difference<'_>) -> std::result::Result<bool, E>,
) -> std::result::Result<(), E> {
    let mut a = Unread::new(io, cache, range, root_a)?;
    let mut b = Unread::new(io, cache, range, root_b)?;
    let value = |value| DiffValue { io, cache, value };
    loop {
        // Which of the trees has the next key?
        let order = match (a.entries.last(), b.entries.last()) {
            (Some((ka, _)), Some((kb, _))) => ka.cmp(kb),
            (Some((k, _)), None) => match b.subtrees.last() {
                Some(next) if next.may_start_at(k) => {
                    b.open_next()?;
                    continue;
                }
                _ => Ordering::Less,
            },
            (None, Some((k, _))) => match a.subtrees.last() {
                Some(next) if next.may_start_at(k) => {
                    a.open_next()?;
                    continue;
                }
                _ => Ordering::Greater,
            },
            (None, None) => {
                match (a.subtrees.last(), b.subtrees.last()) {
                    (None, None) => return Ok(()),
                    (Some(_), None) => a.open_next()?,
                    (None, Some(_)) => b.open_next()?,
                    (Some(sa), Some(sb)) => {
                        // Subtrees of the same height may be the same one. If not, the one that
                        // starts first is opened, as the other one may still match what follows.
                        let order = (sa.height.cmp(&sb.height).reverse())
                            .then_with(|| sa.start.cmp(&sb.start));
                        if sa.height == sb.height && same_subtree(io, cache, sa.pid, sb.pid)? {
                            a.subtrees.pop();
                            b.subtrees.pop();
                            continue;
                        }
                        if order != Ordering::Greater {
                            a.open_next()?;
                        }
                        if order != Ordering::Less {
                            b.open_next()?;
                        }
                    }
                }
                continue;
            }
        };
        let old = (order != Ordering::Greater)
            .then(|| a.entries.pop())
            .flatten();
        let new = (order != Ordering::Less).then(|| b.entries.pop()).flatten();
        let (key, old, new) = match (old, new) {
            (Some((key, old)), Some((_, new))) => (key, Some(value(old)), Some(value(new))),
            (Some((key, old)), None) => (key, Some(value(old)), None),
            (None, Some((key, new))) => (key, None, Some(value(new))),
            (None, None) => return Ok(()),
        };
        if let (Some(old), Some(new)) = (&old, &new)
            && old.is_same(new)?
        {
            continue;
        }
        let key = &key;
        if !found(Difference { key, old, new })? {
            return Ok(());
        }
    }
}

fn same_subtree(io: &dyn StorageIo, cache: &PageCache, a: PageId, b: PageId) -> Result<bool> {
    if a == b {
        return Ok(true);
    }
    let (a, b) = (cache.get_no_promote(io, a)?, cache.get_no_promote(io, b)?);
    let hash = a.subtree_hash();
    Ok(hash != Hash128(0, 0) && hash == b.subtree_hash() && a.kind() == b.kind())
}

struct Subtree {
    pid: PageId,
    /// 0 for a leaf.
    height: usize,
    /// All keys are at least this one. `None` if that is not known.
    start: Option<Vec<u8>>,
    depth: usize,
}

impl Subtree {
    fn may_start_at(&self, key: &[u8]) -> bool {
        self.start.as_deref().is_none_or(|start| start <= key)
    }
}

/// The part of a tree that was not compared yet. The next one of each list is the last.
struct Unread<'a> {
    io: &'a dyn StorageIo,
    cache: &'a PageCache,
    range: DiffRange<'a>,
    /// Of the current leaf. They come before the subtrees.
    entries: Vec<(Vec<u8>, LeafValueOwned)>,
    subtrees: Vec<Subtree>,
    order: LeafOrder,
}

impl<'a> Unread<'a> {
    fn new(
        io: &'a dyn StorageIo,
        cache: &'a PageCache,
        range: DiffRange<'a>,
        root: PageId,
    ) -> Result<Self> {
        let mut subtrees = Vec::new();
        if root != 0 {
            let mut height = 0;
            let mut page = cache.get_no_promote(io, root)?;
            while page.kind() == PageKind::Internal {
                let child = page.internal_child_at(0);
                height += 1;
                check_depth(child, height)?;
                page = cache.get_no_promote(io, child)?;
            }
            subtrees.push(Subtree {
                pid: root,
                height,
                start: None,
                depth: 0,
            });
        }
        Ok(Self {
            io,
            cache,
            range,
            entries: Vec::new(),
            subtrees,
            order: LeafOrder::default(),
        })
    }

    /// Replace the next subtree by its children, or by its entries if it is a leaf.
    fn open_next(&mut self) -> Result<()> {
        let Some(Subtree {
            pid,
            height,
            start,
            depth,
        }) = self.subtrees.pop()
        else {
            return Ok(());
        };
        check_depth(pid, depth)?;
        let page = self.cache.get_no_promote(self.io, pid)?;
        match page.kind() {
            PageKind::Leaf => {
                self.order.check(pid, &page)?;
                self.entries = page.leaf_entries_owned();
                self.entries.retain(|(k, _)| self.range.contains(k));
                self.entries.reverse();
            }
            PageKind::Internal => {
                let children = self.range.children(&page);
                (self.subtrees).extend(children.into_iter().rev().map(|(lo, _, pid)| Subtree {
                    pid,
                    height: height.saturating_sub(1),
                    start: lo.map(<[u8]>::to_vec).or_else(|| start.clone()),
                    depth: depth + 1,
                }));
            }
            other => return Err(corrupt(pid, format!("unexpected page kind {other:?}"))),
        }
        Ok(())
    }
}

/// 3-way merge of `source_root` into `target_root` using their LCA `base_root`.
pub fn btree_three_way_merge(
    alloc: &mut PageAlloc<'_>,
    base_root: PageId,
    target_root: PageId,
    source_root: PageId,
    strategy: MergeStrategy,
) -> Result<MergeOutcome> {
    let (diff_target, _) = btree_diff(
        alloc.io,
        alloc.cache,
        base_root,
        target_root,
        DiffRange::default(),
    )?;
    let (diff_source, _) = btree_diff(
        alloc.io,
        alloc.cache,
        base_root,
        source_root,
        DiffRange::default(),
    )?;

    type ChangePair = (Option<Vec<u8>>, Option<Vec<u8>>);
    let mut target_changes: BTreeMap<Vec<u8>, ChangePair> = BTreeMap::new();
    for d in diff_target {
        match d {
            DiffEntry::Added { key, value } => {
                target_changes.insert(key, (None, Some(value)));
            }
            DiffEntry::Removed { key, old_value } => {
                target_changes.insert(key, (Some(old_value), None));
            }
            DiffEntry::Modified {
                key,
                old_value,
                new_value,
            } => {
                target_changes.insert(key, (Some(old_value), Some(new_value)));
            }
        }
    }

    let mut conflicts = Vec::new();
    let mut to_apply: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();

    for d in diff_source {
        let (key, base_v, src_v) = match d {
            DiffEntry::Added { key, value } => (key, None, Some(value)),
            DiffEntry::Removed { key, old_value } => (key, Some(old_value), None),
            DiffEntry::Modified {
                key,
                old_value,
                new_value,
            } => (key, Some(old_value), Some(new_value)),
        };

        if let Some((_, tgt_v)) = target_changes.get(&key) {
            if tgt_v == &src_v {
                continue;
            }
            match strategy {
                MergeStrategy::AbortOnConflict => {
                    conflicts.push(MergeConflict {
                        key,
                        base: base_v,
                        target: tgt_v.clone(),
                        source: src_v,
                    });
                }
                MergeStrategy::SourceWins => {
                    to_apply.push((key, src_v));
                }
                MergeStrategy::TargetWins => {}
            }
        } else {
            to_apply.push((key, src_v));
        }
    }

    if !conflicts.is_empty() && strategy == MergeStrategy::AbortOnConflict {
        return Ok(MergeOutcome {
            merged_root: target_root,
            applied: 0,
            conflicts,
        });
    }

    let keys = to_apply.iter().map(|(key, _)| key.as_slice());
    let mut merged_root = btree_flatten_if_high(alloc, target_root, keys)?;
    let applied = to_apply.len();
    let prev_defer = alloc.defer_hashes;
    alloc.defer_hashes = true;
    for (k, v) in to_apply {
        match v {
            Some(val) => {
                merged_root = btree_put(alloc, merged_root, &k, &val)?;
            }
            None => {
                merged_root = btree_delete(alloc, merged_root, &k)?.0;
            }
        }
    }
    alloc.finish_batch(merged_root)?;
    alloc.defer_hashes = prev_defer;

    Ok(MergeOutcome {
        merged_root,
        applied,
        conflicts,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::cache::CacheBudget;
    use crate::{KvistStore, SimIo, StoreConfig, SystemClock, WriteBatch};

    /// A table is cold if most of its leaves are, whatever is known of the pages above them.
    #[test]
    fn a_scan_is_cold_if_most_leaves_are_not_in_the_cache() {
        let io = Arc::new(SimIo::new());
        let config = StoreConfig::default();
        let store = KvistStore::open_with_io(
            io.clone(),
            Arc::new(SimIo::new()),
            Arc::new(SystemClock),
            config,
        );
        let store = store.unwrap();
        let everything = |cache: &PageCache, root| {
            let count =
                &mut |_: &[u8], _: &[u8]| Ok::<_, std::result::Result<StoreError, ()>>(true);
            btree_for_each_range(&*io, cache, root, None, None, None, count).unwrap();
        };
        // Leaves just below the root, and leaves below other internal pages.
        for (rows, is_deep) in [(3_000, false), (100_000, true)] {
            let mut batch = WriteBatch::new("main");
            for i in 0..rows {
                batch.put(format!("{i:06}"), "x".repeat(100).into_bytes());
            }
            let commit = store.commit(batch).unwrap();
            store.checkpoint().unwrap();
            let root = store.commit_node(commit).unwrap().root_page;
            for cached in 0..=8 {
                let cache = PageCache::new(CacheBudget::new(100_000));
                let trees =
                    btree_collect_range_subtrees(&*io, &cache, root, None, None, 16).unwrap();
                let sample = |i: usize| trees[(2 * i + 1) * trees.len() / 16];
                for pid in (0..cached).map(sample) {
                    let page = cache.get_no_promote(&*io, pid).unwrap();
                    assert_eq!(page.kind() == PageKind::Internal, is_deep);
                    if is_deep {
                        let leaf = page.internal_child_at(page.entry_count() / 2);
                        cache.get_no_promote(&*io, leaf).unwrap();
                    }
                }
                let work = || btree_scan_work(&*io, &cache, &trees, None, 1).unwrap();
                let first = work();
                assert_eq!(first.is_cold, cached < 4, "{rows} rows, {cached} of 8");
                everything(&cache, root);
                let (rows, is_cold) = (first.rows, false);
                assert_eq!(work(), ScanWork { rows, is_cold });
            }
        }

        // The few leaves are read to find the subtrees, but their values are not.
        let mut batch = WriteBatch::new("main");
        for i in 0..100_000 {
            batch.delete(format!("{i:06}"));
        }
        for i in 0..1_000 {
            batch.put(format!("{i:06}"), vec![7; 10_000]);
        }
        let commit = store.commit(batch).unwrap();
        store.checkpoint().unwrap();
        let root = store.commit_node(commit).unwrap().root_page;
        let cache = PageCache::new(CacheBudget::new(100_000));
        let trees = btree_collect_range_subtrees(&*io, &cache, root, None, None, 16).unwrap();
        assert!(trees.iter().all(|&pid| cache.contains(pid)) && trees.len() > 3);
        let is_cold = |shorten| {
            btree_scan_work(&*io, &cache, &trees, shorten, 1)
                .unwrap()
                .is_cold
        };
        let only_length: &Shorten<'_> = &|_| Ok(Some(Vec::new()));
        assert!(!is_cold(Some(only_length)));
        assert!(is_cold(None));
        everything(&cache, root);
        assert!(!is_cold(None));
    }

    /// Random differential test comparing `btree_apply_mixed_ops` (bulk range replace) against
    /// key-by-key `btree_put`/`btree_delete`, verifying `btree_verify` and exact KV equality
    /// after every step across neighbours, empty ranges, one-page trees, overflow values, and
    /// long/prefix keys.
    #[test]
    fn bulk_replace_random_matches_key_by_key() {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};

        let make_key = |table: u32, id: u32, long: bool| -> Vec<u8> {
            let mut k = Vec::with_capacity(if long { MAX_KEY_LEN } else { 9 });
            k.push(0x02);
            k.extend_from_slice(&table.to_be_bytes());
            if long {
                k.resize(MAX_KEY_LEN - 4, b'k');
            }
            k.extend_from_slice(&id.to_be_bytes());
            k
        };

        let run_step = |io: &SimIo,
                        cache: &PageCache,
                        next_pid: &mut PageId,
                        free: &mut Vec<PageId>,
                        root: PageId,
                        tx_id: u64,
                        ops: &[KvOp],
                        bulk: bool|
         -> PageId {
            let mut alloc = PageAlloc::new(io, cache, next_pid, free, tx_id);
            alloc.skip_hashes = true;
            let new_root = if bulk {
                btree_apply_mixed_ops(&mut alloc, root, ops).unwrap()
            } else {
                let mut r = root;
                for op in ops {
                    r = match op {
                        KvOp::Put { key, value } => btree_put(&mut alloc, r, key, value).unwrap(),
                        KvOp::Delete { key } => btree_delete(&mut alloc, r, key).unwrap().0,
                        KvOp::DeleteRange { start, end } => {
                            btree_delete_range(&mut alloc, r, start, end).unwrap()
                        }
                    };
                }
                r
            };
            alloc.finish_batch(new_root).unwrap();
            new_root
        };

        let dump = |io: &SimIo, cache: &PageCache, root: PageId| -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut out = Vec::new();
            let mut f = |k: &[u8], v: &[u8]| {
                out.push((k.to_vec(), v.to_vec()));
                Ok::<_, Infallible>(true)
            };
            btree_for_each_range(io, cache, root, None, None, None, &mut f).unwrap();
            out
        };

        for seed in 0..16u64 {
            let mut rng = StdRng::seed_from_u64(seed + 77_000);
            let long_keys = seed % 4 == 3;
            let io_a = SimIo::new();
            let io_b = SimIo::new();
            let cache_a = PageCache::new(CacheBudget::new(200_000));
            let cache_b = PageCache::new(CacheBudget::new(200_000));
            let (mut next_a, mut next_b) = (10u64, 10u64);
            let (mut free_a, mut free_b) = (Vec::new(), Vec::new());
            let (mut root_a, mut root_b) = (0u64, 0u64);
            let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

            for step in 0..25u64 {
                let mut ops = Vec::new();
                let mode = match step {
                    // Explicitly hit empty tree, one-page tree, empty middle range, and wipe.
                    0 => 0, // empty tree bulk delete
                    1 => 1, // one-page tree with 3 neighbour tables
                    2 => 2, // empty middle range fill + neighbour preservation
                    3 => 3, // wipe entire tree to 0
                    _ => rng.random_range(4..10),
                };
                match mode {
                    0 => {
                        for i in 0..140u32 {
                            ops.push(KvOp::Delete {
                                key: make_key(2, i, long_keys),
                            });
                        }
                    }
                    1 => {
                        for t in 1..=3u32 {
                            for i in 0..3u32 {
                                let k = make_key(t, i, false);
                                let v = vec![t as u8; 16];
                                model.insert(k.clone(), v.clone());
                                ops.push(KvOp::Put { key: k, value: v });
                            }
                        }
                    }
                    2 => {
                        for i in 0..140u32 {
                            let k = make_key(2, i, long_keys);
                            model.remove(&k);
                            ops.push(KvOp::Delete { key: k });
                        }
                        for i in 200..350u32 {
                            let k = make_key(2, i, long_keys);
                            let v = if i % 15 == 0 {
                                vec![(i & 0xFF) as u8; MAX_INLINE_VAL_LEN + 2_500]
                            } else {
                                vec![(i & 0xFF) as u8; 32]
                            };
                            model.insert(k.clone(), v.clone());
                            ops.push(KvOp::Put { key: k, value: v });
                        }
                    }
                    3 => {
                        for k in std::mem::take(&mut model).into_keys() {
                            ops.push(KvOp::Delete { key: k });
                        }
                        for i in 0..140u32 {
                            ops.push(KvOp::Delete {
                                key: make_key(2, 900_000 + i, long_keys),
                            });
                        }
                    }
                    _ => {
                        let t = rng.random_range(1..=4u32);
                        let prefix = [0x02u8]
                            .into_iter()
                            .chain(t.to_be_bytes())
                            .collect::<Vec<_>>();
                        let existing: Vec<Vec<u8>> = model
                            .keys()
                            .filter(|k| k.starts_with(&prefix))
                            .cloned()
                            .collect();
                        let frac = [0.25, 0.75, 1.0][rng.random_range(0..3)];
                        let mut dels = 0u32;
                        for k in existing {
                            if rng.random_bool(frac) {
                                model.remove(&k);
                                ops.push(KvOp::Delete { key: k });
                                dels += 1;
                            }
                        }
                        for pad in 0..135u32.saturating_sub(dels) {
                            let k = make_key(t, 800_000 + pad, long_keys);
                            model.remove(&k);
                            ops.push(KvOp::Delete { key: k });
                        }
                        let puts = [0u32, 1, 25, 180][rng.random_range(0..4)];
                        let base = rng.random_range(0..50_000u32);
                        for i in 0..puts {
                            let k = make_key(t, base + i, long_keys);
                            let len = match rng.random_range(0..20) {
                                0 => 0,
                                1..=16 => rng.random_range(1..120),
                                17..=18 => rng.random_range(MAX_INLINE_VAL_LEN + 1..6_000),
                                _ => rng.random_range(6_000..10_000),
                            };
                            let mut v = vec![0u8; len];
                            rng.fill(&mut v[..]);
                            model.insert(k.clone(), v.clone());
                            ops.push(KvOp::Put { key: k, value: v });
                        }
                        // Also write a catalog key outside the table range.
                        let cat_k = format!("\x01cat/tbl/{t}").into_bytes();
                        let cat_v = format!("s{seed}:{step}").into_bytes();
                        model.insert(cat_k.clone(), cat_v.clone());
                        ops.push(KvOp::Put {
                            key: cat_k,
                            value: cat_v,
                        });
                    }
                }

                let tx = step + 1;
                root_a = run_step(
                    &io_a,
                    &cache_a,
                    &mut next_a,
                    &mut free_a,
                    root_a,
                    tx,
                    &ops,
                    true,
                );
                root_b = run_step(
                    &io_b,
                    &cache_b,
                    &mut next_b,
                    &mut free_b,
                    root_b,
                    tx,
                    &ops,
                    false,
                );

                // `btree_verify` checks uniform leaf depth, separator bounds, no duplicate pages,
                // and no shared overflow chains after every single step.
                let pages_a = btree_verify(&io_a, &cache_a, root_a)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step} bulk verify: {e}"));
                let _pages_b = btree_verify(&io_b, &cache_b, root_b)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step} per-key verify: {e}"));

                let dump_a = dump(&io_a, &cache_a, root_a);
                let dump_b = dump(&io_b, &cache_b, root_b);
                assert!(
                    dump_a == dump_b,
                    "seed={seed} step={step}: bulk ({}) != per-key ({})",
                    dump_a.len(),
                    dump_b.len()
                );
                let want: Vec<(Vec<u8>, Vec<u8>)> =
                    model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                assert!(dump_a == want, "seed={seed} step={step}: model mismatch");
                if model.is_empty() {
                    assert_eq!(root_a, 0, "seed={seed} step={step}: empty tree root != 0");
                    assert!(pages_a.is_empty());
                }
            }
        }
    }

    /// Measure live page count and on-disk data file size after a full-table rekey (bulk range
    /// replace vs key-by-key deletes + puts) followed by vacuum.
    #[test]
    fn bulk_replace_uses_fewer_pages_and_smaller_file_than_key_by_key() {
        let measure = |n_rows: u32, val_len: usize, bulk: bool| -> (usize, u64, u64) {
            let data = Arc::new(SimIo::new());
            let wal = Arc::new(SimIo::new());
            let clock = Arc::new(crate::SimClock::new(1_000));
            let config = StoreConfig {
                history_retention: Some(std::time::Duration::ZERO),
                background_checkpoints: false,
                ..StoreConfig::default()
            };
            let store = KvistStore::open_with_io(data.clone(), wal, clock.clone(), config).unwrap();
            let row_key = |pfx: u8, id: u32| -> Vec<u8> {
                let mut k = Vec::with_capacity(10);
                k.push(0x02);
                k.extend_from_slice(&1u32.to_be_bytes());
                k.push(pfx);
                k.extend_from_slice(&id.to_be_bytes());
                k
            };
            let mut init = WriteBatch::new("main");
            for i in 0..n_rows {
                init.put(row_key(0, i), vec![(i & 0xFF) as u8; val_len]);
            }
            store.commit(init).unwrap();

            // Rekey into pseudo-random primary-key order (like ADD PRIMARY KEY on a keyless table)
            // in ONE commit so bulk vs key-by-key sees the exact same batch.
            let mut wb = WriteBatch::new("main");
            for i in 0..n_rows {
                wb.delete(row_key(0, i));
            }
            for i in 0..n_rows {
                let pk = ((i as u64 * 2_654_435_761) % n_rows as u64) as u32;
                wb.put(row_key(1, pk), vec![(i & 0xFF) as u8; val_len]);
            }
            FORCE_KEY_BY_KEY_MIXED.set(!bulk);
            store.commit(wb).unwrap();
            FORCE_KEY_BY_KEY_MIXED.set(false);
            store.checkpoint().unwrap();
            let bytes_before_vac = data.len().unwrap();
            clock.advance(10);
            store.vacuum().unwrap();
            let audit = store.audit().unwrap();
            assert_eq!(audit.leaked, []);
            (audit.live, bytes_before_vac, data.len().unwrap())
        };

        let (bulk_narrow_pages, bulk_narrow_pre, bulk_narrow_post) = measure(10_000, 48, true);
        let (old_narrow_pages, old_narrow_pre, old_narrow_post) = measure(10_000, 48, false);
        println!(
            "10k narrow rekey (1 commit): bulk={bulk_narrow_pages} live pages (pre-vac {bulk_narrow_pre} B, post-vac {bulk_narrow_post} B) vs key-by-key={old_narrow_pages} live pages (pre-vac {old_narrow_pre} B, post-vac {old_narrow_post} B)"
        );
        assert!(
            bulk_narrow_pages < old_narrow_pages * 75 / 100,
            "narrow bulk={bulk_narrow_pages} vs old={old_narrow_pages}"
        );
        assert!(
            bulk_narrow_pre < old_narrow_pre,
            "narrow pre-vac file bulk={bulk_narrow_pre} B vs old={old_narrow_pre} B"
        );
        assert!(
            bulk_narrow_post <= old_narrow_post,
            "narrow post-vac file bulk={bulk_narrow_post} B vs old={old_narrow_post} B"
        );

        let (bulk_wide_pages, bulk_wide_pre, bulk_wide_post) = measure(500, 6_000, true);
        let (old_wide_pages, old_wide_pre, old_wide_post) = measure(500, 6_000, false);
        println!(
            "500 wide (6 KB) rekey (1 commit): bulk={bulk_wide_pages} live pages (pre-vac {bulk_wide_pre} B, post-vac {bulk_wide_post} B) vs key-by-key={old_wide_pages} live pages (pre-vac {old_wide_pre} B, post-vac {old_wide_post} B)"
        );
        assert!(
            bulk_wide_pages <= old_wide_pages,
            "wide bulk={bulk_wide_pages} vs old={old_wide_pages}"
        );
        assert!(
            bulk_wide_post <= old_wide_post,
            "wide post-vac file bulk={bulk_wide_post} B vs old={old_wide_post} B"
        );
    }

    #[test]
    fn delete_range_random_matches_per_key() {
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};

        let make_key = |table: u32, id: u32, long: bool| -> Vec<u8> {
            let mut k = Vec::with_capacity(if long { MAX_KEY_LEN } else { 9 });
            k.push(0x02);
            k.extend_from_slice(&table.to_be_bytes());
            if long {
                k.resize(MAX_KEY_LEN - 4, b'k');
            }
            k.extend_from_slice(&id.to_be_bytes());
            k
        };

        let dump = |io: &SimIo, cache: &PageCache, root: PageId| -> Vec<(Vec<u8>, Vec<u8>)> {
            let mut out = Vec::new();
            let mut f = |k: &[u8], v: &[u8]| {
                out.push((k.to_vec(), v.to_vec()));
                Ok::<_, Infallible>(true)
            };
            btree_for_each_range(io, cache, root, None, None, None, &mut f).unwrap();
            out
        };

        for seed in 0..16u64 {
            let mut rng = StdRng::seed_from_u64(seed + 91_000);
            let long_keys = seed % 4 == 3;
            let io_a = SimIo::new();
            let io_b = SimIo::new();
            let cache_a = PageCache::new(CacheBudget::new(200_000));
            let cache_b = PageCache::new(CacheBudget::new(200_000));
            let (mut next_a, mut next_b) = (10u64, 10u64);
            let (mut free_a, mut free_b) = (Vec::new(), Vec::new());
            let (mut root_a, mut root_b) = (0u64, 0u64);
            let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();

            for step in 0..30u64 {
                let tx = step + 1;
                let mut alloc_a = PageAlloc::new(&io_a, &cache_a, &mut next_a, &mut free_a, tx);
                let mut alloc_b = PageAlloc::new(&io_b, &cache_b, &mut next_b, &mut free_b, tx);
                alloc_a.skip_hashes = true;
                alloc_b.skip_hashes = true;

                // Mix intra-tx puts (including overflow), range deletes, and post-delete puts.
                let ops_count = rng.random_range(1..=4);
                for _ in 0..ops_count {
                    match rng.random_range(0..5) {
                        0..=2 => {
                            let t = rng.random_range(1..=4u32);
                            let n = rng.random_range(1..=60u32);
                            let base = rng.random_range(0..500u32);
                            for i in 0..n {
                                let k = make_key(t, base + i, long_keys);
                                let len = if rng.random_bool(0.12) {
                                    rng.random_range(MAX_INLINE_VAL_LEN + 1..6_000)
                                } else {
                                    rng.random_range(0..80)
                                };
                                let mut v = vec![0u8; len];
                                rng.fill(&mut v[..]);
                                model.insert(k.clone(), v.clone());
                                root_a = btree_put(&mut alloc_a, root_a, &k, &v).unwrap();
                                root_b = btree_put(&mut alloc_b, root_b, &k, &v).unwrap();
                            }
                        }
                        3 => {
                            let t = rng.random_range(1..=4u32);
                            let lo = make_key(t, rng.random_range(0..400), long_keys);
                            let hi = make_key(t, rng.random_range(0..600), long_keys);
                            root_a = btree_delete_range(&mut alloc_a, root_a, &lo, &hi).unwrap();
                            if lo < hi {
                                let gone: Vec<Vec<u8>> = model
                                    .range(lo.clone()..hi.clone())
                                    .map(|(k, _)| k.clone())
                                    .collect();
                                for k in gone {
                                    model.remove(&k);
                                    root_b = btree_delete(&mut alloc_b, root_b, &k).unwrap().0;
                                }
                            }
                        }
                        _ => {
                            // Full table prefix wipe (like TRUNCATE / DROP TABLE).
                            let t = rng.random_range(1..=4u32);
                            let mut lo = Vec::with_capacity(5);
                            lo.push(0x02);
                            lo.extend_from_slice(&t.to_be_bytes());
                            let hi = crate::next_prefix(&lo).unwrap();
                            root_a = btree_delete_range(&mut alloc_a, root_a, &lo, &hi).unwrap();
                            let gone: Vec<Vec<u8>> =
                                model.range(lo..hi).map(|(k, _)| k.clone()).collect();
                            for k in gone {
                                model.remove(&k);
                                root_b = btree_delete(&mut alloc_b, root_b, &k).unwrap().0;
                            }
                        }
                    }
                }
                alloc_a.finish_batch(root_a).unwrap();
                alloc_b.finish_batch(root_b).unwrap();

                let pages_a = btree_verify(&io_a, &cache_a, root_a)
                    .unwrap_or_else(|e| panic!("seed={seed} step={step} delete_range verify: {e}"));
                let _ = btree_verify(&io_b, &cache_b, root_b).unwrap();
                let dump_a = dump(&io_a, &cache_a, root_a);
                let dump_b = dump(&io_b, &cache_b, root_b);
                assert!(
                    dump_a == dump_b,
                    "seed={seed} step={step}: delete_range ({}) != per-key ({})",
                    dump_a.len(),
                    dump_b.len()
                );
                if model.is_empty() {
                    assert_eq!(root_a, 0);
                    assert!(pages_a.is_empty());
                }
            }
        }
    }

    #[test]
    fn btree_sample_range_small_exact_large_estimate_and_preserves_s3fifo_hot_set() {
        let io = SimIo::new();
        let build_cache = PageCache::new(CacheBudget::new(50_000));
        let mut next_pid = 10u64;
        let mut free = Vec::new();
        let mut root = 0u64;

        // 1. Small range (prefix 0x01): 400 narrow entries -> exact mode.
        // 2. Large range (prefix 0x02): 6,000 wide inline entries (~700B each -> ~1,500+ leaves,
        //    exceeding SAMPLE_EXACT_LEAF_LIMIT = 1024) -> Olken/Horvitz-Thompson sampled mode.
        // 3. Hot OLTP working set (prefix 0x03): 60 entries (~20 leaf pages).
        let mut alloc = PageAlloc::new(&io, &build_cache, &mut next_pid, &mut free, 1);
        alloc.skip_hashes = true;
        let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for i in 0..400u32 {
            let mut k = vec![0x01];
            k.extend_from_slice(&i.to_be_bytes());
            entries.push((k, vec![b's'; 32]));
        }
        let wide_val = vec![b'w'; 700];
        for i in 0..6_000u32 {
            let mut k = vec![0x02];
            k.extend_from_slice(&i.to_be_bytes());
            entries.push((k, wide_val.clone()));
        }
        for i in 0..40u32 {
            let mut k = vec![0x03];
            k.extend_from_slice(&i.to_be_bytes());
            entries.push((k, vec![b'h'; 700]));
        }
        let refs: Vec<(&[u8], &[u8])> = entries
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .collect();
        root = btree_bulk_put_sorted(&mut alloc, root, &refs).unwrap();
        alloc.finish_batch(root).unwrap();
        build_cache
            .flush_dirty(&io, usize::MAX, |_| Some(usize::MAX))
            .unwrap();

        // Empty/inverted range (`start >= end`) returns 0 rows immediately.
        let mut inverted_seen = 0usize;
        let inverted = btree_sample_range::<Infallible>(
            &io,
            &build_cache,
            root,
            Some(&[0x03]),
            Some(&[0x02]),
            100,
            42,
            &mut |_, _| {
                inverted_seen += 1;
                Ok(true)
            },
        )
        .unwrap();
        assert!(inverted.is_exact);
        assert_eq!(inverted.estimated_rows, 0);
        assert_eq!(inverted_seen, 0);

        // Small range: exact count, ascending key order, honors target_samples.
        let mut small_keys = Vec::new();
        let small_stats = btree_sample_range::<Infallible>(
            &io,
            &build_cache,
            root,
            Some(&[0x01]),
            Some(&[0x02]),
            100,
            42,
            &mut |k, v| {
                assert_eq!(v.len(), 32);
                small_keys.push(k.to_vec());
                Ok(true)
            },
        )
        .unwrap();
        assert!(small_stats.is_exact);
        assert_eq!(small_stats.estimated_rows, 400);
        assert_eq!(small_keys.len(), 100);
        assert!(small_keys.windows(2).all(|w| w[0] < w[1]));

        // Large range on a tight S3-FIFO PageCache (512 pages): warm the hot working set
        // (prefix 0x03) and promote it into S3-FIFO Main, then sample the 1,500+ leaf range
        // repeatedly and verify Main hot pages survive!
        let tight_cache = PageCache::new(CacheBudget::new(512));
        let warm_hot = || {
            let mut got = 0usize;
            for i in 0..40u32 {
                let mut k = vec![0x03];
                k.extend_from_slice(&i.to_be_bytes());
                let v = btree_get(&io, &tight_cache, root, &k, None)
                    .unwrap()
                    .unwrap();
                assert_eq!(v.len(), 700);
                got += 1;
            }
            got
        };
        // Multiple passes mark hot pages with freq=MAX_FREQ, then a brief cold scan pushes them
        // from Small into Main (matching `s3fifo_get_no_promote_keeps_main_working_set_intact`),
        // and one more pass restores their Main frequency.
        for _ in 0..3 {
            assert_eq!(warm_hot(), 40);
        }
        let _ = btree_sample_range::<Infallible>(
            &io,
            &tight_cache,
            root,
            Some(&[0x02]),
            Some(&[0x03]),
            500,
            77,
            &mut |_, _| Ok(true),
        )
        .unwrap();
        for _ in 0..3 {
            assert_eq!(warm_hot(), 40);
        }

        // Verify hot set is 100% cached before sampling.
        let (_, misses_before_check, _) = tight_cache.stats();
        assert_eq!(warm_hot(), 40);
        assert_eq!(
            tight_cache.stats().1,
            misses_before_check,
            "hot set should be completely resident in cache before sampling"
        );

        // Run large-table sampling 3 times in a row on the 1,500+ leaf range!
        for round in 0..3u64 {
            let mut sampled_ids = Vec::new();
            let large_stats = btree_sample_range::<Infallible>(
                &io,
                &tight_cache,
                root,
                Some(&[0x02]),
                Some(&[0x03]),
                10_000,
                100 + round,
                &mut |k, v| {
                    assert_eq!(v.len(), 700);
                    let id = u32::from_be_bytes(k[1..5].try_into().unwrap());
                    sampled_ids.push(id);
                    Ok(true)
                },
            )
            .unwrap();
            assert!(
                !large_stats.is_exact,
                "6,000 x 700B rows should exceed SAMPLE_EXACT_LEAF_LIMIT"
            );
            assert!(
                (5_400..=6_600).contains(&large_stats.estimated_rows),
                "estimated_rows={} out of ±10% tolerance around 6000",
                large_stats.estimated_rows
            );
            assert!(
                sampled_ids.len() >= 500,
                "expected well-populated sample, got {}",
                sampled_ids.len()
            );
            assert!(
                sampled_ids.windows(2).all(|w| w[0] < w[1]),
                "sampled keys must be in strictly ascending physical order"
            );
            assert!(
                *sampled_ids.first().unwrap() < 600 && *sampled_ids.last().unwrap() > 5_400,
                "sample must span full key range: first={}, last={}",
                sampled_ids.first().unwrap(),
                sampled_ids.last().unwrap()
            );
        }

        // Re-access the hot working set: with `get_no_promote`, almost all hot pages survive in
        // S3-FIFO Main across 3 full large-table sampling passes (whereas a normal promoting scan
        // would thrash them).
        let (hits_before, misses_before, _) = tight_cache.stats();
        assert_eq!(warm_hot(), 40);
        let (hits_after, misses_after, _) = tight_cache.stats();
        let hot_hits = hits_after - hits_before;
        let hot_misses = misses_after - misses_before;
        assert!(
            hot_hits * 10 >= (hot_hits + hot_misses) * 9,
            "btree_sample_range polluted S3-FIFO Main hot set: hot_hits={hot_hits}, hot_misses={hot_misses}"
        );
    }
}
