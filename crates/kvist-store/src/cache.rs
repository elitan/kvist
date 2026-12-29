use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};

use crate::busy_cores::while_waiting;
use crate::error::Result;
use crate::io::StorageIo;
use crate::memory;
use crate::page::{Hash128, PAGE_SIZE, Page, PageId, PageKind};
use crate::read_ahead::count_page_read;

const NUM_SHARDS: usize = 64;
const TLS_SLOTS: usize = 256;

/// The smallest cache that works well: a few pages for each shard.
const MIN_PAGES: usize = 8 * NUM_SHARDS;

/// 256 MB, and the most that [`share_part_of_memory`] takes: 1 GB.
const DEFAULT_PAGES: usize = 65_536;
const MAX_DEFAULT_PAGES: usize = 262_144;

/// The budget of all stores in this process that have no cache size of their own.
static SHARED: OnceLock<Arc<CacheBudget>> = OnceLock::new();

static NEXT_STORE_ID: AtomicU64 = AtomicU64::new(1);

/// Fast non-cryptographic FxHasher (2 CPU instructions for `u64` PageId/CommitId vs SipHash!).
#[derive(Default, Clone, Copy)]
pub struct FxBuildHasher;

pub struct FxHasher {
    hash: u64,
}

impl BuildHasher for FxBuildHasher {
    type Hasher = FxHasher;
    #[inline]
    fn build_hasher(&self) -> FxHasher {
        FxHasher { hash: 0 }
    }
}

impl FxHasher {
    const K: u64 = 0x517c_c1b7_2722_0a95;

    #[inline]
    fn add_to_hash(&mut self, i: u64) {
        self.hash = (self.hash.rotate_left(5) ^ i).wrapping_mul(Self::K);
    }
}

impl Hasher for FxHasher {
    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while bytes.len() >= 8 {
            let v = u64::from_ne_bytes(bytes[..8].try_into().unwrap());
            self.add_to_hash(v);
            bytes = &bytes[8..];
        }
        if bytes.len() >= 4 {
            let v = u32::from_ne_bytes(bytes[..4].try_into().unwrap()) as u64;
            self.add_to_hash(v);
            bytes = &bytes[4..];
        }
        for &b in bytes {
            self.add_to_hash(b as u64);
        }
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.add_to_hash(i);
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.add_to_hash(i as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }
}

pub type FxHashMap<K, V> = HashMap<K, V, FxBuildHasher>;
pub type FxHashSet<K> = std::collections::HashSet<K, FxBuildHasher>;

struct TlsSlot {
    page_id: PageId,
    page: Option<Arc<Page>>,
}

/// Neighbouring pages are written together, up to this many.
const MAX_WRITE_PAGES: usize = 64;

/// Sync the data file after this many pages (1 MB). Commits wait for a sync of the WAL, and that
/// one is slow for as long as a sync of the data file goes on.
/// Fewer in unit tests, so that the simulation gets to flushes with several syncs.
pub(crate) const PAGES_PER_SYNC: usize = if cfg!(test) { 16 } else { 256 };

/// Up to this many (8 MB) if each sync takes long, no matter how little it writes.
pub(crate) const MAX_PAGES_PER_SYNC: usize = 8 * PAGES_PER_SYNC;

struct TlsInternalCache {
    store_id: u64,
    gc_epoch: u64,
    slots: [TlsSlot; TLS_SLOTS],
}

impl TlsInternalCache {
    fn new() -> Self {
        Self {
            store_id: 0,
            gc_epoch: 0,
            slots: std::array::from_fn(|_| TlsSlot {
                page_id: 0,
                page: None,
            }),
        }
    }

    #[inline]
    fn ensure_valid(&mut self, store_id: u64, gc_epoch: u64) {
        if self.store_id != store_id || self.gc_epoch != gc_epoch {
            for s in &mut self.slots {
                s.page_id = 0;
                s.page = None;
            }
            self.store_id = store_id;
            self.gc_epoch = gc_epoch;
        }
    }

    #[inline]
    fn slot_idx(page_id: PageId) -> usize {
        ((page_id.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 56) as usize) & (TLS_SLOTS - 1)
    }
}

thread_local! {
    static TLS_INTERNAL: RefCell<TlsInternalCache> = RefCell::new(TlsInternalCache::new());
}

/// Cache admission / promotion hint for page reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hit {
    /// Normal OLTP lookup: increments access frequency on hit and admits ghost hits directly to
    /// the Main queue.
    Normal,
    /// Bulk scan / diff lookup: does not increment access frequency and never promotes via the
    /// ghost filter, preventing scans from evicting hot OLTP working sets in Main.
    Once,
}

/// Maximum S3-FIFO frequency counter value (2-bit saturating counter, 0..=3).
const MAX_FREQ: u8 = 3;

/// Compact 2-generation rotating Bloom ghost filter per shard:
/// 64 words = 4096 bits (512 bytes) per generation, 1 KB per shard (64 KB per cache).
const GHOST_WORDS: usize = 64;
const GHOST_BITS: usize = GHOST_WORDS * 64;
const MAX_GHOST_INSERTS: usize = 512;

/// Rotating 2-generation Bloom filter tracking pages recently evicted from the Small queue.
struct GhostFilter {
    cur: [u64; GHOST_WORDS],
    prev: [u64; GHOST_WORDS],
    cur_count: usize,
}

impl Default for GhostFilter {
    fn default() -> Self {
        Self {
            cur: [0; GHOST_WORDS],
            prev: [0; GHOST_WORDS],
            cur_count: 0,
        }
    }
}

impl GhostFilter {
    #[inline]
    fn bits(pid: PageId) -> (usize, usize) {
        let h = crate::page::mix64(pid);
        let mask = GHOST_BITS - 1;
        ((h as usize) & mask, ((h >> 32) as usize) & mask)
    }

    #[inline]
    fn has_bits(words: &[u64; GHOST_WORDS], b1: usize, b2: usize) -> bool {
        (words[b1 >> 6] & (1u64 << (b1 & 63))) != 0 && (words[b2 >> 6] & (1u64 << (b2 & 63))) != 0
    }

    #[inline]
    fn set_bits(words: &mut [u64; GHOST_WORDS], b1: usize, b2: usize) {
        words[b1 >> 6] |= 1u64 << (b1 & 63);
        words[b2 >> 6] |= 1u64 << (b2 & 63);
    }

    #[inline]
    fn contains(&self, pid: PageId) -> bool {
        let (b1, b2) = Self::bits(pid);
        Self::has_bits(&self.cur, b1, b2) || Self::has_bits(&self.prev, b1, b2)
    }

    #[inline]
    fn insert(&mut self, pid: PageId, max_per_gen: usize) {
        let limit = max_per_gen.clamp(16, MAX_GHOST_INSERTS);
        if self.cur_count >= limit {
            self.prev = self.cur;
            self.cur.fill(0);
            self.cur_count = 0;
        }
        let (b1, b2) = Self::bits(pid);
        Self::set_bits(&mut self.cur, b1, b2);
        self.cur_count += 1;
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Queue {
    /// Page is dirty and pinned in RAM until flushed.
    None,
    /// S3-FIFO probationary Small queue (~10% of clean pages).
    Small,
    /// S3-FIFO protected Main queue (~90% of clean pages).
    Main,
}

struct CachedPage {
    page: Arc<Page>,
    /// Per-shard stamp assigned whenever this clean page enters `small` or `main`.
    stamp: u32,
    dirty: bool,
    /// S3-FIFO access frequency counter (0..=3), updated atomically under `RwLock::read()`.
    freq: AtomicU8,
    queue: Queue,
}

impl CachedPage {
    #[inline]
    fn record_hit(&self) {
        // Skip writes once saturated so hot OLTP pages cause zero cross-core cache-line bounces.
        let cur = self.freq.load(Ordering::Relaxed);
        if cur < MAX_FREQ {
            self.freq.store(cur + 1, Ordering::Relaxed);
        }
    }
}

/// Cache-line-padded atomic counter to prevent false sharing across parallel MVCC reader cores.
#[repr(align(64))]
struct PaddedCounter(AtomicU64);

/// Cache-line-padded shard lock to prevent false sharing between adjacent shards.
#[repr(align(64))]
struct PaddedShard(RwLock<CacheShard>);

#[derive(Default)]
struct CacheShard {
    pages: FxHashMap<PageId, CachedPage>,
    /// Probationary FIFO (~10% of clean pages) holding newly admitted pages.
    small: VecDeque<(PageId, u32)>,
    /// Protected FIFO (~90% of clean pages) holding promoted and ghost-re-admitted pages.
    main: VecDeque<(PageId, u32)>,
    /// Exact count of live clean pages currently tracked by `small` and `main`.
    small_live: usize,
    main_live: usize,
    next_stamp: u32,
    ghost: GhostFilter,
}

impl CacheShard {
    #[inline]
    fn alloc_stamp(&mut self) -> u32 {
        let stamp = self.next_stamp;
        self.next_stamp = self.next_stamp.wrapping_add(1);
        if self.next_stamp == 0 {
            self.compact_all();
        }
        stamp
    }

    #[inline]
    fn detach_clean(&mut self, entry: &mut CachedPage) {
        match entry.queue {
            Queue::Small => self.small_live -= 1,
            Queue::Main => self.main_live -= 1,
            Queue::None => {}
        }
        entry.queue = Queue::None;
    }

    /// Insert a newly read clean page into `Small` (or `Main` on a normal ghost hit).
    fn insert_clean(&mut self, pid: PageId, page: Arc<Page>, hit: Hit) {
        let queue = if hit == Hit::Normal && self.ghost.contains(pid) {
            Queue::Main
        } else {
            Queue::Small
        };
        let stamp = self.alloc_stamp();
        self.pages.insert(
            pid,
            CachedPage {
                page,
                stamp,
                dirty: false,
                freq: AtomicU8::new(0),
                queue,
            },
        );
        match queue {
            Queue::Small => {
                self.small.push_back((pid, stamp));
                self.small_live += 1;
            }
            Queue::Main => {
                self.main.push_back((pid, stamp));
                self.main_live += 1;
            }
            Queue::None => unreachable!(),
        }
        self.maybe_compact();
    }

    /// Place an existing page that just became clean into `Small` or `Main`.
    fn enqueue_clean(&mut self, pid: PageId, target: Queue) {
        let stamp = self.alloc_stamp();
        let entry = self
            .pages
            .get_mut(&pid)
            .expect("enqueue_clean called for missing page");
        debug_assert!(!entry.dirty && entry.queue == Queue::None);
        entry.queue = target;
        entry.stamp = stamp;
        match target {
            Queue::Small => {
                self.small.push_back((pid, stamp));
                self.small_live += 1;
            }
            Queue::Main => {
                self.main.push_back((pid, stamp));
                self.main_live += 1;
            }
            Queue::None => unreachable!(),
        }
        self.maybe_compact();
    }

    /// Drop up to `max` clean pages using S3-FIFO (10% Small, 90% Main, rotating ghost filter).
    /// Dirty pages have to stay.
    fn evict(&mut self, max: usize) -> usize {
        let mut evicted = 0;
        while evicted < max && (self.small_live + self.main_live) > 0 {
            let total_clean = self.small_live + self.main_live;
            let small_target = (total_clean / 10).max(usize::from(total_clean >= 4));
            let try_small = self.small_live > small_target || self.main_live == 0;
            if try_small && self.small_live > 0 {
                if self.evict_from_small() {
                    evicted += 1;
                }
            } else if self.main_live > 0 {
                if self.evict_from_main() {
                    evicted += 1;
                }
            } else {
                break;
            }
        }
        evicted
    }

    /// Pop the head of `Small`: promote to `Main` if `freq > 0`, otherwise evict and record in
    /// the rotating ghost Bloom filter. Returns `true` if a page was evicted.
    fn evict_from_small(&mut self) -> bool {
        while let Some((pid, stamp)) = self.small.pop_front() {
            let Some(entry) = self.pages.get(&pid) else {
                continue;
            };
            if entry.dirty || entry.queue != Queue::Small || entry.stamp != stamp {
                continue;
            }
            let freq = entry.freq.swap(0, Ordering::Relaxed);
            self.small_live -= 1;
            if freq > 0 {
                let new_stamp = self.alloc_stamp();
                let entry = self.pages.get_mut(&pid).unwrap();
                entry.queue = Queue::Main;
                entry.stamp = new_stamp;
                self.main.push_back((pid, new_stamp));
                self.main_live += 1;
                return false;
            } else {
                self.pages.remove(&pid);
                let ghost_cap = (self.small_live + self.main_live).max(16);
                self.ghost.insert(pid, ghost_cap);
                return true;
            }
        }
        debug_assert_eq!(self.small_live, 0);
        self.small_live = 0;
        false
    }

    /// Pop the head of `Main`: re-insert with `freq - 1` if `freq > 0`, otherwise evict.
    /// Returns `true` if a page was evicted.
    fn evict_from_main(&mut self) -> bool {
        while let Some((pid, stamp)) = self.main.pop_front() {
            let Some(entry) = self.pages.get(&pid) else {
                continue;
            };
            if entry.dirty || entry.queue != Queue::Main || entry.stamp != stamp {
                continue;
            }
            let freq = entry.freq.load(Ordering::Relaxed);
            if freq > 0 {
                entry.freq.store(freq - 1, Ordering::Relaxed);
                self.main.push_back((pid, stamp));
            } else {
                self.main_live -= 1;
                self.pages.remove(&pid);
                return true;
            }
        }
        debug_assert_eq!(self.main_live, 0);
        self.main_live = 0;
        false
    }

    fn compact_all(&mut self) {
        let pages = &self.pages;
        self.small.retain(|&(pid, stamp)| {
            pages
                .get(&pid)
                .is_some_and(|e| !e.dirty && e.queue == Queue::Small && e.stamp == stamp)
        });
        self.main.retain(|&(pid, stamp)| {
            pages
                .get(&pid)
                .is_some_and(|e| !e.dirty && e.queue == Queue::Main && e.stamp == stamp)
        });
    }

    fn maybe_compact(&mut self) {
        if self.small.len() > 2 * self.small_live.max(32) {
            let pages = &self.pages;
            self.small.retain(|&(pid, stamp)| {
                pages
                    .get(&pid)
                    .is_some_and(|e| !e.dirty && e.queue == Queue::Small && e.stamp == stamp)
            });
        }
        if self.main.len() > 2 * self.main_live.max(32) {
            let pages = &self.pages;
            self.main.retain(|&(pid, stamp)| {
                pages
                    .get(&pid)
                    .is_some_and(|e| !e.dirty && e.queue == Queue::Main && e.stamp == stamp)
            });
        }
    }
}

/// How many pages one or more caches may hold together.
///
/// If there are too many, the cache with the most clean pages gives some up. So a store that is not
/// used much keeps its few pages, and one that is used a lot can take what the others do not need.
///
/// Dirty pages count too, but can't be dropped. A quarter of the limit is always left for clean
/// pages, on top of the limit if needed: a bulk load in one store must not slow down all others.
pub struct CacheBudget {
    limit: usize,
    clean: AtomicUsize,
    dirty: AtomicUsize,
    /// Not in a cache yet, see [`crate::PagesAhead`].
    pub(crate) ahead: AtomicUsize,
    /// Statements that these pages are for.
    pub(crate) ahead_for: AtomicUsize,
    caches: Mutex<Vec<Member>>,
}

/// A cache of a [`CacheBudget`].
struct Member {
    shards: Arc<[PaddedShard]>,
    clean: Arc<AtomicUsize>,
    /// Where to go on with dropping pages.
    next_shard: usize,
}

impl CacheBudget {
    pub fn new(pages: usize) -> Arc<Self> {
        Arc::new(Self {
            limit: pages.max(MIN_PAGES),
            clean: AtomicUsize::new(0),
            dirty: AtomicUsize::new(0),
            ahead: AtomicUsize::new(0),
            ahead_for: AtomicUsize::new(0),
            caches: Mutex::default(),
        })
    }

    /// The one of all stores in this process that have no cache size of their own.
    pub fn shared() -> Arc<Self> {
        Arc::clone(SHARED.get_or_init(|| Self::new(configured_pages().unwrap_or(DEFAULT_PAGES))))
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// How many clean pages may stay.
    #[inline]
    fn room(&self) -> usize {
        let dirty = self.dirty.load(Ordering::Relaxed);
        self.limit.saturating_sub(dirty).max(self.limit / 4)
    }

    /// Call this after adding pages, without holding the lock of a shard for writing.
    #[inline]
    fn make_room(&self) {
        if self.clean.load(Ordering::Relaxed) > self.room() {
            self.evict();
        }
    }

    #[cold]
    fn evict(&self) {
        // One thread is enough, unless it falls behind.
        let mut caches = if self.clean.load(Ordering::Relaxed) > self.room() + self.limit / 16 {
            self.caches.lock()
        } else if let Some(caches) = self.caches.try_lock() {
            caches
        } else {
            return;
        };
        // A few more than needed, so that not every new page has to do this.
        let spare = (self.limit / 64).min(256);
        let excess = || {
            let clean = self.clean.load(Ordering::Relaxed);
            clean.saturating_sub(self.room() - spare)
        };
        while excess() > 0 {
            let clean = |c: &Member| c.clean.load(Ordering::Relaxed);
            let Some(largest) = caches.iter_mut().max_by_key(|c| clean(c)) else {
                return;
            };
            let per_shard = excess().div_ceil(NUM_SHARDS);
            let mut evicted = 0;
            for _ in 0..NUM_SHARDS {
                largest.next_shard = (largest.next_shard + 1) % NUM_SHARDS;
                // Never wait here: this thread may be reading a page of that shard.
                if let Some(mut shard) = largest.shards[largest.next_shard].0.try_write() {
                    let n = shard.evict(per_shard);
                    largest.clean.fetch_sub(n, Ordering::Relaxed);
                    self.clean.fetch_sub(n, Ordering::Relaxed);
                    evicted += n;
                }
                if excess() == 0 {
                    return;
                }
            }
            // All shards are in use, or other threads were faster.
            if evicted == 0 {
                return;
            }
        }
    }
}

/// Let the stores of this process share a quarter of the memory of the machine or container, from
/// 256 MB to 1 GB, instead of 256 MB. For a server that is the only one on its machine. Call this
/// before the first store is opened. `KVIST_CACHE_MB` still goes first.
pub fn share_part_of_memory() {
    SHARED.get_or_init(|| {
        let pages = configured_pages().unwrap_or_else(|| pages_for_memory(memory::total()));
        CacheBudget::new(pages)
    });
}

/// `KVIST_CACHE_MB`
fn configured_pages() -> Option<usize> {
    let text = std::env::var("KVIST_CACHE_MB").ok()?;
    if text.trim().is_empty() {
        return None;
    }
    let pages = pages_for_mb(&text);
    if pages.is_none() {
        eprintln!("kvist: ignoring KVIST_CACHE_MB={text:?}, it needs a number of MB");
    }
    pages
}

fn pages_for_mb(text: &str) -> Option<usize> {
    let mb = text.trim().parse::<usize>().ok().filter(|mb| *mb > 0)?;
    mb.checked_mul((1 << 20) / PAGE_SIZE)
}

/// A quarter of the memory, within bounds.
fn pages_for_memory(bytes: Option<u64>) -> usize {
    let quarter = bytes.unwrap_or(0) / 4 / PAGE_SIZE as u64;
    (usize::try_from(quarter).unwrap_or(usize::MAX)).clamp(DEFAULT_PAGES, MAX_DEFAULT_PAGES)
}

/// 64-shard cache-line-padded concurrent page cache with FxHash and thread-local immutable
/// internal-page caching (zero cross-core atomic RMWs on hot root & internal B+Tree pages!).
pub struct PageCache {
    store_id: u64,
    gc_epoch: AtomicU64,
    shards: Arc<[PaddedShard]>,
    pub(crate) budget: Arc<CacheBudget>,
    /// Pages that can be dropped.
    clean: Arc<AtomicUsize>,
    shard_hits: Vec<PaddedCounter>,
    misses: AtomicU64,
    dirty: AtomicUsize,
    /// Relaxed EWMA of data-page `pread` latency in nanoseconds (`0` = unknown / no reads yet).
    pread_ewma_ns: AtomicU64,
}

impl PageCache {
    /// A cache that may use all of `budget`, if no other cache does.
    pub fn new(budget: Arc<CacheBudget>) -> Self {
        let shards: Arc<[PaddedShard]> = (0..NUM_SHARDS)
            .map(|_| PaddedShard(RwLock::default()))
            .collect();
        let clean = Arc::new(AtomicUsize::new(0));
        budget.caches.lock().push(Member {
            shards: Arc::clone(&shards),
            clean: Arc::clone(&clean),
            next_shard: 0,
        });
        let shard_hits = (0..NUM_SHARDS)
            .map(|_| PaddedCounter(AtomicU64::new(0)))
            .collect();
        Self {
            store_id: NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed),
            gc_epoch: AtomicU64::new(1),
            shards,
            budget,
            clean,
            shard_hits,
            misses: AtomicU64::new(0),
            dirty: AtomicUsize::new(0),
            pread_ewma_ns: AtomicU64::new(0),
        }
    }

    /// Current relaxed moving average of data-page `pread` latency in nanoseconds (`0` if no
    /// cold page has been read yet).
    #[inline]
    pub fn page_read_ewma_ns(&self) -> u64 {
        self.pread_ewma_ns.load(Ordering::Relaxed)
    }

    /// Bump GC epoch before recycling any freed `PageId` so thread-local caches invalidate safely.
    #[inline]
    pub fn bump_gc_epoch(&self) {
        self.gc_epoch.fetch_add(1, Ordering::Release);
    }

    #[inline]
    fn shard_idx(page_id: PageId) -> usize {
        ((page_id.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize) & (NUM_SHARDS - 1)
    }

    #[inline]
    fn shard(&self, page_id: PageId) -> &RwLock<CacheShard> {
        &self.shards[Self::shard_idx(page_id)].0
    }

    pub fn stats(&self) -> (u64, u64, usize) {
        let total: usize = self.shards.iter().map(|s| s.0.read().pages.len()).sum();
        let hits: u64 = self
            .shard_hits
            .iter()
            .map(|c| c.0.load(Ordering::Relaxed))
            .sum();
        (hits, self.misses.load(Ordering::Relaxed), total)
    }

    /// Walks consecutive cached internal pages starting at `root` under a single `TLS_INTERNAL`
    /// borrow and `gc_epoch` load, returning the first page not in `TLS_INTERNAL` and the depth
    /// reached.
    #[inline]
    pub(crate) fn descend_tls_internal(
        &self,
        mut root: PageId,
        key: &[u8],
        pass: &mut impl FnMut(&Page, usize),
    ) -> Result<(PageId, usize, u64)> {
        let epoch = self.gc_epoch.load(Ordering::Acquire);
        let mut height = 0usize;
        TLS_INTERNAL.with(|cell| -> Result<()> {
            let Ok(tls) = cell.try_borrow() else {
                return Ok(());
            };
            if tls.store_id != self.store_id || tls.gc_epoch != epoch {
                return Ok(());
            }
            loop {
                let slot = &tls.slots[TlsInternalCache::slot_idx(root)];
                let Some(page) = slot.page.as_ref().filter(|_| slot.page_id == root) else {
                    break;
                };
                crate::btree::check_depth(root, height)?;
                let (idx, child) = page.internal_find_child(key);
                pass(page, idx);
                root = child;
                height += 1;
            }
            Ok(())
        })?;
        Ok((root, height, epoch))
    }

    /// Visits a page known not to be in `TLS_INTERNAL`, skipping the redundant TLS probe while
    /// still populating `TLS_INTERNAL` if the page turns out to be an internal page.
    #[inline]
    pub(crate) fn with_page_after_tls_miss<R>(
        &self,
        io: &dyn StorageIo,
        page_id: PageId,
        epoch: u64,
        f: impl FnOnce(&Page) -> R,
    ) -> Result<R> {
        let mut visit = Some(f);
        let mut internal = None;
        let res = {
            let shard = self.shard(page_id).read();
            shard.pages.get(&page_id).and_then(|entry| {
                entry.record_hit();
                if entry.page.kind() == PageKind::Internal {
                    internal = Some(Arc::clone(&entry.page));
                }
                Some(visit.take()?(&entry.page))
            })
        };
        let res = match (res, visit) {
            (Some(res), _) => res,
            (None, visit) => {
                let page = self.get(io, page_id)?;
                let visit = visit.expect("the page was not visited yet");
                let res = visit(&page);
                if page.kind() == PageKind::Internal {
                    internal = Some(page);
                }
                res
            }
        };
        if let Some(page) = internal
            && self.gc_epoch.load(Ordering::Acquire) == epoch
        {
            let tls_idx = TlsInternalCache::slot_idx(page_id);
            TLS_INTERNAL.with(|cell| {
                if let Ok(mut tls) = cell.try_borrow_mut() {
                    tls.ensure_valid(self.store_id, epoch);
                    tls.slots[tls_idx] = TlsSlot {
                        page_id,
                        page: Some(page),
                    };
                }
            });
        }
        Ok(res)
    }

    /// Visits a known non-internal page (e.g. an overflow page) directly via its cache shard,
    /// avoiding `TLS_INTERNAL` probes and `gc_epoch` loads.
    #[inline]
    pub(crate) fn with_non_internal_page<R>(
        &self,
        io: &dyn StorageIo,
        page_id: PageId,
        f: impl FnOnce(&Page) -> R,
    ) -> Result<R> {
        let mut visit = Some(f);
        let res = {
            let shard = self.shard(page_id).read();
            shard.pages.get(&page_id).and_then(|entry| {
                entry.record_hit();
                Some(visit.take()?(&entry.page))
            })
        };
        match (res, visit) {
            (Some(res), _) => Ok(res),
            (None, visit) => {
                let page = self.get(io, page_id)?;
                let visit = visit.expect("the page was not visited yet");
                Ok(visit(&page))
            }
        }
    }

    /// Zero-refcount-bounce page visit: hits thread-local immutable cache for hot internal pages
    /// with ZERO locks and ZERO atomic RMWs, falling back to a single FxHash shard read for leaves!
    #[inline]
    pub fn with_page<R>(
        &self,
        io: &dyn StorageIo,
        page_id: PageId,
        f: impl FnOnce(&Page) -> R,
    ) -> Result<R> {
        let epoch = self.gc_epoch.load(Ordering::Acquire);
        let tls_idx = TlsInternalCache::slot_idx(page_id);
        let mut visit = Some(f);

        // Fast path: thread-local immutable internal-page hit (0 locks, 0 atomic RMWs!).
        let hit = TLS_INTERNAL.with(|cell| {
            let tls = cell.try_borrow().ok()?;
            if tls.store_id != self.store_id || tls.gc_epoch != epoch {
                return None;
            }
            let slot = &tls.slots[tls_idx];
            let page = slot.page.as_ref().filter(|_| slot.page_id == page_id)?;
            Some(visit.take()?(page))
        });
        if let Some(res) = hit {
            return Ok(res);
        }

        // Shard lookup, without touching the reference count of leaf pages.
        let mut internal = None;
        let res = {
            let shard = self.shard(page_id).read();
            shard.pages.get(&page_id).and_then(|entry| {
                entry.record_hit();
                if entry.page.kind() == PageKind::Internal {
                    internal = Some(Arc::clone(&entry.page));
                }
                Some(visit.take()?(&entry.page))
            })
        };
        let res = match (res, visit) {
            (Some(res), _) => res,
            (None, visit) => {
                let page = self.get(io, page_id)?;
                let visit = visit.expect("the page was not visited yet");
                let res = visit(&page);
                if page.kind() == PageKind::Internal {
                    internal = Some(page);
                }
                res
            }
        };
        // Check the epoch again, so that a concurrent GC can never leave a stale entry behind.
        if let Some(page) = internal
            && self.gc_epoch.load(Ordering::Acquire) == epoch
        {
            TLS_INTERNAL.with(|cell| {
                // Busy if `f` was called by another `with_page`.
                if let Ok(mut tls) = cell.try_borrow_mut() {
                    tls.ensure_valid(self.store_id, epoch);
                    tls.slots[tls_idx] = TlsSlot {
                        page_id,
                        page: Some(page),
                    };
                }
            });
        }
        Ok(res)
    }

    /// Parallel-safe page read: only takes a fast userspace `parking_lot::RwLock::read` on 1 of 64 shards!
    #[inline]
    pub fn get(&self, io: &dyn StorageIo, page_id: PageId) -> Result<Arc<Page>> {
        self.get_with_hint(io, page_id, Hit::Normal)
    }

    /// Scan-resistant page read for bulk scans and diffs: hits without incrementing access
    /// frequency and inserts misses into the probationary Small queue without ghost promotion,
    /// leaving hot OLTP working sets in Main untouched.
    #[inline]
    pub fn get_no_promote(&self, io: &dyn StorageIo, page_id: PageId) -> Result<Arc<Page>> {
        self.get_with_hint(io, page_id, Hit::Once)
    }

    /// Parallel-safe page read with an explicit [`Hit`] admission/promotion hint.
    #[inline]
    pub fn get_with_hint(
        &self,
        io: &dyn StorageIo,
        page_id: PageId,
        hit: Hit,
    ) -> Result<Arc<Page>> {
        crate::worker_guard::maybe_inject_inline_offload()?;
        let sidx = Self::shard_idx(page_id);
        let shard_lock = &self.shards[sidx].0;
        {
            let shard = shard_lock.read();
            if let Some(entry) = shard.pages.get(&page_id) {
                if hit == Hit::Normal {
                    entry.record_hit();
                }
                self.shard_hits[sidx].0.fetch_add(1, Ordering::Relaxed);
                return Ok(Arc::clone(&entry.page));
            }
        }

        // Cache miss: read from StorageIo outside any lock!
        self.misses.fetch_add(1, Ordering::Relaxed);
        let page = self.read(io, page_id)?;

        let mut shard = shard_lock.write();
        if let Some(existing) = shard.pages.get(&page_id) {
            if hit == Hit::Normal {
                existing.record_hit();
            }
            return Ok(Arc::clone(&existing.page));
        }
        shard.insert_clean(page_id, Arc::clone(&page), hit);
        self.count(1, 0);
        drop(shard);
        self.budget.make_room();
        Ok(page)
    }

    fn read(&self, io: &dyn StorageIo, page_id: PageId) -> Result<Arc<Page>> {
        crate::worker_guard::check_page_read_allowed("page_read", &self.pread_ewma_ns)?;
        count_page_read();
        let mut buf = [0u8; PAGE_SIZE];
        let offset = page_id * PAGE_SIZE as u64;
        let t0 = std::time::Instant::now();
        let n = while_waiting(|| io.read_at(offset, &mut buf))?;
        let elapsed_ns = t0.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        crate::worker_guard::record_page_read_ns(&self.pread_ewma_ns, elapsed_ns);
        if n < PAGE_SIZE {
            return Err(crate::error::StoreError::CorruptPage {
                page_id,
                reason: format!("short read ({n} < {PAGE_SIZE})"),
            });
        }
        Ok(Arc::new(Page::from_bytes(page_id, buf)?))
    }

    /// For going through lots of pages without pushing out those that queries need.
    pub(crate) fn get_without_caching(
        &self,
        io: &dyn StorageIo,
        page_id: PageId,
    ) -> Result<Arc<Page>> {
        crate::worker_guard::maybe_inject_inline_offload()?;
        let cached = {
            let shard = self.shard(page_id).read();
            shard.pages.get(&page_id).map(|e| Arc::clone(&e.page))
        };
        cached.map_or_else(|| self.read(io, page_id), Ok)
    }

    /// Fast 16-byte Merkle-lite subtree hash lookup without cloning `Arc<Page>` on cache hit!
    #[inline]
    pub fn get_subtree_hash(&self, io: &dyn StorageIo, page_id: PageId) -> Result<Hash128> {
        let sidx = Self::shard_idx(page_id);
        let shard_lock = &self.shards[sidx].0;
        {
            let shard = shard_lock.read();
            if let Some(entry) = shard.pages.get(&page_id) {
                entry.record_hit();
                self.shard_hits[sidx].0.fetch_add(1, Ordering::Relaxed);
                return Ok(entry.page.subtree_hash());
            }
        }
        Ok(self.get(io, page_id)?.subtree_hash())
    }

    /// Take an owned mutable `Page` for transient CoW in-place updates (zero-copy when unshared).
    pub fn take_mut(&self, io: &dyn StorageIo, page_id: PageId) -> Result<Page> {
        let sidx = Self::shard_idx(page_id);
        let shard_lock = &self.shards[sidx].0;
        {
            let mut shard = shard_lock.write();
            if let Some(mut entry) = shard.pages.remove(&page_id) {
                shard.detach_clean(&mut entry);
                self.removed(&entry);
                self.shard_hits[sidx].0.fetch_add(1, Ordering::Relaxed);
                return match Arc::try_unwrap(entry.page) {
                    Ok(p) => Ok(p),
                    Err(shared) => Ok((*shared).clone()),
                };
            }
        }
        let arc = self.get(io, page_id)?;
        Ok((*arc).clone())
    }

    /// Add to the number of clean and dirty pages. Call this before unlocking the shard.
    #[inline]
    fn count(&self, clean: isize, dirty: isize) {
        // Adding a negative number wraps around to the right one.
        let add = |count: &AtomicUsize, n: isize| {
            if n != 0 {
                count.fetch_add(n as usize, Ordering::Relaxed);
            }
        };
        add(&self.clean, clean);
        add(&self.budget.clean, clean);
        add(&self.dirty, dirty);
        add(&self.budget.dirty, dirty);
    }

    #[inline]
    fn removed(&self, entry: &CachedPage) {
        match entry.dirty {
            true => self.count(0, -1),
            false => self.count(-1, 0),
        }
    }

    #[inline]
    pub fn put_dirty(&self, page_id: PageId, page: Page) {
        let arc = Arc::new(page);
        let mut shard = self.shard(page_id).write();
        if let Some(existing) = shard.pages.get_mut(&page_id) {
            let was_clean = !existing.dirty;
            let prev_queue = existing.queue;
            existing.page = arc;
            existing.dirty = true;
            existing.queue = Queue::None;
            if was_clean {
                match prev_queue {
                    Queue::Small => shard.small_live -= 1,
                    Queue::Main => shard.main_live -= 1,
                    Queue::None => {}
                }
                self.count(-1, 1);
            }
            return;
        }
        self.count(0, 1);
        shard.pages.insert(
            page_id,
            CachedPage {
                page: arc,
                stamp: 0,
                dirty: true,
                freq: AtomicU8::new(0),
                queue: Queue::None,
            },
        );
        drop(shard);
        self.budget.make_room();
    }

    /// Would reading this page not need the disk?
    pub(crate) fn contains(&self, page_id: PageId) -> bool {
        self.shard(page_id).read().pages.contains_key(&page_id)
    }

    pub fn remove(&self, page_id: PageId) {
        let mut shard = self.shard(page_id).write();
        if let Some(mut entry) = shard.pages.remove(&page_id) {
            shard.detach_clean(&mut entry);
            self.removed(&entry);
        }
    }

    pub fn dirty_count(&self) -> usize {
        self.dirty.load(Ordering::Relaxed)
    }

    /// Write all dirty pages to the data file, in the order of their ids, and sync it. Pages may
    /// change in the meantime, and then stay dirty, but only one thread at a time may call this.
    ///
    /// Pages without a successful sync stay dirty, and so in memory, if this fails: after a failed
    /// sync, the disk may have any version of them.
    ///
    /// The first sync covers up to `part` pages. After each sync, when its pages are not dirty any
    /// more, `next_part` gets the time it took. It returns the size of the next part, or `None` to
    /// stop there.
    pub fn flush_dirty(
        &self,
        io: &dyn StorageIo,
        mut part: usize,
        next_part: impl Fn(Duration) -> Option<usize>,
    ) -> Result<()> {
        let mut dirty: Vec<(PageId, Arc<Page>)> = Vec::new();
        for s in self.shards.iter() {
            let shard = s.0.read();
            let pages = shard.pages.iter().filter(|(_, e)| e.dirty);
            dirty.extend(pages.map(|(&id, e)| (id, Arc::clone(&e.page))));
        }
        dirty.sort_unstable_by_key(|(id, _)| *id);

        let mut buf = Vec::with_capacity(MAX_WRITE_PAGES * PAGE_SIZE);
        let mut dirty = dirty.into_iter();
        // Also sync if there is nothing: the caller may have written something itself.
        loop {
            // Let go of these at the end of the round: writers go on, and need the memory.
            let pages: Vec<_> = dirty.by_ref().take(part).collect();
            for run in pages.chunk_by(|(a, _), (b, _)| a + 1 == *b) {
                for run in run.chunks(MAX_WRITE_PAGES) {
                    buf.clear();
                    for (_, page) in run {
                        page.write_sealed(&mut buf);
                    }
                    io.write_at(run[0].0 * PAGE_SIZE as u64, &buf)?;
                }
            }
            let start = Instant::now();
            io.sync()?;
            let took = start.elapsed();

            for (id, page) in &pages {
                let mut shard = self.shard(*id).write();
                let promote = if let Some(entry) = shard.pages.get_mut(id)
                    && entry.dirty
                    && Arc::ptr_eq(&entry.page, page)
                {
                    entry.dirty = false;
                    self.count(1, -1);
                    Some(entry.freq.swap(0, Ordering::Relaxed) > 0)
                } else {
                    None
                };
                if let Some(was_hot) = promote {
                    let target = if was_hot || shard.ghost.contains(*id) {
                        Queue::Main
                    } else {
                        Queue::Small
                    };
                    shard.enqueue_clean(*id, target);
                }
            }
            match next_part(took) {
                Some(next) if dirty.len() > 0 => part = next,
                _ => break,
            }
        }
        self.budget.make_room();
        Ok(())
    }
}

impl Drop for PageCache {
    fn drop(&mut self) {
        let mut caches = self.budget.caches.lock();
        caches.retain(|c| !Arc::ptr_eq(&c.shards, &self.shards));
        let (clean, dirty) = (&self.clean, &self.dirty);
        (self.budget.clean).fetch_sub(clean.load(Ordering::Relaxed), Ordering::Relaxed);
        (self.budget.dirty).fetch_sub(dirty.load(Ordering::Relaxed), Ordering::Relaxed);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::io::SimIo;

    pub(crate) fn flush_all(cache: &PageCache, io: &dyn StorageIo) -> Result<()> {
        cache.flush_dirty(io, PAGES_PER_SYNC, |_| Some(PAGES_PER_SYNC))
    }

    /// For a cache with a budget of its own, while nobody uses it.
    pub(crate) fn check_cache(cache: &PageCache) {
        check_counts(&cache.budget, &[cache]);
    }

    /// Counters and pages must agree, or the budget slowly gets too small or too large.
    fn check_counts(budget: &CacheBudget, caches: &[&PageCache]) {
        let mut total = (0, 0);
        for cache in caches {
            let (mut clean, mut dirty) = (0, 0);
            for shard in cache.shards.iter() {
                let shard = shard.0.read();
                let (mut small_live, mut main_live) = (0, 0);
                for (pid, entry) in &shard.pages {
                    if entry.dirty {
                        dirty += 1;
                        assert_eq!(entry.queue, Queue::None, "dirty page {pid} in queue");
                    } else {
                        clean += 1;
                        match entry.queue {
                            Queue::Small => {
                                small_live += 1;
                                assert!(
                                    shard.small.contains(&(*pid, entry.stamp)),
                                    "small page {pid} stays forever"
                                );
                            }
                            Queue::Main => {
                                main_live += 1;
                                assert!(
                                    shard.main.contains(&(*pid, entry.stamp)),
                                    "main page {pid} stays forever"
                                );
                            }
                            Queue::None => panic!("clean page {pid} not in any queue"),
                        }
                    }
                }
                assert_eq!(shard.small_live, small_live);
                assert_eq!(shard.main_live, main_live);
            }
            assert_eq!(cache.clean.load(Ordering::Relaxed), clean);
            assert_eq!(cache.dirty_count(), dirty);
            total = (total.0 + clean, total.1 + dirty);
        }
        assert_eq!(counted(budget), total);
    }

    fn counted(budget: &CacheBudget) -> (usize, usize) {
        let count = |c: &AtomicUsize| c.load(Ordering::Relaxed);
        (count(&budget.clean), count(&budget.dirty))
    }

    fn disk(pages: u64) -> SimIo {
        let (io, cache) = (SimIo::new(), PageCache::new(CacheBudget::new(0)));
        for pid in 0..pages {
            cache.put_dirty(pid, Page::new(PageKind::Overflow, 1));
        }
        for pid in 0..pages {
            let mut page = cache.take_mut(&io, pid).unwrap();
            page.set_payload_len(1);
            cache.put_dirty(pid, page);
        }
        flush_all(&cache, &io).unwrap();
        io
    }

    /// The server has one store for each project.
    #[test]
    fn caches_share_their_budget() {
        let (io, budget) = (disk(8_000), CacheBudget::new(4_000));
        let cached = |c: &PageCache| c.stats().2;
        let read = |c: &PageCache, pages: std::ops::Range<u64>| {
            for pid in pages {
                c.get(&io, pid).unwrap();
            }
        };
        let (small, a, b) = (
            PageCache::new(budget.clone()),
            PageCache::new(budget.clone()),
            PageCache::new(budget.clone()),
        );
        read(&small, 0..200);
        // One cache may take everything that is left.
        read(&a, 0..8_000);
        assert!((3_600..=3_800).contains(&cached(&a)), "{}", cached(&a));
        // Another one that needs as much gets half.
        for _ in 0..2 {
            read(&b, 0..8_000);
        }
        assert!((1_700..=2_100).contains(&cached(&a)), "{}", cached(&a));
        assert!((1_700..=2_100).contains(&cached(&b)), "{}", cached(&b));
        assert_eq!(cached(&small), 200, "the smallest one gave up pages");
        check_counts(&budget, &[&small, &a, &b]);

        // Pages of a store that is closed are free again.
        drop(b);
        read(&a, 0..8_000);
        assert!((3_600..=3_800).contains(&cached(&a)), "{}", cached(&a));
        drop(a);
        check_counts(&budget, &[&small]);
        assert_eq!(budget.caches.lock().len(), 1);
    }

    /// Dirty pages can fill the whole budget, and stay until they are written.
    #[test]
    fn a_bulk_load_leaves_clean_pages_to_the_others() {
        let (io, budget) = (disk(8_000), CacheBudget::new(4_000));
        let (load, other) = (
            PageCache::new(budget.clone()),
            PageCache::new(budget.clone()),
        );
        let read = |pages: std::ops::Range<u64>| {
            for pid in pages {
                other.get(&io, pid).unwrap();
            }
            other.stats().1
        };
        let misses = read(0..900);
        for pid in 0..6_000 {
            load.put_dirty(pid, Page::new(PageKind::Leaf, 1));
        }
        assert_eq!(read(0..900), misses, "pages were dropped");
        // But never more than a quarter on top.
        read(0..8_000);
        assert!((900..=1_000).contains(&counted(&budget).0));
        check_counts(&budget, &[&load, &other]);

        flush_all(&load, &io).unwrap();
        assert_eq!(counted(&budget).1, 0);
        assert!((3_600..=4_000).contains(&counted(&budget).0));
        check_counts(&budget, &[&load, &other]);
    }

    #[test]
    fn counts_stay_right_with_many_threads() {
        let (io, budget) = (disk(4_000), CacheBudget::new(600));
        let caches = [
            PageCache::new(budget.clone()),
            PageCache::new(budget.clone()),
        ];
        let most_dirty = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for t in 0..4u64 {
                let (io, budget, caches) = (&io, &budget, &caches);
                let most_dirty = &most_dirty;
                scope.spawn(move || {
                    let mut x = t + 1;
                    for i in 0..20_000 {
                        x = crate::page::mix64(x);
                        let cache = &caches[(x >> 60) as usize % 2];
                        // Pages that this thread changes are its own.
                        let own = t * 1_000 + (x >> 20) % 1_000;
                        match x % 16 {
                            0 => cache.remove(own),
                            1..=3 => {
                                let page = cache.take_mut(io, own).unwrap();
                                cache.put_dirty(own, page);
                            }
                            _ => drop(cache.get(io, x % 4_000).unwrap()),
                        }
                        // Only one thread at a time may write the pages of a cache.
                        if t < 2 && i % 500 == 0 {
                            flush_all(&caches[t as usize], io).unwrap();
                        }
                        // 4 threads can be past the check at the same time.
                        // A flush can make all dirty pages clean at once.
                        let (clean, dirty) = counted(budget);
                        let most = dirty.max(most_dirty.fetch_max(dirty, Ordering::Relaxed));
                        assert!(clean <= 700 + most, "{clean} clean pages, {most} dirty");
                    }
                });
            }
        });
        check_counts(&budget, &[&caches[0], &caches[1]]);
        for cache in &caches {
            flush_all(cache, &io).unwrap();
        }
        check_counts(&budget, &[&caches[0], &caches[1]]);
        assert!(counted(&budget).0 <= 600);
    }

    #[test]
    fn a_part_of_the_memory_has_bounds() {
        const GB: u64 = 1 << 30;
        let mb = |bytes| pages_for_memory(bytes) * PAGE_SIZE / (1 << 20);
        assert_eq!(mb(None), 256);
        assert_eq!(mb(Some(GB / 2)), 256);
        assert_eq!(mb(Some(GB)), 256);
        assert_eq!(mb(Some(2 * GB)), 512);
        assert_eq!(mb(Some(4 * GB)), 1_024);
        assert_eq!(mb(Some(256 * GB)), 1_024);
        assert_eq!(pages_for_mb(" 64 "), Some(16_384));
        for bad in [
            "",
            "0",
            "-1",
            "1GB",
            "99999999999999999999",
            "9999999999999999999",
        ] {
            assert_eq!(pages_for_mb(bad), None, "{bad}");
        }
    }

    /// A small database that is vacuumed all the time never evicts anything.
    #[test]
    fn the_eviction_queue_does_not_grow_forever() {
        let (cache, io) = (PageCache::new(CacheBudget::new(6_400)), SimIo::new());
        for _ in 0..20 {
            for pid in 3..1_003 {
                cache.remove(pid);
                cache.put_dirty(pid, Page::new(PageKind::Leaf, 1));
            }
            flush_all(&cache, &io).unwrap();
        }
        let queued = |s: &PaddedShard| {
            let shard = s.0.read();
            shard.small.len() + shard.main.len()
        };
        let queued: usize = cache.shards.iter().map(queued).sum();
        assert!(queued <= 2 * 6_400, "{queued} entries for 1,000 pages");

        // Nothing that can be evicted was forgotten.
        for shard in cache.shards.iter() {
            let mut shard = shard.0.write();
            shard.evict(usize::MAX);
            assert!(shard.pages.is_empty());
        }
    }

    #[test]
    fn s3fifo_protects_hot_working_set_from_sequential_scan() {
        let io = disk(10_000);
        // 2048-page cache: ~32 pages/shard, ~29 Main / ~3 Small per shard.
        let budget = CacheBudget::new(2_048);
        let cache = PageCache::new(budget.clone());

        // Warm a 1,200-page hot OLTP working set (~58% of budget) so pages get promoted to Main
        // with saturated frequency counters.
        let hot = 0..1_200u64;
        for _ in 0..4 {
            for pid in hot.clone() {
                cache.get(&io, pid).unwrap();
            }
        }
        // Trigger Small -> Main promotion by reading a small cold wave, then re-touch hot pages.
        for pid in 1_200..2_400u64 {
            cache.get(&io, pid).unwrap();
        }
        for _ in 0..3 {
            for pid in hot.clone() {
                cache.get(&io, pid).unwrap();
            }
        }
        check_counts(&budget, &[&cache]);

        // Now run a sequential scan 3x larger than the entire cache.
        for pid in 2_400..9_000u64 {
            cache.get(&io, pid).unwrap();
        }
        check_counts(&budget, &[&cache]);

        // Re-read the hot working set: under plain FIFO this would be 0% hits; S3-FIFO keeps the
        // hot Main working set almost completely intact!
        let (hits_before, misses_before, _) = cache.stats();
        for pid in hot.clone() {
            cache.get(&io, pid).unwrap();
        }
        let (hits_after, misses_after, _) = cache.stats();
        let hot_hits = hits_after - hits_before;
        let hot_misses = misses_after - misses_before;
        assert!(
            hot_hits >= 1_050,
            "S3-FIFO should preserve hot working set during scan: hits={hot_hits}, misses={hot_misses}"
        );
    }

    #[test]
    fn s3fifo_get_no_promote_keeps_main_working_set_intact_across_repeated_scans() {
        let io = disk(8_000);
        let budget = CacheBudget::new(2_048);
        let cache = PageCache::new(budget.clone());

        // Establish a 1,200-page hot OLTP working set in Main.
        let hot = 0..1_200u64;
        for _ in 0..3 {
            for pid in hot.clone() {
                cache.get(&io, pid).unwrap();
            }
        }
        for pid in 1_200..2_200u64 {
            cache.get_no_promote(&io, pid).unwrap();
        }
        for _ in 0..3 {
            for pid in hot.clone() {
                cache.get(&io, pid).unwrap();
            }
        }

        // Repeat a bulk scan/diff pass 4 times using `get_no_promote` (`Hit::Once`): because
        // `Hit::Once` neither increments frequency nor promotes via ghost, even repeated scans
        // must not evict the hot Main working set.
        for _ in 0..4 {
            for pid in 2_200..6_000u64 {
                cache.get_no_promote(&io, pid).unwrap();
            }
        }
        check_counts(&budget, &[&cache]);

        let (hits_before, misses_before, _) = cache.stats();
        for pid in hot.clone() {
            cache.get(&io, pid).unwrap();
        }
        let (hits_after, misses_after, _) = cache.stats();
        let hot_hits = hits_after - hits_before;
        let hot_misses = misses_after - misses_before;
        assert!(
            hot_hits >= 1_100,
            "repeated get_no_promote scans evicted hot pages: hits={hot_hits}, misses={hot_misses}"
        );
    }

    #[test]
    fn s3fifo_ghost_filter_readmits_recently_evicted_pages_and_rotates() {
        let mut ghost = GhostFilter::default();
        for pid in 1..=16u64 {
            ghost.insert(pid, 16);
        }
        for pid in 1..=16u64 {
            assert!(ghost.contains(pid), "missing recent ghost pid {pid}");
        }
        // Rotate once: previous generation still remembers 1..=16.
        for pid in 100..116u64 {
            ghost.insert(pid, 16);
        }
        for pid in 1..=16u64 {
            assert!(ghost.contains(pid), "prev gen lost pid {pid}");
        }
        // Rotate a second time: 1..=16 is aged out (except rare Bloom false positives).
        for pid in 200..220u64 {
            ghost.insert(pid, 16);
        }
        let false_positives = (1..=16u64).filter(|&pid| ghost.contains(pid)).count();
        assert!(
            false_positives <= 2,
            "rotated ghost filter kept too many old entries: {false_positives}/16"
        );

        // End-to-end ghost re-admission into Main on a single shard.
        let mut shard = CacheShard::default();
        let page = Arc::new(Page::new(PageKind::Leaf, 1));
        for pid in 1..=20u64 {
            shard.insert_clean(pid, Arc::clone(&page), Hit::Normal);
        }
        // Evict pid 1 from Small (freq=0) -> recorded in ghost.
        assert_eq!(shard.evict(1), 1);
        assert!(!shard.pages.contains_key(&1));
        assert!(shard.ghost.contains(1));
        // Re-inserting pid 1 with Hit::Normal admits it directly to Main!
        shard.insert_clean(1, Arc::clone(&page), Hit::Normal);
        assert_eq!(shard.pages[&1].queue, Queue::Main);
        // Re-inserting a ghost pid with Hit::Once keeps it in Small!
        assert_eq!(shard.evict(1), 1);
        assert!(!shard.pages.contains_key(&2));
        assert!(shard.ghost.contains(2));
        shard.insert_clean(2, Arc::clone(&page), Hit::Once);
        assert_eq!(shard.pages[&2].queue, Queue::Small);
    }
}
