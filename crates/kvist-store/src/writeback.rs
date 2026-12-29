//! Writes changed pages to the data file in the background, between checkpoints.
//!
//! Every commit makes new copies of the pages it changes. Without this, they pile up in memory
//! until the next checkpoint, which then blocks all writers for as long as writing them takes.
//! Writing them early is safe: nothing on disk refers to them before the checkpoint does.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex, MutexGuard};

use crate::cache::{MAX_PAGES_PER_SYNC, PAGES_PER_SYNC, PageCache};
use crate::error::{Result, StoreError};
use crate::io::StorageIo;

/// Default dirty-page ceiling percentage at which [`WriteTier::Standard`] branches trigger eager
/// writeback and throttle when [`WriteTier::Protected`] write activity is recent.
pub const DEFAULT_STANDARD_DIRTY_LIMIT_PCT: u8 = 50;

/// Default recency window after a [`WriteTier::Protected`] data commit during which
/// [`WriteTier::Standard`] branches enforce the lower dirty-page watermark.
pub const DEFAULT_PROTECTED_ACTIVE_WINDOW: Duration = Duration::from_secs(2);

/// Writeback dirty-page priority tier for a branch.
///
/// All branches default to [`WriteTier::Protected`] unless explicitly registered as
/// [`WriteTier::Standard`], preserving 100% dirty-page headroom and zero hot-path overhead for
/// standalone `kvistdb` and existing callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WriteTier {
    /// Protected branch (e.g. `main`): uses the full 100% dirty-page ceiling.
    #[default]
    Protected,
    /// Dev / preview branch: triggers eager background writeback at the configured standard
    /// watermark (default 50%) and waits at that watermark while `Protected` writes are recent,
    /// reserving the upper dirty-page headroom for `Protected` commits.
    Standard,
}

#[derive(Default)]
struct State {
    has_work: bool,
    shutdown: bool,
    fenced: bool,
    poisoned: bool,
    /// Incremented to wake in-flight waiters on demotion or tier promotion without disabling
    /// throttling for subsequent writes.
    abort_epoch: u64,
    /// Writers wait while there are more changed pages than this.
    limit: usize,
    /// A checkpoint is running.
    checkpoint: bool,
    /// Active waiters blocked in [`Writeback::throttle`].
    protected_waiters: usize,
    standard_waiters: usize,
    /// Pending anti-starvation wakeup credits granted to `Standard` waiters (prevents lost
    /// `notify_one()` wakeups when multiple `Standard` waiters have staggered arrival times).
    starvation_credits: usize,
    /// Cumulative dirty pages flushed across completed syncs (monotonic; used for deterministic
    /// anti-starvation of `Standard` waiters under sustained `Protected` write load).
    flushed_pages: u64,
    /// `flushed_pages` snapshot at the last anti-starvation wakeup of a `Standard` waiter.
    last_starvation_wake_flushed: u64,
    /// The first failure. It stays, so that the next checkpoint fails and stops all writes.
    error: Option<String>,
}

struct Shared {
    cache: Arc<PageCache>,
    io: Arc<dyn StorageIo>,
    /// [`State::limit`] while there is no checkpoint, and what it goes down to during one.
    most: usize,
    low: usize,
    /// Percentage (`1..=100`) of [`State::limit`] enforced for [`WriteTier::Standard`] branches.
    standard_limit_pct: u8,
    /// Lower bound on `standard_limit(st.limit)` across all possible `st.limit in [low..=most]`.
    min_standard_limit: usize,
    /// Monotonic origin for [`Self::last_protected_write_ms`].
    epoch: Instant,
    /// Monotonic ms since `epoch` + 1 of the most recent `Protected` data write (`0` = none yet).
    last_protected_write_ms: AtomicU64,
    /// Duration (ms) after a `Protected` data write during which `Standard` throttling is active.
    protected_active_window_ms: u64,
    /// Lock-free mirror of [`State::limit`] for [`Writeback::would_throttle`].
    limit_hint: AtomicUsize,
    state: Mutex<State>,
    work: Condvar,
    done_protected: Condvar,
    done_standard: Condvar,
    /// Held while the data file is written and synced: a failed sync is only reported once, so it
    /// must not go to someone else.
    file: Mutex<()>,
    /// Held while waiting for `file`, so that the next one in line gets it. A checkpoint takes
    /// `file` many times, and the background thread must not keep it for a long flush.
    next: Mutex<()>,
    /// How many pages to write per sync, and the count for [`next_part`]. `file` guards both.
    part: AtomicUsize,
    count: AtomicUsize,
}

#[inline]
fn compute_standard_limit(limit: usize, pct: u8) -> usize {
    if pct >= 100 {
        return limit;
    }
    ((limit as u128 * u128::from(pct)) / 100)
        .max(1)
        .min(limit as u128) as usize
}

/// Small parts keep commits from waiting, as a sync of the WAL is slow for as long as one of the
/// data file runs. But if each sync takes long, no matter how little it writes, and the disk does
/// one at a time, many of them leave no time for the commits. So after 4 slow syncs in a row, make
/// 32 of the largest size, and then try small ones again.
/// `count` is the number of slow small syncs in a row, or of large ones. Returns the next of both.
fn next_part(part: usize, count: usize, sync_took: Duration) -> (usize, usize) {
    let large = part > PAGES_PER_SYNC;
    if !large && sync_took <= Duration::from_millis(6) {
        return (part, 0);
    }
    match (large, count + 1) {
        (false, 4) => (MAX_PAGES_PER_SYNC, 0),
        (true, 32) => (PAGES_PER_SYNC, 0),
        (_, count) => (part, count),
    }
}

impl Shared {
    #[inline]
    fn is_due(&self) -> bool {
        self.cache.dirty_count() >= self.part.load(Ordering::Relaxed).min(self.low / 2)
    }

    #[inline]
    fn standard_limit(&self, limit: usize) -> usize {
        compute_standard_limit(limit, self.standard_limit_pct)
    }

    #[inline]
    fn now_ms(&self) -> u64 {
        (self.epoch.elapsed().as_millis() as u64).saturating_add(1)
    }

    /// Remaining time in the recent `Protected` activity window, or `None` when `Protected` is
    /// idle (or tiering is disabled).
    #[inline]
    fn protected_active_remaining(&self) -> Option<Duration> {
        if self.standard_limit_pct >= 100 || self.protected_active_window_ms == 0 {
            return None;
        }
        let last = self.last_protected_write_ms.load(Ordering::Relaxed);
        if last == 0 {
            return None;
        }
        let elapsed = self.now_ms().saturating_sub(last);
        if elapsed <= self.protected_active_window_ms {
            let rem = (self.protected_active_window_ms - elapsed).saturating_add(1);
            Some(Duration::from_millis(rem))
        } else {
            None
        }
    }

    fn notify_waiters(&self, st: &mut State) {
        let protected_active = self.protected_active_remaining().is_some();
        self.notify_waiters_with(st, protected_active);
    }

    fn notify_waiters_with(&self, st: &mut State, protected_active: bool) {
        let exit_all = st.shutdown || st.fenced || st.poisoned || st.error.is_some();
        if exit_all {
            st.starvation_credits = 0;
            self.done_protected.notify_all();
            self.done_standard.notify_all();
            return;
        }
        let dirty = self.cache.dirty_count();
        if st.protected_waiters > 0 && dirty < st.limit {
            self.done_protected.notify_all();
        }
        if st.standard_waiters > 0 {
            let std_limit = self.standard_limit(st.limit);
            if dirty < std_limit || (dirty < st.limit && !protected_active) {
                st.starvation_credits = 0;
                self.done_standard.notify_all();
            } else if dirty < st.limit
                && st
                    .flushed_pages
                    .saturating_sub(st.last_starvation_wake_flushed)
                    >= self.most as u64
            {
                st.last_starvation_wake_flushed = st.flushed_pages;
                st.starvation_credits = st
                    .starvation_credits
                    .saturating_add(1)
                    .min(st.standard_waiters);
                self.done_standard.notify_one();
            }
        }
    }

    fn take_file(&self) -> MutexGuard<'_, ()> {
        let _next = self.next.lock();
        self.file.lock()
    }

    /// Write and sync all changed pages, or until `go_on` returns `false`. The caller holds `file`.
    fn flush(&self, go_on: impl Fn() -> bool) -> Result<()> {
        let part = self.part.load(Ordering::Relaxed);
        self.cache.flush_dirty(&*self.io, part, |sync_took| {
            let [part, count] = [&self.part, &self.count].map(|n| n.load(Ordering::Relaxed));
            let (next, count) = next_part(part, count, sync_took);
            self.part.store(next, Ordering::Relaxed);
            self.count.store(count, Ordering::Relaxed);
            let mut st = self.state.lock();
            st.flushed_pages = st.flushed_pages.saturating_add(part as u64);
            if st.checkpoint {
                // Writers get half of the room, so they slow down, but don't have to stop.
                st.limit = st.limit.saturating_sub(part / 2).max(self.low);
                self.limit_hint.store(st.limit, Ordering::Relaxed);
            }
            // Let waiting writers go on as soon as there is room.
            self.notify_waiters(&mut st);
            go_on().then_some(next)
        })
    }

    fn run(&self) {
        loop {
            let force_flush = {
                let mut st = self.state.lock();
                while !st.has_work && !st.shutdown {
                    self.work.wait(&mut st);
                }
                if st.shutdown || st.error.is_some() {
                    self.done_protected.notify_all();
                    self.done_standard.notify_all();
                    return;
                }
                st.has_work = false;
                st.standard_waiters > 0
                    || st.protected_waiters > 0
                    || self.cache.dirty_count() >= self.standard_limit(st.limit)
            };
            // A checkpoint may have been faster. Hold `file` while recording any error in `state`
            // so `pause()` (which acquires `file` then `state`) can never observe a clean state
            // after a failed flush or sync.
            if self.is_due() || force_flush {
                let _file = self.take_file();
                let res = self.flush(|| !self.next.is_locked());
                let mut st = self.state.lock();
                // Sample `protected_active` once so `still_blocked` and `notify_waiters_with`
                // cannot diverge across a concurrent `note_protected_write()`.
                let protected_active = self.protected_active_remaining().is_some();
                if let Err(e) = res {
                    st.error.get_or_insert_with(|| e.to_string());
                } else {
                    // Keep flushing if a checkpoint interrupted us, or if waiters are still above
                    // their watermark (e.g. concurrent Protected writes dirtied new pages during
                    // the previous flush pass).
                    let dirty = self.cache.dirty_count();
                    let still_blocked = (st.protected_waiters > 0 && dirty >= st.limit)
                        || (st.standard_waiters > 0
                            && (dirty >= st.limit
                                || (protected_active && dirty >= self.standard_limit(st.limit))));
                    st.has_work |= self.next.is_locked() || still_blocked;
                }
                self.notify_waiters_with(&mut st, protected_active);
            } else {
                let mut st = self.state.lock();
                let protected_active = self.protected_active_remaining().is_some();
                let dirty = self.cache.dirty_count();
                let still_blocked = (st.protected_waiters > 0 && dirty >= st.limit)
                    || (st.standard_waiters > 0
                        && (dirty >= st.limit
                            || (protected_active && dirty >= self.standard_limit(st.limit))));
                st.has_work |= still_blocked;
                self.notify_waiters_with(&mut st, protected_active);
            }
        }
    }
}

pub(crate) struct Writeback {
    shared: Arc<Shared>,
    thread: OnceLock<JoinHandle<()>>,
}

impl Writeback {
    /// Writers wait at `most` changed pages, and during a checkpoint at fewer and fewer, down to
    /// `low`. Uses default tiered headroom settings for [`WriteTier::Standard`] branches.
    #[cfg(test)]
    pub fn new(cache: Arc<PageCache>, io: Arc<dyn StorageIo>, most: usize, low: usize) -> Self {
        Self::with_tier_config(
            cache,
            io,
            most,
            low,
            DEFAULT_STANDARD_DIRTY_LIMIT_PCT,
            DEFAULT_PROTECTED_ACTIVE_WINDOW,
        )
    }

    /// Create a writeback controller with explicit [`WriteTier::Standard`] dirty-page watermark
    /// percentage (`1..=100`) and `Protected` recent-activity window.
    pub fn with_tier_config(
        cache: Arc<PageCache>,
        io: Arc<dyn StorageIo>,
        most: usize,
        low: usize,
        standard_limit_pct: u8,
        protected_active_window: Duration,
    ) -> Self {
        let (most, low) = (most.max(4), low.min(most).max(4));
        let standard_limit_pct = standard_limit_pct.clamp(1, 100);
        let min_standard_limit = compute_standard_limit(low, standard_limit_pct);
        let protected_active_window_ms =
            u64::try_from(protected_active_window.as_millis()).unwrap_or(u64::MAX);
        Self {
            shared: Arc::new(Shared {
                cache,
                io,
                most,
                low,
                standard_limit_pct,
                min_standard_limit,
                epoch: Instant::now(),
                last_protected_write_ms: AtomicU64::new(0),
                protected_active_window_ms,
                limit_hint: AtomicUsize::new(most),
                state: Mutex::new(State {
                    limit: most,
                    ..State::default()
                }),
                work: Condvar::new(),
                done_protected: Condvar::new(),
                done_standard: Condvar::new(),
                file: Mutex::default(),
                next: Mutex::default(),
                part: AtomicUsize::new(PAGES_PER_SYNC),
                count: AtomicUsize::new(0),
            }),
            thread: OnceLock::new(),
        }
    }

    /// Record a [`WriteTier::Protected`] data commit so concurrent [`WriteTier::Standard`] writers
    /// enforce the lower dirty-page watermark during the active window.
    #[inline]
    pub fn note_protected_write(&self) {
        let shared = &self.shared;
        if shared.standard_limit_pct >= 100 || shared.protected_active_window_ms == 0 {
            return;
        }
        let now = shared.now_ms();
        if shared.last_protected_write_ms.load(Ordering::Relaxed) != now {
            shared.last_protected_write_ms.store(now, Ordering::Relaxed);
        }
    }

    /// Lock-free hint of whether [`Self::throttle`] for `tier` may block right now.
    ///
    /// Reads only atomics (zero mutex acquisition):
    /// - `Protected`: `dirty_count() >= limit_hint`.
    /// - `Standard`: `dirty_count() >= limit_hint`, or `dirty_count() >= standard_limit(limit_hint)`
    ///   while a `Protected` write occurred within the active window.
    #[inline]
    pub fn would_throttle(&self, tier: WriteTier) -> bool {
        let shared = &self.shared;
        let dirty = shared.cache.dirty_count();
        let limit = shared.limit_hint.load(Ordering::Relaxed);
        if dirty >= limit {
            return true;
        }
        matches!(tier, WriteTier::Standard)
            && dirty >= shared.standard_limit(limit)
            && shared.protected_active_remaining().is_some()
    }

    /// Lock-free dirty-page check against the lower (`Standard`) watermark and `Protected` window.
    /// Returns `Some(true)` if every tier would throttle (`dirty >= limit`), `Some(false)` if no
    /// tier would throttle, or `None` if only `WriteTier::Standard` branches would throttle.
    #[inline]
    pub fn throttle_state(&self) -> Option<bool> {
        let shared = &self.shared;
        let dirty = shared.cache.dirty_count();
        let limit = shared.limit_hint.load(Ordering::Relaxed);
        if dirty >= limit {
            return Some(true);
        }
        if dirty >= shared.standard_limit(limit) && shared.protected_active_remaining().is_some() {
            return None;
        }
        Some(false)
    }

    /// Call this after changing pages, without holding locks. Waits if the disk can't keep up.
    ///
    /// All dirty-page backpressure waiting (both `Protected` and `Standard`) lives inside this
    /// single function.
    pub fn throttle(&self, tier: WriteTier) {
        let shared = &self.shared;
        let trigger = match tier {
            WriteTier::Protected => shared.is_due(),
            WriteTier::Standard => {
                shared.is_due() || shared.cache.dirty_count() >= shared.min_standard_limit
            }
        };
        if !trigger {
            return;
        }
        self.thread.get_or_init(|| {
            let shared = Arc::clone(&self.shared);
            std::thread::Builder::new()
                .name("kvist-writeback".into())
                .spawn(move || shared.run())
                .expect("cannot start the writeback thread")
        });
        let mut st = shared.state.lock();
        if st.error.is_some() || st.shutdown || st.fenced || st.poisoned {
            return;
        }
        if !st.has_work {
            st.has_work = true;
            shared.work.notify_one();
        }
        let my_epoch = st.abort_epoch;
        match tier {
            WriteTier::Protected => {
                if shared.cache.dirty_count() < st.limit {
                    return;
                }
                crate::worker_guard::assert_blocking_allowed("writeback_throttle");
                st.protected_waiters += 1;
                while st.error.is_none()
                    && !st.shutdown
                    && !st.fenced
                    && !st.poisoned
                    && st.abort_epoch == my_epoch
                {
                    if !st.has_work {
                        st.has_work = true;
                        shared.work.notify_one();
                    }
                    if shared.cache.dirty_count() < st.limit {
                        break;
                    }
                    shared.done_protected.wait(&mut st);
                }
                st.protected_waiters -= 1;
            }
            WriteTier::Standard => {
                let dirty = shared.cache.dirty_count();
                let std_limit = shared.standard_limit(st.limit);
                let protected_rem = shared.protected_active_remaining();
                let eff_limit = if protected_rem.is_some() {
                    std_limit
                } else {
                    st.limit
                };
                if dirty < eff_limit {
                    return;
                }
                crate::worker_guard::assert_blocking_allowed("writeback_throttle");
                let start_flushed = st.flushed_pages;
                if st.standard_waiters == 0 {
                    st.last_starvation_wake_flushed = st.flushed_pages;
                }
                st.standard_waiters += 1;
                while st.error.is_none()
                    && !st.shutdown
                    && !st.fenced
                    && !st.poisoned
                    && st.abort_epoch == my_epoch
                {
                    if !st.has_work {
                        st.has_work = true;
                        shared.work.notify_one();
                    }
                    let dirty = shared.cache.dirty_count();
                    let std_limit = shared.standard_limit(st.limit);
                    let protected_rem = shared.protected_active_remaining();
                    let eff_limit = if protected_rem.is_some() {
                        std_limit
                    } else {
                        st.limit
                    };
                    if dirty < eff_limit {
                        break;
                    }
                    if dirty < st.limit && st.starvation_credits > 0 {
                        st.starvation_credits -= 1;
                        break;
                    }
                    if dirty < st.limit
                        && st.flushed_pages.saturating_sub(start_flushed) >= shared.most as u64
                    {
                        break;
                    }
                    match protected_rem {
                        Some(rem) => {
                            let _ = shared.done_standard.wait_for(&mut st, rem);
                        }
                        None => {
                            shared.done_standard.wait(&mut st);
                        }
                    }
                }
                st.standard_waiters -= 1;
                if st.standard_waiters == 0 {
                    st.starvation_credits = 0;
                }
            }
        }
    }

    /// Wake all currently blocked waiters immediately (e.g. on demotion to standby or branch tier
    /// promotion) without permanently disabling throttling for future calls.
    pub fn abort_waiters(&self) {
        let mut st = self.shared.state.lock();
        st.abort_epoch = st.abort_epoch.wrapping_add(1);
        self.shared.done_protected.notify_all();
        self.shared.done_standard.notify_all();
    }

    /// Mark the store as fenced and immediately wake every blocked waiter so fencing never hangs
    /// behind paused or slow writeback I/O.
    pub fn fence(&self) {
        let mut st = self.shared.state.lock();
        st.fenced = true;
        st.abort_epoch = st.abort_epoch.wrapping_add(1);
        self.shared.done_protected.notify_all();
        self.shared.done_standard.notify_all();
    }

    /// Clear fenced state after durable promotion to a higher term.
    pub fn unfence(&self) {
        self.shared.state.lock().fenced = false;
    }

    /// Permanently wake all waiters after the store is poisoned.
    pub fn mark_poisoned(&self) {
        let mut st = self.shared.state.lock();
        st.poisoned = true;
        st.abort_epoch = st.abort_epoch.wrapping_add(1);
        self.shared.done_protected.notify_all();
        self.shared.done_standard.notify_all();
    }

    /// Signal shutdown and wake the background thread plus all blocked waiters.
    pub fn shutdown(&self) {
        let mut st = self.shared.state.lock();
        st.shutdown = true;
        self.shared.work.notify_one();
        self.shared.done_protected.notify_all();
        self.shared.done_standard.notify_all();
    }

    /// Call this at the start of a checkpoint. Until the result is dropped, writers have to wait
    /// earlier with each sync, so that few pages are left for the part that locks them out.
    pub fn slow_down(&self) -> SlowDown<'_> {
        let mut st = self.shared.state.lock();
        st.checkpoint = true;
        st.limit = (self.shared.cache.dirty_count()).clamp(self.shared.low, self.shared.most);
        self.shared.limit_hint.store(st.limit, Ordering::Relaxed);
        SlowDown(&self.shared)
    }

    /// Write and sync all changed pages, and let waiting writers go on in the meantime.
    pub fn flush(&self, _paused: &MutexGuard<'_, ()>) -> Result<()> {
        self.shared.flush(|| true)
    }

    /// Keep the data file to ourselves for a checkpoint. Fails if earlier pages got lost.
    pub fn pause(&self) -> Result<MutexGuard<'_, ()>> {
        let file = self.shared.take_file();
        match &self.shared.state.lock().error {
            None => Ok(file),
            Some(e) => Err(StoreError::Io(std::io::Error::other(e.clone()))),
        }
    }
}

pub(crate) struct SlowDown<'a>(&'a Shared);

impl Drop for SlowDown<'_> {
    fn drop(&mut self) {
        let mut st = self.0.state.lock();
        st.checkpoint = false;
        st.limit = self.0.most;
        self.0.limit_hint.store(st.limit, Ordering::Relaxed);
        self.0.notify_waiters(&mut st);
    }
}

impl Drop for Writeback {
    fn drop(&mut self) {
        self.shutdown();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc::{Receiver, Sender, channel};

    use super::*;
    use crate::cache::CacheBudget;
    use crate::cache::tests::flush_all;
    use crate::io::SimIo;
    use crate::page::{PAGE_SIZE, Page, PageKind};

    /// Asks before each sync. Fails it on `false`.
    struct AsksIo {
        disk: SimIo,
        /// Pages written since the last sync.
        written: Mutex<usize>,
        syncs: Mutex<Sender<usize>>,
        answers: Mutex<Receiver<bool>>,
    }

    impl StorageIo for AsksIo {
        fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
            self.disk.read_at(o, b)
        }
        fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
            *self.written.lock() += b.len() / PAGE_SIZE;
            self.disk.write_at(o, b)
        }
        fn sync(&self) -> Result<()> {
            let written = std::mem::take(&mut *self.written.lock());
            self.syncs.lock().send(written).unwrap();
            if self.answers.lock().recv() != Ok(true) {
                return Err(std::io::Error::other("no sync").into());
            }
            self.disk.sync()
        }
        fn len(&self) -> Result<u64> {
            self.disk.len()
        }
        fn truncate(&self, len: u64) -> Result<()> {
            self.disk.truncate(len)
        }
    }

    const PAGES: usize = 2 * PAGES_PER_SYNC + 3;

    fn setup() -> (Arc<PageCache>, Arc<AsksIo>, Receiver<usize>, Sender<bool>) {
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        for id in 0..PAGES as u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }
        let ((syncs, asked), (answer, answers)) = (channel(), channel());
        let io = AsksIo {
            disk: SimIo::new(),
            written: Mutex::default(),
            syncs: Mutex::new(syncs),
            answers: Mutex::new(answers),
        };
        (cache, Arc::new(io), asked, answer)
    }

    #[test]
    fn a_sync_covers_few_pages_and_a_failed_one_keeps_the_rest() {
        let (cache, io, asked, answer) = setup();
        [true, false]
            .into_iter()
            .for_each(|a| answer.send(a).unwrap());
        assert!(flush_all(&cache, &*io).is_err());
        assert_eq!(cache.dirty_count(), PAGES - PAGES_PER_SYNC);

        [true, true]
            .into_iter()
            .for_each(|a| answer.send(a).unwrap());
        flush_all(&cache, &*io).unwrap();
        assert_eq!(cache.dirty_count(), 0);

        // The caller may have written something itself.
        answer.send(true).unwrap();
        flush_all(&cache, &*io).unwrap();
        const N: usize = PAGES_PER_SYNC;
        assert_eq!(asked.try_iter().collect::<Vec<_>>(), [N, N, N, 3, 0]);
    }

    /// Each sync takes 7 ms, and says how many pages were written before it.
    struct SlowIo(SimIo, Mutex<Vec<usize>>);

    impl StorageIo for SlowIo {
        fn read_at(&self, o: u64, b: &mut [u8]) -> Result<usize> {
            self.0.read_at(o, b)
        }
        fn write_at(&self, o: u64, b: &[u8]) -> Result<()> {
            *self.1.lock().last_mut().unwrap() += b.len() / PAGE_SIZE;
            self.0.write_at(o, b)
        }
        fn sync(&self) -> Result<()> {
            std::thread::sleep(Duration::from_millis(7));
            self.1.lock().push(0);
            self.0.sync()
        }
        fn len(&self) -> Result<u64> {
            self.0.len()
        }
        fn truncate(&self, len: u64) -> Result<()> {
            self.0.truncate(len)
        }
    }

    #[test]
    fn a_disk_with_slow_syncs_gets_fewer_of_them() {
        const N: usize = PAGES_PER_SYNC;
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        for id in 0..32 * N as u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }
        let io = Arc::new(SlowIo(SimIo::new(), Mutex::new(vec![0])));
        let writeback = Writeback::new(cache, io.clone(), 64 * N, 64 * N);
        writeback.flush(&writeback.pause().unwrap()).unwrap();
        assert_eq!(*io.1.lock(), [N, N, N, N, 8 * N, 8 * N, 8 * N, 4 * N, 0]);
        // The thread does not start for less than that either.
        for id in 0..8 * N as u64 {
            assert!(!writeback.shared.is_due());
            let page = Page::new(PageKind::Overflow, 1);
            writeback.shared.cache.put_dirty(id, page);
        }
        assert!(writeback.shared.is_due());

        // One slow sync now and then changes nothing, and small parts get another try.
        let ms = Duration::from_millis;
        assert_eq!(next_part(N, 3, ms(1)), (N, 0));
        assert_eq!(next_part(N, 0, ms(7)), (N, 1));
        assert_eq!(next_part(8 * N, 30, ms(1)), (8 * N, 31));
        assert_eq!(next_part(8 * N, 31, ms(7)), (N, 0));
    }

    const SOON: Duration = Duration::from_secs(20);

    /// `checkpoint`: a checkpoint writes the pages, so the thread can't.
    fn writer_goes_on_after_one_sync(checkpoint: bool) {
        let (cache, io, asked, answer) = setup();
        let writeback = &Writeback::new(cache, io, PAGES, PAGES);
        std::thread::scope(|s| {
            let ((send, go_on), (paused, is_paused), (start, started)) =
                (channel(), channel(), channel());
            if checkpoint {
                s.spawn(move || {
                    let file = writeback.pause().unwrap();
                    paused.send(()).unwrap();
                    started.recv().unwrap();
                    writeback.flush(&file)
                });
                is_paused.recv().unwrap();
            }
            s.spawn(move || {
                writeback.throttle(WriteTier::Protected);
                send.send(()).unwrap();
            });
            if checkpoint {
                assert!(go_on.recv_timeout(Duration::from_millis(100)).is_err());
                start.send(()).unwrap();
            }
            asked.recv_timeout(SOON).unwrap();
            assert!(go_on.try_recv().is_err(), "there is no room yet");
            answer.send(true).unwrap();
            // The next sync has started, and gets no answer before the writer goes on.
            let next = asked.recv_timeout(SOON);
            let went_on = go_on.recv_timeout(SOON);
            drop(answer);
            next.expect("one sync for all pages");
            went_on.expect("still waiting");
        });
    }

    #[test]
    fn writers_wait_for_one_sync_and_not_for_all() {
        writer_goes_on_after_one_sync(false);
    }

    #[test]
    fn writers_wait_for_one_sync_of_a_checkpoint() {
        writer_goes_on_after_one_sync(true);
    }

    #[test]
    fn a_checkpoint_waits_for_one_sync_and_not_for_all() {
        let (cache, io, asked, answer) = setup();
        let writeback = &Writeback::new(cache, io, 10 * PAGES, 10 * PAGES);
        writeback.throttle(WriteTier::Protected);
        asked.recv_timeout(SOON).unwrap();
        std::thread::scope(|s| {
            let ((send, paused), (go_on, resume)) = (channel(), channel::<()>());
            s.spawn(move || {
                let _file = writeback.pause();
                send.send(()).unwrap();
                let _ = resume.recv();
            });
            while !writeback.shared.next.is_locked() {
                std::thread::yield_now();
            }
            answer.send(true).unwrap();
            let is_paused = paused.recv_timeout(SOON);
            let synced_too = asked.try_recv();
            // The thread goes on by itself afterwards.
            drop(go_on);
            let next = asked.recv_timeout(SOON);
            drop(answer);
            is_paused.expect("still waiting");
            assert!(synced_too.is_err());
            next.expect("the other pages");
        });
    }

    #[test]
    fn writers_wait_earlier_and_earlier_during_a_checkpoint() {
        const N: usize = PAGES_PER_SYNC;
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        let change = |pages: usize| {
            for id in 0..pages as u64 {
                cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
            }
        };
        let io = Arc::new(SimIo::new());
        let writeback = &Writeback::new(cache.clone(), io, 32 * N, 4 * N);
        let limit = || writeback.shared.state.lock().limit;
        change(24 * N);
        let file = writeback.pause().unwrap();
        writeback.flush(&file).unwrap();
        assert_eq!(limit(), 32 * N, "no checkpoint");

        change(24 * N);
        let slow_down = writeback.slow_down();
        assert_eq!(limit(), 24 * N, "no more than there are");
        writeback.flush(&file).unwrap();
        assert_eq!(limit(), 12 * N);
        change(24 * N);
        writeback.flush(&file).unwrap();
        assert_eq!(limit(), 4 * N);

        // The thread can't write anything, as we have `file`.
        change(5 * N);
        std::thread::scope(|s| {
            let (send, go_on) = channel();
            s.spawn(move || {
                writeback.throttle(WriteTier::Protected);
                send.send(()).unwrap();
            });
            let waits = go_on.recv_timeout(Duration::from_millis(100)).is_err();
            drop(slow_down);
            let went_on = go_on.recv_timeout(SOON);
            drop(file);
            assert!(waits);
            went_on.expect("still waiting after the checkpoint");
        });
        assert_eq!(limit(), 32 * N);
    }

    #[test]
    fn a_flush_lets_go_of_pages_after_their_sync() {
        let (cache, io, asked, answer) = setup();
        // The thread ends, so that its own small cache does not keep the page.
        let get = |id| Arc::downgrade(&cache.get(&*io, id).unwrap());
        let (first, last) =
            std::thread::scope(|s| s.spawn(|| (get(0), get(PAGES as u64 - 1))).join().unwrap());
        std::thread::scope(|s| {
            s.spawn(|| flush_all(&cache, &*io));
            asked.recv_timeout(SOON).unwrap();
            answer.send(true).unwrap();
            asked.recv_timeout(SOON).unwrap();
            (0..PAGES as u64).for_each(|id| cache.remove(id));
            let held = [&first, &last].map(|page| page.strong_count() > 0);
            drop(answer);
            assert_eq!(held, [false, true]);
        });
    }

    #[test]
    fn standard_waits_at_50_percent_while_protected_uses_upper_headroom() {
        const N: usize = PAGES_PER_SYNC;
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        let ((syncs, asked), (answer, answers)) = (channel(), channel());
        let io = Arc::new(AsksIo {
            disk: SimIo::new(),
            written: Mutex::default(),
            syncs: Mutex::new(syncs),
            answers: Mutex::new(answers),
        });
        // Ceiling = 2 * N (32 pages), Standard watermark = 50% (16 pages).
        let writeback = &Writeback::with_tier_config(
            cache.clone(),
            io,
            2 * N,
            2 * N,
            50,
            Duration::from_secs(5),
        );
        // Mark Protected as recently active.
        writeback.note_protected_write();
        for id in 0..N as u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }

        std::thread::scope(|s| {
            let (std_done_tx, std_done_rx) = channel();
            s.spawn(move || {
                writeback.throttle(WriteTier::Standard);
                std_done_tx.send(()).unwrap();
            });
            // Writeback starts syncing, and Standard MUST stay paused at 50%.
            asked.recv_timeout(SOON).unwrap();
            assert!(
                std_done_rx.recv_timeout(Duration::from_millis(80)).is_err(),
                "Standard must wait at 50% while Protected is active"
            );

            // Protected commits smoothly through the 50%..100% headroom without blocking!
            for id in N as u64..(2 * N - 1) as u64 {
                cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
                writeback.note_protected_write();
                writeback.throttle(WriteTier::Protected);
            }
            assert!(
                std_done_rx.try_recv().is_err(),
                "Standard must still wait while dirty pages are in 50%..100%"
            );

            // Let writeback finish syncing so dirty pages drop below 50%.
            answer.send(true).unwrap();
            // Second batch if needed for the pages added by Protected.
            if asked.recv_timeout(Duration::from_millis(200)).is_ok() {
                answer.send(true).unwrap();
            }
            std_done_rx
                .recv_timeout(SOON)
                .expect("Standard must wake once dirty pages drain below 50%");
            drop(answer);
        });
    }

    #[test]
    fn standard_wakes_writeback_eagerly_without_waiting_when_protected_is_idle() {
        const N: usize = PAGES_PER_SYNC;
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        let ((syncs, asked), (answer, answers)) = (channel(), channel());
        let io = Arc::new(AsksIo {
            disk: SimIo::new(),
            written: Mutex::default(),
            syncs: Mutex::new(syncs),
            answers: Mutex::new(answers),
        });
        let writeback = &Writeback::with_tier_config(
            cache.clone(),
            io,
            2 * N,
            2 * N,
            50,
            Duration::from_secs(5),
        );
        // Never call note_protected_write(): Protected is completely idle.
        for id in 0..(N + 4) as u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }

        // Standard does NOT block between 50% and 100%, yet wakes background writeback eagerly!
        writeback.throttle(WriteTier::Standard);
        asked.recv_timeout(SOON).expect(
            "Standard must wake background writeback eagerly at 50% even when main is idle",
        );

        // Reaching 100% still pauses Standard until a sync completes.
        for id in (N + 4) as u64..(2 * N) as u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }
        std::thread::scope(|s| {
            let (tx, rx) = channel();
            s.spawn(move || {
                writeback.throttle(WriteTier::Standard);
                tx.send(()).unwrap();
            });
            assert!(
                rx.recv_timeout(Duration::from_millis(80)).is_err(),
                "Standard must wait at 100% ceiling even when main is idle"
            );
            answer.send(true).unwrap();
            rx.recv_timeout(SOON)
                .expect("Standard must wake after 1 sync drops dirty below 100%");
            drop(answer);
        });
    }

    #[test]
    fn standard_unblocks_when_protected_activity_window_expires() {
        const N: usize = PAGES_PER_SYNC;
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        let io = Arc::new(SimIo::new());
        let writeback = &Writeback::with_tier_config(
            cache.clone(),
            io,
            2 * N,
            2 * N,
            50,
            Duration::from_millis(800),
        );
        // Hold `file` so writeback cannot flush anything.
        let _paused = writeback.pause().unwrap();
        writeback.note_protected_write();
        for id in 0..(N + 2) as u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }
        std::thread::scope(|s| {
            let (tx, rx) = channel();
            s.spawn(move || {
                writeback.throttle(WriteTier::Standard);
                tx.send(()).unwrap();
            });
            // Initially blocked while Protected window is hot.
            assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
            // Unblocks automatically once Protected has been idle past the 800ms window.
            rx.recv_timeout(SOON)
                .expect("Standard should unblock once Protected activity window expires");
        });
    }

    #[test]
    fn standard_waiter_exits_cleanly_on_fence_and_shutdown() {
        const N: usize = PAGES_PER_SYNC;
        for use_fence in [true, false] {
            let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
            let io = Arc::new(SimIo::new());
            let writeback = &Writeback::with_tier_config(
                cache.clone(),
                io,
                2 * N,
                2 * N,
                50,
                Duration::from_secs(30),
            );
            let _paused = writeback.pause().unwrap();
            writeback.note_protected_write();
            for id in 0..(N + 2) as u64 {
                cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
            }
            std::thread::scope(|s| {
                let (tx, rx) = channel();
                s.spawn(move || {
                    writeback.throttle(WriteTier::Standard);
                    tx.send(()).unwrap();
                });
                assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
                if use_fence {
                    writeback.fence();
                } else {
                    writeback.shutdown();
                }
                rx.recv_timeout(SOON)
                    .expect("Standard waiter must exit immediately on fence/shutdown");
            });
        }
    }

    #[test]
    fn standard_waiter_does_not_starve_under_sustained_protected_load() {
        const N: usize = PAGES_PER_SYNC;
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        let ((syncs, asked), (answer, answers)) = (channel(), channel());
        let io = Arc::new(AsksIo {
            disk: SimIo::new(),
            written: Mutex::default(),
            syncs: Mutex::new(syncs),
            answers: Mutex::new(answers),
        });
        // Ceiling = 2 * N (32 pages), Standard watermark = 50% (16 pages).
        let writeback = &Writeback::with_tier_config(
            cache.clone(),
            io,
            2 * N,
            2 * N,
            50,
            Duration::from_secs(30),
        );
        writeback.note_protected_write();
        let mut next_pid = 0u64;
        for _ in 0..(N + 4) {
            cache.put_dirty(next_pid, Page::new(PageKind::Overflow, 1));
            next_pid += 1;
        }
        std::thread::scope(|s| {
            let (tx, rx) = channel();
            s.spawn(move || {
                writeback.throttle(WriteTier::Standard);
                tx.send(()).unwrap();
            });
            // Keep dirty pages continuously above 50% (in 60%..90%) across sync batches while
            // writeback flushes >= `most` pages. Standard must eventually get a fairness pass.
            let mut woke = false;
            for _ in 0..8 {
                if asked.recv_timeout(SOON).is_ok() {
                    // Add fresh Protected dirty pages BEFORE completing sync so dirty stays >= 50%.
                    for _ in 0..N {
                        cache.put_dirty(next_pid, Page::new(PageKind::Overflow, 1));
                        next_pid += 1;
                    }
                    writeback.note_protected_write();
                    answer.send(true).unwrap();
                }
                if rx.recv_timeout(Duration::from_millis(50)).is_ok() {
                    woke = true;
                    break;
                }
            }
            drop(answer);
            assert!(
                woke,
                "Standard waiter must make bounded progress once writeback flushes `most` pages"
            );
        });
    }

    #[test]
    fn multiple_staggered_standard_waiters_all_make_progress_without_lost_credits() {
        const N: usize = PAGES_PER_SYNC;
        let cache = Arc::new(PageCache::new(CacheBudget::new(1_000)));
        let ((syncs, asked), (answer, answers)) = (channel(), channel());
        let io = Arc::new(AsksIo {
            disk: SimIo::new(),
            written: Mutex::default(),
            syncs: Mutex::new(syncs),
            answers: Mutex::new(answers),
        });
        let writeback = &Writeback::with_tier_config(
            cache.clone(),
            io,
            2 * N,
            2 * N,
            50,
            Duration::from_secs(30),
        );
        writeback.note_protected_write();
        let mut next_pid = 0u64;
        for _ in 0..(N + 4) {
            cache.put_dirty(next_pid, Page::new(PageKind::Overflow, 1));
            next_pid += 1;
        }
        std::thread::scope(|s| {
            let (tx, rx) = channel();
            // Spawn waiter 0 first, let 1 sync complete (halfway to `most`), then spawn 2 more
            // staggered waiters so they have newer `start_flushed` values than waiter 0.
            let tx0 = tx.clone();
            s.spawn(move || {
                writeback.throttle(WriteTier::Standard);
                let _ = tx0.send(0usize);
            });
            let written = asked.recv_timeout(SOON).unwrap();
            for _ in 0..written {
                cache.put_dirty(next_pid, Page::new(PageKind::Overflow, 1));
                next_pid += 1;
            }
            writeback.note_protected_write();
            answer.send(true).unwrap();

            for id in 1..3usize {
                let tx_i = tx.clone();
                s.spawn(move || {
                    writeback.throttle(WriteTier::Standard);
                    let _ = tx_i.send(id);
                });
            }
            drop(tx);

            // Keep dirty pinned at ~62.5% (N + 4 out of 2 * N) across syncs by adding exactly
            // `written` fresh Protected dirty pages per sync; all 3 waiters must still wake.
            let mut woken = Vec::new();
            for _ in 0..24 {
                if let Ok(written) = asked.recv_timeout(SOON) {
                    for _ in 0..written {
                        cache.put_dirty(next_pid, Page::new(PageKind::Overflow, 1));
                        next_pid += 1;
                    }
                    writeback.note_protected_write();
                    answer.send(true).unwrap();
                }
                while let Ok(id) = rx.recv_timeout(Duration::from_millis(30)) {
                    woken.push(id);
                    if woken.len() == 3 {
                        break;
                    }
                }
                if woken.len() == 3 {
                    break;
                }
            }
            drop(answer);
            assert_eq!(
                woken.len(),
                3,
                "all 3 staggered Standard waiters must wake via starvation credits, got {woken:?}"
            );
        });
    }

    #[test]
    fn would_throttle_reflects_both_tiers_and_checkpoint_slow_down() {
        let io = Arc::new(SimIo::new());
        let cache = Arc::new(PageCache::new(CacheBudget::new(64)));
        let writeback =
            Writeback::with_tier_config(cache.clone(), io, 20, 10, 50, Duration::from_secs(2));

        // Below Standard watermark (10): neither tier throttles.
        for id in 0..8u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }
        assert!(!writeback.would_throttle(WriteTier::Standard));
        assert!(!writeback.would_throttle(WriteTier::Protected));

        // Between Standard watermark (10) and Protected limit (20): Standard throttles only once
        // Protected write activity is recent; Protected stays unthrottled.
        for id in 8..12u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }
        assert!(!writeback.would_throttle(WriteTier::Standard));
        writeback.note_protected_write();
        assert!(writeback.would_throttle(WriteTier::Standard));
        assert!(!writeback.would_throttle(WriteTier::Protected));

        // At Protected limit (20): both tiers throttle.
        for id in 12..20u64 {
            cache.put_dirty(id, Page::new(PageKind::Overflow, 1));
        }
        assert!(writeback.would_throttle(WriteTier::Standard));
        assert!(writeback.would_throttle(WriteTier::Protected));
    }
}
