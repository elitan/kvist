//! Thread-local guard preventing blocking storage/SQL calls from stalling Tokio worker threads.
//!
//! Three modes per thread:
//! - [`WorkerBlockMode::Allowed`] (default): offload pool threads, embedded API callers, sync tests.
//! - [`WorkerBlockMode::BailOnBlock`]: active during an inline query attempt on a Tokio worker;
//!   any blocking operation or side effect returns [`StoreError::NeedsOffload`] so the wire server
//!   unwinds cleanly and re-runs the statement on the offload pool.
//! - [`WorkerBlockMode::PanicOnBlock`]: installed on Tokio worker threads in debug/test builds;
//!   any blocking call outside an inline/offload guard panics immediately so a missed blocking
//!   site becomes a test failure instead of a stuck server.

use std::cell::Cell;
#[cfg(not(any(debug_assertions, test)))]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[cfg(debug_assertions)]
static INLINE_FAULT_INJECT_EVERY: AtomicU64 = AtomicU64::new(0);
#[cfg(debug_assertions)]
static INLINE_FAULT_INJECT_COUNTER: AtomicU64 = AtomicU64::new(0);

#[cfg(debug_assertions)]
thread_local! {
    static THREAD_FAULT_INJECT_EVERY: Cell<u64> = const { Cell::new(0) };
    static THREAD_FAULT_INJECT_COUNTER: Cell<u64> = const { Cell::new(0) };
}

/// RAII guard for thread-local inline fault injection (safe under parallel unit tests).
pub struct ThreadInlineFaultInjectGuard {
    #[cfg(debug_assertions)]
    prev_every: u64,
    #[cfg(debug_assertions)]
    prev_counter: u64,
}

impl Drop for ThreadInlineFaultInjectGuard {
    fn drop(&mut self) {
        #[cfg(debug_assertions)]
        {
            THREAD_FAULT_INJECT_EVERY.set(self.prev_every);
            THREAD_FAULT_INJECT_COUNTER.set(self.prev_counter);
        }
    }
}

/// Debug/test-only thread-local switch: raise [`StoreError::NeedsOffload`] on every `every`-th
/// inline page or catalog read on the current thread (`0` disables). Restores previous state on
/// drop so parallel unit tests never interfere with each other. No-op in release builds.
#[inline]
pub fn enter_thread_inline_fault_inject(every: u64) -> ThreadInlineFaultInjectGuard {
    #[cfg(debug_assertions)]
    {
        ThreadInlineFaultInjectGuard {
            prev_every: THREAD_FAULT_INJECT_EVERY.replace(every),
            prev_counter: THREAD_FAULT_INJECT_COUNTER.replace(0),
        }
    }
    #[cfg(not(debug_assertions))]
    {
        let _ = every;
        ThreadInlineFaultInjectGuard {}
    }
}

/// Debug/test-only process-wide switch (for isolated multi-thread wire tests): raise
/// [`StoreError::NeedsOffload`] on every `every`-th inline page or catalog read (`0` disables).
/// Compiles to a no-op in release builds.
#[inline]
pub fn set_inline_fault_inject_every(every: u64) {
    #[cfg(debug_assertions)]
    {
        INLINE_FAULT_INJECT_COUNTER.store(0, Ordering::Relaxed);
        INLINE_FAULT_INJECT_EVERY.store(every, Ordering::Relaxed);
    }
    #[cfg(not(debug_assertions))]
    let _ = every;
}

/// Debug/test-only hook called on page and catalog reads during inline attempts to exercise
/// `NeedsOffload` unwinding at arbitrary points. Compiles to `Ok(())` in release builds.
#[inline]
pub fn maybe_inject_inline_offload() -> Result<()> {
    #[cfg(debug_assertions)]
    if MODE.get() == WorkerBlockMode::BailOnBlock {
        let tl_every = THREAD_FAULT_INJECT_EVERY.get();
        if tl_every > 0 {
            let n = THREAD_FAULT_INJECT_COUNTER.get().wrapping_add(1);
            THREAD_FAULT_INJECT_COUNTER.set(n);
            if n.is_multiple_of(tl_every) {
                OFFLOAD_TRIGGERED.set(true);
                BAIL_REASON.set(BailReason::ColdPage);
                return Err(StoreError::NeedsOffload);
            }
            return Ok(());
        }
        let every = INLINE_FAULT_INJECT_EVERY.load(Ordering::Relaxed);
        if every > 0 {
            let n = INLINE_FAULT_INJECT_COUNTER.fetch_add(1, Ordering::Relaxed) + 1;
            if n.is_multiple_of(every) {
                OFFLOAD_TRIGGERED.set(true);
                BAIL_REASON.set(BailReason::ColdPage);
                return Err(StoreError::NeedsOffload);
            }
        }
    }
    Ok(())
}

use crate::error::{Result, StoreError};

/// Hard wall-clock cap for any inline query attempt on a Tokio worker (checked at coarse
/// checkpoints such as planning, sort/aggregate finalization, and large-value operations).
pub const INLINE_MAX_DURATION: Duration = Duration::from_millis(1);

/// Moving-average `pread` latency ceiling below which an inline query may read up to
/// [`INLINE_MAX_COLD_PAGES`] cold data pages directly on the worker (e.g. OS page cache hits).
/// Above this threshold (or when unknown / `0`), cold page reads bail immediately to the pool.
pub const INLINE_COLD_READ_MAX_AVG_NS: u64 = 50_000;

/// Upper cap for a single `pread` latency sample in the asymmetric moving average (1 ms), so a
/// single slow read disables inline cold reads for ~95 subsequent fast reads (~50+ fast reads in
/// a mixed OS-cache/disk workload) without locking them out for thousands of reads.
pub const INLINE_COLD_READ_CAP_NS: u64 = 1_000_000;

/// Maximum cold data page reads allowed inline per statement when `pread` latency is fast.
pub const INLINE_MAX_COLD_PAGES: u8 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerBlockMode {
    Allowed,
    BailOnBlock,
    PanicOnBlock,
}

/// Why an inline attempt asked to offload. Distinguishes transient cold-page misses from
/// deterministic work/side-effect bails so prepared statements only skip inline after repeated
/// work/side-effect bails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BailReason {
    None,
    ColdPage,
    WorkOrSideEffect,
}

thread_local! {
    static MODE: Cell<WorkerBlockMode> = const { Cell::new(WorkerBlockMode::Allowed) };
    /// Sticky flag set whenever `NeedsOffload` is raised during an inline attempt so any
    /// accidental error-swallow (`Err(_)`, `.ok()`, `unwrap_or`) is caught immediately.
    static OFFLOAD_TRIGGERED: Cell<bool> = const { Cell::new(false) };
    /// Reason `NeedsOffload` was raised during the current inline attempt.
    static BAIL_REASON: Cell<BailReason> = const { Cell::new(BailReason::None) };
    /// Start instant of the active inline attempt, if any.
    static INLINE_STARTED: Cell<Option<Instant>> = const { Cell::new(None) };
    /// Number of cold data page reads already executed inline during the active inline attempt.
    static INLINE_COLD_PAGES: Cell<u8> = const { Cell::new(0) };
    /// Optional per-thread CPU-time demotion hook installed by the wire offload pool while running
    /// a read-only offloaded query on a normal-priority worker.
    static DEMOTE_CHECK: Cell<Option<fn()>> = const { Cell::new(None) };
    /// Set if a demotable offloaded job hit a side-effect barrier, lock, or write and must stay
    /// at normal priority for the rest of its execution (and never latch `was_heavy`).
    static DEMOTE_DISARMED: Cell<bool> = const { Cell::new(false) };
}

/// Mark the current thread as a Tokio worker that must panic (in debug/test builds) if any
/// blocking storage or SQL operation runs outside an inline guard.
pub fn mark_tokio_worker_thread() {
    #[cfg(any(debug_assertions, test))]
    MODE.set(WorkerBlockMode::PanicOnBlock);
}

/// Current thread's blocking mode.
#[inline]
pub fn worker_block_mode() -> WorkerBlockMode {
    MODE.get()
}

/// Returns `true` while executing an inline query attempt on a Tokio worker.
#[inline]
pub fn is_inline_attempt() -> bool {
    MODE.get() == WorkerBlockMode::BailOnBlock
}

/// Record that `NeedsOffload` was raised during the current inline attempt (as a work/side-effect
/// bail unless a cold-page reason was already recorded).
#[inline]
pub fn mark_offload_triggered() {
    if MODE.get() == WorkerBlockMode::BailOnBlock {
        OFFLOAD_TRIGGERED.set(true);
        if BAIL_REASON.get() == BailReason::None {
            BAIL_REASON.set(BailReason::WorkOrSideEffect);
        }
    }
}

/// Returns `true` if `NeedsOffload` was raised at any point during the current inline attempt.
#[inline]
pub fn offload_triggered() -> bool {
    OFFLOAD_TRIGGERED.get()
}

/// Bail with [`StoreError::NeedsOffload`] if an inline attempt has already spent more than
/// [`INLINE_MAX_DURATION`] on the Tokio worker.
#[inline]
pub fn check_inline_time() -> Result<()> {
    if MODE.get() == WorkerBlockMode::BailOnBlock
        && INLINE_STARTED
            .get()
            .is_some_and(|start| start.elapsed() >= INLINE_MAX_DURATION)
    {
        OFFLOAD_TRIGGERED.set(true);
        BAIL_REASON.set(BailReason::WorkOrSideEffect);
        return Err(StoreError::NeedsOffload);
    }
    Ok(())
}

/// RAII guard switching the current thread's blocking mode and restoring the previous mode on drop.
pub struct WorkerBlockGuard {
    prev: WorkerBlockMode,
    prev_triggered: bool,
    prev_reason: BailReason,
    prev_started: Option<Instant>,
    prev_cold_pages: u8,
}

impl WorkerBlockGuard {
    /// Whether `NeedsOffload` was raised while this guard was active.
    #[inline]
    pub fn offload_triggered(&self) -> bool {
        OFFLOAD_TRIGGERED.get()
    }

    /// Why `NeedsOffload` was raised while this guard was active.
    #[inline]
    pub fn bail_reason(&self) -> BailReason {
        BAIL_REASON.get()
    }

    /// Start timestamp recorded by [`enter_inline_guard`], or `None` for
    /// [`enter_inline_guard_no_clock`].
    #[inline]
    pub fn started_at(&self) -> Option<Instant> {
        INLINE_STARTED.get()
    }
}

impl Drop for WorkerBlockGuard {
    #[inline]
    fn drop(&mut self) {
        MODE.set(self.prev);
        OFFLOAD_TRIGGERED.set(self.prev_triggered);
        BAIL_REASON.set(self.prev_reason);
        INLINE_STARTED.set(self.prev_started);
        INLINE_COLD_PAGES.set(self.prev_cold_pages);
    }
}

/// Enter inline execution mode (`BailOnBlock`): blocking sites return [`StoreError::NeedsOffload`].
#[inline]
pub fn enter_inline_guard() -> WorkerBlockGuard {
    WorkerBlockGuard {
        prev: MODE.replace(WorkerBlockMode::BailOnBlock),
        prev_triggered: OFFLOAD_TRIGGERED.replace(false),
        prev_reason: BAIL_REASON.replace(BailReason::None),
        prev_started: INLINE_STARTED.replace(Some(Instant::now())),
        prev_cold_pages: INLINE_COLD_PAGES.replace(0),
    }
}

/// Like [`enter_inline_guard`] without reading the monotonic clock — for O(1) fast paths
/// (`FastPlan::PkSelect`) that read a single key and never need a wall-clock cap.
#[inline]
pub fn enter_inline_guard_no_clock() -> WorkerBlockGuard {
    WorkerBlockGuard {
        prev: MODE.replace(WorkerBlockMode::BailOnBlock),
        prev_triggered: OFFLOAD_TRIGGERED.replace(false),
        prev_reason: BAIL_REASON.replace(BailReason::None),
        prev_started: INLINE_STARTED.replace(None),
        prev_cold_pages: INLINE_COLD_PAGES.replace(0),
    }
}

/// Temporarily allow blocking on this thread (for explicit `block_in_place` or audited small
/// commit paths).
#[inline]
pub fn enter_blocking_allowed() -> WorkerBlockGuard {
    WorkerBlockGuard {
        prev: MODE.replace(WorkerBlockMode::Allowed),
        prev_triggered: OFFLOAD_TRIGGERED.get(),
        prev_reason: BAIL_REASON.get(),
        prev_started: INLINE_STARTED.get(),
        prev_cold_pages: INLINE_COLD_PAGES.get(),
    }
}

/// Enter `PanicOnBlock` for the duration of a guard (in debug/test builds). Used by
/// `PgWireServer` tasks so `#[tokio::test]` suites exercise `PanicOnBlock` on every connection
/// poll even when not using `server_runtime`.
#[inline]
pub fn enter_panic_on_block() -> WorkerBlockGuard {
    #[cfg(any(debug_assertions, test))]
    let prev = MODE.replace(WorkerBlockMode::PanicOnBlock);
    #[cfg(not(any(debug_assertions, test)))]
    let prev = MODE.get();
    WorkerBlockGuard {
        prev,
        prev_triggered: OFFLOAD_TRIGGERED.get(),
        prev_reason: BAIL_REASON.get(),
        prev_started: INLINE_STARTED.get(),
        prev_cold_pages: INLINE_COLD_PAGES.get(),
    }
}

/// RAII guard installing a per-thread offload demotion hook for the duration of a read-only
/// offloaded job running on a normal-priority worker thread.
pub struct OffloadDemoteGuard {
    prev_check: Option<fn()>,
    prev_disarmed: bool,
}

impl Drop for OffloadDemoteGuard {
    #[inline]
    fn drop(&mut self) {
        DEMOTE_CHECK.set(self.prev_check);
        DEMOTE_DISARMED.set(self.prev_disarmed);
    }
}

/// Install `check` as the active thread's offload priority demotion callback.
#[inline]
pub fn enter_offload_demote(check: fn()) -> OffloadDemoteGuard {
    OffloadDemoteGuard {
        prev_check: DEMOTE_CHECK.replace(Some(check)),
        prev_disarmed: DEMOTE_DISARMED.replace(false),
    }
}

/// Clear the active thread's offload demotion callback (e.g., once already demoted).
#[inline]
pub fn clear_offload_demote() {
    DEMOTE_CHECK.set(None);
}

/// Permanently disarm CPU-priority demotion for the current offloaded job (called whenever a
/// side-effect barrier, lock acquisition, or WAL stage runs on an offload thread).
#[inline]
pub fn disarm_offload_demote() {
    DEMOTE_CHECK.set(None);
    DEMOTE_DISARMED.set(true);
}

/// Returns `true` if [`disarm_offload_demote`] fired during the current offloaded job.
#[inline]
pub fn is_offload_demote_disarmed() -> bool {
    DEMOTE_DISARMED.get()
}

/// Invoke the active offload demotion hook if one is installed on this thread.
#[inline]
pub fn maybe_demote_offload_thread() {
    if let Some(check) = DEMOTE_CHECK.get() {
        check();
    }
}

/// Update a store's asymmetric relaxed EWMA of data-page `pread` latency (`0` means unknown / no
/// reads yet). Rises immediately to `sample.min(INLINE_COLD_READ_CAP_NS)` when a slower read is
/// observed, and decays slowly (`1/32` per faster read) so a mixed OS-cache + occasional slow-disk
/// workload keeps cold reads offloaded instead of oscillating back onto Tokio workers.
#[inline]
pub fn record_page_read_ns(ewma_ns: &AtomicU64, elapsed_ns: u64) {
    let sample = elapsed_ns.clamp(1, INLINE_COLD_READ_CAP_NS);
    let prev = ewma_ns.load(Ordering::Relaxed);
    let next = if prev == 0 || sample > prev {
        sample
    } else {
        (prev.saturating_mul(31).saturating_add(sample) / 32).max(1)
    };
    ewma_ns.store(next, Ordering::Relaxed);
}

/// Adaptive gate for cold data-page reads (`PageCache::read`).
/// Allows up to [`INLINE_MAX_COLD_PAGES`] cold reads inline when the store's moving-average
/// `pread` latency is known and below [`INLINE_COLD_READ_MAX_AVG_NS`] (50 µs) and total inline
/// duration stays within [`INLINE_MAX_DURATION`]; otherwise bails with [`StoreError::NeedsOffload`].
#[inline]
pub fn check_page_read_allowed(site: &'static str, ewma_ns: &AtomicU64) -> Result<()> {
    match MODE.get() {
        WorkerBlockMode::Allowed => Ok(()),
        WorkerBlockMode::BailOnBlock => {
            let avg = ewma_ns.load(Ordering::Relaxed);
            let count = INLINE_COLD_PAGES.get();
            if avg != 0 && avg < INLINE_COLD_READ_MAX_AVG_NS && count < INLINE_MAX_COLD_PAGES {
                check_inline_time()?;
                INLINE_COLD_PAGES.set(count + 1);
                Ok(())
            } else {
                OFFLOAD_TRIGGERED.set(true);
                BAIL_REASON.set(BailReason::ColdPage);
                Err(StoreError::NeedsOffload)
            }
        }
        WorkerBlockMode::PanicOnBlock => panic_on_worker_block(site),
    }
}

/// Check whether a potentially blocking operation `site` may proceed on the current thread.
#[inline]
pub fn check_blocking_allowed(site: &'static str) -> Result<()> {
    match MODE.get() {
        WorkerBlockMode::Allowed => Ok(()),
        WorkerBlockMode::BailOnBlock => {
            OFFLOAD_TRIGGERED.set(true);
            let reason = if matches!(site, "page_read" | "direct_page_read" | "direct_pages_read") {
                BailReason::ColdPage
            } else {
                BailReason::WorkOrSideEffect
            };
            BAIL_REASON.set(reason);
            Err(StoreError::NeedsOffload)
        }
        WorkerBlockMode::PanicOnBlock => panic_on_worker_block(site),
    }
}

/// Assert that an infallible blocking call (`Condvar::wait` inside `throttle` / `Flusher::wait`)
/// is not running on a Tokio worker. Panics in debug/test builds; in release builds logs once and
/// proceeds so production never panics on a missed site.
#[inline]
pub fn assert_blocking_allowed(site: &'static str) {
    match MODE.get() {
        WorkerBlockMode::Allowed => {}
        WorkerBlockMode::BailOnBlock | WorkerBlockMode::PanicOnBlock => {
            #[cfg(any(debug_assertions, test))]
            panic_on_worker_block(site);
            #[cfg(not(any(debug_assertions, test)))]
            warn_unexpected_worker_block(site);
        }
    }
}

#[cfg(not(any(debug_assertions, test)))]
#[cold]
#[inline(never)]
fn warn_unexpected_worker_block(site: &'static str) {
    static WARNED: AtomicBool = AtomicBool::new(false);
    if !WARNED.swap(true, Ordering::AcqRel) {
        eprintln!(
            "WARN kvist-store: unexpected blocking operation '{site}' on Tokio worker in release build; proceeding"
        );
    }
}

#[cold]
#[inline(never)]
fn panic_on_worker_block(site: &'static str) -> ! {
    panic!("blocking operation '{site}' called on a Tokio worker outside an offload guard")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_cache_and_periodic_5ms_disk_read_keeps_cold_reads_offloaded() {
        let ewma = AtomicU64::new(0);

        // Warm OS page cache reads (~2 us) allow inline cold reads.
        record_page_read_ns(&ewma, 2_000);
        {
            let _g = enter_inline_guard();
            assert!(
                check_page_read_allowed("page_read", &ewma).is_ok(),
                "2 us cache reads should allow inline cold reads"
            );
        }

        // One 5 ms disk miss rises immediately (capped at 1 ms) and blocks inline cold reads
        // for at least the next 50 fast 2 us reads.
        record_page_read_ns(&ewma, 5_000_000);
        assert_eq!(ewma.load(Ordering::Relaxed), INLINE_COLD_READ_CAP_NS);
        for i in 1..=50 {
            record_page_read_ns(&ewma, 2_000);
            let _g = enter_inline_guard();
            assert!(
                matches!(
                    check_page_read_allowed("page_read", &ewma),
                    Err(StoreError::NeedsOffload)
                ),
                "fast read #{i} after a 5 ms disk miss must still offload (ewma={} ns)",
                ewma.load(Ordering::Relaxed)
            );
        }

        // Repeating a 5 ms miss every 50th read keeps inline cold reads continuously disabled.
        for _cycle in 0..5 {
            record_page_read_ns(&ewma, 5_000_000);
            for _ in 0..49 {
                record_page_read_ns(&ewma, 2_000);
                let _g = enter_inline_guard();
                assert!(matches!(
                    check_page_read_allowed("page_read", &ewma),
                    Err(StoreError::NeedsOffload)
                ));
            }
        }

        // Once the disk stays purely in OS cache, it recovers within ~100 fast reads.
        for _ in 0..100 {
            record_page_read_ns(&ewma, 2_000);
        }
        assert!(
            ewma.load(Ordering::Relaxed) < INLINE_COLD_READ_MAX_AVG_NS,
            "expected recovery after 100 fast reads, got {} ns",
            ewma.load(Ordering::Relaxed)
        );
        let _g = enter_inline_guard();
        assert!(check_page_read_allowed("page_read", &ewma).is_ok());
    }
}
