//! Two-tier offload thread pool for SQL statements that exceed the inline Tokio-worker budget or
//! hit a blocking site (disk I/O, locks, sleep, writes, DDL, parallel scans, large payloads).
//!
//! Design:
//! - **`OffloadPriority::Normal`** (`nice 0`, unbounded): used for writes, DML, DDL, commits,
//!   `COPY`, `VACUUM`, `FOR UPDATE`, user functions, advisory locks, sequences, lock-holding
//!   transactions, and cold-cache `Parse`/`Bind`/`Describe`. Never demoted and never thread-capped,
//!   so lock holders and writers keep full CPU priority and hundreds of concurrent row-lock
//!   waiters can never deadlock a committing lock holder.
//! - **`OffloadPriority::Demotable`** (starts on `Normal` at `nice 0`, demotes in place after
//!   5 ms of thread CPU time): used for pure read-only offloaded queries not yet known to be heavy.
//!   Short offloaded reads (~1 ms scans, cold page reads) finish at `nice 0` without demotion;
//!   long CPU-bound reads cross 5 ms of per-thread CPU time (`CLOCK_THREAD_CPUTIME_ID`), lower
//!   their own thread's `nice` value to `+15` in place on Linux, and retire into the low-priority
//!   tier upon completion. If a statement unexpectedly hits a side-effect barrier or lock (e.g.
//!   through a view or RLS policy), demotion is permanently disarmed for that run.
//! - **`OffloadPriority::Low`** (`nice +15` on Linux, bounded concurrency): used for pure
//!   read-only prepared queries previously observed to exceed the 5 ms CPU threshold. Never runs
//!   writes or lock-taking statements, so bounding its worker count prevents CPU-heavy reads from
//!   thrashing caches without deadlock risk. If a `Low` run finishes under 5 ms CPU time, the
//!   caller clears `was_heavy` so transient heaviness does not pin a query to `Low` forever.
//!
//! Resilience:
//! - Every job runs inside `catch_unwind` so a panicking job propagates its panic to the awaiting
//!   connection task while the worker thread survives and continues draining queued jobs.
//! - If OS thread creation fails and no live worker exists in the tier, the job is recovered from
//!   the queue and executed via `tokio::task::block_in_place` fallback so no connection can hang.
//! - If the kernel/sandbox refuses `setpriority(PRIO_PROCESS, 0, nice)` (`EACCES`/`EPERM`), the
//!   pool records the refusal once, logs a single warning, and continues running cleanly at normal
//!   priority.

use std::any::Any;
use std::cell::Cell;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

/// Idle offload threads exit after this long without work.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Default Linux per-thread `nice` increment for low-priority offload workers (CFS weight 36 vs
/// 1024 at nice 0).
#[cfg(target_os = "linux")]
const OFFLOAD_NICE: i32 = 15;

/// Thread CPU time (5 ms) before a demotable read-only offloaded query lowers its priority.
const DEMOTE_CPU_NS: u64 = 5_000_000;

/// Whether inline execution on Tokio workers (with late offload on block/tick) is enabled.
/// On by default; set `KVIST_INLINE_EXEC=0` (or `false`/`off`) to offload every general statement.
#[inline]
pub fn inline_exec_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| match std::env::var("KVIST_INLINE_EXEC") {
        Ok(v) => !matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "off" | "no"
        ),
        Err(_) => true,
    })
}

fn low_prio_max_threads() -> usize {
    static CAP: OnceLock<usize> = OnceLock::new();
    *CAP.get_or_init(|| {
        // Queried once and cached in `CAP`.
        #[allow(clippy::disallowed_methods)]
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        (cores * 2).clamp(8, 32)
    })
}

/// Set once if the OS refuses `setpriority` (e.g. restrictive seccomp/container profile).
static SETPRIORITY_REFUSED: AtomicBool = AtomicBool::new(false);
/// Cumulative count of offloaded jobs that crossed the CPU demotion threshold.
static DEMOTIONS_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Returns `true` if the kernel previously refused `setpriority` on this process.
pub fn setpriority_was_refused() -> bool {
    SETPRIORITY_REFUSED.load(Ordering::Relaxed)
}

/// Cumulative number of demotable offloaded jobs that exceeded the CPU threshold.
pub fn offload_demotions_total() -> u64 {
    DEMOTIONS_TOTAL.load(Ordering::Relaxed)
}

/// Lower this thread's scheduling priority once on Linux. Returns `true` if `setpriority`
/// succeeded, `false` if refused, disabled, or unsupported.
fn lower_current_thread_priority() -> bool {
    #[cfg(target_os = "linux")]
    {
        let nice = OFFLOAD_NICE;
        if nice <= 0 || SETPRIORITY_REFUSED.load(Ordering::Relaxed) {
            return false;
        }
        // On Linux/NPTL, `PRIO_PROCESS` with `who = 0` adjusts only the calling thread's nice
        // value (lowering priority requires no privileges and is never raised again).
        let rc = unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, nice) };
        if rc == 0 {
            true
        } else {
            if !SETPRIORITY_REFUSED.swap(true, Ordering::AcqRel) {
                let err = std::io::Error::last_os_error();
                tracing::warn!(
                    nice,
                    error = %err,
                    "setpriority refused for kvist-offload worker; continuing at normal priority"
                );
            }
            false
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

/// Current thread's consumed CPU time in nanoseconds (`CLOCK_THREAD_CPUTIME_ID` on Linux and
/// macOS; monotonic fallback elsewhere).
fn thread_cpu_time_ns() -> u64 {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
        if rc == 0 {
            return (ts.tv_sec as u64)
                .saturating_mul(1_000_000_000)
                .saturating_add(ts.tv_nsec as u64);
        }
    }
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    let epoch = *EPOCH.get_or_init(Instant::now);
    epoch.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

thread_local! {
    /// CPU timestamp when the current demotable read-only job began.
    static DEMOTE_START_NS: Cell<u64> = const { Cell::new(0) };
    /// Whether the current job exceeded the CPU demotion threshold.
    static JOB_EXCEEDED_CPU: Cell<bool> = const { Cell::new(false) };
    /// Whether this OS thread itself had its Linux `nice` value lowered and must migrate out of
    /// the `normal` tier once the current job completes.
    static THREAD_DEMOTED: Cell<bool> = const { Cell::new(false) };
}

/// Callback registered via `kvist_store::enter_offload_demote` while running a `Demotable` job.
fn check_cpu_demote() {
    if kvist_store::is_offload_demote_disarmed() {
        kvist_store::clear_offload_demote();
        return;
    }
    let start = DEMOTE_START_NS.get();
    let elapsed = thread_cpu_time_ns().saturating_sub(start);
    if elapsed < DEMOTE_CPU_NS {
        return;
    }
    JOB_EXCEEDED_CPU.set(true);
    DEMOTIONS_TOTAL.fetch_add(1, Ordering::Relaxed);
    kvist_store::clear_offload_demote();
    if !THREAD_DEMOTED.get() && lower_current_thread_priority() {
        THREAD_DEMOTED.set(true);
    }
}

/// Scheduling tier for an offloaded job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OffloadPriority {
    /// Normal priority (`nice 0`), unbounded worker pool, never demoted.
    Normal,
    /// Starts on `Normal` (`nice 0`); demotes in place to `nice +15` if thread CPU time crosses
    /// 5 ms.
    Demotable,
    /// Low priority (`nice +15`), bounded read-only worker pool.
    Low,
}

type Job = Box<dyn FnOnce() + Send + 'static>;
type JobOutcome<R> = Result<(R, bool), Box<dyn Any + Send>>;

fn run_fallback_job(job: Job) {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            #[allow(clippy::disallowed_methods)]
            tokio::task::block_in_place(|| {
                let _allow = kvist_store::enter_blocking_allowed();
                job();
            });
        }
        _ => {
            let _allow = kvist_store::enter_blocking_allowed();
            job();
        }
    }
}

#[derive(Default)]
struct TierState {
    jobs: VecDeque<Job>,
    idle: usize,
    threads: usize,
}

struct Tier {
    name: &'static str,
    max_threads: Option<usize>,
    lower_on_start: bool,
    state: Mutex<TierState>,
    cv: Condvar,
    #[cfg(test)]
    force_spawn_fail: AtomicBool,
}

impl Tier {
    fn new(name: &'static str, max_threads: Option<usize>, lower_on_start: bool) -> Self {
        Self {
            name,
            max_threads,
            lower_on_start,
            state: Mutex::new(TierState::default()),
            cv: Condvar::new(),
            #[cfg(test)]
            force_spawn_fail: AtomicBool::new(false),
        }
    }

    fn spawn_worker(&'static self, migrate_target: Option<&'static Tier>) -> std::io::Result<()> {
        #[cfg(test)]
        if self.force_spawn_fail.load(Ordering::Relaxed) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "injected spawn failure",
            ));
        }
        std::thread::Builder::new()
            .name(self.name.into())
            .spawn(move || self.worker_loop(migrate_target))
            .map(drop)
    }

    fn enqueue(&'static self, job: Job, migrate_target: Option<&'static Tier>) {
        let need_spawn = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.jobs.push_back(job);
            let can_spawn = self.max_threads.is_none_or(|max| st.threads < max);
            if st.idle >= st.jobs.len() {
                self.cv.notify_one();
                false
            } else if can_spawn {
                st.threads += 1;
                true
            } else {
                self.cv.notify_one();
                false
            }
        };
        if need_spawn && let Err(err) = self.spawn_worker(migrate_target) {
            // Roll back thread reservation. If at least one live worker exists, wake it so it
            // drains the queue; if zero workers are alive, drain all queued jobs (handles
            // concurrent spawn failures) and run them via `block_in_place` so no caller hangs.
            let orphans = {
                let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                st.threads = st.threads.saturating_sub(1);
                if st.threads == 0 {
                    std::mem::take(&mut st.jobs)
                } else if self.max_threads.is_none() && st.idle == 0 {
                    // Normal tier is unbounded so a committing lock holder never waits behind
                    // live workers blocked on row locks: if thread creation fails with no idle
                    // worker available, run one queued job immediately via the fallback path.
                    st.jobs.pop_back().into_iter().collect()
                } else {
                    self.cv.notify_one();
                    VecDeque::new()
                }
            };
            tracing::warn!("failed to spawn {} thread: {err}", self.name);
            for job in orphans {
                run_fallback_job(job);
            }
        }
    }

    /// Adopt a worker thread that was spawned in the `Normal` tier and demoted itself to `nice +15`
    /// mid-job. If this low-priority tier has room, the thread joins it without spawning a fresh
    /// OS thread; otherwise it exits cleanly.
    fn adopt_demoted_worker(&'static self) {
        let joined = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let can_join = self.max_threads.is_none_or(|max| st.threads < max);
            if can_join {
                st.threads += 1;
                true
            } else {
                false
            }
        };
        if joined {
            self.worker_loop(None);
        }
    }

    fn worker_loop(&'static self, migrate_target: Option<&'static Tier>) {
        struct ThreadCountGuard {
            tier: &'static Tier,
            disarmed: bool,
        }
        impl Drop for ThreadCountGuard {
            fn drop(&mut self) {
                if !self.disarmed {
                    let mut st = self.tier.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.threads = st.threads.saturating_sub(1);
                }
            }
        }
        let mut count_guard = ThreadCountGuard {
            tier: self,
            disarmed: false,
        };

        if self.lower_on_start {
            if lower_current_thread_priority() {
                THREAD_DEMOTED.set(true);
            }
        } else {
            THREAD_DEMOTED.set(false);
        }

        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if let Some(job) = st.jobs.pop_front() {
                drop(st);
                // Every job already catches panics internally before sending on its oneshot,
                // and this outer `catch_unwind` ensures the worker loop never dies even if a
                // drop handler panics, preventing queued jobs from stalling.
                let _ = catch_unwind(AssertUnwindSafe(job));
                // If a normal-priority worker demoted itself during a CPU-heavy read, retire it
                // out of the normal tier and into the low-priority tier so normal jobs never
                // accidentally inherit a `nice +15` thread.
                if let Some(low) = migrate_target
                    && THREAD_DEMOTED.get()
                {
                    let need_replacement = {
                        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.threads = st.threads.saturating_sub(1);
                        count_guard.disarmed = true;
                        if st.threads == 0 && !st.jobs.is_empty() {
                            st.threads += 1;
                            true
                        } else {
                            false
                        }
                    };
                    if need_replacement && let Err(err) = self.spawn_worker(migrate_target) {
                        let orphans = {
                            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                            st.threads = st.threads.saturating_sub(1);
                            if st.threads == 0 {
                                std::mem::take(&mut st.jobs)
                            } else {
                                self.cv.notify_one();
                                VecDeque::new()
                            }
                        };
                        tracing::warn!(
                            "failed to spawn replacement {} thread after demotion: {err}",
                            self.name
                        );
                        for job in orphans {
                            let _ = catch_unwind(AssertUnwindSafe(job));
                        }
                    }
                    low.adopt_demoted_worker();
                    return;
                }
                st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                continue;
            }
            st.idle += 1;
            let (guard, timeout) = self
                .cv
                .wait_timeout(st, IDLE_TIMEOUT)
                .unwrap_or_else(|e| e.into_inner());
            st = guard;
            st.idle = st.idle.saturating_sub(1);
            if st.jobs.is_empty() && timeout.timed_out() {
                st.threads = st.threads.saturating_sub(1);
                count_guard.disarmed = true;
                return;
            }
        }
    }
}

pub(crate) struct OffloadPool {
    normal: Tier,
    low: Tier,
}

impl OffloadPool {
    fn new() -> Self {
        Self::with_low_cap(low_prio_max_threads())
    }

    fn with_low_cap(low_cap: usize) -> Self {
        Self {
            // Unbounded: lock waiters can never starve or deadlock a committing lock holder.
            normal: Tier::new("kvist-offload", None, false),
            // Bounded read-only tier: never runs writes or lock-acquiring statements.
            low: Tier::new("kvist-offload-low", Some(low_cap.max(1)), true),
        }
    }

    pub(crate) fn global() -> &'static Self {
        static POOL: OnceLock<OffloadPool> = OnceLock::new();
        POOL.get_or_init(OffloadPool::new)
    }

    /// Drop `value` asynchronously on the normal-priority offload pool (used when dropping a
    /// `Session` with unsaved sequences upon abrupt connection task cancellation so `Session::drop`
    /// never writes WAL on a Tokio worker).
    pub(crate) fn spawn_drop<T: Send + 'static>(&'static self, value: T) {
        let job: Job = Box::new(move || {
            let _ = catch_unwind(AssertUnwindSafe(move || drop(value)));
        });
        self.normal.enqueue(job, Some(&self.low));
    }

    /// Run `f` on the offload pool at `priority` and await its result.
    /// Returns `(result, exceeded_cpu_threshold)`.
    ///
    /// - For `Demotable`: `exceeded_cpu_threshold` is `true` iff thread CPU time crossed 5 ms
    ///   without hitting any side-effect/lock disarm barrier.
    /// - For `Low`: `exceeded_cpu_threshold` is `true` iff this run still used >= 5 ms CPU time
    ///   (so callers can clear `was_heavy` when a previously heavy query becomes fast again).
    pub(crate) async fn run_with_priority<F, R>(
        &'static self,
        priority: OffloadPriority,
        f: F,
    ) -> (R, bool)
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (tx, rx) = oneshot::channel::<JobOutcome<R>>();
        match priority {
            OffloadPriority::Normal => {
                let job: Job = Box::new(move || {
                    let res = catch_unwind(AssertUnwindSafe(f)).map(|out| (out, false));
                    let _ = tx.send(res);
                });
                self.normal.enqueue(job, Some(&self.low));
            }
            OffloadPriority::Demotable => {
                let job: Job = Box::new(move || {
                    let res = catch_unwind(AssertUnwindSafe(|| {
                        DEMOTE_START_NS.set(thread_cpu_time_ns());
                        JOB_EXCEEDED_CPU.set(false);
                        let _guard = kvist_store::enter_offload_demote(check_cpu_demote);
                        let out = f();
                        let demoted =
                            JOB_EXCEEDED_CPU.get() && !kvist_store::is_offload_demote_disarmed();
                        (out, demoted)
                    }));
                    let _ = tx.send(res);
                });
                self.normal.enqueue(job, Some(&self.low));
            }
            OffloadPriority::Low => {
                let job: Job = Box::new(move || {
                    let res = catch_unwind(AssertUnwindSafe(|| {
                        let start = thread_cpu_time_ns();
                        let out = f();
                        let elapsed = thread_cpu_time_ns().saturating_sub(start);
                        (out, elapsed >= DEMOTE_CPU_NS)
                    }));
                    let _ = tx.send(res);
                });
                self.low.enqueue(job, None);
            }
        }
        match rx.await {
            Ok(Ok(pair)) => pair,
            Ok(Err(payload)) => resume_unwind(payload),
            Err(_) => panic!("kvist-offload channel closed unexpectedly"),
        }
    }

    /// Convenience wrapper for normal-priority non-demotable work (writes, commits, DDL, locks,
    /// cold-cache Parse/Bind/Describe, big row encoding).
    pub(crate) async fn run_normal<F, R>(&'static self, f: F) -> R
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.run_with_priority(OffloadPriority::Normal, f).await.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normal_and_low_tiers_execute_jobs_and_detect_cpu_demotion() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (v, demoted) = OffloadPool::global()
                .run_with_priority(OffloadPriority::Normal, || 42usize)
                .await;
            assert_eq!(v, 42);
            assert!(!demoted);

            // A short Low run reports `still_heavy = false` so callers can clear `was_heavy`.
            let (v2, still_heavy) = OffloadPool::global()
                .run_with_priority(OffloadPriority::Low, || 99usize)
                .await;
            assert_eq!(v2, 99);
            assert!(!still_heavy);

            // A short demotable job must not trip the 5 ms CPU threshold.
            let (v3, demoted3) = OffloadPool::global()
                .run_with_priority(OffloadPriority::Demotable, || {
                    kvist_store::maybe_demote_offload_thread();
                    7usize
                })
                .await;
            assert_eq!(v3, 7);
            assert!(!demoted3);
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn panic_at_low_tier_cap_keeps_worker_alive_for_queued_jobs() {
        // Dedicated 1-thread Low tier: if the first job panics while a second job is queued,
        // `catch_unwind` must keep the single worker alive to serve the queued job.
        let pool: &'static OffloadPool = Box::leak(Box::new(OffloadPool::with_low_cap(1)));
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();

        let panicker = tokio::spawn(async move {
            pool.run_with_priority(OffloadPriority::Low, move || {
                let _ = entered_tx.send(());
                let _ = release_rx.blocking_recv();
                panic!("simulated job panic in capped Low tier");
            })
            .await
        });
        entered_rx.await.unwrap();

        // Queue a second job while the lone Low worker is busy.
        let follower = tokio::spawn(async move {
            pool.run_with_priority(OffloadPriority::Low, || 1234usize)
                .await
        });
        // Give the follower a moment to enqueue behind the panicking job, then release it.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let _ = release_tx.send(());

        let panic_res = panicker.await;
        assert!(panic_res.is_err(), "panicking job must propagate panic");

        let (val, _) = tokio::time::timeout(Duration::from_secs(3), follower)
            .await
            .expect("queued job must not hang after worker job panic")
            .unwrap();
        assert_eq!(val, 1234);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spawn_failure_with_no_live_worker_completes_via_fallback() {
        let pool: &'static OffloadPool = Box::leak(Box::new(OffloadPool::with_low_cap(1)));
        pool.normal.force_spawn_fail.store(true, Ordering::Relaxed);
        pool.low.force_spawn_fail.store(true, Ordering::Relaxed);

        let v1 = tokio::time::timeout(Duration::from_secs(3), pool.run_normal(|| 555usize))
            .await
            .expect("normal job must not hang when spawn fails with 0 threads");
        assert_eq!(v1, 555);

        let (v2, _) = tokio::time::timeout(
            Duration::from_secs(3),
            pool.run_with_priority(OffloadPriority::Low, || 777usize),
        )
        .await
        .expect("low job must not hang when spawn fails with 0 threads");
        assert_eq!(v2, 777);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disarm_offload_demote_prevents_priority_drop_even_after_20ms_cpu() {
        let pool: &'static OffloadPool = Box::leak(Box::new(OffloadPool::with_low_cap(2)));
        let (done, demoted) = pool
            .run_with_priority(OffloadPriority::Demotable, || {
                // Simulate a writing function / lock acquisition disarming demotion before
                // burning 20 ms of CPU.
                kvist_store::disarm_offload_demote();
                let start = thread_cpu_time_ns();
                while thread_cpu_time_ns().saturating_sub(start) < 20_000_000 {
                    kvist_store::maybe_demote_offload_thread();
                    std::hint::spin_loop();
                }
                #[cfg(target_os = "linux")]
                {
                    let nice = unsafe { libc::getpriority(libc::PRIO_PROCESS, 0) };
                    assert_eq!(nice, 0, "disarmed worker must stay at nice 0");
                }
                true
            })
            .await;
        assert!(done);
        assert!(
            !demoted,
            "job that disarmed demotion must stay at normal priority even after 20 ms CPU"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn normal_tier_spawn_failure_with_busy_lock_waiters_runs_fallback() {
        let pool: &'static OffloadPool = Box::leak(Box::new(OffloadPool::with_low_cap(1)));
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let release_tx = std::sync::Arc::new(Mutex::new(Some(release_tx)));

        // Occupy the lone live Normal worker simulating a row-lock waiter.
        let waiter = tokio::spawn(async move {
            pool.run_normal(move || {
                let _ = entered_tx.send(());
                let _ = release_rx.blocking_recv();
                1usize
            })
            .await
        });
        entered_rx.await.unwrap();

        // Now thread creation fails (e.g. RLIMIT_NPROC / ENOMEM) while 1 worker is live & busy.
        // A committing lock holder submitted to Normal MUST run via fallback instead of
        // deadlocking in the queue behind the busy lock waiter.
        pool.normal.force_spawn_fail.store(true, Ordering::Relaxed);
        let holder_tx = std::sync::Arc::clone(&release_tx);
        let holder = tokio::time::timeout(
            Duration::from_secs(2),
            pool.run_normal(move || {
                if let Some(tx) = holder_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                42usize
            }),
        )
        .await
        .expect("Normal job must not deadlock behind busy lock waiters when spawn fails");
        assert_eq!(holder, 42);
        assert_eq!(waiter.await.unwrap(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spawn_drop_worker_migrates_to_low_tier_after_demotion() {
        let pool: &'static OffloadPool = Box::leak(Box::new(OffloadPool::with_low_cap(2)));
        struct SignalOnDrop(Option<oneshot::Sender<()>>);
        impl Drop for SignalOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        // First worker in `normal` is created by `spawn_drop`.
        let (done_tx, done_rx) = oneshot::channel();
        pool.spawn_drop(SignalOnDrop(Some(done_tx)));
        done_rx.await.unwrap();
        // Give the worker a brief moment to enter the idle wait loop on `normal`.
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Run a CPU-heavy Demotable job on that worker so it demotes itself.
        let (was_demoted, exceeded) = pool
            .run_with_priority(OffloadPriority::Demotable, || {
                let start = thread_cpu_time_ns();
                while thread_cpu_time_ns().saturating_sub(start) < 15_000_000 {
                    std::hint::spin_loop();
                    check_cpu_demote();
                }
                check_cpu_demote();
                #[cfg(not(target_os = "linux"))]
                if JOB_EXCEEDED_CPU.get() {
                    THREAD_DEMOTED.set(true);
                }
                THREAD_DEMOTED.get()
            })
            .await;
        assert!(
            exceeded,
            "15 ms CPU burn must cross 5 ms demotion threshold"
        );
        #[cfg(target_os = "linux")]
        if setpriority_was_refused() {
            // In restricted sandboxes where setpriority fails, THREAD_DEMOTED stays false.
            return;
        }
        assert!(was_demoted, "worker should have lowered its priority");

        // Give the demoted worker a moment to finish migrating out of `normal` into `low`.
        tokio::time::sleep(Duration::from_millis(15)).await;
        let low_threads = pool.low.state.lock().unwrap().threads;
        assert!(
            low_threads >= 1,
            "demoted worker spawned by spawn_drop must migrate to Low tier (low.threads={low_threads})"
        );
        let next_normal_was_demoted = pool.run_normal(|| THREAD_DEMOTED.get()).await;
        assert!(
            !next_normal_was_demoted,
            "Normal job must not run on a previously demoted nice +15 thread"
        );
    }
}
